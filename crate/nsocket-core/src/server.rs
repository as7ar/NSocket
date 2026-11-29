use std::{
    net::SocketAddr,
    sync::{Arc, Mutex as StdMutex, RwLock},
};

use tokio::{
    net::{TcpListener, TcpStream, ToSocketAddrs, lookup_host},
    sync::{Mutex, watch},
    time::timeout,
};
use tokio_tungstenite::{
    accept_hdr_async_with_config,
    tungstenite::http::{HeaderValue, header::SEC_WEBSOCKET_PROTOCOL},
};

use crate::{
    config::SocketConfig,
    connection::WebSocketConnection,
    error::{Error, Result},
};

pub struct WebSocketServer {
    address: SocketAddr,
    local_addr: RwLock<Option<SocketAddr>>,
    listener: Mutex<Option<std::sync::Arc<TcpListener>>>,
    shutdown: watch::Sender<bool>,
    config: SocketConfig,
    subprotocol: Option<String>,
}

impl WebSocketServer {
    pub async fn new(address: impl ToSocketAddrs) -> Result<Self> {
        Self::new_with_config(address, SocketConfig::default()).await
    }

    pub async fn new_with_config(
        address: impl ToSocketAddrs,
        config: SocketConfig,
    ) -> Result<Self> {
        Self::new_with_config_and_subprotocol(address, config, None).await
    }

    pub async fn new_with_subprotocol(
        address: impl ToSocketAddrs,
        subprotocol: Option<String>,
    ) -> Result<Self> {
        Self::new_with_config_and_subprotocol(address, SocketConfig::default(), subprotocol).await
    }

    pub async fn new_with_config_and_subprotocol(
        address: impl ToSocketAddrs,
        config: SocketConfig,
        subprotocol: Option<String>,
    ) -> Result<Self> {
        let address = lookup_host(address)
            .await?
            .next()
            .ok_or(Error::InvalidAddress)?;

        let (shutdown, _) = watch::channel(true);

        let subprotocol = match subprotocol {
            Some(value) => {
                if !is_subprotocol_token(&value) {
                    return Err(Error::InvalidOption(
                        "invalid server subprotocol".to_owned(),
                    ));
                }
                Some(value)
            }
            None => None,
        };

        Ok(Self {
            address,
            local_addr: RwLock::new(None),
            listener: Mutex::new(None),
            shutdown,
            config,
            subprotocol,
        })
    }

    pub async fn bind(address: impl ToSocketAddrs) -> Result<Self> {
        Self::bind_with_config(address, SocketConfig::default()).await
    }

    pub async fn bind_with_config(
        address: impl ToSocketAddrs,
        config: SocketConfig,
    ) -> Result<Self> {
        let server = Self::new_with_config(address, config).await?;
        server.start().await?;

        Ok(server)
    }

    pub async fn start(&self) -> Result<()> {
        let mut listener = self.listener.lock().await;

        if listener.is_some() {
            return Err(Error::ServerAlreadyRunning);
        }

        let tcp_listener = TcpListener::bind(self.address).await?;
        let local_addr = tcp_listener.local_addr()?;

        *self
            .local_addr
            .write()
            .unwrap_or_else(|error| error.into_inner()) = Some(local_addr);

        *listener = Some(std::sync::Arc::new(tcp_listener));
        self.shutdown.send_replace(false);

        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        self.shutdown.send_replace(true);

        let mut listener = self.listener.lock().await;
        listener.take();

        *self
            .local_addr
            .write()
            .unwrap_or_else(|error| error.into_inner()) = None;

        Ok(())
    }

    pub async fn accept(&self) -> Result<WebSocketConnection> {
        let mut shutdown = self.shutdown.subscribe();

        let stream = {
            let listener = self
                .listener
                .lock()
                .await
                .as_ref()
                .cloned()
                .ok_or(Error::ServerNotRunning)?;

            let (stream, _) = tokio::select! {
                result = listener.accept() => result?,
                _ = shutdown.changed() => {
                    return Err(Error::ServerNotRunning);
                }
            };

            stream
        };

        self.configure_stream(&stream)?;

        let selected_subprotocol = Arc::new(StdMutex::new(None));
        let selected_for_callback = selected_subprotocol.clone();
        let supported = self.subprotocol.clone();
        let handshake = accept_hdr_async_with_config(
            stream,
            move |request: &tokio_tungstenite::tungstenite::handshake::server::Request,
                  mut response: tokio_tungstenite::tungstenite::handshake::server::Response| {
                if let Some(supported) = supported {
                    let is_offered = request
                        .headers()
                        .get(SEC_WEBSOCKET_PROTOCOL)
                        .and_then(|value| value.to_str().ok())
                        .is_some_and(|value| value.split(',').any(|item| item.trim() == supported));
                    if is_offered {
                        let header_value = HeaderValue::from_str(&supported)
                            .expect("subprotocol must be a valid HTTP header value");
                        response
                            .headers_mut()
                            .insert(SEC_WEBSOCKET_PROTOCOL, header_value);
                        *selected_for_callback
                            .lock()
                            .unwrap_or_else(|e| e.into_inner()) = Some(supported);
                    }
                }
                Ok(response)
            },
            Some(self.config.websocket_config()),
        );

        let websocket = match self.config.handshake_timeout {
            Some(duration) => timeout(duration, handshake)
                .await
                .map_err(|_| Error::Timeout("handshake"))??,
            None => handshake.await?,
        };

        let subprotocol = selected_subprotocol
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        Ok(WebSocketConnection::new_with_subprotocol(
            websocket,
            subprotocol,
        ))
    }

    pub fn is_running(&self) -> bool {
        !*self.shutdown.borrow()
    }

    pub fn local_addr(&self) -> Option<SocketAddr> {
        *self
            .local_addr
            .read()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn configure_stream(&self, stream: &TcpStream) -> Result<()> {
        stream.set_nodelay(self.config.tcp_nodelay)?;
        Ok(())
    }
}

fn is_subprotocol_token(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        ..=b'\'' | b'*' | b'+' | b'-' | b'.' | b'^' | b'_' | b'`' | b'|' | b'~'
                )
        })
}
