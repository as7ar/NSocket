use std::{
    net::SocketAddr,
    sync::RwLock,
};

use tokio::{
    net::{lookup_host, TcpListener, TcpStream, ToSocketAddrs},
    sync::{watch, Mutex},
    time::timeout,
};
use tokio_tungstenite::accept_async_with_config;

use crate::{
    config::SocketConfig,
    connection::WebSocketConnection,
    error::{Error, Result},
};

pub struct WebSocketServer {
    address: SocketAddr,
    local_addr: RwLock<Option<SocketAddr>>,
    listener: Mutex<Option<TcpListener>>,
    shutdown: watch::Sender<bool>,
    config: SocketConfig,
}

impl WebSocketServer {
    pub async fn new(
        address: impl ToSocketAddrs,
    ) -> Result<Self> {
        Self::new_with_config(address, SocketConfig::default()).await
    }

    pub async fn new_with_config(
        address: impl ToSocketAddrs,
        config: SocketConfig,
    ) -> Result<Self> {
        let address = lookup_host(address)
            .await?
            .next()
            .ok_or(Error::InvalidAddress)?;

        let (shutdown, _) = watch::channel(true);

        Ok(Self {
            address,
            local_addr: RwLock::new(None),
            listener: Mutex::new(None),
            shutdown,
            config,
        })
    }

    pub async fn bind(
        address: impl ToSocketAddrs,
    ) -> Result<Self> {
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

        *self.local_addr
            .write()
            .unwrap_or_else(|error| error.into_inner()) = Some(local_addr);

        *listener = Some(tcp_listener);
        self.shutdown.send_replace(false);

        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        self.shutdown.send_replace(true);

        let mut listener = self.listener.lock().await;
        listener.take();

        *self.local_addr
            .write()
            .unwrap_or_else(|error| error.into_inner()) = None;

        Ok(())
    }

    pub async fn accept(&self) -> Result<WebSocketConnection> {
        let mut shutdown = self.shutdown.subscribe();

        let stream = {
            let listener = self.listener.lock().await;

            let listener = listener
                .as_ref()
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

        let handshake = accept_async_with_config(
            stream,
            Some(self.config.websocket_config()),
        );

        let websocket = match self.config.handshake_timeout {
            Some(duration) => {
                timeout(duration, handshake)
                    .await
                    .map_err(|_| Error::Timeout("handshake"))??
            }
            None => handshake.await?,
        };

        Ok(WebSocketConnection::new(websocket))
    }

    pub fn is_running(&self) -> bool {
        !*self.shutdown.borrow()
    }

    pub fn local_addr(&self) -> Option<SocketAddr> {
        *self.local_addr
            .read()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn configure_stream(&self, stream: &TcpStream) -> Result<()> {
        stream.set_nodelay(self.config.tcp_nodelay)?;
        Ok(())
    }
}
