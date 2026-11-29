use crate::{
    config::SocketConfig,
    connection::WebSocketConnection,
    error::{Error, Result},
};
use std::sync::Arc;
use tokio_tungstenite::tungstenite::{
    Message,
    client::IntoClientRequest,
    http::{HeaderName, HeaderValue, header::SEC_WEBSOCKET_PROTOCOL},
    protocol::frame::coding::CloseCode,
};

pub struct WebSocketClient {
    config: SocketConfig,
    connection: Option<Arc<WebSocketConnection>>,
    subprotocol: Option<String>,
}

impl WebSocketClient {
    pub fn new() -> Self {
        Self::with_config(SocketConfig::default())
    }

    pub fn with_config(config: SocketConfig) -> Self {
        Self {
            config,
            connection: None,
            subprotocol: None,
        }
    }

    pub async fn connect(&mut self, url: impl AsRef<str>) -> Result<()> {
        self.connect_with_options(url, &[], &[]).await
    }

    pub async fn connect_with_options(
        &mut self,
        url: impl AsRef<str>,
        headers: &[(String, String)],
        subprotocols: &[String],
    ) -> Result<()> {
        if self.connection.is_some() {
            return Err(Error::AlreadyConnected);
        }

        let (connection, subprotocol) =
            Self::connect_with_config(url, self.config.clone(), headers, subprotocols).await?;

        self.connection = Some(Arc::new(connection));
        self.subprotocol = subprotocol;

        Ok(())
    }

    pub async fn disconnect(&mut self) -> Result<()> {
        self.disconnect_with_reason(1000, "").await
    }

    pub async fn disconnect_with_reason(
        &mut self,
        code: u16,
        reason: impl Into<String>,
    ) -> Result<()> {
        let close_code = CloseCode::from(code);
        if !close_code.is_allowed() {
            return Err(Error::InvalidCloseCode(code));
        }
        let reason = reason.into();
        if reason.len() > 123 {
            return Err(Error::InvalidCloseReason);
        }
        self.subprotocol = None;
        let Some(connection) = self.connection.take() else {
            return Ok(());
        };

        connection.close_with_reason(code, reason).await
    }

    pub async fn send(&self, message: Message) -> Result<()> {
        let connection = self.connection.as_ref().ok_or(Error::NotConnected)?;

        connection.send(message).await
    }

    pub async fn receive(&self) -> Result<Option<Message>> {
        self.connection_handle()?.recv().await
    }

    /// Returns a shared connection reference for adapters that receive concurrently with disconnect.
    pub fn connection_handle(&self) -> Result<Arc<WebSocketConnection>> {
        self.connection.as_ref().cloned().ok_or(Error::NotConnected)
    }

    pub fn is_connected(&self) -> bool {
        self.connection.is_some()
    }

    pub fn subprotocol(&self) -> Option<&str> {
        self.subprotocol.as_deref()
    }

    async fn connect_with_config(
        url: impl AsRef<str>,
        config: SocketConfig,
        headers: &[(String, String)],
        subprotocols: &[String],
    ) -> Result<(WebSocketConnection, Option<String>)> {
        use tokio::time::timeout;
        use tokio_tungstenite::connect_async_with_config;

        let mut request = url.as_ref().into_client_request()?;
        for (name, value) in headers {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|error| Error::InvalidOption(error.to_string()))?;
            if matches!(
                name.as_str(),
                "host"
                    | "connection"
                    | "upgrade"
                    | "sec-websocket-key"
                    | "sec-websocket-version"
                    | "sec-websocket-extensions"
                    | "sec-websocket-protocol"
            ) {
                return Err(Error::InvalidOption(format!(
                    "reserved handshake header '{name}'"
                )));
            }
            let value = HeaderValue::from_str(value)
                .map_err(|error| Error::InvalidOption(error.to_string()))?;
            request.headers_mut().insert(name, value);
        }
        if !subprotocols.is_empty() {
            if subprotocols
                .iter()
                .any(|protocol| !is_subprotocol_token(protocol))
            {
                return Err(Error::InvalidOption(
                    "invalid client subprotocol".to_owned(),
                ));
            }
            let protocols = subprotocols.join(", ");
            let value = HeaderValue::from_str(&protocols)
                .map_err(|error| Error::InvalidOption(error.to_string()))?;
            request.headers_mut().insert(SEC_WEBSOCKET_PROTOCOL, value);
        }

        let connect =
            connect_async_with_config(request, Some(config.websocket_config()), config.tcp_nodelay);

        let (stream, response) = match config.connect_timeout {
            Some(duration) => timeout(duration, connect)
                .await
                .map_err(|_| Error::Timeout("connection"))??,
            None => connect.await?,
        };

        let subprotocol = response
            .headers()
            .get(SEC_WEBSOCKET_PROTOCOL)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);

        Ok((WebSocketConnection::new(stream), subprotocol))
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

impl Default for WebSocketClient {
    fn default() -> Self {
        Self::new()
    }
}
