use crate::{
    config::SocketConfig,
    connection::WebSocketConnection,
    error::{Error, Result},
};
use std::sync::Arc;
use tokio_tungstenite::tungstenite::Message;

pub struct WebSocketClient {
    config: SocketConfig,
    connection: Option<Arc<WebSocketConnection>>,
}

impl WebSocketClient {
    pub fn new() -> Self {
        Self::with_config(SocketConfig::default())
    }

    pub fn with_config(config: SocketConfig) -> Self {
        Self {
            config,
            connection: None,
        }
    }

    pub async fn connect(&mut self, url: impl AsRef<str>) -> Result<()> {
        if self.connection.is_some() {
            return Err(Error::AlreadyConnected);
        }

        let connection = Self::connect_with_config(url, self.config.clone()).await?;

        self.connection = Some(Arc::new(connection));

        Ok(())
    }

    pub async fn disconnect(&mut self) -> Result<()> {
        let Some(connection) = self.connection.take() else {
            return Ok(());
        };

        connection.close().await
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

    async fn connect_with_config(
        url: impl AsRef<str>,
        config: SocketConfig,
    ) -> Result<WebSocketConnection> {
        use tokio::time::timeout;
        use tokio_tungstenite::connect_async_with_config;

        let connect = connect_async_with_config(
            url.as_ref(),
            Some(config.websocket_config()),
            config.tcp_nodelay,
        );

        let (stream, _) = match config.connect_timeout {
            Some(duration) => timeout(duration, connect)
                .await
                .map_err(|_| Error::Timeout("connection"))??,
            None => connect.await?,
        };

        Ok(WebSocketConnection::new(stream))
    }
}

impl Default for WebSocketClient {
    fn default() -> Self {
        Self::new()
    }
}
