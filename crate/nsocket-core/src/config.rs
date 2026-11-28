use std::time::Duration;

use tokio_tungstenite::tungstenite::protocol::WebSocketConfig as TungsteniteConfig;

#[derive(Debug, Clone)]
pub struct SocketConfig {
    pub connect_timeout: Option<Duration>,
    pub handshake_timeout: Option<Duration>,
    pub tcp_nodelay: bool,

    pub max_message_size: Option<usize>,
    pub max_frame_size: Option<usize>,
}

impl SocketConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn websocket_config(&self) -> TungsteniteConfig {
        let mut config = TungsteniteConfig::default();

        config.max_message_size = self.max_message_size;
        config.max_frame_size = self.max_frame_size;

        config
    }
}

impl Default for SocketConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Some(Duration::from_secs(10)),
            handshake_timeout: Some(Duration::from_secs(10)),
            tcp_nodelay: true,

            max_message_size: Some(64 * 1024 * 1024),
            max_frame_size: Some(16 * 1024 * 1024),
        }
    }
}