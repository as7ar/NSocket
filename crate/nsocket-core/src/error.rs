use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("WebSocket error: {0}")]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Operation timed out: {0}")]
    Timeout(&'static str),

    #[error("Connection is closed")]
    ConnectionClosed,

    #[error("Failed to send message")]
    SendFailed,

    #[error("Client is already connected")]
    AlreadyConnected,

    #[error("Client is not connected")]
    NotConnected,

    #[error("Invalid server address")]
    InvalidAddress,

    #[error("Server is already running")]
    ServerAlreadyRunning,

    #[error("Server is not running")]
    ServerNotRunning,
}

pub type Result<T> = std::result::Result<T, Error>;