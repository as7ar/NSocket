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

    #[error("Invalid WebSocket option: {0}")]
    InvalidOption(String),

    #[error("Invalid WebSocket close code: {0}")]
    InvalidCloseCode(u16),

    #[error("WebSocket close reason must be at most 123 UTF-8 bytes")]
    InvalidCloseReason,
}

pub type Result<T> = std::result::Result<T, Error>;
