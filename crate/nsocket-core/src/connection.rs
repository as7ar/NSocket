use futures_util::{SinkExt, StreamExt};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{mpsc, watch, Mutex},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::Message,
};

use crate::error::{Error, Result};

const CHANNEL_CAPACITY: usize = 64;

pub struct WebSocketConnection {
    outgoing: mpsc::Sender<Message>,
    incoming: Mutex<mpsc::Receiver<Result<Message>>>,
}

impl WebSocketConnection {
    pub(crate) fn new<S>(
        stream: WebSocketStream<S>,
    ) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (outgoing_tx, mut outgoing_rx) =
            mpsc::channel::<Message>(CHANNEL_CAPACITY);

        let (incoming_tx, incoming_rx) =
            mpsc::channel::<Result<Message>>(CHANNEL_CAPACITY);

        let (flush_tx, mut flush_rx) =
            mpsc::unbounded_channel::<()>();

        let (shutdown_tx, _) = watch::channel(false);

        let (mut sink, mut source) = stream.split();

        // Writer task
        {
            let incoming_tx = incoming_tx.clone();
            let shutdown_tx = shutdown_tx.clone();
            let mut shutdown_rx = shutdown_tx.subscribe();

            tokio::spawn(async move {
                let mut flush_closed = false;

                loop {
                    tokio::select! {
                        changed = shutdown_rx.changed() => {
                            if changed.is_err() || *shutdown_rx.borrow() {
                                break;
                            }
                        }

                        message = outgoing_rx.recv() => {
                            let Some(message) = message else {
                                break;
                            };

                            let is_close = matches!(
                                message,
                                Message::Close(_)
                            );

                            if let Err(error) = sink.send(message).await {
                                let _ = incoming_tx
                                    .send(Err(Error::from(error)))
                                    .await;

                                let _ = shutdown_tx.send(true);
                                break;
                            }

                            if is_close {
                                break;
                            }
                        }

                        flush = flush_rx.recv(), if !flush_closed => {
                            match flush {
                                Some(()) => {
                                    if let Err(error) = sink.flush().await {
                                        let _ = incoming_tx
                                            .send(Err(Error::from(error)))
                                            .await;

                                        let _ = shutdown_tx.send(true);
                                        break;
                                    }
                                }
                                None => flush_closed = true,
                            }
                        }
                    }
                }
            });
        }

        // Reader task
        {
            let shutdown_tx = shutdown_tx.clone();
            let mut shutdown_rx = shutdown_tx.subscribe();

            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        changed = shutdown_rx.changed() => {
                            if changed.is_err() || *shutdown_rx.borrow() {
                                break;
                            }
                        }

                        message = source.next() => {
                            match message {
                                Some(Ok(message)) => {
                                    let is_ping = matches!(
                                        message,
                                        Message::Ping(_)
                                    );

                                    let is_close = matches!(
                                        message,
                                        Message::Close(_)
                                    );

                                    if is_ping {
                                        let _ = flush_tx.send(());
                                    }

                                    if incoming_tx
                                        .send(Ok(message))
                                        .await
                                        .is_err()
                                    {
                                        break;
                                    }

                                    if is_close {
                                        let _ = flush_tx.send(());
                                        break;
                                    }
                                }

                                Some(Err(error)) => {
                                    let _ = incoming_tx
                                        .send(Err(Error::from(error)))
                                        .await;

                                    break;
                                }

                                None => break,
                            }
                        }
                    }
                }

                let _ = shutdown_tx.send(true);
            });
        }

        Self {
            outgoing: outgoing_tx,
            incoming: Mutex::new(incoming_rx),
        }
    }

    pub async fn send(&self, message: Message) -> Result<()> {
        self.outgoing
            .send(message)
            .await
            .map_err(|_| Error::ConnectionClosed)
    }

    pub async fn send_text(
        &self,
        message: impl Into<String>,
    ) -> Result<()> {
        self.send(Message::Text(message.into().into())).await
    }

    pub async fn send_binary(
        &self,
        data: impl Into<Vec<u8>>,
    ) -> Result<()> {
        self.send(Message::Binary(data.into().into())).await
    }

    pub async fn recv(&self) -> Result<Option<Message>> {
        let mut incoming = self.incoming.lock().await;

        match incoming.recv().await {
            Some(result) => result.map(Some),
            None => Ok(None),
        }
    }

    pub async fn close(&self) -> Result<()> {
        self.send(Message::Close(None)).await
    }
}