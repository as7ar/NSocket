use std::any::Any;
use nsocket_core::WebSocketServer;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = WebSocketServer::new("127.0.0.1:8080").await?;

    server.start().await?;

    println!("Server: {:?}", server.local_addr());

    loop {
        match server.accept().await {
            Ok(connection) => {
                tokio::spawn(async move {
                    
                });
            }
            Err(error) => {
                eprintln!("Accept error: {error}");
                break;
            }
        }
    }

    server.stop().await?;

    Ok(())
}