// Chapter 1.2 Solution 2: Concurrent Connections with tokio::spawn

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    loop {
        // Accept connection
        let (stream, addr) = listener.accept().await?;
        println!("Client connected from {}", addr);

        // Spawn a task for this connection
        // Unlike threads, tasks are very cheap to create
        tokio::spawn(async move {
            if let Err(e) = handle_client(stream).await {
                eprintln!("Error handling {}: {}", addr, e);
            }
        });
    }
}

async fn handle_client(mut stream: TcpStream) -> std::io::Result<()> {
    let mut buffer = [0u8; 1024];

    loop {
        let bytes_read = stream.read(&mut buffer).await?;

        if bytes_read == 0 {
            break;
        }

        stream.write_all(&buffer[..bytes_read]).await?;
    }

    Ok(())
}
