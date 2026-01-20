// Chapter 1.2 Solution 1: Basic Async Echo Server

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    // Accept a single connection
    let (mut stream, addr) = listener.accept().await?;
    println!("Client connected from {}", addr);

    let mut buffer = [0u8; 1024];

    loop {
        // Read asynchronously - doesn't block the thread
        let bytes_read = stream.read(&mut buffer).await?;

        if bytes_read == 0 {
            println!("Client disconnected");
            break;
        }

        println!("Received {} bytes", bytes_read);

        // Write asynchronously
        stream.write_all(&buffer[..bytes_read]).await?;
    }

    Ok(())
}
