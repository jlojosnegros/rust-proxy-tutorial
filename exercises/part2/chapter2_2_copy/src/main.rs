// Chapter 2.2 Exercise 1: Using copy_bidirectional
//
// Requirements:
// 1. Use copy_bidirectional instead of manual split/spawn/join
// 2. Log bytes transferred in each direction
// 3. Handle connection close properly
//
// This is a refactor of Chapter 2.1 to use cleaner code

use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        println!("Client connected: {}", addr);

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client).await {
                eprintln!("Error: {}", e);
            }
        });
    }
}

async fn handle_connection(mut client: TcpStream) -> std::io::Result<()> {
    // EXERCISE: Connect to upstream at 127.0.0.1:9090

    // EXERCISE: Use copy_bidirectional to proxy data
    // It returns (client_to_upstream_bytes, upstream_to_client_bytes)

    // EXERCISE: Log the bytes transferred

    let _ = client; // Remove when implementing
    Ok(())
}
