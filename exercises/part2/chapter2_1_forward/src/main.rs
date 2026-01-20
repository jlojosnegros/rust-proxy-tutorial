// Chapter 2.1 Exercise 1: Simple TCP Forwarder (One Direction)
//
// Requirements:
// 1. Listen on port 8080
// 2. Connect to upstream at 127.0.0.1:9090
// 3. Forward data from client to upstream only
// 4. Close when client disconnects
//
// Testing:
// Terminal 1: nc -l 9090           (upstream server)
// Terminal 2: cargo run            (this proxy)
// Terminal 3: nc localhost 8080    (client)

use tokio::io::{AsyncReadExt, AsyncWriteExt};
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
    // Hint: TcpStream::connect("127.0.0.1:9090").await?

    // EXERCISE: Create a buffer and loop to forward data
    // Read from client, write to upstream

    let _ = client; // Remove when implementing
    println!("Implement the forwarding logic!");
    Ok(())
}
