// Chapter 2.1 Exercise 2: Bidirectional TCP Forwarding
//
// Requirements:
// 1. Forward client -> upstream (as before)
// 2. Also forward upstream -> client
// 3. Both directions work simultaneously
//
// Key insight: You need to split each socket into read/write halves
// and run two copy loops concurrently.
//
// Testing with a real server:
// Terminal 1: python3 -m http.server 9090
// Terminal 2: cargo run
// Terminal 3: curl http://localhost:8080/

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

async fn handle_connection(client: TcpStream) -> std::io::Result<()> {
    // EXERCISE: Connect to upstream
    let upstream = TcpStream::connect("127.0.0.1:9090").await?;
    println!("Connected to upstream");

    // EXERCISE: Split both connections into read/write halves
    // Hint: client.into_split() returns (OwnedReadHalf, OwnedWriteHalf)

    // EXERCISE: Spawn two tasks - one for each direction
    // - Task 1: client_read -> upstream_write
    // - Task 2: upstream_read -> client_write

    // EXERCISE: Wait for both tasks with tokio::join!

    let _ = (client, upstream); // Remove when implementing
    Ok(())
}
