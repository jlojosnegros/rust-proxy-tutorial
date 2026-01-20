// Chapter 1.2 Exercise 2: Concurrent Connections with tokio::spawn
//
// Requirements:
// 1. Handle multiple connections concurrently WITHOUT OS threads
// 2. Use tokio::spawn() to create tasks (lightweight, not OS threads)
// 3. Each task handles one connection
//
// Key insight:
// tokio::spawn() creates a task, not a thread. Tasks are lightweight.
// You can spawn millions of tasks on a single thread.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    loop {
        let (stream, addr) = listener.accept().await?;
        println!("Client connected from {}", addr);

        // EXERCISE: Spawn a task for this connection
        // Hint: tokio::spawn(async move { ... });
        // The 'async move' block takes ownership of stream and addr
    }
}

async fn handle_client(mut stream: TcpStream) -> std::io::Result<()> {
    // EXERCISE: Implement the async echo loop
    // Same logic as Exercise 1, but in a separate function

    let _ = stream; // Remove this when implementing
    Ok(())
}
