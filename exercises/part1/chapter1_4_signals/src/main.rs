// Chapter 1.4 Exercise 1: Signal Handler
//
// Requirements:
// 1. Listen for SIGTERM and SIGINT (Ctrl+C)
// 2. On signal, log "Shutdown signal received"
// 3. Stop the accept loop
// 4. Exit cleanly
//
// Hints:
// - Use tokio::select! to race accept() vs signal::ctrl_c()
// - Break from the loop when signal is received

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::signal;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    loop {
        // EXERCISE: Use tokio::select! to either:
        // - Accept a new connection
        // - Handle shutdown signal (Ctrl+C)

        let (stream, addr) = listener.accept().await?;
        println!("Client connected: {}", addr);

        tokio::spawn(async move {
            if let Err(e) = handle_client(stream).await {
                eprintln!("Error: {}", e);
            }
        });
    }

    // This is unreachable with current code - fix it!
    #[allow(unreachable_code)]
    {
        println!("Server shut down");
        Ok(())
    }
}

async fn handle_client(mut stream: TcpStream) -> std::io::Result<()> {
    let mut buffer = [0u8; 1024];

    loop {
        let n = stream.read(&mut buffer).await?;
        if n == 0 {
            break;
        }
        stream.write_all(&buffer[..n]).await?;
    }

    Ok(())
}
