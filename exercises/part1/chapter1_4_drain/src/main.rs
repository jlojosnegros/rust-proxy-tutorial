// Chapter 1.4 Exercise 2: Graceful Drain with CancellationToken
//
// Requirements:
// 1. Use CancellationToken to signal all handlers
// 2. Track active connection count
// 3. On shutdown: stop accepting, wait for active connections
// 4. Add a drain timeout (5 seconds)
//
// Key concepts:
// - CancellationToken provides cooperative cancellation
// - Each handler checks token.cancelled() in its select loop
// - Main function waits for connections to drain after signaling

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::signal;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

struct ServerState {
    active_connections: AtomicUsize,
    shutdown: CancellationToken,
}

impl ServerState {
    fn new() -> Self {
        Self {
            active_connections: AtomicUsize::new(0),
            shutdown: CancellationToken::new(),
        }
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let state = Arc::new(ServerState::new());
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    // EXERCISE: Implement accept loop with signal handling
    // - Increment active_connections on accept
    // - Pass shutdown token clone to handler
    // - Decrement active_connections when handler finishes

    loop {
        let (stream, addr) = listener.accept().await?;
        println!("Client {} connected", addr);
        // ... spawn handler
    }

    // EXERCISE: After breaking from loop:
    // 1. Call state.shutdown.cancel()
    // 2. Wait for active_connections to reach 0 (with timeout)

    #[allow(unreachable_code)]
    {
        println!("Server shut down");
        Ok(())
    }
}

async fn handle_client(mut stream: TcpStream, shutdown: CancellationToken) {
    let mut buffer = [0u8; 1024];

    loop {
        // EXERCISE: Use tokio::select! to check both:
        // - stream.read() for normal data
        // - shutdown.cancelled() for shutdown signal

        let n = match stream.read(&mut buffer).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => break,
        };

        if stream.write_all(&buffer[..n]).await.is_err() {
            break;
        }
    }

    let _ = shutdown; // Remove when implementing
}
