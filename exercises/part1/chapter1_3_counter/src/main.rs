// Chapter 1.3 Exercise 1: Connection Counter
//
// Requirements:
// 1. Track the number of active connections
// 2. Log current/total connections on connect/disconnect
// 3. Use atomics for lock-free counting

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct ServerState {
    active_connections: AtomicUsize,
    total_connections: AtomicUsize,
}

impl ServerState {
    fn new() -> Self {
        Self {
            active_connections: AtomicUsize::new(0),
            total_connections: AtomicUsize::new(0),
        }
    }

    // EXERCISE: Implement connection_started()
    // Increment both counters, return (active, total)
    fn connection_started(&self) -> (usize, usize) {
        (0, 0) // Replace with actual implementation
    }

    // EXERCISE: Implement connection_ended()
    // Decrement active_connections, return new count
    fn connection_ended(&self) -> usize {
        0 // Replace with actual implementation
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let state = Arc::new(ServerState::new());

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    loop {
        let (stream, addr) = listener.accept().await?;

        // EXERCISE: Call connection_started and log the counts

        // EXERCISE: Clone state and spawn handler task
        // Make sure to call connection_ended when the handler finishes
    }
}

async fn handle_client(
    mut stream: TcpStream,
    _state: Arc<ServerState>,
) -> std::io::Result<()> {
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
