// Chapter 1.4 Solution 2: Graceful Drain with CancellationToken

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

    // Accept loop with signal handling
    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((stream, addr)) => {
                        state.active_connections.fetch_add(1, Ordering::Relaxed);
                        let active = state.active_connections.load(Ordering::Relaxed);
                        println!("Client {} connected (active: {})", addr, active);

                        let state = state.clone();
                        tokio::spawn(async move {
                            handle_client(stream, state.shutdown.clone()).await;
                            let remaining = state.active_connections.fetch_sub(1, Ordering::Relaxed) - 1;
                            println!("Client {} disconnected (active: {})", addr, remaining);
                        });
                    }
                    Err(e) => eprintln!("Accept error: {}", e),
                }
            }

            _ = signal::ctrl_c() => {
                println!("\nShutdown signal received, draining connections...");
                break;
            }
        }
    }

    // Signal all handlers to stop
    state.shutdown.cancel();

    // Wait for active connections to finish (with timeout)
    let drain_timeout = Duration::from_secs(5);
    let drain_result = timeout(drain_timeout, async {
        while state.active_connections.load(Ordering::Relaxed) > 0 {
            let remaining = state.active_connections.load(Ordering::Relaxed);
            println!("Waiting for {} connections to drain...", remaining);
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
    .await;

    match drain_result {
        Ok(_) => println!("All connections drained successfully"),
        Err(_) => {
            let remaining = state.active_connections.load(Ordering::Relaxed);
            println!("Drain timeout, {} connections remaining", remaining);
        }
    }

    println!("Server shut down");
    Ok(())
}

async fn handle_client(mut stream: TcpStream, shutdown: CancellationToken) {
    let mut buffer = [0u8; 1024];

    loop {
        tokio::select! {
            // Normal read operation
            result = stream.read(&mut buffer) => {
                match result {
                    Ok(0) => break, // Client disconnected
                    Ok(n) => {
                        if stream.write_all(&buffer[..n]).await.is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }

            // Shutdown requested
            _ = shutdown.cancelled() => {
                println!("Handler received shutdown signal");
                // Send goodbye message before closing
                let _ = stream.write_all(b"Server shutting down\n").await;
                break;
            }
        }
    }
}
