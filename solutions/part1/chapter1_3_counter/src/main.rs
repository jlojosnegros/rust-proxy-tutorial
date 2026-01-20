// Chapter 1.3 Solution 1: Connection Counter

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

    fn connection_started(&self) -> (usize, usize) {
        // fetch_add returns the previous value, so we add 1 to get current
        let total = self.total_connections.fetch_add(1, Ordering::Relaxed) + 1;
        let active = self.active_connections.fetch_add(1, Ordering::Relaxed) + 1;
        (active, total)
    }

    fn connection_ended(&self) -> usize {
        // fetch_sub returns the previous value, so we subtract 1 to get current
        self.active_connections.fetch_sub(1, Ordering::Relaxed) - 1
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let state = Arc::new(ServerState::new());

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    loop {
        let (stream, addr) = listener.accept().await?;

        let (active, total) = state.connection_started();
        println!(
            "Client {} connected (active: {}, total: {})",
            addr, active, total
        );

        let state = state.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_client(stream, state.clone()).await {
                eprintln!("Error handling {}: {}", addr, e);
            }
            let remaining = state.connection_ended();
            println!("Client {} disconnected (active: {})", addr, remaining);
        });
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
