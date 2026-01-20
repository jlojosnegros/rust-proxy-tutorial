// Chapter 3.1 Solution 2: Using deadpool

use async_trait::async_trait;
use deadpool::managed::{Manager, Metrics, Object, Pool, RecycleError, RecycleResult};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

struct TcpConnectionManager {
    upstream_addr: String,
    created: AtomicUsize,
}

impl TcpConnectionManager {
    fn new(upstream_addr: String) -> Self {
        Self {
            upstream_addr,
            created: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl Manager for TcpConnectionManager {
    type Type = TcpStream;
    type Error = std::io::Error;

    async fn create(&self) -> Result<TcpStream, Self::Error> {
        let count = self.created.fetch_add(1, Ordering::Relaxed) + 1;
        println!("Creating connection #{} to {}", count, self.upstream_addr);
        TcpStream::connect(&self.upstream_addr).await
    }

    async fn recycle(
        &self,
        conn: &mut TcpStream,
        _metrics: &Metrics,
    ) -> RecycleResult<Self::Error> {
        // Check if connection is still valid by trying a non-blocking read
        let mut buf = [0u8; 1];
        match conn.try_read(&mut buf) {
            // WouldBlock means no data available - connection is healthy
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => Ok(()),
            // Got 0 bytes - connection was closed by peer
            Ok(0) => Err(RecycleError::Message("Connection closed by peer".into())),
            // Got data unexpectedly - shouldn't happen in proxy scenario
            Ok(_) => Err(RecycleError::Message("Unexpected data received".into())),
            // Other error
            Err(e) => Err(RecycleError::Message(
                format!("Connection error: {}", e).into(),
            )),
        }
    }
}

type ConnectionPool = Pool<TcpConnectionManager>;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let manager = TcpConnectionManager::new("127.0.0.1:9090".to_string());
    let pool = Pool::builder(manager)
        .max_size(16)
        .build()
        .expect("Failed to create pool");

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy with deadpool listening on 127.0.0.1:8080");
    println!("Pool max size: 16");

    loop {
        let (client, addr) = listener.accept().await?;
        let pool = pool.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client, pool).await {
                eprintln!("[{}] Error: {}", addr, e);
            }
        });
    }
}

async fn handle_connection(
    mut client: TcpStream,
    pool: ConnectionPool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Get connection from pool (automatically returned when dropped)
    let mut upstream: Object<TcpConnectionManager> = pool.get().await?;

    let status = pool.status();
    println!(
        "Pool: {} in use, {} available",
        status.size - status.available,
        status.available
    );

    let (up, down) = copy_bidirectional(&mut client, &mut *upstream).await?;
    println!("Transfer: {} up, {} down", up, down);

    // Connection is automatically returned to pool here
    Ok(())
}
