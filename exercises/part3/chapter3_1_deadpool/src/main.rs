// Chapter 3.1 Exercise 2: Using deadpool
//
// Requirements:
// 1. Use deadpool for production-quality pooling
// 2. Automatic connection return via RAII
// 3. Health checking on recycle

use async_trait::async_trait;
use deadpool::managed::{Manager, Metrics, Pool, RecycleError, RecycleResult};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

struct TcpConnectionManager {
    upstream_addr: String,
}

impl TcpConnectionManager {
    fn new(upstream_addr: String) -> Self {
        Self { upstream_addr }
    }
}

#[async_trait]
impl Manager for TcpConnectionManager {
    type Type = TcpStream;
    type Error = std::io::Error;

    async fn create(&self) -> Result<TcpStream, Self::Error> {
        // EXERCISE: Create a new TCP connection
        println!("Creating new connection to {}", self.upstream_addr);
        TcpStream::connect(&self.upstream_addr).await
    }

    async fn recycle(
        &self,
        conn: &mut TcpStream,
        _metrics: &Metrics,
    ) -> RecycleResult<Self::Error> {
        // EXERCISE: Check if connection is still valid
        // Hint: Use conn.try_read() to check for unexpected data
        // If WouldBlock, connection is healthy
        // If Ok(0), connection closed
        // If Ok(n), unexpected data

        let _ = conn; // Remove when implementing
        Ok(())
    }
}

type ConnectionPool = Pool<TcpConnectionManager>;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let manager = TcpConnectionManager::new("127.0.0.1:9090".to_string());

    // EXERCISE: Build pool with max_size of 16
    let pool = Pool::builder(manager)
        .max_size(16)
        .build()
        .expect("Failed to create pool");

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy with deadpool listening on 127.0.0.1:8080");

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
    // EXERCISE: Get connection from pool
    // Note: Connection is automatically returned when dropped

    let mut upstream = pool.get().await?;
    copy_bidirectional(&mut client, &mut *upstream).await?;

    Ok(())
}
