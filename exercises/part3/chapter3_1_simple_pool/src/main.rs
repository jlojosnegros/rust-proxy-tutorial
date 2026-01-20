// Chapter 3.1 Exercise 1: Simple Connection Pool
//
// Requirements:
// 1. Maintain a pool of connections to upstream
// 2. Reuse connections when available
// 3. Create new connections when pool is empty
// 4. Return connections to pool after use

use std::sync::Arc;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

struct ConnectionPool {
    upstream_addr: String,
    connections: Mutex<Vec<TcpStream>>,
    max_size: usize,
}

impl ConnectionPool {
    fn new(upstream_addr: String, max_size: usize) -> Self {
        Self {
            upstream_addr,
            connections: Mutex::new(Vec::with_capacity(max_size)),
            max_size,
        }
    }

    async fn get(&self) -> std::io::Result<TcpStream> {
        // EXERCISE: Try to get from pool first
        // If pool is empty, create new connection

        // Hint: Lock the mutex, try pop(), if None create new

        println!("Get connection - implement me!");
        TcpStream::connect(&self.upstream_addr).await
    }

    async fn put(&self, conn: TcpStream) {
        // EXERCISE: Return to pool if not full
        // If pool is full, just drop the connection

        let _ = conn; // Remove when implementing
        println!("Put connection - implement me!");
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let pool = Arc::new(ConnectionPool::new("127.0.0.1:9090".to_string(), 10));

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy with connection pool listening on 127.0.0.1:8080");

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
    pool: Arc<ConnectionPool>,
) -> std::io::Result<()> {
    let mut upstream = pool.get().await?;
    let result = copy_bidirectional(&mut client, &mut upstream).await;

    // Only return to pool if no error occurred
    if result.is_ok() {
        pool.put(upstream).await;
    }

    result.map(|_| ())
}
