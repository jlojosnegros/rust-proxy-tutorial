// Chapter 3.1 Solution 1: Simple Connection Pool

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
        // Try to get from pool
        {
            let mut conns = self.connections.lock().await;
            if let Some(conn) = conns.pop() {
                println!("Reusing pooled connection ({} remaining)", conns.len());
                return Ok(conn);
            }
        }

        // Create new connection
        println!("Creating new connection to {}", self.upstream_addr);
        TcpStream::connect(&self.upstream_addr).await
    }

    async fn put(&self, conn: TcpStream) {
        let mut conns = self.connections.lock().await;
        if conns.len() < self.max_size {
            println!("Returning connection to pool ({} total)", conns.len() + 1);
            conns.push(conn);
        } else {
            println!("Pool full, dropping connection");
        }
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let pool = Arc::new(ConnectionPool::new("127.0.0.1:9090".to_string(), 10));

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy with connection pool listening on 127.0.0.1:8080");
    println!("Pool max size: 10");

    loop {
        let (client, addr) = listener.accept().await?;
        println!("[{}] Client connected", addr);

        let pool = pool.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(client, pool).await {
                eprintln!("[{}] Error: {}", addr, e);
            }
            println!("[{}] Client disconnected", addr);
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
