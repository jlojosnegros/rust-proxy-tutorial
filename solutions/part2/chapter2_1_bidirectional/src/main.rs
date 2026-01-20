// Chapter 2.1 Solution 2: Bidirectional TCP Forwarding

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        println!("Client connected: {}", addr);

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client).await {
                eprintln!("Error: {}", e);
            }
        });
    }
}

async fn handle_connection(client: TcpStream) -> std::io::Result<()> {
    // Connect to upstream server
    let upstream = TcpStream::connect("127.0.0.1:9090").await?;
    println!("Connected to upstream");

    // Split both connections into read and write halves
    let (mut client_read, mut client_write) = client.into_split();
    let (mut upstream_read, mut upstream_write) = upstream.into_split();

    // Spawn task for client -> upstream
    let c2u = tokio::spawn(async move {
        let mut total = 0usize;
        let mut buffer = [0u8; 4096];
        loop {
            let n = match client_read.read(&mut buffer).await {
                Ok(0) => break,
                Ok(n) => n,
                Err(_) => break,
            };
            total += n;
            if upstream_write.write_all(&buffer[..n]).await.is_err() {
                break;
            }
        }
        total
    });

    // Spawn task for upstream -> client
    let u2c = tokio::spawn(async move {
        let mut total = 0usize;
        let mut buffer = [0u8; 4096];
        loop {
            let n = match upstream_read.read(&mut buffer).await {
                Ok(0) => break,
                Ok(n) => n,
                Err(_) => break,
            };
            total += n;
            if client_write.write_all(&buffer[..n]).await.is_err() {
                break;
            }
        }
        total
    });

    // Wait for both directions to complete
    let (c2u_result, u2c_result) = tokio::join!(c2u, u2c);

    let c2u_bytes = c2u_result.unwrap_or(0);
    let u2c_bytes = u2c_result.unwrap_or(0);

    println!(
        "Connection closed. Client->Upstream: {} bytes, Upstream->Client: {} bytes",
        c2u_bytes, u2c_bytes
    );

    Ok(())
}
