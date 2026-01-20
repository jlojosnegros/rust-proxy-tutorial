//! Chapter 4.4: HBONE Tunneling - Exercise
//!
//! EXERCISE: Implement HTTP CONNECT-based tunneling.

use std::io;
use tokio::io::{copy_bidirectional, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn, Level};

/// EXERCISE: Handle a CONNECT tunnel request
///
/// Steps:
/// 1. Read and parse the CONNECT request line
/// 2. Skip remaining headers (until empty line)
/// 3. Connect to the target server
/// 4. Send "HTTP/1.1 200 Connection Established\r\n\r\n"
/// 5. Tunnel data bidirectionally
async fn handle_connect(client: TcpStream, addr: std::net::SocketAddr) -> io::Result<()> {
    let (reader, mut writer) = client.into_split();
    let mut reader = BufReader::new(reader);

    // EXERCISE: Read request line
    let mut line = String::new();
    reader.read_line(&mut line).await?;

    // EXERCISE: Parse CONNECT request
    // Format: CONNECT host:port HTTP/1.1
    let parts: Vec<&str> = line.trim().split_whitespace().collect();
    if parts.len() < 2 || parts[0] != "CONNECT" {
        writer
            .write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n")
            .await?;
        return Ok(());
    }

    let target = parts[1];
    info!(%addr, target = %target, "CONNECT requested");

    // EXERCISE: Skip remaining headers
    todo!("Skip headers until empty line");

    // EXERCISE: Connect to target
    // Handle connection errors by sending 502 Bad Gateway

    // EXERCISE: Send 200 Connection Established

    // EXERCISE: Reunite reader/writer and tunnel data
    // Use copy_bidirectional for tunneling

    Ok(())
}

#[tokio::main]
async fn main() -> io::Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    let addr = "127.0.0.1:8080";
    let listener = TcpListener::bind(addr).await?;
    info!("CONNECT tunnel proxy on {}", addr);

    loop {
        let (stream, addr) = listener.accept().await?;

        tokio::spawn(async move {
            if let Err(e) = handle_connect(stream, addr).await {
                warn!(%addr, error = %e, "connection error");
            }
        });
    }
}
