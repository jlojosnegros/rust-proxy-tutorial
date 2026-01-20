//! Chapter 4.4: HBONE Tunneling
//!
//! Implement HTTP CONNECT-based tunneling (simplified HBONE).
//! HBONE is Istio's protocol for tunneling TCP over HTTP/2.

use std::io;
use tokio::io::{copy_bidirectional, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn, Level};

/// Handle a CONNECT tunnel request
///
/// The HTTP CONNECT method creates a tunnel to a target server:
/// 1. Client sends: CONNECT host:port HTTP/1.1
/// 2. Proxy connects to target
/// 3. Proxy responds: HTTP/1.1 200 Connection Established
/// 4. Raw TCP flows bidirectionally through the tunnel
async fn handle_connect(client: TcpStream, addr: std::net::SocketAddr) -> io::Result<()> {
    let (reader, mut writer) = client.into_split();
    let mut reader = BufReader::new(reader);

    // Read request line
    let mut line = String::new();
    reader.read_line(&mut line).await?;

    // Parse CONNECT request
    let parts: Vec<&str> = line.trim().split_whitespace().collect();
    if parts.len() < 2 || parts[0] != "CONNECT" {
        writer
            .write_all(b"HTTP/1.1 400 Bad Request\r\n\r\nExpected CONNECT method\n")
            .await?;
        return Ok(());
    }

    let target = parts[1];
    info!(%addr, target = %target, "CONNECT tunnel requested");

    // Skip remaining headers (until empty line)
    loop {
        line.clear();
        reader.read_line(&mut line).await?;
        if line == "\r\n" || line == "\n" {
            break;
        }
    }

    // Connect to target
    let upstream = match TcpStream::connect(target).await {
        Ok(s) => {
            info!(%addr, target = %target, "connected to upstream");
            s
        }
        Err(e) => {
            warn!(%addr, target = %target, error = %e, "failed to connect to upstream");
            let response = format!("HTTP/1.1 502 Bad Gateway\r\n\r\nFailed to connect: {}\n", e);
            writer.write_all(response.as_bytes()).await?;
            return Ok(());
        }
    };

    // Send 200 Connection Established
    writer
        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        .await?;

    // Reunite the split halves
    let mut client = reader.into_inner().reunite(writer).map_err(|_| {
        io::Error::new(io::ErrorKind::Other, "failed to reunite stream halves")
    })?;
    let mut upstream = upstream;

    // Tunnel data bidirectionally
    match copy_bidirectional(&mut client, &mut upstream).await {
        Ok((client_to_upstream, upstream_to_client)) => {
            info!(
                %addr,
                target = %target,
                client_to_upstream,
                upstream_to_client,
                "tunnel closed"
            );
        }
        Err(e) => {
            warn!(%addr, target = %target, error = %e, "tunnel error");
        }
    }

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
    info!("Usage examples:");
    info!("  # Tunnel HTTP through proxy");
    info!("  curl -x http://localhost:8080 http://httpbin.org/get");
    info!("  # Tunnel HTTPS through proxy");
    info!("  curl -x http://localhost:8080 https://httpbin.org/get");
    info!("  # Direct CONNECT test");
    info!("  curl -X CONNECT localhost:8080 -H 'Host: httpbin.org:80'");

    loop {
        let (stream, addr) = listener.accept().await?;

        tokio::spawn(async move {
            if let Err(e) = handle_connect(stream, addr).await {
                warn!(%addr, error = %e, "connection error");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    // Integration tests would require a running server
    // For unit tests, we'd mock the TCP connections
}
