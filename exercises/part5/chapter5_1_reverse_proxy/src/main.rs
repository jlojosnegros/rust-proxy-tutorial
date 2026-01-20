//! Chapter 5.1: HTTP Reverse Proxy - Exercise
//!
//! EXERCISE: Forward HTTP requests to upstream servers with header modification.

use bytes::Bytes;
use std::collections::HashMap;
use std::io;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn, Level};

#[derive(Debug)]
struct HttpRequest {
    method: String,
    path: String,
    version: String,
    headers: HashMap<String, String>,
    body: Bytes,
}

#[derive(Debug)]
struct HttpResponse {
    version: String,
    status: u16,
    reason: String,
    headers: HashMap<String, String>,
    body: Bytes,
}

async fn read_request(
    reader: &mut BufReader<impl AsyncBufReadExt + Unpin>,
) -> io::Result<Option<HttpRequest>> {
    // This is provided - same as chapter 4.2
    let mut line = String::new();

    if reader.read_line(&mut line).await? == 0 {
        return Ok(None);
    }

    let parts: Vec<&str> = line.trim().split_whitespace().collect();
    if parts.len() != 3 {
        return Ok(None);
    }

    let method = parts[0].to_string();
    let path = parts[1].to_string();
    let version = parts[2].to_string();

    let mut headers = HashMap::new();
    loop {
        line.clear();
        reader.read_line(&mut line).await?;
        if line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.trim().split_once(':') {
            headers.insert(k.trim().to_lowercase(), v.trim().to_string());
        }
    }

    let body = if let Some(len) = headers.get("content-length") {
        let len: usize = len.parse().unwrap_or(0);
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf).await?;
        Bytes::from(buf)
    } else {
        Bytes::new()
    };

    Ok(Some(HttpRequest {
        method,
        path,
        version,
        headers,
        body,
    }))
}

/// EXERCISE: Format the request to send to upstream
///
/// You need to:
/// 1. Keep the request line (method, path, version)
/// 2. Replace the Host header with the upstream host
/// 3. Add X-Forwarded-For header with the client's IP
/// 4. Add X-Forwarded-Proto: http
/// 5. Add Via header to identify the proxy
fn format_request(req: &HttpRequest, upstream_host: &str, client_addr: &str) -> Vec<u8> {
    // EXERCISE: Implement request formatting
    todo!("Format request with proxy headers")
}

/// EXERCISE: Read and parse the response from upstream
async fn read_response(
    reader: &mut BufReader<impl AsyncBufReadExt + Unpin>,
) -> io::Result<HttpResponse> {
    // EXERCISE: Parse HTTP response (similar to request parsing)
    todo!("Parse HTTP response")
}

/// EXERCISE: Format the response to send to client
fn format_response(resp: &HttpResponse) -> Vec<u8> {
    // EXERCISE: Format response bytes
    todo!("Format response")
}

async fn handle_client(client: TcpStream, client_addr: &str) -> io::Result<()> {
    let upstream_addr = "127.0.0.1:9090";

    let (reader, mut writer) = client.into_split();
    let mut reader = BufReader::new(reader);

    loop {
        let request = match read_request(&mut reader).await? {
            Some(r) => r,
            None => break,
        };

        info!(
            method = %request.method,
            path = %request.path,
            "proxying request"
        );

        // EXERCISE: Connect to upstream and forward the request
        // 1. Connect to upstream_addr
        // 2. Send formatted request
        // 3. Read response
        // 4. Send response to client

        todo!("Implement proxy logic")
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

    info!("HTTP reverse proxy on http://{}", addr);
    info!("Forwarding to 127.0.0.1:9090");

    loop {
        let (client, addr) = listener.accept().await?;

        tokio::spawn(async move {
            if let Err(e) = handle_client(client, &addr.to_string()).await {
                warn!(%addr, error = %e, "client error");
            }
        });
    }
}
