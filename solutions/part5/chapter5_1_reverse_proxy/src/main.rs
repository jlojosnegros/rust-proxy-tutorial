//! Chapter 5.1: HTTP Reverse Proxy
//!
//! Forward HTTP requests to upstream servers with header modification.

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

async fn read_response(
    reader: &mut BufReader<impl AsyncBufReadExt + Unpin>,
) -> io::Result<HttpResponse> {
    let mut line = String::new();
    reader.read_line(&mut line).await?;

    let parts: Vec<&str> = line.trim().splitn(3, ' ').collect();
    let version = parts.first().unwrap_or(&"HTTP/1.1").to_string();
    let status: u16 = parts.get(1).and_then(|s| s.parse().ok()).unwrap_or(500);
    let reason = parts.get(2).unwrap_or(&"").to_string();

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

    Ok(HttpResponse {
        version,
        status,
        reason,
        headers,
        body,
    })
}

fn format_request(req: &HttpRequest, upstream_host: &str, client_addr: &str) -> Vec<u8> {
    let mut buf = Vec::new();

    // Request line
    buf.extend_from_slice(format!("{} {} {}\r\n", req.method, req.path, req.version).as_bytes());

    // Headers (modify Host, add proxy headers)
    for (name, value) in &req.headers {
        if name == "host" {
            // Replace Host with upstream host
            buf.extend_from_slice(format!("Host: {}\r\n", upstream_host).as_bytes());
        } else {
            buf.extend_from_slice(format!("{}: {}\r\n", name, value).as_bytes());
        }
    }

    // Add X-Forwarded-For (append to existing or create new)
    let xff = match req.headers.get("x-forwarded-for") {
        Some(existing) => format!("{}, {}", existing, client_addr),
        None => client_addr.to_string(),
    };
    buf.extend_from_slice(format!("X-Forwarded-For: {}\r\n", xff).as_bytes());

    // Add X-Forwarded-Proto
    buf.extend_from_slice(b"X-Forwarded-Proto: http\r\n");

    // Add Via header
    buf.extend_from_slice(b"Via: 1.1 rustproxy\r\n");

    buf.extend_from_slice(b"\r\n");
    buf.extend_from_slice(&req.body);

    buf
}

fn format_response(resp: &HttpResponse) -> Vec<u8> {
    let mut buf = Vec::new();

    buf.extend_from_slice(
        format!("{} {} {}\r\n", resp.version, resp.status, resp.reason).as_bytes(),
    );

    for (name, value) in &resp.headers {
        buf.extend_from_slice(format!("{}: {}\r\n", name, value).as_bytes());
    }

    buf.extend_from_slice(b"\r\n");
    buf.extend_from_slice(&resp.body);

    buf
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
            host = request.headers.get("host").map(|s| s.as_str()).unwrap_or("-"),
            "proxying request"
        );

        // Connect to upstream
        let upstream = TcpStream::connect(upstream_addr).await?;
        let (up_reader, mut up_writer) = upstream.into_split();
        let mut up_reader = BufReader::new(up_reader);

        // Forward request with modified headers
        let req_bytes = format_request(&request, upstream_addr, client_addr);
        up_writer.write_all(&req_bytes).await?;

        // Read response from upstream
        let response = read_response(&mut up_reader).await?;

        info!(
            status = response.status,
            reason = %response.reason,
            "received upstream response"
        );

        // Send response to client
        let resp_bytes = format_response(&response);
        writer.write_all(&resp_bytes).await?;

        // Check connection header
        if request.headers.get("connection") == Some(&"close".to_string()) {
            break;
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

    info!("HTTP reverse proxy on http://{}", addr);
    info!("Forwarding to 127.0.0.1:9090");
    info!("Start upstream with: python3 -m http.server 9090");

    loop {
        let (client, addr) = listener.accept().await?;

        tokio::spawn(async move {
            if let Err(e) = handle_client(client, &addr.to_string()).await {
                warn!(%addr, error = %e, "client error");
            }
        });
    }
}
