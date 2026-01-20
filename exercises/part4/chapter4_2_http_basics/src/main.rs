//! Chapter 4.2: HTTP/1.1 Basics - Exercise
//!
//! EXERCISE: Parse HTTP/1.1 requests and generate responses.

use bytes::Bytes;
use std::collections::HashMap;
use std::io;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn, Level};

/// Parsed HTTP/1.1 request
#[derive(Debug, Clone)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub version: String,
    pub headers: HashMap<String, String>,
    pub body: Bytes,
}

/// Parsed HTTP/1.1 response
#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub version: String,
    pub status: u16,
    pub reason: String,
    pub headers: HashMap<String, String>,
    pub body: Bytes,
}

impl HttpResponse {
    /// EXERCISE: Create a simple text response
    pub fn text(status: u16, reason: &str, body: &str) -> Self {
        // EXERCISE: Initialize headers with content-type and content-length
        todo!("Create text response with proper headers")
    }

    /// EXERCISE: Serialize response to bytes
    pub fn to_bytes(&self) -> Vec<u8> {
        // EXERCISE: Format as HTTP response
        // Status line: HTTP/1.1 200 OK\r\n
        // Headers: Name: Value\r\n
        // Empty line: \r\n
        // Body
        todo!("Serialize HTTP response")
    }
}

/// EXERCISE: Parse an HTTP/1.1 request from a buffered reader
pub async fn parse_request<R>(reader: &mut BufReader<R>) -> io::Result<Option<HttpRequest>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    // EXERCISE: Implement HTTP request parsing
    //
    // Steps:
    // 1. Read the request line (METHOD PATH VERSION)
    // 2. Parse headers until empty line
    // 3. If Content-Length header exists, read body
    //
    // Return None if connection is closed (read returns 0)
    todo!("Parse HTTP request")
}

async fn handle_connection(stream: TcpStream, addr: std::net::SocketAddr) -> io::Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    loop {
        let request = match parse_request(&mut reader).await? {
            Some(r) => r,
            None => break,
        };

        info!(
            %addr,
            method = %request.method,
            path = %request.path,
            "request received"
        );

        // EXERCISE: Create appropriate response based on path
        let response = HttpResponse::text(200, "OK", "Hello from HTTP server!\n");
        writer.write_all(&response.to_bytes()).await?;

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
    info!("HTTP/1.1 server on http://{}", addr);

    loop {
        let (stream, addr) = listener.accept().await?;

        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, addr).await {
                warn!(%addr, error = %e, "connection error");
            }
        });
    }
}
