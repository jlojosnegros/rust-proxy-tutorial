//! Chapter 4.2: HTTP/1.1 Basics
//!
//! Parse HTTP/1.1 request and response structures.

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
    /// Create a simple text response
    pub fn text(status: u16, reason: &str, body: &str) -> Self {
        let mut headers = HashMap::new();
        headers.insert("content-type".to_string(), "text/plain".to_string());
        headers.insert("content-length".to_string(), body.len().to_string());

        Self {
            version: "HTTP/1.1".to_string(),
            status,
            reason: reason.to_string(),
            headers,
            body: Bytes::from(body.to_string()),
        }
    }

    /// Serialize response to bytes
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::new();

        // Status line
        buf.extend_from_slice(
            format!("{} {} {}\r\n", self.version, self.status, self.reason).as_bytes(),
        );

        // Headers
        for (name, value) in &self.headers {
            buf.extend_from_slice(format!("{}: {}\r\n", name, value).as_bytes());
        }

        // Empty line
        buf.extend_from_slice(b"\r\n");

        // Body
        buf.extend_from_slice(&self.body);

        buf
    }
}

/// Parse an HTTP/1.1 request from a buffered reader
pub async fn parse_request<R>(reader: &mut BufReader<R>) -> io::Result<Option<HttpRequest>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut line = String::new();

    // Read request line
    if reader.read_line(&mut line).await? == 0 {
        return Ok(None); // Connection closed
    }

    let parts: Vec<&str> = line.trim().split_whitespace().collect();
    if parts.len() != 3 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid request line: {}", line),
        ));
    }

    let method = parts[0].to_string();
    let path = parts[1].to_string();
    let version = parts[2].to_string();

    // Parse headers
    let mut headers = HashMap::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).await? == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Connection closed while reading headers",
            ));
        }

        // Empty line marks end of headers
        if line == "\r\n" || line == "\n" {
            break;
        }

        // Parse header: "Name: Value"
        if let Some((name, value)) = line.trim().split_once(':') {
            headers.insert(name.trim().to_lowercase(), value.trim().to_string());
        }
    }

    // Read body if Content-Length is present
    let body = if let Some(len_str) = headers.get("content-length") {
        let len: usize = len_str.parse().map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "Invalid Content-Length")
        })?;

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

async fn handle_connection(stream: TcpStream, addr: std::net::SocketAddr) -> io::Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    loop {
        let request = match parse_request(&mut reader).await? {
            Some(r) => r,
            None => {
                info!(%addr, "connection closed");
                break;
            }
        };

        info!(
            %addr,
            method = %request.method,
            path = %request.path,
            host = request.headers.get("host").map(|s| s.as_str()).unwrap_or("-"),
            user_agent = request.headers.get("user-agent").map(|s| s.as_str()).unwrap_or("-"),
            body_len = request.body.len(),
            "request received"
        );

        // Create response based on path
        let response = match request.path.as_str() {
            "/" => HttpResponse::text(200, "OK", "Welcome to the HTTP/1.1 server!\n"),
            "/health" => HttpResponse::text(200, "OK", "healthy\n"),
            "/echo" => {
                let body = format!(
                    "Method: {}\nPath: {}\nHeaders: {:?}\nBody: {:?}\n",
                    request.method,
                    request.path,
                    request.headers,
                    String::from_utf8_lossy(&request.body)
                );
                HttpResponse::text(200, "OK", &body)
            }
            _ => HttpResponse::text(404, "Not Found", "Not Found\n"),
        };

        writer.write_all(&response.to_bytes()).await?;

        // Check Connection header for keep-alive
        if request.headers.get("connection") == Some(&"close".to_string()) {
            info!(%addr, "closing connection per client request");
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
    info!("Endpoints: /, /health, /echo");

    loop {
        let (stream, addr) = listener.accept().await?;

        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, addr).await {
                warn!(%addr, error = %e, "connection error");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[tokio::test]
    async fn test_parse_simple_request() {
        let data = b"GET /hello HTTP/1.1\r\nHost: localhost\r\n\r\n";
        let cursor = Cursor::new(data.to_vec());
        let mut reader = BufReader::new(cursor);

        let request = parse_request(&mut reader).await.unwrap().unwrap();
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, "/hello");
        assert_eq!(request.version, "HTTP/1.1");
        assert_eq!(request.headers.get("host"), Some(&"localhost".to_string()));
    }

    #[tokio::test]
    async fn test_parse_request_with_body() {
        let data = b"POST /api HTTP/1.1\r\nContent-Length: 5\r\n\r\nhello";
        let cursor = Cursor::new(data.to_vec());
        let mut reader = BufReader::new(cursor);

        let request = parse_request(&mut reader).await.unwrap().unwrap();
        assert_eq!(request.method, "POST");
        assert_eq!(request.body.as_ref(), b"hello");
    }

    #[test]
    fn test_response_serialization() {
        let response = HttpResponse::text(200, "OK", "hello");
        let bytes = response.to_bytes();
        let text = String::from_utf8_lossy(&bytes);

        assert!(text.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(text.contains("content-length: 5\r\n"));
        assert!(text.ends_with("\r\n\r\nhello"));
    }
}
