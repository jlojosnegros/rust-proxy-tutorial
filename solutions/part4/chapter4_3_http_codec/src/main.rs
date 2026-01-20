//! Chapter 4.3: HTTP Codec
//!
//! Build an HTTP/1.1 codec using tokio-util's Framed abstraction.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures::{SinkExt, StreamExt};
use std::collections::HashMap;
use std::io;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::{Decoder, Encoder, Framed};
use tracing::{info, warn, Level};

/// HTTP/1.1 Request
#[derive(Debug, Clone)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub version: String,
    pub headers: HashMap<String, String>,
    pub body: Bytes,
}

/// HTTP/1.1 Response
#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub version: String,
    pub status: u16,
    pub reason: String,
    pub headers: HashMap<String, String>,
    pub body: Bytes,
}

impl HttpResponse {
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
}

/// HTTP/1.1 Codec for server-side (decodes requests, encodes responses)
#[derive(Default)]
pub struct HttpServerCodec {
    /// State for multi-step decoding
    state: DecodeState,
}

#[derive(Default)]
enum DecodeState {
    #[default]
    RequestLine,
    Headers {
        method: String,
        path: String,
        version: String,
        headers: HashMap<String, String>,
    },
    Body {
        method: String,
        path: String,
        version: String,
        headers: HashMap<String, String>,
        content_length: usize,
    },
}

impl HttpServerCodec {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Decoder for HttpServerCodec {
    type Item = HttpRequest;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        loop {
            match std::mem::take(&mut self.state) {
                DecodeState::RequestLine => {
                    // Look for end of request line
                    if let Some(pos) = find_line_end(src) {
                        let line = src.split_to(pos);
                        src.advance(2); // Skip \r\n

                        let line_str = String::from_utf8_lossy(&line);
                        let parts: Vec<&str> = line_str.trim().split_whitespace().collect();

                        if parts.len() != 3 {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("Invalid request line: {}", line_str),
                            ));
                        }

                        self.state = DecodeState::Headers {
                            method: parts[0].to_string(),
                            path: parts[1].to_string(),
                            version: parts[2].to_string(),
                            headers: HashMap::new(),
                        };
                    } else {
                        self.state = DecodeState::RequestLine;
                        return Ok(None); // Need more data
                    }
                }

                DecodeState::Headers {
                    method,
                    path,
                    version,
                    mut headers,
                } => {
                    // Look for end of headers (empty line)
                    if let Some(pos) = find_line_end(src) {
                        let line = src.split_to(pos);
                        src.advance(2); // Skip \r\n

                        if line.is_empty() {
                            // End of headers
                            let content_length = headers
                                .get("content-length")
                                .and_then(|s| s.parse().ok())
                                .unwrap_or(0);

                            if content_length > 0 {
                                self.state = DecodeState::Body {
                                    method,
                                    path,
                                    version,
                                    headers,
                                    content_length,
                                };
                            } else {
                                // No body, request complete
                                return Ok(Some(HttpRequest {
                                    method,
                                    path,
                                    version,
                                    headers,
                                    body: Bytes::new(),
                                }));
                            }
                        } else {
                            // Parse header
                            let line_str = String::from_utf8_lossy(&line);
                            if let Some((name, value)) = line_str.split_once(':') {
                                headers.insert(
                                    name.trim().to_lowercase(),
                                    value.trim().to_string(),
                                );
                            }
                            self.state = DecodeState::Headers {
                                method,
                                path,
                                version,
                                headers,
                            };
                        }
                    } else {
                        self.state = DecodeState::Headers {
                            method,
                            path,
                            version,
                            headers,
                        };
                        return Ok(None); // Need more data
                    }
                }

                DecodeState::Body {
                    method,
                    path,
                    version,
                    headers,
                    content_length,
                } => {
                    if src.len() >= content_length {
                        let body = src.split_to(content_length).freeze();
                        return Ok(Some(HttpRequest {
                            method,
                            path,
                            version,
                            headers,
                            body,
                        }));
                    } else {
                        self.state = DecodeState::Body {
                            method,
                            path,
                            version,
                            headers,
                            content_length,
                        };
                        return Ok(None); // Need more data
                    }
                }
            }
        }
    }
}

impl Encoder<HttpResponse> for HttpServerCodec {
    type Error = io::Error;

    fn encode(&mut self, item: HttpResponse, dst: &mut BytesMut) -> Result<(), Self::Error> {
        // Status line
        dst.put_slice(
            format!("{} {} {}\r\n", item.version, item.status, item.reason).as_bytes(),
        );

        // Headers
        for (name, value) in &item.headers {
            dst.put_slice(format!("{}: {}\r\n", name, value).as_bytes());
        }

        // Empty line
        dst.put_slice(b"\r\n");

        // Body
        dst.put_slice(&item.body);

        Ok(())
    }
}

/// Find the position of \r\n in the buffer
fn find_line_end(buf: &BytesMut) -> Option<usize> {
    for i in 0..buf.len().saturating_sub(1) {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' {
            return Some(i);
        }
    }
    None
}

async fn handle_connection(stream: TcpStream, addr: std::net::SocketAddr) -> io::Result<()> {
    let mut framed = Framed::new(stream, HttpServerCodec::new());

    while let Some(result) = framed.next().await {
        let request = result?;

        info!(
            %addr,
            method = %request.method,
            path = %request.path,
            "request via codec"
        );

        let response = match request.path.as_str() {
            "/" => HttpResponse::text(200, "OK", "HTTP Codec Server!\n"),
            "/health" => HttpResponse::text(200, "OK", "healthy\n"),
            _ => HttpResponse::text(404, "Not Found", "Not Found\n"),
        };

        framed.send(response).await?;

        // Check Connection header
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
    info!("HTTP Codec server on http://{}", addr);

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

    #[test]
    fn test_decode_simple_request() {
        let mut codec = HttpServerCodec::new();
        let mut buf = BytesMut::from("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n");

        let request = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, "/");
        assert_eq!(request.headers.get("host"), Some(&"localhost".to_string()));
    }

    #[test]
    fn test_decode_request_with_body() {
        let mut codec = HttpServerCodec::new();
        let mut buf = BytesMut::from("POST /api HTTP/1.1\r\nContent-Length: 5\r\n\r\nhello");

        let request = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(request.method, "POST");
        assert_eq!(request.body.as_ref(), b"hello");
    }

    #[test]
    fn test_encode_response() {
        let mut codec = HttpServerCodec::new();
        let response = HttpResponse::text(200, "OK", "test");
        let mut buf = BytesMut::new();

        codec.encode(response, &mut buf).unwrap();
        let text = String::from_utf8_lossy(&buf);

        assert!(text.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(text.ends_with("\r\n\r\ntest"));
    }
}
