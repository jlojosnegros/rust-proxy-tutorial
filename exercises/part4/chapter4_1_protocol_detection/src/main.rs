//! Chapter 4.1: Protocol Detection - Exercise
//!
//! EXERCISE: Implement protocol detection for HTTP/1.1, HTTP/2, and TLS.
//!
//! Detection hints:
//! - TLS starts with byte 0x16 (handshake) followed by 0x03 (TLS version)
//! - HTTP/2 starts with "PRI * " (connection preface)
//! - HTTP/1.x starts with method names: GET, POST, PUT, etc.

use bytes::BytesMut;
use std::io;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn, Level};

/// Detected protocol type
#[derive(Debug, Clone, PartialEq)]
pub enum Protocol {
    Http1,
    Http2,
    Tls,
    Unknown,
}

/// EXERCISE: Detect the protocol from the first bytes of a connection.
///
/// Implement detection for:
/// 1. TLS: First byte is 0x16 and second byte is 0x03
/// 2. HTTP/2: Starts with "PRI * " (the connection preface)
/// 3. HTTP/1.x: Starts with a method like "GET ", "POST", etc.
pub fn detect_protocol(buf: &[u8]) -> Protocol {
    // EXERCISE: Implement protocol detection
    // Hint: Check the first few bytes to determine the protocol
    todo!("Implement protocol detection")
}

/// A connection with its detected protocol and buffered data
pub struct DetectedConnection {
    pub stream: TcpStream,
    pub protocol: Protocol,
    pub buffer: BytesMut,
}

impl DetectedConnection {
    /// Read initial bytes and detect protocol
    pub async fn detect(mut stream: TcpStream) -> io::Result<Self> {
        let mut buffer = BytesMut::with_capacity(1024);
        buffer.resize(24, 0);

        // Read enough bytes to detect protocol
        let n = stream.read(&mut buffer).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed before protocol detection",
            ));
        }
        buffer.truncate(n);

        let protocol = detect_protocol(&buffer);

        Ok(Self {
            stream,
            protocol,
            buffer,
        })
    }
}

async fn handle_connection(stream: TcpStream, addr: std::net::SocketAddr) -> io::Result<()> {
    let detected = DetectedConnection::detect(stream).await?;

    info!(
        %addr,
        protocol = ?detected.protocol,
        "protocol detected"
    );

    // EXERCISE: Handle each protocol type appropriately
    // For now, just log and close

    Ok(())
}

#[tokio::main]
async fn main() -> io::Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    let addr = "127.0.0.1:8080";
    let listener = TcpListener::bind(addr).await?;
    info!("Protocol detection server on {}", addr);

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
    fn test_detect_http1() {
        assert_eq!(detect_protocol(b"GET / HTTP/1.1\r\n"), Protocol::Http1);
        assert_eq!(detect_protocol(b"POST /api HTTP/1.1\r\n"), Protocol::Http1);
    }

    #[test]
    fn test_detect_http2() {
        assert_eq!(
            detect_protocol(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"),
            Protocol::Http2
        );
    }

    #[test]
    fn test_detect_tls() {
        assert_eq!(detect_protocol(&[0x16, 0x03, 0x03, 0x00, 0x05]), Protocol::Tls);
    }

    #[test]
    fn test_detect_unknown() {
        assert_eq!(detect_protocol(b"HELLO"), Protocol::Unknown);
    }
}
