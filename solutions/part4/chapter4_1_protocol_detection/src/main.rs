//! Chapter 4.1: Protocol Detection
//!
//! Detect HTTP/1.1, HTTP/2, and TLS from the first bytes of a connection.

use bytes::BytesMut;
use std::io;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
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

/// TLS record content types
const TLS_HANDSHAKE: u8 = 0x16;

/// HTTP/2 connection preface (first 6 bytes)
const HTTP2_PREFACE: &[u8] = b"PRI * ";

/// Common HTTP/1.x methods
const HTTP1_METHODS: &[&[u8]] = &[
    b"GET ", b"POST", b"PUT ", b"DELE", b"HEAD", b"OPTI", b"PATC", b"CONN",
];

/// Detect the protocol from the first bytes of a connection.
///
/// This function peeks at the first few bytes without consuming them,
/// allowing the actual protocol handler to read them again.
pub fn detect_protocol(buf: &[u8]) -> Protocol {
    if buf.is_empty() {
        return Protocol::Unknown;
    }

    // Check for TLS: starts with 0x16 (handshake) followed by version
    // TLS 1.0: 0x16 0x03 0x01
    // TLS 1.1: 0x16 0x03 0x02
    // TLS 1.2: 0x16 0x03 0x03
    // TLS 1.3: 0x16 0x03 0x03 (uses 1.2 in record layer)
    if buf.len() >= 3 && buf[0] == TLS_HANDSHAKE && buf[1] == 0x03 {
        return Protocol::Tls;
    }

    // Check for HTTP/2 preface: "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
    if buf.len() >= 6 && &buf[..6] == HTTP2_PREFACE {
        return Protocol::Http2;
    }

    // Check for HTTP/1.x methods
    if buf.len() >= 4 {
        for method in HTTP1_METHODS {
            if buf.starts_with(method) {
                return Protocol::Http1;
            }
        }
    }

    Protocol::Unknown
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
        first_bytes = ?&detected.buffer[..detected.buffer.len().min(16)],
        "protocol detected"
    );

    // For this demo, just echo back what we detected
    let response = match detected.protocol {
        Protocol::Http1 => {
            b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\nDetected: HTTP/1.1\n".to_vec()
        }
        Protocol::Http2 => {
            // HTTP/2 requires proper frame handling, just close for demo
            warn!("HTTP/2 detected but not implemented");
            return Ok(());
        }
        Protocol::Tls => {
            warn!("TLS detected but not implemented");
            return Ok(());
        }
        Protocol::Unknown => {
            b"Unknown protocol\n".to_vec()
        }
    };

    let mut stream = detected.stream;
    stream.write_all(&response).await?;

    Ok(())
}

#[tokio::main]
async fn main() -> io::Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    let addr = "127.0.0.1:8080";
    let listener = TcpListener::bind(addr).await?;
    info!("Protocol detection server on http://{}", addr);
    info!("Test with:");
    info!("  curl http://localhost:8080/  (HTTP/1.1)");
    info!("  curl --http2-prior-knowledge http://localhost:8080/  (HTTP/2)");
    info!("  openssl s_client -connect localhost:8080  (TLS)");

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
        assert_eq!(detect_protocol(b"PUT /data HTTP/1.1\r\n"), Protocol::Http1);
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
        // TLS 1.2 ClientHello
        assert_eq!(detect_protocol(&[0x16, 0x03, 0x03, 0x00, 0x05]), Protocol::Tls);
        // TLS 1.0
        assert_eq!(detect_protocol(&[0x16, 0x03, 0x01, 0x00, 0x05]), Protocol::Tls);
    }

    #[test]
    fn test_detect_unknown() {
        assert_eq!(detect_protocol(b"HELLO"), Protocol::Unknown);
        assert_eq!(detect_protocol(b""), Protocol::Unknown);
    }
}
