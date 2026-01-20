//! Chapter 4.3: HTTP Codec - Exercise
//!
//! EXERCISE: Build an HTTP/1.1 codec using tokio-util's Framed abstraction.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures::{SinkExt, StreamExt};
use std::collections::HashMap;
use std::io;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::{Decoder, Encoder, Framed};
use tracing::{info, warn, Level};

#[derive(Debug, Clone)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub version: String,
    pub headers: HashMap<String, String>,
    pub body: Bytes,
}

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

/// EXERCISE: Implement the HTTP server codec
///
/// The codec should:
/// - Decode incoming bytes into HttpRequest
/// - Encode HttpResponse into outgoing bytes
#[derive(Default)]
pub struct HttpServerCodec;

impl HttpServerCodec {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Decoder for HttpServerCodec {
    type Item = HttpRequest;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        // EXERCISE: Implement request decoding
        //
        // This is more complex than simple line parsing because we need to:
        // 1. Buffer bytes until we have a complete request line
        // 2. Buffer until we have all headers (ending with \r\n\r\n)
        // 3. If Content-Length, buffer until we have the full body
        //
        // Return Ok(None) if we need more data
        // Return Ok(Some(request)) when complete
        todo!("Implement HTTP request decoder")
    }
}

impl Encoder<HttpResponse> for HttpServerCodec {
    type Error = io::Error;

    fn encode(&mut self, item: HttpResponse, dst: &mut BytesMut) -> Result<(), Self::Error> {
        // EXERCISE: Encode the response
        //
        // Format:
        // HTTP/1.1 STATUS REASON\r\n
        // Header: Value\r\n
        // \r\n
        // body
        todo!("Implement HTTP response encoder")
    }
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

        let response = HttpResponse::text(200, "OK", "HTTP Codec Server!\n");
        framed.send(response).await?;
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
