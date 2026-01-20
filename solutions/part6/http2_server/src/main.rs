//! Chapter 6.6: HTTP/2 Server
//!
//! A simple HTTP/2 server using the h2 crate.

use bytes::Bytes;
use h2::server::{self, SendResponse};
use h2::RecvStream;
use http::{Request, Response, StatusCode};
use std::error::Error;
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn, Level};

async fn handle_request(
    request: Request<RecvStream>,
    mut respond: SendResponse<Bytes>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let (parts, mut body) = request.into_parts();

    info!(
        method = %parts.method,
        path = %parts.uri.path(),
        "HTTP/2 request"
    );

    // Read request body
    let mut body_bytes = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk?;
        body_bytes.extend_from_slice(&chunk);
        // Release flow control capacity
        body.flow_control().release_capacity(chunk.len())?;
    }

    // Build response based on path
    let (status, response_body) = match parts.uri.path() {
        "/" => (StatusCode::OK, "Hello from HTTP/2 server!\n"),
        "/health" => (StatusCode::OK, "healthy\n"),
        "/echo" => {
            let body_str = String::from_utf8_lossy(&body_bytes);
            info!(body = %body_str, "echo request");
            (StatusCode::OK, "Echo received\n")
        }
        _ => (StatusCode::NOT_FOUND, "Not Found\n"),
    };

    // Send response
    let response = Response::builder()
        .status(status)
        .header("content-type", "text/plain")
        .body(())?;

    let mut send = respond.send_response(response, false)?;
    send.send_data(Bytes::from(response_body), true)?;

    Ok(())
}

async fn handle_connection(socket: TcpStream) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut connection = server::handshake(socket).await?;

    info!("HTTP/2 connection established");

    while let Some(result) = connection.accept().await {
        let (request, respond) = result?;

        tokio::spawn(async move {
            if let Err(e) = handle_request(request, respond).await {
                warn!(error = %e, "request handler error");
            }
        });
    }

    info!("HTTP/2 connection closed");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    let addr = "127.0.0.1:8080";
    let listener = TcpListener::bind(addr).await?;

    info!("HTTP/2 server on {}", addr);
    info!("Test with: curl --http2-prior-knowledge http://localhost:8080/");

    loop {
        let (socket, peer_addr) = listener.accept().await?;
        info!(%peer_addr, "new connection");

        tokio::spawn(async move {
            if let Err(e) = handle_connection(socket).await {
                warn!(%peer_addr, error = %e, "connection error");
            }
        });
    }
}
