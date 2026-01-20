//! Chapter 6.7: gRPC Proxy
//!
//! A gRPC-aware HTTP/2 proxy.

use bytes::Bytes;
use h2::client;
use h2::server::{self, SendResponse};
use h2::RecvStream;
use http::{Request, Response};
use std::error::Error;
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn, Level};

/// Check if request is gRPC
fn is_grpc(headers: &http::HeaderMap) -> bool {
    headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.starts_with("application/grpc"))
        .unwrap_or(false)
}

/// Extract gRPC service and method from path
fn parse_grpc_path(path: &str) -> Option<(&str, &str)> {
    let path = path.strip_prefix('/')?;
    let (service, method) = path.rsplit_once('/')?;
    Some((service, method))
}

async fn proxy_request(
    request: Request<RecvStream>,
    mut respond: SendResponse<Bytes>,
    upstream_addr: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let (parts, mut req_body) = request.into_parts();
    let path = parts.uri.path();

    // Log gRPC method
    if let Some((service, method)) = parse_grpc_path(path) {
        info!(service = %service, method = %method, "gRPC request");
    } else {
        info!(path = %path, "HTTP/2 request");
    }

    // Connect to upstream
    let upstream = TcpStream::connect(upstream_addr).await?;
    let (mut client_conn, connection) = client::handshake(upstream).await?;

    // Spawn connection driver
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            warn!(error = %e, "upstream connection error");
        }
    });

    // Build upstream request
    let mut upstream_req = Request::builder().method("POST").uri(path);

    // Copy headers
    for (name, value) in parts.headers.iter() {
        upstream_req = upstream_req.header(name, value);
    }

    let upstream_req = upstream_req.body(())?;
    let (response_fut, mut send_req) = client_conn.send_request(upstream_req, false)?;

    // Forward request body
    while let Some(chunk) = req_body.data().await {
        let chunk = chunk?;
        req_body.flow_control().release_capacity(chunk.len())?;
        send_req.send_data(chunk, false)?;
    }
    send_req.send_data(Bytes::new(), true)?;

    // Wait for response
    let (resp_parts, mut resp_body) = response_fut.await?;

    // Forward response headers
    let mut response = Response::builder().status(resp_parts.status());
    for (name, value) in resp_parts.headers.iter() {
        response = response.header(name, value);
    }

    let response = response.body(())?;
    let mut send_resp = respond.send_response(response, false)?;

    // Forward response body
    while let Some(chunk) = resp_body.data().await {
        let chunk = chunk?;
        resp_body.flow_control().release_capacity(chunk.len())?;
        send_resp.send_data(chunk, false)?;
    }

    // Forward trailers (critical for gRPC)
    if let Some(trailers) = resp_body.trailers().await? {
        info!("forwarding gRPC trailers");
        send_resp.send_trailers(trailers)?;
    } else {
        send_resp.send_data(Bytes::new(), true)?;
    }

    Ok(())
}

async fn handle_connection(
    socket: TcpStream,
    upstream: String,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut connection = server::handshake(socket).await?;

    info!("HTTP/2 connection established");

    while let Some(result) = connection.accept().await {
        let (request, respond) = result?;
        let upstream = upstream.clone();

        let is_grpc_req = is_grpc(request.headers());

        tokio::spawn(async move {
            if is_grpc_req {
                info!("handling gRPC request");
            }

            if let Err(e) = proxy_request(request, respond, &upstream).await {
                warn!(error = %e, "proxy error");
            }
        });
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    let addr = "127.0.0.1:50051";
    let upstream = "127.0.0.1:50052";
    let listener = TcpListener::bind(addr).await?;

    info!("gRPC/HTTP2 proxy on {}", addr);
    info!("Forwarding to {}", upstream);

    loop {
        let (socket, peer_addr) = listener.accept().await?;
        let upstream = upstream.to_string();

        info!(%peer_addr, "new connection");

        tokio::spawn(async move {
            if let Err(e) = handle_connection(socket, upstream).await {
                warn!(%peer_addr, error = %e, "connection error");
            }
        });
    }
}
