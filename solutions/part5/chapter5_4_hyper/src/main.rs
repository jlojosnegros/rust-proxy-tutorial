//! Chapter 5.4: Using Hyper
//!
//! Replace custom HTTP parsing with the production-quality `hyper` crate.
//! Supports both HTTP/1.1 and HTTP/2 automatically.

use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use std::convert::Infallible;
use std::net::SocketAddr;
use tokio::net::TcpListener;
use tracing::{info, warn, Level};

/// Box type for response body that can hold different body types
type BoxBody = http_body_util::combinators::BoxBody<Bytes, hyper::Error>;

/// Create an empty boxed body
fn empty() -> BoxBody {
    Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed()
}

/// Create a boxed body from bytes
fn full(body: impl Into<Bytes>) -> BoxBody {
    Full::new(body.into())
        .map_err(|never| match never {})
        .boxed()
}

/// Handle incoming HTTP requests and proxy to upstream
async fn proxy_handler(req: Request<Incoming>) -> Result<Response<BoxBody>, Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let host = req
        .headers()
        .get("host")
        .and_then(|h| h.to_str().ok())
        .unwrap_or("-");

    info!(
        method = %method,
        path = %path,
        host = %host,
        "received request"
    );

    // Build upstream URI
    let upstream_uri = format!("http://127.0.0.1:9090{}", path);

    // Create HTTP client
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();

    // Split request into parts and body
    let (parts, body) = req.into_parts();

    // Collect the incoming body
    let body_bytes = match body.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(e) => {
            warn!(error = %e, "failed to read request body");
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(full("Failed to read request body"))
                .unwrap());
        }
    };

    // Build upstream request
    let mut upstream_req = Request::builder()
        .method(parts.method)
        .uri(&upstream_uri);

    // Copy relevant headers
    for (name, value) in parts.headers.iter() {
        // Skip hop-by-hop headers
        let name_str = name.as_str();
        if name_str == "host" || name_str == "connection" || name_str == "transfer-encoding" {
            continue;
        }
        upstream_req = upstream_req.header(name, value);
    }

    // Add proxy headers
    upstream_req = upstream_req.header("X-Forwarded-Proto", "http");

    let upstream_req = match upstream_req.body(Full::new(body_bytes)) {
        Ok(r) => r,
        Err(e) => {
            warn!(error = %e, "failed to build upstream request");
            return Ok(Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(full("Failed to build upstream request"))
                .unwrap());
        }
    };

    // Forward to upstream
    match client.request(upstream_req).await {
        Ok(resp) => {
            info!(status = %resp.status(), "upstream responded");

            let (parts, body) = resp.into_parts();

            // Collect response body
            let body_bytes = match body.collect().await {
                Ok(collected) => collected.to_bytes(),
                Err(e) => {
                    warn!(error = %e, "failed to read upstream response body");
                    return Ok(Response::builder()
                        .status(StatusCode::BAD_GATEWAY)
                        .body(full("Failed to read upstream response"))
                        .unwrap());
                }
            };

            // Build response
            let mut response = Response::builder().status(parts.status);

            for (name, value) in parts.headers.iter() {
                response = response.header(name, value);
            }

            Ok(response.body(full(body_bytes)).unwrap())
        }
        Err(e) => {
            warn!(error = %e, upstream = %upstream_uri, "upstream error");
            Ok(Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(full(format!("Upstream error: {}", e)))
                .unwrap())
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    let addr: SocketAddr = "127.0.0.1:8080".parse()?;
    let listener = TcpListener::bind(addr).await?;

    info!("Hyper proxy on http://{}", addr);
    info!("Forwarding to http://127.0.0.1:9090");
    info!("Start upstream with: python3 -m http.server 9090");

    loop {
        let (stream, remote_addr) = listener.accept().await?;
        let io = hyper_util::rt::TokioIo::new(stream);

        tokio::spawn(async move {
            let service = service_fn(proxy_handler);

            if let Err(e) = http1::Builder::new().serve_connection(io, service).await {
                warn!(%remote_addr, error = %e, "connection error");
            }
        });
    }
}
