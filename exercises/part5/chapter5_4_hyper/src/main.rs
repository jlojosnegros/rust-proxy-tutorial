//! Chapter 5.4: Using Hyper - Exercise
//!
//! EXERCISE: Build an HTTP proxy using the hyper crate.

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

type BoxBody = http_body_util::combinators::BoxBody<Bytes, hyper::Error>;

fn full(body: impl Into<Bytes>) -> BoxBody {
    Full::new(body.into())
        .map_err(|never| match never {})
        .boxed()
}

/// EXERCISE: Handle incoming HTTP requests and proxy to upstream
///
/// Steps:
/// 1. Log the incoming request (method, path, host)
/// 2. Build the upstream URI
/// 3. Create a hyper client
/// 4. Collect the incoming request body
/// 5. Build and send the upstream request
/// 6. Collect and return the upstream response
async fn proxy_handler(req: Request<Incoming>) -> Result<Response<BoxBody>, Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    info!(method = %method, path = %path, "received request");

    // EXERCISE: Build upstream URI
    let upstream_uri = format!("http://127.0.0.1:9090{}", path);

    // EXERCISE: Create HTTP client
    // Hint: Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>()

    // EXERCISE: Collect request body
    // Hint: req.into_parts() then body.collect().await

    // EXERCISE: Build and send upstream request
    // Hint: Request::builder().method().uri().body()

    // EXERCISE: Handle response
    // Return 502 Bad Gateway on errors

    todo!("Implement hyper proxy handler")
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    let addr: SocketAddr = "127.0.0.1:8080".parse()?;
    let listener = TcpListener::bind(addr).await?;

    info!("Hyper proxy on http://{}", addr);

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
