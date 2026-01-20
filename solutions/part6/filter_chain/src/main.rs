//! Part 6: Filter Chain Implementation
//!
//! A complete HTTP proxy with filter chain support.

mod filters;

use bytes::Bytes;
use filters::{
    AddHeaderFilter, AuthFilter, FilterCallbacksImpl, FilterChain, FilterStatus, Headers,
    HttpFilter, LoggingFilter, RateLimitFilter, RequestInfo,
};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing::{info, warn, Level};

type BoxBody = http_body_util::combinators::BoxBody<Bytes, hyper::Error>;

fn full(body: impl Into<Bytes>) -> BoxBody {
    Full::new(body.into())
        .map_err(|never| match never {})
        .boxed()
}

/// Create the filter chain
fn create_filter_chain() -> FilterChain {
    let filters: Vec<Box<dyn HttpFilter>> = vec![
        // Logging first
        Box::new(LoggingFilter::new()),
        // Rate limiting
        Box::new(RateLimitFilter::new(10, 5)), // 10 req/s, burst of 5
        // Auth (optional - comment out to disable)
        // Box::new(AuthFilter::new("secret-token")),
        // Add headers
        Box::new(
            AddHeaderFilter::new()
                .add_request_header("X-Proxy", "RustProxy")
                .add_response_header("X-Powered-By", "RustProxy/1.0"),
        ),
    ];

    FilterChain::new(filters)
}

async fn proxy_handler(
    req: Request<Incoming>,
    filter_chain: Arc<std::sync::Mutex<FilterChain>>,
) -> Result<Response<BoxBody>, Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let version = format!("{:?}", req.version());

    // Extract headers
    let mut headers: Headers = req
        .headers()
        .iter()
        .map(|(k, v)| (k.as_str().to_lowercase(), v.to_str().unwrap_or("").to_string()))
        .collect();

    // Create request info and callbacks
    let request_info = RequestInfo {
        method: method.to_string(),
        path: path.clone(),
        version,
    };
    let mut callbacks = FilterCallbacksImpl::new(request_info);

    // Run decode_headers through filter chain
    let status = {
        let mut chain = filter_chain.lock().unwrap();
        chain.decode_headers(&mut headers, false, &mut callbacks)
    };

    // Check for local reply (e.g., from auth or rate limit filter)
    if let Some(reply) = callbacks.local_reply {
        return Ok(Response::builder()
            .status(reply.status)
            .body(full(reply.body))
            .unwrap());
    }

    if status == FilterStatus::StopIteration {
        return Ok(Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .body(full("Filter stopped iteration"))
            .unwrap());
    }

    // Forward to upstream
    let upstream_uri = format!("http://127.0.0.1:9090{}", path);
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();

    let (parts, body) = req.into_parts();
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

    // Build upstream request with filtered headers
    let mut upstream_req = Request::builder().method(parts.method).uri(&upstream_uri);

    for (name, value) in &headers {
        upstream_req = upstream_req.header(name.as_str(), value.as_str());
    }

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

    match client.request(upstream_req).await {
        Ok(resp) => {
            let status_code = resp.status();
            let (resp_parts, body) = resp.into_parts();

            // Extract response headers
            let mut resp_headers: Headers = resp_parts
                .headers
                .iter()
                .map(|(k, v)| (k.as_str().to_lowercase(), v.to_str().unwrap_or("").to_string()))
                .collect();

            // Add status for logging filter
            resp_headers.insert("status".to_string(), status_code.as_u16().to_string());

            // Run encode_headers through filter chain
            {
                let mut chain = filter_chain.lock().unwrap();
                chain.encode_headers(&mut resp_headers, false, &mut callbacks);
            }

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

            // Build response with filtered headers
            let mut response = Response::builder().status(status_code);
            for (name, value) in &resp_headers {
                if name != "status" {
                    response = response.header(name.as_str(), value.as_str());
                }
            }

            Ok(response.body(full(body_bytes)).unwrap())
        }
        Err(e) => {
            warn!(error = %e, "upstream error");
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

    info!("Filter chain proxy on http://{}", addr);
    info!("Forwarding to http://127.0.0.1:9090");
    info!("Filters: logging, rate-limit (10/s), add-header");

    // Create shared filter chain
    let filter_chain = Arc::new(std::sync::Mutex::new(create_filter_chain()));

    loop {
        let (stream, _) = listener.accept().await?;
        let io = hyper_util::rt::TokioIo::new(stream);
        let filter_chain = Arc::clone(&filter_chain);

        tokio::spawn(async move {
            let service = service_fn(move |req| {
                let filter_chain = Arc::clone(&filter_chain);
                async move { proxy_handler(req, filter_chain).await }
            });

            if let Err(e) = http1::Builder::new().serve_connection(io, service).await {
                warn!(error = %e, "connection error");
            }
        });
    }
}
