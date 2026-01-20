# Chapter 5.4: Using Hyper

## Learning Objectives

By the end of this chapter, you will:
- Replace custom HTTP parsing with the `hyper` crate
- Handle HTTP/1.1 and HTTP/2 automatically
- Understand hyper's service architecture
- Build a production-quality HTTP proxy

## Theory

### Why Hyper?

Our custom codec works but lacks:
- HTTP/2 support
- Streaming bodies
- Connection pooling
- Battle-tested security

**Hyper** is Rust's most popular HTTP library:
- Used by `reqwest`, `axum`, `warp`
- Supports HTTP/1.1 and HTTP/2
- Async-first design

### Hyper Architecture

```mermaid
flowchart TD
    subgraph "Hyper Server"
        L[Listener] --> C[Connection]
        C --> S[Service]
        S --> H[Handler]
    end

    subgraph "Hyper Client"
        CL[Client] --> P[Pool]
        P --> CN[Connection]
    end
```

### Service Trait

```rust
pub trait Service<Request> {
    type Response;
    type Error;
    type Future: Future<Output = Result<Self::Response, Self::Error>>;

    fn call(&self, req: Request) -> Self::Future;
}
```

---

## Implementation: Hyper-based Proxy

```rust
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use std::convert::Infallible;
use std::net::SocketAddr;
use tokio::net::TcpListener;

type BoxBody = http_body_util::combinators::BoxBody<Bytes, hyper::Error>;

fn empty() -> BoxBody {
    Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed()
}

fn full(body: impl Into<Bytes>) -> BoxBody {
    Full::new(body.into())
        .map_err(|never| match never {})
        .boxed()
}

async fn proxy_handler(
    req: Request<Incoming>,
) -> Result<Response<BoxBody>, Infallible> {
    println!("{} {}", req.method(), req.uri());

    // Build upstream URI
    let path = req.uri().path();
    let upstream_uri = format!("http://127.0.0.1:9090{}", path);

    // Create client
    let client = Client::builder(TokioExecutor::new())
        .build_http::<Full<Bytes>>();

    // Build upstream request
    let (parts, body) = req.into_parts();
    let body_bytes = body.collect().await.unwrap().to_bytes();

    let upstream_req = Request::builder()
        .method(parts.method)
        .uri(&upstream_uri)
        .body(Full::new(body_bytes))
        .unwrap();

    // Forward to upstream
    match client.request(upstream_req).await {
        Ok(resp) => {
            let (parts, body) = resp.into_parts();
            let body_bytes = body.collect().await.unwrap().to_bytes();
            Ok(Response::from_parts(parts, full(body_bytes)))
        }
        Err(e) => {
            eprintln!("Upstream error: {}", e);
            Ok(Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(full("Bad Gateway"))
                .unwrap())
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = "127.0.0.1:8080".parse()?;
    let listener = TcpListener::bind(addr).await?;
    println!("Hyper proxy on http://{}", addr);

    loop {
        let (stream, _) = listener.accept().await?;
        let io = hyper_util::rt::TokioIo::new(stream);

        tokio::spawn(async move {
            let service = service_fn(proxy_handler);
            if let Err(e) = http1::Builder::new()
                .serve_connection(io, service)
                .await
            {
                eprintln!("Connection error: {}", e);
            }
        });
    }
}
```

### Dependencies

```toml
[dependencies]
tokio = { version = "1", features = ["full"] }
hyper = { version = "1", features = ["server", "http1", "http2"] }
hyper-util = { version = "0.1", features = ["full"] }
http-body-util = "0.1"
bytes = "1"
```

---

## Part 5 Complete!

You've built:
- HTTP reverse proxy with header modification
- Virtual host routing
- Path-based routing with rewriting
- Production HTTP handling with Hyper

**Next:** [Part 6: Advanced L7 Features](../part6/chapter6_1.md)

---

**Previous:** [Chapter 5.3: Path-Based Routing](chapter5_3.md)
**Next:** [Part 6: Advanced L7 Features](../part6/chapter6_1.md)
