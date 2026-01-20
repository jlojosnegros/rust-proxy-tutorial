# Chapter 6.6: HTTP/2 Deep Dive

## Learning Objectives

By the end of this chapter, you will:
- Understand HTTP/2 fundamentals
- Learn about multiplexing and streams
- Implement HTTP/2 handling with h2
- Understand flow control and prioritization

## Theory

### HTTP/1.1 vs HTTP/2

| Feature | HTTP/1.1 | HTTP/2 |
|---------|----------|--------|
| Connections | Multiple per host | Single multiplexed |
| Headers | Text, repeated | Binary, compressed |
| Ordering | Head-of-line blocking | Parallel streams |
| Server Push | No | Yes |

### HTTP/2 Frame Types

```mermaid
flowchart LR
    subgraph "HTTP/2 Frames"
        D[DATA] --> |Body| S[Stream]
        H[HEADERS] --> |Headers| S
        P[PRIORITY] --> |Ordering| S
        R[RST_STREAM] --> |Cancel| S
        S2[SETTINGS] --> |Config| C[Connection]
        PP[PING] --> |Keepalive| C
        G[GOAWAY] --> |Shutdown| C
        W[WINDOW_UPDATE] --> |Flow| S
    end
```

### Stream States

```mermaid
stateDiagram-v2
    [*] --> idle
    idle --> open: send/recv HEADERS
    open --> half_closed_local: send END_STREAM
    open --> half_closed_remote: recv END_STREAM
    half_closed_local --> closed: recv END_STREAM
    half_closed_remote --> closed: send END_STREAM
    open --> closed: send/recv RST_STREAM
```

### Flow Control

HTTP/2 uses window-based flow control:

```
Window Size = 65535 bytes (default)
WINDOW_UPDATE frame increases window
Sender pauses when window exhausted
```

---

## Implementation

### HTTP/2 Server with h2

```rust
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

    // Build response
    let response = Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/plain")
        .body(())?;

    // Send headers
    let mut send = respond.send_response(response, false)?;

    // Send body
    let body = format!(
        "Hello from HTTP/2!\nMethod: {}\nPath: {}\n",
        parts.method,
        parts.uri.path()
    );
    send.send_data(Bytes::from(body), true)?;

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
```

### HTTP/2 Client

```rust
use bytes::Bytes;
use h2::client;
use http::Request;
use tokio::net::TcpStream;

async fn http2_request(
    uri: &str,
    method: &str,
) -> Result<(http::StatusCode, Bytes), Box<dyn std::error::Error + Send + Sync>> {
    // Parse URI and connect
    let uri: http::Uri = uri.parse()?;
    let host = uri.host().unwrap_or("localhost");
    let port = uri.port_u16().unwrap_or(80);
    let addr = format!("{}:{}", host, port);

    let tcp = TcpStream::connect(&addr).await?;

    // Perform HTTP/2 handshake
    let (mut client, connection) = client::handshake(tcp).await?;

    // Spawn connection driver
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("Connection error: {}", e);
        }
    });

    // Build request
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .body(())?;

    // Send request
    let (response, mut body) = client.send_request(request, true)?.await?;

    // Read response body
    let mut data = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk?;
        data.extend_from_slice(&chunk);
        body.flow_control().release_capacity(chunk.len())?;
    }

    Ok((response.status(), Bytes::from(data)))
}
```

### HTTP/2 Proxy

```rust
use h2::server::{self, SendResponse};
use h2::client;
use bytes::Bytes;
use http::{Request, Response};

async fn proxy_request(
    request: Request<h2::RecvStream>,
    mut respond: SendResponse<Bytes>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (parts, mut req_body) = request.into_parts();

    // Connect to upstream (also HTTP/2)
    let upstream = TcpStream::connect("127.0.0.1:9090").await?;
    let (mut client, connection) = client::handshake(upstream).await?;

    tokio::spawn(async move {
        let _ = connection.await;
    });

    // Forward request
    let upstream_req = Request::builder()
        .method(parts.method)
        .uri(parts.uri.path())
        .body(())?;

    let (resp, mut resp_body) = client.send_request(upstream_req, true)?.await?;

    // Forward response headers
    let response = Response::builder()
        .status(resp.status())
        .body(())?;

    let mut send = respond.send_response(response, false)?;

    // Forward response body
    while let Some(chunk) = resp_body.data().await {
        let chunk = chunk?;
        resp_body.flow_control().release_capacity(chunk.len())?;
        send.send_data(chunk, false)?;
    }

    send.send_data(Bytes::new(), true)?;
    Ok(())
}
```

### Dependencies

```toml
[dependencies]
h2 = "0.4"
http = "1"
bytes = "1"
tokio = { version = "1", features = ["full"] }
```

---

## Summary

- HTTP/2 multiplexes streams over single connection
- Frames are the basic unit of communication
- Flow control prevents overwhelming receivers
- The h2 crate provides low-level HTTP/2 support
- Next: gRPC proxying

---

**Previous:** [Chapter 6.5: Compression Filter](chapter6_5.md)
**Next:** [Chapter 6.7: gRPC Proxying](chapter6_7.md)
