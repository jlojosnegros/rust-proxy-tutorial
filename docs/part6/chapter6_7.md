# Chapter 6.7: gRPC Proxying

## Learning Objectives

By the end of this chapter, you will:
- Understand gRPC fundamentals
- Handle gRPC over HTTP/2
- Implement gRPC proxying
- Handle streaming RPCs

## Theory

### What is gRPC?

gRPC is a high-performance RPC framework built on HTTP/2:

```mermaid
flowchart LR
    subgraph "gRPC"
        C[Client Stub] --> |Protobuf| H2[HTTP/2]
        H2 --> S[Server Stub]
    end
```

### gRPC over HTTP/2

| Aspect | Value |
|--------|-------|
| Content-Type | `application/grpc` |
| Method | Always POST |
| Path | `/{package}.{service}/{method}` |
| Message | Length-prefixed protobuf |

### gRPC Message Format

```
+------------------+------------------+
| Compressed (1B)  | Message Length   |
|     0 or 1       |    (4 bytes)     |
+------------------+------------------+
|         Message Payload             |
|        (protobuf encoded)           |
+-------------------------------------+
```

### RPC Types

| Type | Client | Server |
|------|--------|--------|
| **Unary** | 1 message | 1 message |
| **Server Streaming** | 1 message | N messages |
| **Client Streaming** | N messages | 1 message |
| **Bidirectional** | N messages | N messages |

### Trailers

gRPC uses HTTP/2 trailers for status:

```
grpc-status: 0
grpc-message: OK
```

---

## Implementation

### gRPC Frame Parser

```rust
use bytes::{Buf, BufMut, Bytes, BytesMut};

/// A gRPC message frame
#[derive(Debug, Clone)]
pub struct GrpcFrame {
    /// Whether the message is compressed
    pub compressed: bool,
    /// The message payload
    pub payload: Bytes,
}

impl GrpcFrame {
    /// Parse a gRPC frame from bytes
    pub fn parse(buf: &mut BytesMut) -> Option<Self> {
        // Need at least 5 bytes for header
        if buf.len() < 5 {
            return None;
        }

        let compressed = buf[0] != 0;
        let length = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;

        // Check if we have the full message
        if buf.len() < 5 + length {
            return None;
        }

        buf.advance(5);
        let payload = buf.split_to(length).freeze();

        Some(Self { compressed, payload })
    }

    /// Encode a gRPC frame to bytes
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(5 + self.payload.len());
        buf.put_u8(if self.compressed { 1 } else { 0 });
        buf.put_u32(self.payload.len() as u32);
        buf.extend_from_slice(&self.payload);
        buf.freeze()
    }
}
```

### gRPC Proxy

```rust
use bytes::Bytes;
use h2::server::{self, SendResponse};
use h2::client;
use h2::RecvStream;
use http::{Request, Response, StatusCode};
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

async fn proxy_grpc(
    request: Request<RecvStream>,
    mut respond: SendResponse<Bytes>,
    upstream_addr: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let (parts, mut req_body) = request.into_parts();

    let path = parts.uri.path();
    if let Some((service, method)) = parse_grpc_path(path) {
        info!(service = %service, method = %method, "gRPC request");
    }

    // Connect to upstream
    let upstream = TcpStream::connect(upstream_addr).await?;
    let (mut client, connection) = client::handshake(upstream).await?;

    tokio::spawn(async move {
        let _ = connection.await;
    });

    // Forward request (keep gRPC headers)
    let mut upstream_req = Request::builder()
        .method("POST")
        .uri(path);

    // Copy relevant headers
    for (name, value) in parts.headers.iter() {
        let name_str = name.as_str();
        if name_str == "content-type"
            || name_str == "grpc-timeout"
            || name_str == "grpc-encoding"
            || name_str.starts_with("grpc-")
        {
            upstream_req = upstream_req.header(name, value);
        }
    }

    let upstream_req = upstream_req.body(())?;
    let (response_fut, mut send_req) = client.send_request(upstream_req, false)?;

    // Forward request body (streaming)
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

    // Forward trailers (critical for gRPC status)
    if let Some(trailers) = resp_body.trailers().await? {
        send_resp.send_trailers(trailers)?;
    }

    Ok(())
}

async fn handle_connection(
    socket: TcpStream,
    upstream: String,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut connection = server::handshake(socket).await?;

    while let Some(result) = connection.accept().await {
        let (request, respond) = result?;
        let upstream = upstream.clone();

        tokio::spawn(async move {
            if is_grpc(request.headers()) {
                if let Err(e) = proxy_grpc(request, respond, &upstream).await {
                    warn!(error = %e, "gRPC proxy error");
                }
            } else {
                warn!("Non-gRPC request received");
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

    info!("gRPC proxy on {}", addr);
    info!("Forwarding to {}", upstream);

    loop {
        let (socket, peer_addr) = listener.accept().await?;
        let upstream = upstream.to_string();

        info!(%peer_addr, "new gRPC connection");

        tokio::spawn(async move {
            if let Err(e) = handle_connection(socket, upstream).await {
                warn!(%peer_addr, error = %e, "connection error");
            }
        });
    }
}
```

### gRPC Status Codes

```rust
#[derive(Debug, Clone, Copy)]
#[repr(u8)]
pub enum GrpcStatus {
    Ok = 0,
    Cancelled = 1,
    Unknown = 2,
    InvalidArgument = 3,
    DeadlineExceeded = 4,
    NotFound = 5,
    AlreadyExists = 6,
    PermissionDenied = 7,
    ResourceExhausted = 8,
    FailedPrecondition = 9,
    Aborted = 10,
    OutOfRange = 11,
    Unimplemented = 12,
    Internal = 13,
    Unavailable = 14,
    DataLoss = 15,
    Unauthenticated = 16,
}
```

---

## Part 6 Complete!

You've learned:
- Filter architecture and chain execution
- Common filters: logging, auth, headers
- Rate limiting with token bucket
- Response compression
- HTTP/2 protocol details
- gRPC proxying with trailers

**Next:** [Part 7: Dynamic Configuration](../part7/chapter7_1.md)

---

**Previous:** [Chapter 6.6: HTTP/2 Deep Dive](chapter6_6.md)
**Next:** [Part 7: Dynamic Configuration](../part7/chapter7_1.md)
