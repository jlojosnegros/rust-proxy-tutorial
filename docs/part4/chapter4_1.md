# Chapter 4.1: Protocol Detection

## Learning Objectives

By the end of this chapter, you will:
- Understand why protocol detection is needed
- Implement buffering and peeking for detection
- Detect HTTP/1.1 vs HTTP/2 vs raw TCP
- Route connections based on detected protocol

## Theory

### The Problem: What Protocol Is This?

An L4 proxy treats all connections as opaque byte streams. But what if we want to:
- Apply HTTP-specific routing rules
- Handle HTTP/2 multiplexing
- Log HTTP request paths
- Support both HTTP and non-HTTP on the same port?

We need to **detect the protocol** before deciding how to handle it.

### Protocol Detection Strategies

```mermaid
flowchart TD
    A[New Connection] --> B{Peek First Bytes}
    B -->|"GET / HTTP"| C[HTTP/1.1]
    B -->|"PRI * HTTP/2"| D[HTTP/2]
    B -->|"0x16 0x03"| E[TLS]
    B -->|Other| F[Raw TCP]

    C --> G[HTTP Handler]
    D --> H[HTTP/2 Handler]
    E --> I[TLS Termination]
    F --> J[L4 Proxy]
```

### Magic Bytes

| Protocol | First Bytes | Description |
|----------|-------------|-------------|
| HTTP/1.x | `GET `, `POST`, `PUT `, etc. | HTTP methods |
| HTTP/2 | `PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n` | Connection preface |
| TLS | `0x16 0x03 0x0X` | TLS record header |
| SSH | `SSH-` | Protocol version |

### Buffering and Peeking

To detect protocol without consuming data:

```rust
// Peek at data without removing from buffer
let mut peek_buf = [0u8; 24];
let n = stream.peek(&mut peek_buf).await?;

// Or use a buffered reader
let mut buf_reader = BufReader::new(stream);
let filled = buf_reader.fill_buf().await?;
```

The key is to **read enough to detect** but **not consume** the data, so the actual handler can still read from the beginning.

---

## Exercise 1: Simple Protocol Detection

### Requirements

Detect HTTP vs non-HTTP connections:
1. Peek at the first bytes of each connection
2. If it starts with an HTTP method, log "HTTP detected"
3. Otherwise, log "Non-HTTP detected"
4. Proxy the connection regardless

### HTTP Methods to Detect

```rust
const HTTP_METHODS: &[&[u8]] = &[
    b"GET ",
    b"POST ",
    b"PUT ",
    b"DELETE ",
    b"HEAD ",
    b"OPTIONS ",
    b"PATCH ",
    b"CONNECT ",
    b"TRACE ",
];
```

---

## Solution 1: Simple Protocol Detection

```rust
use tokio::io::{copy_bidirectional, AsyncBufReadExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

const HTTP_METHODS: &[&[u8]] = &[
    b"GET ", b"POST ", b"PUT ", b"DELETE ",
    b"HEAD ", b"OPTIONS ", b"PATCH ", b"CONNECT ", b"TRACE ",
];

#[derive(Debug, Clone, Copy)]
enum Protocol {
    Http1,
    Unknown,
}

fn detect_protocol(buf: &[u8]) -> Protocol {
    for method in HTTP_METHODS {
        if buf.starts_with(method) {
            return Protocol::Http1;
        }
    }
    Protocol::Unknown
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Protocol-detecting proxy on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client).await {
                eprintln!("[{}] Error: {}", addr, e);
            }
        });
    }
}

async fn handle_connection(client: TcpStream) -> std::io::Result<()> {
    // Wrap in BufReader for peeking
    let mut buf_reader = BufReader::new(client);

    // Fill buffer to peek at data
    let peeked = buf_reader.fill_buf().await?;

    if peeked.is_empty() {
        println!("Client disconnected before sending data");
        return Ok(());
    }

    // Detect protocol
    let protocol = detect_protocol(peeked);
    println!("Detected protocol: {:?}", protocol);

    // Get the inner stream back
    let mut client = buf_reader.into_inner();

    // Connect to upstream and proxy
    let mut upstream = TcpStream::connect("127.0.0.1:9090").await?;
    copy_bidirectional(&mut client, &mut upstream).await?;

    Ok(())
}
```

**Problem**: `BufReader::into_inner()` loses the buffered data! We need a smarter approach.

---

## Exercise 2: Proper Buffered Detection

### Requirements

Fix the buffering issue:
1. Keep the peeked data available for the handler
2. Use a custom wrapper or forward the buffer manually
3. Handle both HTTP and non-HTTP paths differently

---

## Solution 2: Proper Buffered Detection

```rust
use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional};
use tokio::net::{TcpListener, TcpStream};

const HTTP_METHODS: &[&[u8]] = &[
    b"GET ", b"POST ", b"PUT ", b"DELETE ",
    b"HEAD ", b"OPTIONS ", b"PATCH ", b"CONNECT ", b"TRACE ",
];

const HTTP2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

#[derive(Debug, Clone, Copy, PartialEq)]
enum Protocol {
    Http1,
    Http2,
    Unknown,
}

fn detect_protocol(buf: &[u8]) -> Protocol {
    // Check for HTTP/2 preface
    if buf.len() >= 24 && buf.starts_with(HTTP2_PREFACE) {
        return Protocol::Http2;
    }

    // Check for HTTP/1.x methods
    for method in HTTP_METHODS {
        if buf.starts_with(method) {
            return Protocol::Http1;
        }
    }

    Protocol::Unknown
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Protocol-detecting proxy on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client).await {
                eprintln!("[{}] Error: {}", addr, e);
            }
        });
    }
}

async fn handle_connection(mut client: TcpStream) -> std::io::Result<()> {
    // Read initial bytes for detection
    let mut peek_buf = BytesMut::with_capacity(1024);
    peek_buf.resize(24, 0);

    let n = client.peek(&mut peek_buf).await?;
    if n == 0 {
        return Ok(());
    }

    let protocol = detect_protocol(&peek_buf[..n]);
    println!("Detected: {:?}", protocol);

    // Route based on protocol
    match protocol {
        Protocol::Http1 => handle_http1(client).await,
        Protocol::Http2 => handle_http2(client).await,
        Protocol::Unknown => handle_tcp(client).await,
    }
}

async fn handle_http1(mut client: TcpStream) -> std::io::Result<()> {
    println!("Handling as HTTP/1.1");

    // For now, just proxy to upstream
    // Later chapters will parse HTTP
    let mut upstream = TcpStream::connect("127.0.0.1:9090").await?;
    copy_bidirectional(&mut client, &mut upstream).await?;
    Ok(())
}

async fn handle_http2(mut client: TcpStream) -> std::io::Result<()> {
    println!("Handling as HTTP/2");

    // HTTP/2 requires special handling (multiplexing)
    // For now, just proxy
    let mut upstream = TcpStream::connect("127.0.0.1:9090").await?;
    copy_bidirectional(&mut client, &mut upstream).await?;
    Ok(())
}

async fn handle_tcp(mut client: TcpStream) -> std::io::Result<()> {
    println!("Handling as raw TCP");

    let mut upstream = TcpStream::connect("127.0.0.1:9090").await?;
    copy_bidirectional(&mut client, &mut upstream).await?;
    Ok(())
}
```

---

## Deep Dive: TLS Detection

TLS records start with a specific header:

```
+--------+--------+--------+--------+--------+
| Type   | Version Major | Version Minor | Length |
| (0x16) | (0x03)        | (0x01-0x03)   | 2 bytes|
+--------+--------+--------+--------+--------+
```

```rust
fn is_tls(buf: &[u8]) -> bool {
    if buf.len() < 3 {
        return false;
    }

    // ContentType: Handshake (22 = 0x16)
    // Version: TLS 1.0-1.3 (0x0301 - 0x0304)
    buf[0] == 0x16 && buf[1] == 0x03 && buf[2] <= 0x04
}
```

---

## Reflection: Envoy's Protocol Detection

Envoy uses **listener filters** for protocol detection:

```yaml
listeners:
  - address:
      socket_address: { address: 0.0.0.0, port_value: 8080 }
    listener_filters:
      - name: envoy.filters.listener.tls_inspector
      - name: envoy.filters.listener.http_inspector
    filter_chains:
      - filter_chain_match:
          transport_protocol: tls
          application_protocols: ["h2", "http/1.1"]
        filters:
          - name: envoy.filters.network.http_connection_manager
```

The `tls_inspector` and `http_inspector` filters peek at bytes to determine protocol.

---

## Exercises for Further Practice

1. **TLS Detection**: Add TLS detection before HTTP
2. **Timeout**: Add detection timeout (don't wait forever for bytes)
3. **Statistics**: Count connections by detected protocol
4. **PROXY Protocol**: Detect and parse PROXY protocol v1/v2
5. **Custom Protocols**: Add detection for Redis, MySQL, etc.

---

## Summary

- Protocol detection enables L7 features on L4 infrastructure
- `peek()` reads data without consuming it
- Different protocols have recognizable "magic bytes"
- Route connections to appropriate handlers based on detection
- Next: Parsing HTTP/1.1 request structure

---

**Previous:** [Part 3 Complete](../part3/chapter3_10.md)
**Next:** [Chapter 4.2: HTTP/1.1 Basics](chapter4_2.md)
