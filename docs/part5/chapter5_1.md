# Chapter 5.1: HTTP Reverse Proxy

## Learning Objectives

By the end of this chapter, you will:
- Understand the difference between forward and reverse proxies
- Forward HTTP requests to upstream servers
- Modify request headers (X-Forwarded-For, Host)
- Handle HTTP responses

## Theory

### Forward vs Reverse Proxy

```mermaid
flowchart LR
    subgraph "Forward Proxy"
        C1[Client] --> FP[Proxy]
        FP --> I[Internet]
    end

    subgraph "Reverse Proxy"
        I2[Internet] --> RP[Proxy]
        RP --> S1[Server 1]
        RP --> S2[Server 2]
    end
```

| Type | Position | Use Case |
|------|----------|----------|
| **Forward** | Client-side | Privacy, caching, filtering |
| **Reverse** | Server-side | Load balancing, SSL, routing |

We're building a **reverse proxy**.

### Proxy Headers

Standard headers a reverse proxy should add/modify:

| Header | Purpose | Example |
|--------|---------|---------|
| `X-Forwarded-For` | Client's IP | `192.168.1.1` |
| `X-Forwarded-Proto` | Original protocol | `https` |
| `X-Forwarded-Host` | Original Host header | `example.com` |
| `X-Real-IP` | Alternative to XFF | `192.168.1.1` |
| `Via` | Proxy identifier | `1.1 proxy.local` |

### Request Flow

```mermaid
sequenceDiagram
    participant Client
    participant Proxy
    participant Upstream

    Client->>Proxy: GET /api/users HTTP/1.1<br/>Host: api.example.com

    Note over Proxy: Modify headers<br/>Add X-Forwarded-For<br/>Update Host

    Proxy->>Upstream: GET /api/users HTTP/1.1<br/>Host: backend:8080<br/>X-Forwarded-For: 192.168.1.1

    Upstream->>Proxy: HTTP/1.1 200 OK

    Note over Proxy: Optionally modify response

    Proxy->>Client: HTTP/1.1 200 OK
```

---

## Implementation: Basic HTTP Reverse Proxy

```rust
use bytes::Bytes;
use std::collections::HashMap;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug)]
struct HttpRequest {
    method: String,
    path: String,
    version: String,
    headers: HashMap<String, String>,
    body: Bytes,
}

#[derive(Debug)]
struct HttpResponse {
    version: String,
    status: u16,
    reason: String,
    headers: HashMap<String, String>,
    body: Bytes,
}

async fn read_request(reader: &mut BufReader<impl AsyncBufReadExt + Unpin>) -> std::io::Result<Option<HttpRequest>> {
    let mut line = String::new();

    if reader.read_line(&mut line).await? == 0 {
        return Ok(None);
    }

    let parts: Vec<&str> = line.trim().split_whitespace().collect();
    if parts.len() != 3 {
        return Ok(None);
    }

    let method = parts[0].to_string();
    let path = parts[1].to_string();
    let version = parts[2].to_string();

    let mut headers = HashMap::new();
    loop {
        line.clear();
        reader.read_line(&mut line).await?;
        if line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.trim().split_once(':') {
            headers.insert(k.trim().to_lowercase(), v.trim().to_string());
        }
    }

    let body = if let Some(len) = headers.get("content-length") {
        let len: usize = len.parse().unwrap_or(0);
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf).await?;
        Bytes::from(buf)
    } else {
        Bytes::new()
    };

    Ok(Some(HttpRequest { method, path, version, headers, body }))
}

async fn read_response(reader: &mut BufReader<impl AsyncBufReadExt + Unpin>) -> std::io::Result<HttpResponse> {
    let mut line = String::new();
    reader.read_line(&mut line).await?;

    let parts: Vec<&str> = line.trim().splitn(3, ' ').collect();
    let version = parts.get(0).unwrap_or(&"HTTP/1.1").to_string();
    let status: u16 = parts.get(1).and_then(|s| s.parse().ok()).unwrap_or(500);
    let reason = parts.get(2).unwrap_or(&"").to_string();

    let mut headers = HashMap::new();
    loop {
        line.clear();
        reader.read_line(&mut line).await?;
        if line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.trim().split_once(':') {
            headers.insert(k.trim().to_lowercase(), v.trim().to_string());
        }
    }

    let body = if let Some(len) = headers.get("content-length") {
        let len: usize = len.parse().unwrap_or(0);
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf).await?;
        Bytes::from(buf)
    } else {
        Bytes::new()
    };

    Ok(HttpResponse { version, status, reason, headers, body })
}

fn format_request(req: &HttpRequest, upstream_host: &str) -> Vec<u8> {
    let mut buf = Vec::new();

    // Request line
    buf.extend_from_slice(format!("{} {} {}\r\n", req.method, req.path, req.version).as_bytes());

    // Headers (modify Host)
    for (name, value) in &req.headers {
        if name == "host" {
            buf.extend_from_slice(format!("Host: {}\r\n", upstream_host).as_bytes());
        } else {
            buf.extend_from_slice(format!("{}: {}\r\n", name, value).as_bytes());
        }
    }

    // Add proxy headers
    buf.extend_from_slice(b"X-Forwarded-Proto: http\r\n");

    buf.extend_from_slice(b"\r\n");
    buf.extend_from_slice(&req.body);

    buf
}

fn format_response(resp: &HttpResponse) -> Vec<u8> {
    let mut buf = Vec::new();

    buf.extend_from_slice(format!("{} {} {}\r\n", resp.version, resp.status, resp.reason).as_bytes());

    for (name, value) in &resp.headers {
        buf.extend_from_slice(format!("{}: {}\r\n", name, value).as_bytes());
    }

    buf.extend_from_slice(b"\r\n");
    buf.extend_from_slice(&resp.body);

    buf
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("HTTP reverse proxy on 127.0.0.1:8080");
    println!("Forwarding to 127.0.0.1:9090");

    loop {
        let (client, addr) = listener.accept().await?;

        tokio::spawn(async move {
            if let Err(e) = handle_client(client, &addr.to_string()).await {
                eprintln!("[{}] Error: {}", addr, e);
            }
        });
    }
}

async fn handle_client(client: TcpStream, client_addr: &str) -> std::io::Result<()> {
    let (reader, mut writer) = client.into_split();
    let mut reader = BufReader::new(reader);

    loop {
        let mut request = match read_request(&mut reader).await? {
            Some(r) => r,
            None => break,
        };

        println!("{} {}", request.method, request.path);

        // Add X-Forwarded-For
        let existing_xff = request.headers.get("x-forwarded-for").cloned();
        let xff = match existing_xff {
            Some(v) => format!("{}, {}", v, client_addr),
            None => client_addr.to_string(),
        };
        request.headers.insert("x-forwarded-for".to_string(), xff);

        // Connect to upstream
        let upstream = TcpStream::connect("127.0.0.1:9090").await?;
        let (up_reader, mut up_writer) = upstream.into_split();
        let mut up_reader = BufReader::new(up_reader);

        // Forward request
        let req_bytes = format_request(&request, "127.0.0.1:9090");
        up_writer.write_all(&req_bytes).await?;

        // Read response
        let response = read_response(&mut up_reader).await?;

        // Send response to client
        let resp_bytes = format_response(&response);
        writer.write_all(&resp_bytes).await?;

        // Check connection header
        if request.headers.get("connection") == Some(&"close".to_string()) {
            break;
        }
    }

    Ok(())
}
```

---

## Testing

```bash
# Start an upstream server (using Python)
python3 -m http.server 9090

# Start the proxy
cargo run

# Test
curl http://localhost:8080/
```

---

## Summary

- Reverse proxies sit in front of servers
- Add `X-Forwarded-For` to preserve client IP
- Modify `Host` header for virtual hosting
- Next: Virtual hosts and host-based routing

---

**Previous:** [Part 4 Complete](../part4/chapter4_4.md)
**Next:** [Chapter 5.2: Virtual Hosts](chapter5_2.md)
