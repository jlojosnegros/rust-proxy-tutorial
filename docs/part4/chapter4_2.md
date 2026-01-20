# Chapter 4.2: HTTP/1.1 Basics

## Learning Objectives

By the end of this chapter, you will:
- Understand HTTP/1.1 request and response structure
- Parse request lines and headers manually
- Extract Host header and request path
- Understand Content-Length vs chunked encoding

## Theory

### HTTP/1.1 Request Structure

```
GET /api/users HTTP/1.1\r\n
Host: api.example.com\r\n
User-Agent: curl/7.68.0\r\n
Accept: */*\r\n
\r\n
[optional body]
```

**Components:**
1. **Request Line**: `METHOD PATH VERSION\r\n`
2. **Headers**: `Name: Value\r\n` (repeated)
3. **Empty Line**: `\r\n` (separates headers from body)
4. **Body**: Optional, determined by Content-Length or chunked

### HTTP/1.1 Response Structure

```
HTTP/1.1 200 OK\r\n
Content-Type: application/json\r\n
Content-Length: 42\r\n
\r\n
{"status": "ok", "message": "Hello World"}
```

### Key Headers for Proxies

| Header | Purpose |
|--------|---------|
| `Host` | Target hostname (required in HTTP/1.1) |
| `Content-Length` | Body size in bytes |
| `Transfer-Encoding` | `chunked` for streaming |
| `Connection` | `keep-alive` or `close` |
| `X-Forwarded-For` | Client's original IP |
| `X-Forwarded-Proto` | Original protocol (http/https) |

### Body Length Determination

```mermaid
flowchart TD
    A[How long is the body?] --> B{Transfer-Encoding: chunked?}
    B -->|Yes| C[Read chunks until 0-length chunk]
    B -->|No| D{Content-Length header?}
    D -->|Yes| E[Read exactly N bytes]
    D -->|No| F{Response to HEAD or 204/304?}
    F -->|Yes| G[No body]
    F -->|No| H[Read until connection close]
```

---

## Exercise 1: Parse Request Line

### Requirements

Parse the HTTP request line:
1. Read until `\r\n`
2. Split into method, path, and version
3. Validate the format

### Starter Code

```rust
struct RequestLine {
    method: String,
    path: String,
    version: String,
}

fn parse_request_line(line: &str) -> Option<RequestLine> {
    // EXERCISE: Parse "GET /path HTTP/1.1"
    todo!()
}
```

---

## Solution 1: Parse Request Line

```rust
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug)]
struct RequestLine {
    method: String,
    path: String,
    version: String,
}

fn parse_request_line(line: &str) -> Option<RequestLine> {
    let parts: Vec<&str> = line.trim().split_whitespace().collect();

    if parts.len() != 3 {
        return None;
    }

    let method = parts[0].to_uppercase();
    let path = parts[1].to_string();
    let version = parts[2].to_uppercase();

    // Validate method
    let valid_methods = ["GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS", "PATCH", "CONNECT", "TRACE"];
    if !valid_methods.contains(&method.as_str()) {
        return None;
    }

    // Validate version
    if !version.starts_with("HTTP/") {
        return None;
    }

    Some(RequestLine { method, path, version })
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("HTTP parser on 127.0.0.1:8080");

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
    let mut reader = BufReader::new(client);
    let mut line = String::new();

    // Read request line
    reader.read_line(&mut line).await?;

    match parse_request_line(&line) {
        Some(req) => {
            println!("Method: {}", req.method);
            println!("Path: {}", req.path);
            println!("Version: {}", req.version);
        }
        None => {
            println!("Invalid request line: {:?}", line);
        }
    }

    Ok(())
}
```

---

## Exercise 2: Parse Headers

### Requirements

Parse HTTP headers:
1. Read lines until empty line (`\r\n`)
2. Split each header into name and value
3. Store in a HashMap
4. Extract the `Host` header specifically

---

## Solution 2: Parse Headers

```rust
use std::collections::HashMap;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug)]
struct HttpRequest {
    method: String,
    path: String,
    version: String,
    headers: HashMap<String, String>,
}

async fn parse_request(reader: &mut BufReader<TcpStream>) -> std::io::Result<Option<HttpRequest>> {
    let mut line = String::new();

    // Read request line
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Ok(None);
    }

    let parts: Vec<&str> = line.trim().split_whitespace().collect();
    if parts.len() != 3 {
        return Ok(None);
    }

    let method = parts[0].to_string();
    let path = parts[1].to_string();
    let version = parts[2].to_string();

    // Read headers
    let mut headers = HashMap::new();
    loop {
        line.clear();
        reader.read_line(&mut line).await?;

        // Empty line marks end of headers
        if line == "\r\n" || line == "\n" {
            break;
        }

        // Parse header
        if let Some((name, value)) = line.trim().split_once(':') {
            headers.insert(
                name.trim().to_lowercase(),
                value.trim().to_string(),
            );
        }
    }

    Ok(Some(HttpRequest {
        method,
        path,
        version,
        headers,
    }))
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("HTTP header parser on 127.0.0.1:8080");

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
    let (reader, mut writer) = client.into_split();
    let mut reader = BufReader::new(reader);

    if let Some(request) = parse_request(&mut reader).await? {
        println!("Request: {} {}", request.method, request.path);
        println!("Host: {:?}", request.headers.get("host"));
        println!("Headers: {:?}", request.headers);

        // Send simple response
        let response = "HTTP/1.1 200 OK\r\nContent-Length: 13\r\n\r\nHello, World!";
        writer.write_all(response.as_bytes()).await?;
    }

    Ok(())
}
```

### Testing

```bash
# Start the server
cargo run

# Send a request
curl -v http://localhost:8080/api/test
```

---

## Deep Dive: Keep-Alive and Pipelining

### Connection: keep-alive

HTTP/1.1 connections are persistent by default. After one request/response, the connection stays open for more.

```rust
loop {
    let request = parse_request(&mut reader).await?;
    if request.is_none() { break; }

    handle_request(request.unwrap()).await?;

    // Check if client wants to close
    if request.headers.get("connection") == Some(&"close".to_string()) {
        break;
    }
}
```

### Pipelining

Client sends multiple requests without waiting for responses. The server must respond in order. (Rarely used in practice due to head-of-line blocking.)

---

## Reflection: Envoy's HTTP Parsing

Envoy uses the `http-parser` library (now `llhttp`) for HTTP/1.1 parsing. Key considerations:

- **Security**: Strict parsing to prevent smuggling attacks
- **Performance**: Zero-copy where possible
- **Streaming**: Parse incrementally, don't buffer entire request

---

## Summary

- HTTP/1.1 is a text-based protocol with clear structure
- Request = Request Line + Headers + Body
- Headers are `Name: Value` pairs, case-insensitive
- `Host` header is required and used for routing
- Body length determined by Content-Length or chunked encoding
- Next: Building a proper HTTP codec

---

**Previous:** [Chapter 4.1: Protocol Detection](chapter4_1.md)
**Next:** [Chapter 4.3: HTTP Codec](chapter4_3.md)
