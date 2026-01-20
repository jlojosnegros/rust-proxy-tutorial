# Chapter 4.3: HTTP Codec

## Learning Objectives

By the end of this chapter, you will:
- Build a simple HTTP/1.1 codec
- Handle Content-Length bodies
- Handle chunked transfer encoding
- Understand keep-alive connection management

## Theory

### What is a Codec?

A **codec** (coder-decoder) transforms between:
- **Bytes** ↔ **Structured Messages**

For HTTP:
- **Encode**: `HttpRequest` → `bytes`
- **Decode**: `bytes` → `HttpRequest`

### HTTP Codec Components

```mermaid
flowchart LR
    subgraph Decoder
        B[Bytes] --> RL[Parse Request Line]
        RL --> H[Parse Headers]
        H --> BD[Read Body]
        BD --> R[HttpRequest]
    end

    subgraph Encoder
        R2[HttpResponse] --> SL[Format Status Line]
        SL --> H2[Format Headers]
        H2 --> BD2[Write Body]
        BD2 --> B2[Bytes]
    end
```

### Body Handling

```rust
enum BodyLength {
    // Content-Length: N
    ContentLength(usize),
    // Transfer-Encoding: chunked
    Chunked,
    // No body (HEAD response, 204, etc.)
    None,
}
```

### Chunked Encoding

```
HTTP/1.1 200 OK\r\n
Transfer-Encoding: chunked\r\n
\r\n
7\r\n
Mozilla\r\n
9\r\n
Developer\r\n
0\r\n
\r\n
```

Each chunk: `SIZE\r\n` + `DATA\r\n`, terminated by `0\r\n\r\n`

---

## Implementation: HTTP Codec

```rust
use bytes::{Bytes, BytesMut};
use std::collections::HashMap;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

#[derive(Debug, Clone)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub version: String,
    pub headers: HashMap<String, String>,
    pub body: Bytes,
}

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub version: String,
    pub status: u16,
    pub reason: String,
    pub headers: HashMap<String, String>,
    pub body: Bytes,
}

pub struct HttpCodec;

impl HttpCodec {
    pub async fn decode_request(
        reader: &mut BufReader<impl AsyncBufReadExt + Unpin>,
    ) -> std::io::Result<Option<HttpRequest>> {
        let mut line = String::new();

        // Read request line
        if reader.read_line(&mut line).await? == 0 {
            return Ok(None);
        }

        let parts: Vec<&str> = line.trim().split_whitespace().collect();
        if parts.len() != 3 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Invalid request line",
            ));
        }

        let method = parts[0].to_string();
        let path = parts[1].to_string();
        let version = parts[2].to_string();

        // Read headers
        let mut headers = HashMap::new();
        loop {
            line.clear();
            reader.read_line(&mut line).await?;

            if line == "\r\n" || line == "\n" {
                break;
            }

            if let Some((name, value)) = line.trim().split_once(':') {
                headers.insert(name.trim().to_lowercase(), value.trim().to_string());
            }
        }

        // Read body based on Content-Length
        let body = if let Some(len_str) = headers.get("content-length") {
            let len: usize = len_str.parse().unwrap_or(0);
            let mut body = vec![0u8; len];
            reader.read_exact(&mut body).await?;
            Bytes::from(body)
        } else {
            Bytes::new()
        };

        Ok(Some(HttpRequest {
            method,
            path,
            version,
            headers,
            body,
        }))
    }

    pub fn encode_response(response: &HttpResponse) -> BytesMut {
        let mut buf = BytesMut::new();

        // Status line
        buf.extend_from_slice(
            format!(
                "{} {} {}\r\n",
                response.version, response.status, response.reason
            )
            .as_bytes(),
        );

        // Headers
        for (name, value) in &response.headers {
            buf.extend_from_slice(format!("{}: {}\r\n", name, value).as_bytes());
        }

        // Content-Length if body present
        if !response.body.is_empty() {
            buf.extend_from_slice(
                format!("Content-Length: {}\r\n", response.body.len()).as_bytes(),
            );
        }

        // Empty line
        buf.extend_from_slice(b"\r\n");

        // Body
        buf.extend_from_slice(&response.body);

        buf
    }
}

impl HttpResponse {
    pub fn ok(body: impl Into<Bytes>) -> Self {
        Self {
            version: "HTTP/1.1".to_string(),
            status: 200,
            reason: "OK".to_string(),
            headers: HashMap::new(),
            body: body.into(),
        }
    }

    pub fn not_found() -> Self {
        Self {
            version: "HTTP/1.1".to_string(),
            status: 404,
            reason: "Not Found".to_string(),
            headers: HashMap::new(),
            body: Bytes::from("Not Found"),
        }
    }

    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.insert(name.to_lowercase(), value.to_string());
        self
    }
}
```

---

## Using the Codec

```rust
use tokio::io::BufReader;
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("HTTP server on 127.0.0.1:8080");

    loop {
        let (client, _) = listener.accept().await?;
        tokio::spawn(handle_connection(client));
    }
}

async fn handle_connection(client: TcpStream) -> std::io::Result<()> {
    let (reader, mut writer) = client.into_split();
    let mut reader = BufReader::new(reader);

    // Keep-alive loop
    loop {
        let request = match HttpCodec::decode_request(&mut reader).await? {
            Some(req) => req,
            None => break, // Client disconnected
        };

        println!("{} {}", request.method, request.path);

        // Simple routing
        let response = match request.path.as_str() {
            "/" => HttpResponse::ok("Hello, World!")
                .with_header("Content-Type", "text/plain"),
            "/json" => HttpResponse::ok(r#"{"status":"ok"}"#)
                .with_header("Content-Type", "application/json"),
            _ => HttpResponse::not_found(),
        };

        let encoded = HttpCodec::encode_response(&response);
        writer.write_all(&encoded).await?;

        // Check Connection header
        if request.headers.get("connection") == Some(&"close".to_string()) {
            break;
        }
    }

    Ok(())
}
```

---

## Summary

- HTTP codec transforms between bytes and structured messages
- Content-Length specifies exact body size
- Chunked encoding allows streaming without known size
- Keep-alive enables connection reuse
- Next: HBONE tunneling (optional) or Part 5: HTTP Reverse Proxy

---

**Previous:** [Chapter 4.2: HTTP/1.1 Basics](chapter4_2.md)
**Next:** [Chapter 4.4: HBONE Tunneling](chapter4_4.md)
