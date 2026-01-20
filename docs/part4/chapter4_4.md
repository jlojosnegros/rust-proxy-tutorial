# Chapter 4.4: HBONE Tunneling (Optional)

## Learning Objectives

By the end of this chapter, you will:
- Understand HBONE (HTTP-Based Overlay Network Encapsulation)
- Learn how ztunnel tunnels TCP over HTTP/2
- Implement a simple CONNECT-based tunnel
- Understand the benefits of HTTP/2 tunneling

## Theory

### What is HBONE?

HBONE is Istio's protocol for tunneling arbitrary TCP traffic over HTTP/2. It's used by ztunnel for:
- Transparent TCP proxying
- mTLS between workloads
- Metadata propagation

```mermaid
sequenceDiagram
    participant App as Application
    participant ZS as ztunnel (source)
    participant ZD as ztunnel (dest)
    participant Svc as Service

    App->>ZS: TCP Connection
    ZS->>ZD: HTTP/2 CONNECT
    ZD->>Svc: TCP Connection

    Note over ZS,ZD: TCP data flows inside HTTP/2 stream
```

### Why HTTP/2?

1. **Multiplexing**: Multiple TCP connections over one HTTP/2 connection
2. **mTLS**: Leverage existing TLS infrastructure
3. **Metadata**: HTTP headers carry identity, routing info
4. **Firewalls**: HTTP/2 traverses more networks than raw TCP

### HTTP CONNECT Method

The CONNECT method creates a tunnel:

```
CONNECT target-host:port HTTP/1.1
Host: target-host:port

[After 200 response, raw TCP flows]
```

With HTTP/2, each stream can be a separate tunnel.

---

## Study: ztunnel's HBONE

From `ztunnel/src/proxy/h2/` (simplified):

```rust
// Client side: create tunnel
async fn connect_hbone(
    client: &mut h2::client::SendRequest<Bytes>,
    destination: &str,
) -> Result<h2::RecvStream, h2::SendStream<Bytes>> {
    let request = Request::builder()
        .method("CONNECT")
        .uri(destination)
        .header("x-]workload-id", workload_id)
        .body(())
        .unwrap();

    let (response, send_stream) = client.send_request(request, false)?;
    let recv_stream = response.await?;

    Ok((recv_stream, send_stream))
}
```

---

## Simple CONNECT Tunnel Implementation

```rust
use tokio::io::{copy_bidirectional, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("CONNECT tunnel proxy on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;

        tokio::spawn(async move {
            if let Err(e) = handle_connect(client).await {
                eprintln!("[{}] Error: {}", addr, e);
            }
        });
    }
}

async fn handle_connect(client: TcpStream) -> std::io::Result<()> {
    let (reader, mut writer) = client.into_split();
    let mut reader = BufReader::new(reader);

    // Read request line
    let mut line = String::new();
    reader.read_line(&mut line).await?;

    // Parse CONNECT request
    let parts: Vec<&str> = line.trim().split_whitespace().collect();
    if parts.len() < 2 || parts[0] != "CONNECT" {
        writer.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await?;
        return Ok(());
    }

    let target = parts[1];
    println!("CONNECT to {}", target);

    // Skip remaining headers
    loop {
        line.clear();
        reader.read_line(&mut line).await?;
        if line == "\r\n" || line == "\n" {
            break;
        }
    }

    // Connect to target
    let upstream = match TcpStream::connect(target).await {
        Ok(s) => s,
        Err(e) => {
            let msg = format!("HTTP/1.1 502 Bad Gateway\r\n\r\n{}", e);
            writer.write_all(msg.as_bytes()).await?;
            return Ok(());
        }
    };

    // Send success response
    writer.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n").await?;

    // Reunite reader and writer
    let mut client = reader.into_inner().reunite(writer).unwrap();
    let mut upstream = upstream;

    // Tunnel data
    copy_bidirectional(&mut client, &mut upstream).await?;

    Ok(())
}
```

### Testing

```bash
# Start the tunnel
cargo run

# Use curl with CONNECT
curl -x http://localhost:8080 http://httpbin.org/get

# Or with HTTPS (curl handles CONNECT automatically)
curl -x http://localhost:8080 https://httpbin.org/get
```

---

## Part 4 Complete!

You've learned:
- Protocol detection (HTTP/1.1, HTTP/2, TLS)
- HTTP/1.1 request/response parsing
- Building an HTTP codec
- CONNECT-based tunneling

**Next:** [Part 5: Basic L7 HTTP Proxy](../part5/chapter5_1.md)

---

**Previous:** [Chapter 4.3: HTTP Codec](chapter4_3.md)
**Next:** [Part 5: Basic L7 HTTP Proxy](../part5/chapter5_1.md)
