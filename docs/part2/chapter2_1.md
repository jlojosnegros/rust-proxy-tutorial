# Chapter 2.1: TCP Forwarding

## Learning Objectives

By the end of this chapter, you will:
- Understand what an L4 proxy is and how it differs from L7
- Forward TCP connections from client to upstream server
- Implement unidirectional data copying
- Understand the basic proxy data path

## Theory

### What is an L4 Proxy?

An **L4 (Layer 4) proxy** operates at the transport layer of the OSI model. It forwards TCP or UDP connections without understanding the application protocol.

```mermaid
flowchart LR
    subgraph "L4 Proxy"
        P[Proxy]
    end

    C[Client] -->|TCP Connection| P
    P -->|TCP Connection| U[Upstream]

    style P fill:#f9f,stroke:#333
```

**Key Characteristics:**
- Sees only bytes, not application messages
- Works with any TCP-based protocol (HTTP, MySQL, Redis, SSH...)
- Lower overhead than L7 (no parsing)
- Can't make routing decisions based on content

### L4 vs L7 Proxies

| Feature | L4 Proxy | L7 Proxy |
|---------|----------|----------|
| **Layer** | Transport (TCP/UDP) | Application (HTTP, gRPC) |
| **Protocol awareness** | None | Full |
| **Routing** | By port, IP | By host, path, headers |
| **Content inspection** | No | Yes |
| **Header modification** | No | Yes |
| **Overhead** | Lower | Higher |
| **Examples** | ztunnel, HAProxy (TCP mode) | Envoy, nginx, HAProxy (HTTP mode) |

### The Proxy Data Path

```mermaid
sequenceDiagram
    participant Client
    participant Proxy
    participant Upstream

    Client->>Proxy: Connect
    Proxy->>Upstream: Connect
    Note over Proxy: Two connections now exist

    Client->>Proxy: Data
    Proxy->>Upstream: Forward data
    Upstream->>Proxy: Response
    Proxy->>Client: Forward response

    Client->>Proxy: Close
    Proxy->>Upstream: Close
```

**The proxy manages TWO connections:**
1. Client → Proxy (downstream/inbound)
2. Proxy → Upstream (upstream/outbound)

Data flows in both directions, and the proxy's job is to copy bytes between them.

### Connection Lifecycle

1. **Accept**: Proxy accepts connection from client
2. **Connect**: Proxy connects to upstream server
3. **Copy**: Proxy copies data bidirectionally
4. **Close**: When either side closes, proxy cleans up both connections

---

## Study: ztunnel's Copy Pattern

ztunnel implements TCP proxying in `src/copy.rs`. Here's the simplified pattern:

```rust
// From ztunnel (simplified)
pub async fn copy_bidirectional<A, B>(
    client: &mut A,
    server: &mut B,
) -> io::Result<(u64, u64)>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    // Split into read/write halves
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let (mut server_read, mut server_write) = tokio::io::split(server);

    // Copy in both directions concurrently
    let client_to_server = tokio::io::copy(&mut client_read, &mut server_write);
    let server_to_client = tokio::io::copy(&mut server_read, &mut client_write);

    // Wait for both to complete
    let (c2s, s2c) = tokio::try_join!(client_to_server, server_to_client)?;

    Ok((c2s, s2c))
}
```

This is the core pattern: split, copy both directions, join.

---

## Exercise 1: Simple Forwarder (One Direction)

### Requirements

Build a proxy that forwards data from client to upstream:
1. Listen on port 8080
2. Connect to upstream at 127.0.0.1:9090
3. Forward data from client → upstream only
4. Close when client disconnects

### Testing Setup

You'll need an upstream server. Use netcat:

```bash
# Terminal 1: Start "upstream" server
nc -l 9090

# Terminal 2: Start your proxy
cargo run

# Terminal 3: Connect as client
nc localhost 8080
# Type messages - they should appear in Terminal 1
```

### Starter Code

```rust
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        println!("Client connected: {}", addr);

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client).await {
                eprintln!("Error: {}", e);
            }
        });
    }
}

async fn handle_connection(mut client: TcpStream) -> std::io::Result<()> {
    // EXERCISE: Connect to upstream at 127.0.0.1:9090

    // EXERCISE: Forward data from client to upstream

    Ok(())
}
```

---

## Solution 1: Simple Forwarder (One Direction)

```rust
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        println!("Client connected: {}", addr);

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client).await {
                eprintln!("Error: {}", e);
            }
        });
    }
}

async fn handle_connection(mut client: TcpStream) -> std::io::Result<()> {
    // Connect to upstream server
    let mut upstream = TcpStream::connect("127.0.0.1:9090").await?;
    println!("Connected to upstream");

    let mut buffer = [0u8; 4096];

    // Forward data from client to upstream
    loop {
        let bytes_read = client.read(&mut buffer).await?;

        if bytes_read == 0 {
            println!("Client disconnected");
            break;
        }

        println!("Forwarding {} bytes to upstream", bytes_read);
        upstream.write_all(&buffer[..bytes_read]).await?;
    }

    Ok(())
}
```

**Problem**: This only forwards data in one direction! The client can't receive responses from the upstream.

---

## Exercise 2: Add Reverse Direction

### Requirements

Extend the proxy to also forward upstream → client:
1. Forward client → upstream (as before)
2. Also forward upstream → client
3. Both directions should work simultaneously

### The Challenge

We can't just add another loop - we need to copy in both directions **at the same time**. This requires concurrent reading from both sockets.

### Hint

Use `tokio::spawn` to run two copy tasks concurrently, or use `tokio::select!` to multiplex reads.

---

## Solution 2: Add Reverse Direction (Using spawn)

```rust
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        println!("Client connected: {}", addr);

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client).await {
                eprintln!("Error: {}", e);
            }
        });
    }
}

async fn handle_connection(client: TcpStream) -> std::io::Result<()> {
    // Connect to upstream server
    let upstream = TcpStream::connect("127.0.0.1:9090").await?;
    println!("Connected to upstream");

    // Split both connections into read and write halves
    let (mut client_read, mut client_write) = client.into_split();
    let (mut upstream_read, mut upstream_write) = upstream.into_split();

    // Spawn task for client -> upstream
    let c2u = tokio::spawn(async move {
        let mut buffer = [0u8; 4096];
        loop {
            let n = match client_read.read(&mut buffer).await {
                Ok(0) => break,
                Ok(n) => n,
                Err(_) => break,
            };
            if upstream_write.write_all(&buffer[..n]).await.is_err() {
                break;
            }
        }
    });

    // Spawn task for upstream -> client
    let u2c = tokio::spawn(async move {
        let mut buffer = [0u8; 4096];
        loop {
            let n = match upstream_read.read(&mut buffer).await {
                Ok(0) => break,
                Ok(n) => n,
                Err(_) => break,
            };
            if client_write.write_all(&buffer[..n]).await.is_err() {
                break;
            }
        }
    });

    // Wait for both directions to complete
    let _ = tokio::join!(c2u, u2c);
    println!("Connection closed");

    Ok(())
}
```

This works, but it's verbose. In the next chapter, we'll learn about `tokio::io::copy_bidirectional` which does this elegantly.

---

## Deep Dive: Split vs Borrow

### Why Split?

We need to read from one socket while writing to another. With a single `TcpStream`, we'd need `&mut` for both read and write, but Rust only allows one `&mut` at a time.

**Solutions:**

1. **`split()`**: Creates owned read/write halves (requires `Arc` internally)
2. **`tokio::io::copy()`**: Works with references, handles borrowing correctly
3. **Manual with `select!`**: More control, more complexity

### The Efficient Way

For simple forwarding, `tokio::io::copy` is optimal:

```rust
// Instead of manual loops:
tokio::io::copy(&mut reader, &mut writer).await?;
```

This uses an internal buffer and efficient I/O operations.

---

## Reflection: Envoy's Connection Model

### How Envoy Handles Connections

Envoy's approach is more sophisticated:

1. **Listener**: Accepts TCP connections
2. **Filter Chain**: Processes connection through filters
3. **Cluster Manager**: Selects upstream
4. **Connection Pool**: Reuses upstream connections
5. **Copy**: Bidirectional data transfer

For a simple L4 proxy, we're implementing steps 1 and 5.

### ztunnel's Approach

ztunnel is simpler (L4 only):
1. Accept connection
2. Determine destination (from TPROXY or headers)
3. Connect to upstream
4. Bidirectional copy

We're building exactly this pattern!

---

## Logging Bytes Transferred

Add metrics to track data flow:

```rust
async fn handle_connection(client: TcpStream) -> std::io::Result<()> {
    let upstream = TcpStream::connect("127.0.0.1:9090").await?;

    let (mut cr, mut cw) = client.into_split();
    let (mut ur, mut uw) = upstream.into_split();

    let c2u = tokio::spawn(async move {
        let mut total = 0usize;
        let mut buffer = [0u8; 4096];
        loop {
            let n = match cr.read(&mut buffer).await {
                Ok(0) => break,
                Ok(n) => n,
                Err(_) => break,
            };
            total += n;
            if uw.write_all(&buffer[..n]).await.is_err() {
                break;
            }
        }
        total
    });

    let u2c = tokio::spawn(async move {
        let mut total = 0usize;
        let mut buffer = [0u8; 4096];
        loop {
            let n = match ur.read(&mut buffer).await {
                Ok(0) => break,
                Ok(n) => n,
                Err(_) => break,
            };
            total += n;
            if cw.write_all(&buffer[..n]).await.is_err() {
                break;
            }
        }
        total
    });

    let (c2u_bytes, u2c_bytes) = tokio::join!(c2u, u2c);
    println!(
        "Connection closed. Client->Upstream: {} bytes, Upstream->Client: {} bytes",
        c2u_bytes.unwrap_or(0),
        u2c_bytes.unwrap_or(0)
    );

    Ok(())
}
```

---

## Exercises for Further Practice

1. **Connection timeout**: Add a 5-second timeout for connecting to upstream

2. **Multiple upstreams**: Accept upstream address as command-line argument

3. **Connection refused handling**: Gracefully handle when upstream is unavailable

4. **Idle timeout**: Close connection if no data flows for 30 seconds

5. **Max connections**: Limit to 100 concurrent connections

---

## Summary

- L4 proxies forward TCP bytes without understanding the protocol
- A proxy manages two connections: client and upstream
- Data must flow in both directions simultaneously
- `split()` allows concurrent read/write on a socket
- Next: Using `copy_bidirectional` for cleaner code

---

**Previous:** [Part 1 Milestone](../part1/milestone1.md)
**Next:** [Chapter 2.2: Bidirectional Proxying](chapter2_2.md)
