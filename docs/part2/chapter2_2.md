# Chapter 2.2: Bidirectional Proxying

## Learning Objectives

By the end of this chapter, you will:
- Use `tokio::io::copy_bidirectional` for clean proxy code
- Handle connection shutdown properly (half-close)
- Implement timeouts for proxy connections
- Understand error propagation in proxies

## Theory

### The copy_bidirectional Pattern

In Chapter 2.1, we manually implemented bidirectional copying. Tokio provides a built-in function:

```rust
use tokio::io::copy_bidirectional;

let (client_to_server, server_to_client) =
    copy_bidirectional(&mut client, &mut server).await?;
```

This single line replaces ~50 lines of manual split/spawn/join code!

### Half-Close Semantics

TCP connections can be "half-closed" - one direction can close while the other remains open:

```mermaid
sequenceDiagram
    participant Client
    participant Server

    Client->>Server: Data
    Server->>Client: Data
    Client->>Server: FIN (client done sending)
    Note over Client: Client read still open
    Server->>Client: More data
    Server->>Client: FIN (server done sending)
    Note over Client,Server: Connection fully closed
```

**Implications for proxies:**
- When client sends FIN, proxy should forward it to upstream
- Upstream might still send more data
- Proxy must handle each direction independently

### Connection Shutdown

`copy_bidirectional` handles half-close correctly:
1. When one direction gets EOF, it shuts down that direction's write side
2. The other direction continues until it also gets EOF
3. Returns when both directions complete

### Error Handling in Proxies

When one side errors, what happens to the other?

| Scenario | Behavior |
|----------|----------|
| Client read error | Close both directions |
| Upstream read error | Close both directions |
| Client write error | Close both directions |
| Upstream write error | Close both directions |

For most L4 proxies, any error closes the connection. More sophisticated proxies might retry or handle errors differently.

---

## Study: ztunnel's Inbound Proxy

From `ztunnel/src/proxy/inbound.rs` (simplified):

```rust
// ztunnel inbound connection handling
async fn proxy_inbound_to_destination(
    inbound: TcpStream,
    outbound: TcpStream,
) -> Result<()> {
    let (mut ri, mut wi) = inbound.into_split();
    let (mut ro, mut wo) = outbound.into_split();

    let client_to_server = async {
        let res = copy(&mut ri, &mut wo).await;
        wo.shutdown().await?;
        res
    };

    let server_to_client = async {
        let res = copy(&mut ro, &mut wi).await;
        wi.shutdown().await?;
        res
    };

    let (c2s, s2c) = tokio::join!(client_to_server, server_to_client);
    // Handle results...

    Ok(())
}
```

Notice the explicit `shutdown()` calls - this sends FIN to properly close each direction.

---

## Exercise 1: Using copy_bidirectional

### Requirements

Refactor the manual bidirectional proxy to use `copy_bidirectional`:
1. Replace the manual split/spawn/join pattern
2. Log bytes transferred in each direction
3. Handle connection close properly

### Starter Code

```rust
use tokio::io::copy_bidirectional;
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
    // EXERCISE: Connect to upstream

    // EXERCISE: Use copy_bidirectional to proxy data

    // EXERCISE: Log bytes transferred

    Ok(())
}
```

---

## Solution 1: Using copy_bidirectional

```rust
use tokio::io::copy_bidirectional;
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
                eprintln!("[{}] Error: {}", addr, e);
            }
            println!("[{}] Connection closed", addr);
        });
    }
}

async fn handle_connection(mut client: TcpStream) -> std::io::Result<()> {
    // Connect to upstream
    let mut upstream = TcpStream::connect("127.0.0.1:9090").await?;
    println!("Connected to upstream");

    // Proxy data bidirectionally
    // This single call handles everything!
    let (client_to_upstream, upstream_to_client) =
        copy_bidirectional(&mut client, &mut upstream).await?;

    println!(
        "Transfer complete: {} bytes up, {} bytes down",
        client_to_upstream, upstream_to_client
    );

    Ok(())
}
```

Look how clean this is compared to the manual version!

---

## Exercise 2: Connection Timeout

### Requirements

Add timeout handling:
1. 5-second timeout for connecting to upstream
2. 60-second idle timeout (close if no data flows)
3. Log timeout events

### The Challenge

`copy_bidirectional` runs until completion. How do we add an idle timeout?

**Approach**: Use `tokio::select!` to race the copy against a timeout.

---

## Solution 2: Connection Timeout

```rust
use std::time::Duration;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{timeout, Instant};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        println!("[{}] Client connected", addr);

        tokio::spawn(async move {
            match handle_connection(client).await {
                Ok((up, down)) => {
                    println!("[{}] Complete: {} up, {} down", addr, up, down);
                }
                Err(e) => {
                    eprintln!("[{}] Error: {}", addr, e);
                }
            }
        });
    }
}

async fn handle_connection(mut client: TcpStream) -> std::io::Result<(u64, u64)> {
    // Connect with timeout
    let upstream_result = timeout(
        CONNECT_TIMEOUT,
        TcpStream::connect("127.0.0.1:9090"),
    )
    .await;

    let mut upstream = match upstream_result {
        Ok(Ok(stream)) => stream,
        Ok(Err(e)) => {
            eprintln!("Failed to connect to upstream: {}", e);
            return Err(e);
        }
        Err(_) => {
            eprintln!("Upstream connection timeout");
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "upstream connection timeout",
            ));
        }
    };

    println!("Connected to upstream");

    // Proxy with idle timeout
    let result = timeout(IDLE_TIMEOUT, copy_bidirectional(&mut client, &mut upstream)).await;

    match result {
        Ok(Ok((up, down))) => Ok((up, down)),
        Ok(Err(e)) => Err(e),
        Err(_) => {
            eprintln!("Idle timeout - no data for {:?}", IDLE_TIMEOUT);
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "idle timeout",
            ))
        }
    }
}
```

**Note**: This timeout implementation has a limitation - it times out if the entire `copy_bidirectional` takes too long, not if there's no activity. For true idle timeout, you'd need a custom copy implementation that resets a timer on each byte transferred.

---

## Deep Dive: Custom Copy with Metrics

Sometimes you need more control than `copy_bidirectional` provides. Here's a pattern with per-direction metrics and activity tracking:

```rust
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio::sync::watch;

struct CopyMetrics {
    bytes_transferred: u64,
    last_activity: Instant,
}

async fn copy_with_metrics<R, W>(
    mut reader: R,
    mut writer: W,
    activity_tx: watch::Sender<Instant>,
) -> std::io::Result<u64>
where
    R: AsyncReadExt + Unpin,
    W: AsyncWriteExt + Unpin,
{
    let mut total = 0u64;
    let mut buffer = [0u8; 8192];

    loop {
        let n = reader.read(&mut buffer).await?;
        if n == 0 {
            break;
        }

        writer.write_all(&buffer[..n]).await?;
        total += n as u64;

        // Notify activity
        let _ = activity_tx.send(Instant::now());
    }

    Ok(total)
}

async fn proxy_with_idle_timeout(
    client: TcpStream,
    upstream: TcpStream,
    idle_timeout: Duration,
) -> std::io::Result<(u64, u64)> {
    let (client_read, client_write) = client.into_split();
    let (upstream_read, upstream_write) = upstream.into_split();

    let (activity_tx, mut activity_rx) = watch::channel(Instant::now());
    let activity_tx2 = activity_tx.clone();

    let c2u = tokio::spawn(async move {
        copy_with_metrics(client_read, upstream_write, activity_tx).await
    });

    let u2c = tokio::spawn(async move {
        copy_with_metrics(upstream_read, client_write, activity_tx2).await
    });

    // Idle timeout monitor
    let timeout_monitor = async {
        loop {
            let last = *activity_rx.borrow();
            if last.elapsed() > idle_timeout {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "idle timeout",
                ));
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    };

    tokio::select! {
        result = async { tokio::try_join!(c2u, u2c) } => {
            let (c2u_res, u2c_res) = result?;
            Ok((c2u_res?, u2c_res?))
        }
        err = timeout_monitor => {
            Err(err)
        }
    }
}
```

---

## Error Handling Strategies

### Connection Refused

When upstream is unavailable:

```rust
async fn handle_connection(mut client: TcpStream) -> std::io::Result<()> {
    let upstream = match TcpStream::connect("127.0.0.1:9090").await {
        Ok(s) => s,
        Err(e) => {
            // Inform client before closing
            let msg = format!("Upstream unavailable: {}\n", e);
            let _ = client.write_all(msg.as_bytes()).await;
            return Err(e);
        }
    };

    // ... proxy logic
}
```

### Logging for Debugging

Good logging helps debug proxy issues:

```rust
use tracing::{debug, error, info, warn, instrument};

#[instrument(skip(client), fields(client_addr = %client.peer_addr().unwrap()))]
async fn handle_connection(mut client: TcpStream) -> std::io::Result<()> {
    debug!("Connecting to upstream");

    let mut upstream = TcpStream::connect("127.0.0.1:9090").await?;
    info!("Upstream connected");

    let result = copy_bidirectional(&mut client, &mut upstream).await;

    match &result {
        Ok((up, down)) => info!(bytes_up = up, bytes_down = down, "Transfer complete"),
        Err(e) => warn!(error = %e, "Transfer failed"),
    }

    result.map(|_| ())
}
```

---

## Reflection: Proxy Performance

### Buffer Sizes

The default buffer in `copy_bidirectional` is 8KB. For high-throughput scenarios:

```rust
// Custom buffer size (not directly possible with copy_bidirectional)
// For control, use tokio::io::copy with BufReader/BufWriter:
use tokio::io::{BufReader, BufWriter};

let client_read = BufReader::with_capacity(64 * 1024, client_read);
let upstream_write = BufWriter::with_capacity(64 * 1024, upstream_write);
```

### Zero-Copy Considerations

For maximum performance, Linux supports `splice()` for zero-copy between file descriptors. Tokio doesn't expose this directly, but specialized proxy libraries might.

---

## Exercises for Further Practice

1. **Retry logic**: If upstream connection fails, retry 3 times with exponential backoff

2. **Connection pooling preparation**: Instead of connecting per-request, accept upstream as a parameter

3. **Bandwidth limiting**: Add a rate limiter to restrict throughput

4. **Protocol detection**: Before proxying, peek at the first few bytes to detect HTTP

5. **Metrics collection**: Track min/max/avg request duration across connections

---

## Summary

- `copy_bidirectional` provides clean, efficient bidirectional copying
- Handle connection and idle timeouts for production robustness
- Half-close semantics allow one direction to close while other continues
- Custom copy implementations give more control over metrics and behavior
- Next: Adding configuration for flexible upstream selection

---

**Previous:** [Chapter 2.1: TCP Forwarding](chapter2_1.md)
**Next:** [Chapter 2.3: Configuration](chapter2_3.md)
