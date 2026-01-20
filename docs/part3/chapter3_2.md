# Chapter 3.2: Timeouts and Error Handling

## Learning Objectives

By the end of this chapter, you will:
- Implement connect, read, write, and idle timeouts
- Create proper error types with `thiserror`
- Implement retry logic with exponential backoff
- Handle errors gracefully without crashing
- Understand Envoy's timeout configuration model

## Theory

### Why Timeouts Matter

Without timeouts, a proxy can:
- Hang forever on unresponsive upstreams
- Exhaust connection pool waiting for responses
- Keep connections open indefinitely
- Fail to detect network partitions

### Types of Timeouts

```mermaid
sequenceDiagram
    participant Client
    participant Proxy
    participant Upstream

    Note over Proxy,Upstream: Connect Timeout
    Proxy->>Upstream: TCP SYN
    Note over Proxy: Wait max N seconds for SYN-ACK

    Note over Proxy,Upstream: Read Timeout
    Proxy->>Upstream: Request data
    Note over Proxy: Wait max N seconds for response

    Note over Proxy,Upstream: Write Timeout
    Proxy->>Upstream: Large data chunk
    Note over Proxy: Wait max N seconds for ACK

    Note over Client,Proxy: Idle Timeout
    Note over Proxy: Close if no activity for N seconds

    Note over Proxy,Upstream: Request Timeout
    Note over Proxy: Total time for entire request/response
```

| Timeout | Purpose | Typical Value |
|---------|---------|---------------|
| **Connect** | Time to establish TCP connection | 3-10 seconds |
| **Read** | Time waiting for data chunk | 30-120 seconds |
| **Write** | Time to send data chunk | 30-120 seconds |
| **Idle** | Time with no activity | 60-300 seconds |
| **Request** | Total request lifetime | 60-300 seconds |

### Error Categories

| Category | Examples | Recovery |
|----------|----------|----------|
| **Transient** | Network blip, temporary overload | Retry |
| **Permanent** | Invalid config, auth failure | Don't retry |
| **Resource** | Pool exhausted, OOM | Backpressure |
| **Client** | Invalid request, disconnect | Log and continue |

---

## Custom Error Types with thiserror

### Why Custom Errors?

Standard `std::io::Error` is too generic. We want:
- Specific error variants for different failures
- Context about what operation failed
- Ability to match on error types

### Using thiserror

```rust
use thiserror::Error;

#[derive(Error, Debug)]
pub enum ProxyError {
    #[error("failed to connect to upstream: {0}")]
    ConnectError(#[source] std::io::Error),

    #[error("connect timeout after {0:?}")]
    ConnectTimeout(std::time::Duration),

    #[error("read timeout after {0:?}")]
    ReadTimeout(std::time::Duration),

    #[error("upstream closed connection")]
    UpstreamClosed,

    #[error("client closed connection")]
    ClientClosed,

    #[error("pool exhausted, max connections: {0}")]
    PoolExhausted(usize),

    #[error("configuration error: {0}")]
    Config(String),
}
```

---

## Exercise 1: Comprehensive Timeouts

### Requirements

Add all timeout types to the proxy:
1. Connect timeout: 5 seconds
2. Overall request timeout: 60 seconds
3. Idle timeout: 30 seconds
4. Proper error messages for each timeout type

### Starter Code

```rust
use std::time::Duration;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;

    loop {
        let (client, addr) = listener.accept().await?;
        tokio::spawn(async move {
            // EXERCISE: Add timeout handling
            handle_connection(client).await;
        });
    }
}

async fn handle_connection(client: TcpStream) {
    // EXERCISE: Implement with timeouts
}
```

---

## Solution 1: Comprehensive Timeouts

```rust
use std::time::Duration;
use thiserror::Error;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Error, Debug)]
pub enum ProxyError {
    #[error("connect timeout after {0:?}")]
    ConnectTimeout(Duration),

    #[error("connect failed: {0}")]
    ConnectFailed(#[source] std::io::Error),

    #[error("request timeout after {0:?}")]
    RequestTimeout(Duration),

    #[error("proxy error: {0}")]
    ProxyFailed(#[source] std::io::Error),
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");
    println!(
        "Timeouts: connect={}s, request={}s",
        CONNECT_TIMEOUT.as_secs(),
        REQUEST_TIMEOUT.as_secs()
    );

    loop {
        let (client, addr) = listener.accept().await?;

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

async fn handle_connection(mut client: TcpStream) -> Result<(u64, u64), ProxyError> {
    // Connect with timeout
    let upstream = match timeout(
        CONNECT_TIMEOUT,
        TcpStream::connect("127.0.0.1:9090"),
    )
    .await
    {
        Ok(Ok(stream)) => stream,
        Ok(Err(e)) => return Err(ProxyError::ConnectFailed(e)),
        Err(_) => return Err(ProxyError::ConnectTimeout(CONNECT_TIMEOUT)),
    };

    let mut upstream = upstream;

    // Proxy with request timeout
    match timeout(REQUEST_TIMEOUT, copy_bidirectional(&mut client, &mut upstream)).await {
        Ok(Ok((up, down))) => Ok((up, down)),
        Ok(Err(e)) => Err(ProxyError::ProxyFailed(e)),
        Err(_) => Err(ProxyError::RequestTimeout(REQUEST_TIMEOUT)),
    }
}
```

---

## Exercise 2: Retry with Exponential Backoff

### Requirements

Implement retry logic for transient failures:
1. Retry up to 3 times on connect failure
2. Use exponential backoff: 100ms, 200ms, 400ms
3. Add jitter to prevent thundering herd
4. Don't retry on timeout (considered permanent)

### Exponential Backoff Formula

```
delay = base_delay * 2^attempt + random_jitter
```

---

## Solution 2: Retry with Exponential Backoff

```rust
use rand::Rng;
use std::time::Duration;
use thiserror::Error;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const BASE_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_RETRIES: u32 = 3;

#[derive(Error, Debug)]
pub enum ProxyError {
    #[error("connect failed after {attempts} attempts: {source}")]
    ConnectFailed {
        attempts: u32,
        #[source]
        source: std::io::Error,
    },

    #[error("connect timeout")]
    ConnectTimeout,

    #[error("proxy error: {0}")]
    ProxyFailed(#[source] std::io::Error),
}

async fn connect_with_retry(addr: &str) -> Result<TcpStream, ProxyError> {
    let mut last_error = None;

    for attempt in 0..MAX_RETRIES {
        if attempt > 0 {
            // Exponential backoff with jitter
            let base_delay = BASE_RETRY_DELAY * 2u32.pow(attempt - 1);
            let jitter = rand::thread_rng().gen_range(0..50);
            let delay = base_delay + Duration::from_millis(jitter);

            println!("Retry {} after {:?}", attempt, delay);
            sleep(delay).await;
        }

        match timeout(CONNECT_TIMEOUT, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => {
                if attempt > 0 {
                    println!("Connected after {} retries", attempt);
                }
                return Ok(stream);
            }
            Ok(Err(e)) => {
                println!("Connect attempt {} failed: {}", attempt + 1, e);
                last_error = Some(e);
                // Continue to retry
            }
            Err(_) => {
                // Timeout - don't retry
                return Err(ProxyError::ConnectTimeout);
            }
        }
    }

    Err(ProxyError::ConnectFailed {
        attempts: MAX_RETRIES,
        source: last_error.unwrap(),
    })
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy with retry listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;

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

async fn handle_connection(mut client: TcpStream) -> Result<(u64, u64), ProxyError> {
    let mut upstream = connect_with_retry("127.0.0.1:9090").await?;

    copy_bidirectional(&mut client, &mut upstream)
        .await
        .map_err(ProxyError::ProxyFailed)
}
```

Add to `Cargo.toml`:
```toml
[dependencies]
rand = "0.8"
thiserror = "1"
```

---

## Deep Dive: Error Context with anyhow

For applications (not libraries), `anyhow` provides convenient error handling:

```rust
use anyhow::{Context, Result};

async fn handle_connection(client: TcpStream) -> Result<()> {
    let upstream = TcpStream::connect("127.0.0.1:9090")
        .await
        .context("failed to connect to upstream")?;

    copy_bidirectional(&mut client, &mut upstream)
        .await
        .context("proxy copy failed")?;

    Ok(())
}
```

**When to use each:**
- `thiserror`: Libraries, when callers need to match error variants
- `anyhow`: Applications, when you just need to propagate and log errors

---

## Reflection: Envoy's Timeout Model

Envoy has extensive timeout configuration:

```yaml
clusters:
  - name: my_cluster
    connect_timeout: 5s

    # Per-route timeouts
    routes:
      - match: { prefix: "/" }
        route:
          timeout: 60s
          idle_timeout: 300s

          retry_policy:
            retry_on: "connect-failure,reset"
            num_retries: 3
            per_try_timeout: 10s
            retry_back_off:
              base_interval: 0.1s
              max_interval: 1s
```

**Key Envoy timeout concepts:**
- `connect_timeout`: Per-connection establishment
- `timeout`: Total request time
- `idle_timeout`: Close on inactivity
- `per_try_timeout`: Each retry attempt
- Timeouts cascade: request > per_try > connect

---

## Error Handling Strategies

### Fail Fast

For permanent errors, fail immediately:

```rust
if upstream_addr.is_empty() {
    return Err(ProxyError::Config("empty upstream address".into()));
}
```

### Graceful Degradation

For non-critical errors, continue with reduced functionality:

```rust
match collect_metrics().await {
    Ok(metrics) => send_metrics(metrics).await,
    Err(e) => {
        // Log but don't fail the request
        warn!("Failed to collect metrics: {}", e);
    }
}
```

### Circuit Breaker (Preview)

We'll implement this in Chapter 3.9, but the concept:

```rust
if failure_count > threshold {
    // Stop trying for a while
    return Err(ProxyError::CircuitOpen);
}
```

---

## Exercises for Further Practice

1. **Per-upstream timeouts**: Different timeouts for different upstreams

2. **Timeout metrics**: Count timeout occurrences by type

3. **Retry on specific errors**: Only retry on ECONNREFUSED, not ECONNRESET

4. **Hedged requests**: Send to backup upstream if primary is slow

5. **Deadline propagation**: Pass remaining time budget to upstream

---

## Summary

- Multiple timeout types protect against different failure modes
- `thiserror` creates ergonomic, matchable error types
- `anyhow` simplifies error propagation in applications
- Retry with exponential backoff handles transient failures
- Add jitter to prevent synchronized retries
- Next: Structured logging with tracing

---

**Previous:** [Chapter 3.1: Connection Pooling](chapter3_1.md)
**Next:** [Chapter 3.3: Observability - Logging](chapter3_3.md)
