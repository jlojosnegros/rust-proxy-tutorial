# Chapter 3.3: Observability - Logging

## Learning Objectives

By the end of this chapter, you will:
- Use structured logging with the `tracing` crate
- Add request correlation IDs (trace IDs)
- Configure log levels and filtering
- Output JSON logs for production
- Understand how ztunnel and Envoy approach logging

## Theory

### Why Structured Logging?

Traditional logging:
```
[2024-01-15 10:30:45] INFO: Client connected from 192.168.1.1:54321
[2024-01-15 10:30:45] INFO: Transferred 1234 bytes
[2024-01-15 10:30:46] ERROR: Connection failed: timeout
```

Problems:
- Hard to parse programmatically
- No correlation between related log lines
- Can't easily filter or aggregate

Structured logging:
```json
{"timestamp":"2024-01-15T10:30:45Z","level":"INFO","target":"proxy","message":"Client connected","client_addr":"192.168.1.1:54321","request_id":"abc123"}
{"timestamp":"2024-01-15T10:30:45Z","level":"INFO","target":"proxy","message":"Transfer complete","bytes":1234,"request_id":"abc123"}
{"timestamp":"2024-01-15T10:30:46Z","level":"ERROR","target":"proxy","message":"Connection failed","error":"timeout","request_id":"abc123"}
```

Benefits:
- Machine-parseable (JSON)
- Correlated via request_id
- Easy to filter: `jq 'select(.level=="ERROR")'`

### The tracing Ecosystem

```mermaid
graph TD
    A[tracing] -->|macros| B[info!, debug!, error!]
    A -->|spans| C[#[instrument]]
    A -->|subscriber| D[tracing-subscriber]
    D -->|formatting| E[fmt layer]
    D -->|filtering| F[EnvFilter]
    D -->|output| G[JSON / Pretty]
```

**Key concepts:**
- **Span**: A period of time with context (like a request)
- **Event**: A single log message within a span
- **Subscriber**: Collects and processes spans/events
- **Layer**: Composable subscriber components

### Log Levels

| Level | Use Case |
|-------|----------|
| `ERROR` | Something failed that shouldn't |
| `WARN` | Unusual but handled situation |
| `INFO` | High-level operational events |
| `DEBUG` | Detailed debugging information |
| `TRACE` | Very verbose, per-packet level |

---

## Exercise 1: Basic Structured Logging

### Requirements

Add tracing to the proxy:
1. Log connection lifecycle (connect, disconnect)
2. Log bytes transferred
3. Log errors with context
4. Support log level filtering via environment variable

### Dependencies

```toml
[dependencies]
tokio = { version = "1", features = ["full"] }
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
```

---

## Solution 1: Basic Structured Logging

```rust
use std::time::Duration;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tracing::{debug, error, info, instrument, warn, Level};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // Initialize tracing subscriber with env filter
    tracing_subscriber::registry()
        .with(fmt::layer())
        .with(
            EnvFilter::from_default_env()
                .add_directive(Level::INFO.into()),
        )
        .init();

    info!("Proxy starting");

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    info!(addr = "127.0.0.1:8080", "Listening");

    loop {
        let (client, addr) = listener.accept().await?;
        let addr_str = addr.to_string();

        info!(client_addr = %addr, "Client connected");

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client, &addr_str).await {
                error!(client_addr = %addr_str, error = %e, "Connection failed");
            }
        });
    }
}

#[instrument(skip(client), fields(client_addr = %addr))]
async fn handle_connection(mut client: TcpStream, addr: &str) -> std::io::Result<()> {
    debug!("Connecting to upstream");

    let upstream_result = timeout(
        CONNECT_TIMEOUT,
        TcpStream::connect("127.0.0.1:9090"),
    )
    .await;

    let mut upstream = match upstream_result {
        Ok(Ok(stream)) => {
            debug!("Upstream connected");
            stream
        }
        Ok(Err(e)) => {
            error!(error = %e, "Upstream connection failed");
            return Err(e);
        }
        Err(_) => {
            warn!(timeout_secs = CONNECT_TIMEOUT.as_secs(), "Upstream connection timeout");
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "connect timeout",
            ));
        }
    };

    match copy_bidirectional(&mut client, &mut upstream).await {
        Ok((up, down)) => {
            info!(bytes_up = up, bytes_down = down, "Transfer complete");
            Ok(())
        }
        Err(e) => {
            debug!(error = %e, "Transfer error");
            Err(e)
        }
    }
}
```

### Running with Different Log Levels

```bash
# Default (INFO)
cargo run

# Debug level
RUST_LOG=debug cargo run

# Only errors
RUST_LOG=error cargo run

# Per-module filtering
RUST_LOG=proxy=debug,tokio=warn cargo run
```

---

## Exercise 2: Request Correlation IDs

### Requirements

Add request tracking:
1. Generate unique ID for each request
2. Include ID in all log messages for that request
3. Make ID available for response headers (future use)

---

## Solution 2: Request Correlation IDs

```rust
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tracing::{debug, error, info, info_span, warn, Instrument, Level};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

static REQUEST_COUNTER: AtomicU64 = AtomicU64::new(0);

fn generate_request_id() -> String {
    let count = REQUEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("req-{:08x}", count)
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    tracing_subscriber::registry()
        .with(fmt::layer().with_target(true))
        .with(EnvFilter::from_default_env().add_directive(Level::INFO.into()))
        .init();

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    info!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;

        // Generate unique request ID
        let request_id = generate_request_id();

        // Create span with request context
        let span = info_span!(
            "request",
            request_id = %request_id,
            client_addr = %addr,
        );

        tokio::spawn(
            async move {
                info!("Request started");

                if let Err(e) = handle_connection(client).await {
                    error!(error = %e, "Request failed");
                } else {
                    info!("Request completed");
                }
            }
            .instrument(span),
        );
    }
}

async fn handle_connection(mut client: TcpStream) -> std::io::Result<()> {
    debug!("Connecting to upstream");

    let mut upstream = timeout(
        Duration::from_secs(5),
        TcpStream::connect("127.0.0.1:9090"),
    )
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "timeout"))??;

    debug!("Upstream connected");

    let (up, down) = copy_bidirectional(&mut client, &mut upstream).await?;
    info!(bytes_up = up, bytes_down = down, "Transfer complete");

    Ok(())
}
```

### Output Example

```
2024-01-15T10:30:45.123Z  INFO request{request_id=req-00000001 client_addr=127.0.0.1:54321}: proxy: Request started
2024-01-15T10:30:45.124Z DEBUG request{request_id=req-00000001 client_addr=127.0.0.1:54321}: proxy: Connecting to upstream
2024-01-15T10:30:45.125Z DEBUG request{request_id=req-00000001 client_addr=127.0.0.1:54321}: proxy: Upstream connected
2024-01-15T10:30:45.200Z  INFO request{request_id=req-00000001 client_addr=127.0.0.1:54321}: proxy: Transfer complete bytes_up=100 bytes_down=200
2024-01-15T10:30:45.201Z  INFO request{request_id=req-00000001 client_addr=127.0.0.1:54321}: proxy: Request completed
```

All logs for the same request share the `request_id` for easy correlation.

---

## Deep Dive: JSON Logging

For production, output JSON for log aggregation systems:

```rust
use tracing_subscriber::fmt::format::JsonFields;

tracing_subscriber::registry()
    .with(
        fmt::layer()
            .json()
            .with_current_span(true)
            .with_span_list(true),
    )
    .with(EnvFilter::from_default_env())
    .init();
```

Output:
```json
{
  "timestamp": "2024-01-15T10:30:45.123456Z",
  "level": "INFO",
  "target": "proxy",
  "message": "Transfer complete",
  "bytes_up": 100,
  "bytes_down": 200,
  "span": {
    "request_id": "req-00000001",
    "client_addr": "127.0.0.1:54321"
  }
}
```

---

## Reflection: ztunnel's Logging

ztunnel uses tracing extensively. From `src/telemetry.rs`:

```rust
// ztunnel logging pattern
pub fn setup_logging() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::registry()
        .with(fmt::layer())
        .with(filter)
        .init();
}
```

Key patterns in ztunnel:
- Request ID propagation through HBONE headers
- Workload identity in span context
- Structured fields for metrics correlation

---

## Exercises for Further Practice

1. **Log to file**: Add a file output layer alongside stdout

2. **Log sampling**: Only log 1% of successful requests, 100% of errors

3. **Latency logging**: Log request duration in milliseconds

4. **Distributed tracing**: Propagate trace IDs via headers (OpenTelemetry)

5. **Log rotation**: Implement or integrate log file rotation

---

## Summary

- `tracing` provides structured, spans-based logging
- Spans group related events with shared context
- `#[instrument]` automatically creates spans for functions
- EnvFilter allows runtime log level control
- JSON output enables log aggregation
- Request IDs correlate logs across a request lifecycle
- Next: Prometheus metrics for quantitative observability

---

**Previous:** [Chapter 3.2: Timeouts and Error Handling](chapter3_2.md)
**Next:** [Chapter 3.4: Observability - Metrics](chapter3_4.md)
