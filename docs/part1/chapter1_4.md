# Chapter 1.4: Graceful Shutdown

## Learning Objectives

By the end of this chapter, you will:
- Understand why graceful shutdown matters in production
- Know how to handle Unix signals (SIGTERM, SIGINT) in Rust
- Use `CancellationToken` for cooperative cancellation
- Implement connection draining
- Understand Kubernetes pod lifecycle and its implications

## Theory

### Why Graceful Shutdown Matters

When a server receives a shutdown signal, it can:

**Immediate shutdown (bad):**
```
SIGTERM received → exit(0)
Result: All connections dropped mid-request
```

**Graceful shutdown (good):**
```
SIGTERM received → stop accepting new connections
                 → wait for existing connections to finish
                 → exit(0)
Result: Clean completion for in-flight requests
```

### Kubernetes Pod Lifecycle

In Kubernetes environments (like Istio with ztunnel), graceful shutdown is critical:

```mermaid
sequenceDiagram
    participant K8s as Kubernetes
    participant Pod
    participant Proxy
    participant Connections

    K8s->>Pod: Delete pod
    Pod->>Proxy: SIGTERM
    Note over Proxy: Stop accepting new connections
    Note over Proxy: Start drain timer (30s default)
    Proxy->>Connections: Continue serving existing
    Connections-->>Proxy: Requests complete
    Note over Proxy: All connections drained
    Proxy->>Pod: exit(0)
    Pod->>K8s: Terminated
```

If the proxy doesn't shut down gracefully, Kubernetes sends SIGKILL after the grace period (typically 30 seconds), forcibly killing all connections.

### Unix Signals

| Signal | Number | Default Action | Common Use |
|--------|--------|----------------|------------|
| SIGINT | 2 | Terminate | Ctrl+C in terminal |
| SIGTERM | 15 | Terminate | Graceful shutdown request |
| SIGKILL | 9 | Force kill | Cannot be caught or ignored |
| SIGHUP | 1 | Terminate | Reload config (by convention) |

In Rust, we handle signals with `tokio::signal`:

```rust
use tokio::signal;

async fn wait_for_shutdown() {
    let ctrl_c = async {
        signal::ctrl_c().await.expect("failed to listen for ctrl+c");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => println!("Received Ctrl+C"),
        _ = terminate => println!("Received SIGTERM"),
    }
}
```

### CancellationToken: Cooperative Cancellation

`tokio_util::sync::CancellationToken` provides a way to signal cancellation across tasks:

```rust
use tokio_util::sync::CancellationToken;

let token = CancellationToken::new();

// Clone for each task that should be cancellable
let task_token = token.clone();
tokio::spawn(async move {
    loop {
        tokio::select! {
            // Normal work
            result = do_work() => handle_result(result),
            // Cancellation requested
            _ = task_token.cancelled() => {
                println!("Shutting down...");
                break;
            }
        }
    }
});

// Later, signal all tasks to stop
token.cancel();
```

### Draining Connections

"Draining" means:
1. Stop accepting new connections
2. Let existing connections complete their current requests
3. Close connections that have been idle too long
4. Wait (with timeout) for all connections to finish

---

## Study: ztunnel's Connection Manager

ztunnel implements sophisticated draining in `src/proxy/connection_manager.rs`:

```rust
// Simplified from ztunnel
pub struct ConnectionManager {
    connections: RwLock<HashMap<ConnectionId, ConnectionHandle>>,
    drain_tx: watch::Sender<DrainState>,
}

impl ConnectionManager {
    pub async fn drain(&self) {
        // Signal all connections to stop accepting new requests
        self.drain_tx.send(DrainState::Draining).unwrap();

        // Wait for connections to finish (with timeout)
        let deadline = Instant::now() + Duration::from_secs(30);

        loop {
            let count = self.connections.read().await.len();
            if count == 0 {
                break;
            }

            if Instant::now() > deadline {
                warn!("Drain timeout, {} connections remaining", count);
                break;
            }

            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}
```

---

## Exercise 1: Signal Handler

### Requirements

Add signal handling to the echo server:
1. Listen for SIGTERM and SIGINT (Ctrl+C)
2. On signal, log "Shutdown signal received"
3. Stop the accept loop
4. Exit cleanly

### Starter Code

```rust
use tokio::net::TcpListener;
use tokio::signal;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    // EXERCISE: Create a future that completes on shutdown signal

    loop {
        // EXERCISE: Use tokio::select! to either accept or shutdown
        let (stream, addr) = listener.accept().await?;
        println!("Client connected: {}", addr);
        // ... handle connection
    }

    println!("Server shut down");
    Ok(())
}
```

---

## Solution 1: Signal Handler

```rust
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::signal;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    loop {
        tokio::select! {
            // Branch 1: Accept new connection
            result = listener.accept() => {
                match result {
                    Ok((stream, addr)) => {
                        println!("Client connected: {}", addr);
                        tokio::spawn(async move {
                            if let Err(e) = handle_client(stream).await {
                                eprintln!("Error: {}", e);
                            }
                        });
                    }
                    Err(e) => eprintln!("Accept error: {}", e),
                }
            }

            // Branch 2: Shutdown signal received
            _ = signal::ctrl_c() => {
                println!("Shutdown signal received");
                break;
            }
        }
    }

    println!("Server shut down");
    Ok(())
}

async fn handle_client(mut stream: TcpStream) -> std::io::Result<()> {
    let mut buffer = [0u8; 1024];

    loop {
        let n = stream.read(&mut buffer).await?;
        if n == 0 {
            break;
        }
        stream.write_all(&buffer[..n]).await?;
    }

    Ok(())
}
```

**Problem**: This stops accepting new connections but doesn't wait for existing ones to finish!

---

## Exercise 2: Graceful Drain with CancellationToken

### Requirements

Improve the shutdown to properly drain connections:
1. Use `CancellationToken` to signal all handlers
2. Track active connection count
3. On shutdown: stop accepting, wait for active connections
4. Add a drain timeout (5 seconds)

### Dependencies

Add to `Cargo.toml`:
```toml
[dependencies]
tokio = { version = "1", features = ["full"] }
tokio-util = "0.7"
```

---

## Solution 2: Graceful Drain with CancellationToken

```rust
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::signal;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

struct ServerState {
    active_connections: AtomicUsize,
    shutdown: CancellationToken,
}

impl ServerState {
    fn new() -> Self {
        Self {
            active_connections: AtomicUsize::new(0),
            shutdown: CancellationToken::new(),
        }
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let state = Arc::new(ServerState::new());
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    // Accept loop
    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((stream, addr)) => {
                        state.active_connections.fetch_add(1, Ordering::Relaxed);
                        let active = state.active_connections.load(Ordering::Relaxed);
                        println!("Client {} connected (active: {})", addr, active);

                        let state = state.clone();
                        tokio::spawn(async move {
                            handle_client(stream, state.shutdown.clone()).await;
                            let remaining = state.active_connections.fetch_sub(1, Ordering::Relaxed) - 1;
                            println!("Client {} disconnected (active: {})", addr, remaining);
                        });
                    }
                    Err(e) => eprintln!("Accept error: {}", e),
                }
            }

            _ = signal::ctrl_c() => {
                println!("\nShutdown signal received, draining connections...");
                break;
            }
        }
    }

    // Signal all handlers to stop
    state.shutdown.cancel();

    // Wait for active connections to finish (with timeout)
    let drain_timeout = Duration::from_secs(5);
    let drain_result = timeout(drain_timeout, async {
        while state.active_connections.load(Ordering::Relaxed) > 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;

    match drain_result {
        Ok(_) => println!("All connections drained successfully"),
        Err(_) => {
            let remaining = state.active_connections.load(Ordering::Relaxed);
            println!("Drain timeout, {} connections remaining", remaining);
        }
    }

    println!("Server shut down");
    Ok(())
}

async fn handle_client(mut stream: TcpStream, shutdown: CancellationToken) {
    let mut buffer = [0u8; 1024];

    loop {
        tokio::select! {
            // Normal read operation
            result = stream.read(&mut buffer) => {
                match result {
                    Ok(0) => break, // Client disconnected
                    Ok(n) => {
                        if stream.write_all(&buffer[..n]).await.is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }

            // Shutdown requested
            _ = shutdown.cancelled() => {
                println!("Handler received shutdown signal");
                // Optionally send goodbye message
                let _ = stream.write_all(b"Server shutting down\n").await;
                break;
            }
        }
    }
}
```

---

## Deep Dive: tokio::select!

`tokio::select!` is powerful but has nuances:

### Cancellation Safety

When one branch completes, others are **cancelled**. This can be a problem:

```rust
// DANGEROUS: message might be lost!
loop {
    tokio::select! {
        msg = receiver.recv() => {
            // If shutdown completes first, msg is dropped
            process(msg);
        }
        _ = shutdown.cancelled() => break,
    }
}
```

**Solution**: Use `biased` and cancellation-safe operations:

```rust
loop {
    tokio::select! {
        biased;  // Check branches in order

        _ = shutdown.cancelled() => break,
        msg = receiver.recv() => {
            process(msg);
        }
    }
}
```

### Pin and Fusing

For reusing futures across iterations:

```rust
use tokio::pin;

let shutdown_future = shutdown.cancelled();
pin!(shutdown_future);

loop {
    tokio::select! {
        result = stream.read(&mut buffer) => { ... }
        _ = &mut shutdown_future => break,  // Note: &mut
    }
}
```

---

## Reflection: Production Considerations

### Kubernetes Integration

For Kubernetes deployments:

1. **PreStop hook**: Run cleanup before SIGTERM
2. **terminationGracePeriodSeconds**: Set appropriate timeout
3. **Readiness probe**: Mark as not ready during drain

```yaml
# Kubernetes deployment example
spec:
  terminationGracePeriodSeconds: 30
  containers:
  - name: proxy
    lifecycle:
      preStop:
        exec:
          command: ["/bin/sh", "-c", "sleep 5"]  # Let endpoints update
```

### ztunnel's Approach

ztunnel coordinates with Istio for graceful shutdown:
1. Receives SIGTERM
2. Stops accepting new workload connections
3. Drains existing connections (respects mesh drain time)
4. Reports status to Istio
5. Exits cleanly

### Connection Draining Strategies

| Strategy | Description | Use Case |
|----------|-------------|----------|
| **Wait** | Wait for requests to complete | Short-lived requests |
| **Timeout** | Force close after deadline | Mixed workloads |
| **Immediate** | Close with error response | Emergency shutdown |
| **Gradual** | Reduce new request acceptance | Long-lived connections |

---

## Exercises for Further Practice

1. **HTTP Drain Header**: Add a response header during drain ("Connection: close")

2. **Health Endpoint**: Add a `/health` endpoint that returns 503 during drain

3. **Configurable Timeout**: Read drain timeout from environment variable

4. **Connection Age Limit**: During drain, prioritize closing older connections

5. **Metrics During Drain**: Log every second showing remaining connections

---

## Summary

- Graceful shutdown prevents dropped requests during deployment
- Use `tokio::signal` to handle SIGTERM/SIGINT
- `CancellationToken` enables cooperative task cancellation
- `tokio::select!` lets you race multiple futures
- Drain timeout prevents hanging on misbehaving connections
- Production systems need Kubernetes-aware shutdown logic
- Next: Part 1 Milestone - combining all concepts

---

**Previous:** [Chapter 1.3: Shared State and Synchronization](chapter1_3.md)
**Next:** [Part 1 Milestone: Production Echo Server](milestone1.md)
