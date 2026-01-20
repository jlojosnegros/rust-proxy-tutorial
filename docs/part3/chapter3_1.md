# Chapter 3.1: Connection Pooling

## Learning Objectives

By the end of this chapter, you will:
- Understand why connection pooling is essential for performance
- Implement a basic connection pool from scratch
- Use the `deadpool` crate for production-ready pooling
- Configure pool size, idle timeout, and connection lifetime
- Understand how ztunnel and Envoy handle connection reuse

## Theory

### The Problem: Connection Overhead

Every new TCP connection requires:
1. **3-way handshake**: ~1 RTT (Round Trip Time)
2. **TLS handshake**: Additional 1-2 RTTs for HTTPS
3. **Resource allocation**: File descriptors, memory buffers
4. **TCP slow start**: Connections start with small congestion windows

For a proxy handling thousands of requests per second, creating a new connection for each request is wasteful.

```mermaid
sequenceDiagram
    participant Client
    participant Proxy
    participant Upstream

    Note over Proxy,Upstream: Without pooling: new connection per request
    Client->>Proxy: Request 1
    Proxy->>Upstream: TCP SYN
    Upstream->>Proxy: SYN-ACK
    Proxy->>Upstream: ACK + Data
    Upstream->>Proxy: Response
    Proxy->>Upstream: FIN

    Client->>Proxy: Request 2
    Proxy->>Upstream: TCP SYN (again!)
    Note over Proxy,Upstream: Repeat handshake...
```

### The Solution: Connection Pooling

Keep connections open and reuse them:

```mermaid
sequenceDiagram
    participant Client
    participant Proxy
    participant Pool
    participant Upstream

    Note over Pool,Upstream: With pooling: reuse connections
    Client->>Proxy: Request 1
    Proxy->>Pool: Get connection
    Pool->>Upstream: TCP SYN (first time only)
    Upstream->>Pool: SYN-ACK
    Pool->>Proxy: Connection
    Proxy->>Upstream: Data
    Upstream->>Proxy: Response
    Proxy->>Pool: Return connection

    Client->>Proxy: Request 2
    Proxy->>Pool: Get connection
    Pool->>Proxy: Same connection (instant!)
    Proxy->>Upstream: Data
    Upstream->>Proxy: Response
    Proxy->>Pool: Return connection
```

### Pool Properties

| Property | Description |
|----------|-------------|
| **Max size** | Maximum connections to keep open |
| **Min idle** | Minimum connections to keep ready |
| **Idle timeout** | Close connections unused for this long |
| **Max lifetime** | Close connections after this duration |
| **Wait timeout** | How long to wait if pool is exhausted |

### L4 vs L7 Pooling

**L4 (TCP) pooling** is tricky because:
- No request/response boundaries
- Can't know when a "request" ends
- Connection state is opaque

**L7 (HTTP) pooling** is easier:
- Clear request/response boundaries
- HTTP/1.1 keep-alive or HTTP/2 multiplexing
- Can track request completion

For L4, we typically pool **per-client** or use connection multiplexing (like HTTP/2 tunneling in ztunnel).

---

## Study: ztunnel's Connection Pool

ztunnel uses HTTP/2 connection pooling for HBONE tunneling. From `src/proxy/pool.rs`:

```rust
// Simplified from ztunnel
pub struct Pool {
    connections: Mutex<HashMap<WorkloadKey, PooledConnection>>,
    config: PoolConfig,
}

impl Pool {
    pub async fn connect(&self, key: &WorkloadKey) -> Result<Connection> {
        // Check for existing connection
        {
            let conns = self.connections.lock().await;
            if let Some(conn) = conns.get(key) {
                if conn.is_healthy() {
                    return Ok(conn.clone());
                }
            }
        }

        // Create new connection
        let conn = self.create_connection(key).await?;

        // Store in pool
        {
            let mut conns = self.connections.lock().await;
            conns.insert(key.clone(), conn.clone());
        }

        Ok(conn)
    }
}
```

Key insight: ztunnel pools HTTP/2 connections which support multiplexing, making it safe to share a single connection across multiple requests.

---

## Exercise 1: Simple Connection Pool

### Requirements

Build a basic connection pool:
1. Maintain a pool of connections to a single upstream
2. Reuse connections when available
3. Create new connections when pool is empty
4. Return connections to pool after use

### Design

```rust
struct ConnectionPool {
    upstream_addr: String,
    connections: Mutex<Vec<TcpStream>>,
    max_size: usize,
}
```

### Starter Code

```rust
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::Mutex;

struct ConnectionPool {
    upstream_addr: String,
    connections: Mutex<Vec<TcpStream>>,
    max_size: usize,
}

impl ConnectionPool {
    fn new(upstream_addr: String, max_size: usize) -> Self {
        Self {
            upstream_addr,
            connections: Mutex::new(Vec::with_capacity(max_size)),
            max_size,
        }
    }

    async fn get(&self) -> std::io::Result<PooledConnection> {
        // EXERCISE: Try to get from pool, or create new
        todo!()
    }

    async fn put(&self, conn: TcpStream) {
        // EXERCISE: Return to pool if not full, else drop
        todo!()
    }
}

// Wrapper that returns connection to pool on drop
struct PooledConnection {
    conn: Option<TcpStream>,
    pool: Arc<ConnectionPool>,
}
```

---

## Solution 1: Simple Connection Pool

```rust
use std::sync::Arc;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

struct ConnectionPool {
    upstream_addr: String,
    connections: Mutex<Vec<TcpStream>>,
    max_size: usize,
}

impl ConnectionPool {
    fn new(upstream_addr: String, max_size: usize) -> Self {
        Self {
            upstream_addr,
            connections: Mutex::new(Vec::with_capacity(max_size)),
            max_size,
        }
    }

    async fn get(&self) -> std::io::Result<TcpStream> {
        // Try to get from pool
        {
            let mut conns = self.connections.lock().await;
            if let Some(conn) = conns.pop() {
                println!("Reusing pooled connection ({} remaining)", conns.len());
                return Ok(conn);
            }
        }

        // Create new connection
        println!("Creating new connection to {}", self.upstream_addr);
        TcpStream::connect(&self.upstream_addr).await
    }

    async fn put(&self, conn: TcpStream) {
        let mut conns = self.connections.lock().await;
        if conns.len() < self.max_size {
            println!("Returning connection to pool ({} total)", conns.len() + 1);
            conns.push(conn);
        } else {
            println!("Pool full, dropping connection");
            // Connection is dropped here
        }
    }

    async fn size(&self) -> usize {
        self.connections.lock().await.len()
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let pool = Arc::new(ConnectionPool::new("127.0.0.1:9090".to_string(), 10));

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        println!("[{}] Client connected", addr);

        let pool = pool.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(client, pool).await {
                eprintln!("[{}] Error: {}", addr, e);
            }
        });
    }
}

async fn handle_connection(
    mut client: TcpStream,
    pool: Arc<ConnectionPool>,
) -> std::io::Result<()> {
    // Get connection from pool
    let mut upstream = pool.get().await?;

    // Proxy data
    let result = copy_bidirectional(&mut client, &mut upstream).await;

    // Return connection to pool (only if no error)
    if result.is_ok() {
        pool.put(upstream).await;
    }

    result.map(|_| ())
}
```

**Limitation**: This simple pool has issues:
- No health checking (pooled connections might be stale)
- No idle timeout
- No thread-safe RAII pattern for automatic return

---

## Exercise 2: Using deadpool

### Requirements

Use the `deadpool` crate for production-quality pooling:
1. Automatic connection return via RAII
2. Configurable pool size and timeouts
3. Health checking

### Dependencies

```toml
[dependencies]
tokio = { version = "1", features = ["full"] }
deadpool = "0.10"
async-trait = "0.1"
```

---

## Solution 2: Using deadpool

```rust
use async_trait::async_trait;
use deadpool::managed::{Manager, Metrics, Object, Pool, RecycleError, RecycleResult};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

// Connection manager for deadpool
struct TcpConnectionManager {
    upstream_addr: String,
    created: AtomicUsize,
}

impl TcpConnectionManager {
    fn new(upstream_addr: String) -> Self {
        Self {
            upstream_addr,
            created: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl Manager for TcpConnectionManager {
    type Type = TcpStream;
    type Error = std::io::Error;

    async fn create(&self) -> Result<TcpStream, Self::Error> {
        let count = self.created.fetch_add(1, Ordering::Relaxed) + 1;
        println!("Creating connection #{} to {}", count, self.upstream_addr);
        TcpStream::connect(&self.upstream_addr).await
    }

    async fn recycle(
        &self,
        conn: &mut TcpStream,
        _metrics: &Metrics,
    ) -> RecycleResult<Self::Error> {
        // Check if connection is still valid
        // A simple check: try to peek (non-blocking read)
        let mut buf = [0u8; 1];
        match conn.try_read(&mut buf) {
            // Would block = connection is healthy
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                Ok(())
            }
            // Got data unexpectedly = upstream sent something (unusual for proxy)
            Ok(_) => {
                Err(RecycleError::Message("Unexpected data from upstream".into()))
            }
            // Connection closed
            Ok(0) => {
                Err(RecycleError::Message("Connection closed".into()))
            }
            // Other error
            Err(e) => {
                Err(RecycleError::Message(format!("Connection error: {}", e).into()))
            }
        }
    }
}

type ConnectionPool = Pool<TcpConnectionManager>;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // Create pool with configuration
    let manager = TcpConnectionManager::new("127.0.0.1:9090".to_string());
    let pool = Pool::builder(manager)
        .max_size(16)
        .build()
        .expect("Failed to create pool");

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");
    println!("Pool max size: 16");

    loop {
        let (client, addr) = listener.accept().await?;
        let pool = pool.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client, pool).await {
                eprintln!("[{}] Error: {}", addr, e);
            }
        });
    }
}

async fn handle_connection(
    mut client: TcpStream,
    pool: ConnectionPool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Get connection from pool (automatically returned when dropped)
    let mut upstream: Object<TcpConnectionManager> = pool.get().await?;

    println!(
        "Pool status: {} used, {} available",
        pool.status().size - pool.status().available,
        pool.status().available
    );

    // Proxy data
    let (up, down) = copy_bidirectional(&mut client, &mut *upstream).await?;
    println!("Transfer: {} up, {} down", up, down);

    // upstream is automatically returned to pool when dropped here
    Ok(())
}
```

---

## Deep Dive: Pool Configuration

### Sizing the Pool

**Too small**: Requests queue up waiting for connections
**Too large**: Wastes resources, may hit upstream limits

Rule of thumb: Start with `2 * CPU cores`, tune based on metrics.

### Idle Timeout

Close connections unused for too long:
- Prevents resource leaks
- Avoids stale connections (TCP keep-alive may not detect all failures)

```rust
Pool::builder(manager)
    .max_size(16)
    .runtime(deadpool::Runtime::Tokio1)
    .timeouts(deadpool::managed::Timeouts {
        wait: Some(Duration::from_secs(5)),  // Wait for available conn
        create: Some(Duration::from_secs(3)), // Timeout creating new conn
        recycle: Some(Duration::from_secs(1)), // Timeout checking conn health
    })
    .build()
```

### Connection Lifetime

Even healthy connections should be recycled periodically:
- Prevent memory leaks
- Distribute load across upstream instances
- Handle backend restarts gracefully

---

## Reflection: Envoy's Connection Pooling

Envoy has sophisticated connection pooling per cluster:

```yaml
clusters:
  - name: my_cluster
    connect_timeout: 5s
    type: STRICT_DNS
    lb_policy: ROUND_ROBIN

    # Connection pool settings
    circuit_breakers:
      thresholds:
        - max_connections: 100
          max_pending_requests: 1000
          max_requests: 1000

    # Per-connection settings
    upstream_connection_options:
      tcp_keepalive:
        keepalive_probes: 3
        keepalive_time: 60
        keepalive_interval: 10
```

**Envoy's pool features:**
- Per-upstream-host pools
- HTTP/1.1 and HTTP/2 specific pools
- Circuit breakers to prevent overload
- Health checking integration
- Connection draining for graceful backend rotation

---

## L4 Pooling Challenges

For L4 (TCP) proxies, pooling is harder because:

1. **No request boundaries**: We don't know when a "request" ends
2. **Stateful protocols**: Some protocols maintain per-connection state
3. **Data in flight**: Returning a connection with buffered data is dangerous

**Solutions:**
- **Per-client pools**: Each client gets dedicated upstream connections
- **Protocol-aware pooling**: Understand the protocol to detect request completion
- **Tunnel multiplexing**: Use HTTP/2 CONNECT to multiplex (like ztunnel's HBONE)

---

## Exercises for Further Practice

1. **Idle timeout**: Add a background task that closes connections idle for > 30 seconds

2. **Pre-warming**: Create connections at startup before accepting clients

3. **Per-host pools**: Create separate pools for different upstream hosts

4. **Pool metrics**: Track pool utilization, wait times, create/recycle counts

5. **Circuit breaker**: Stop creating connections if too many fail consecutively

---

## Summary

- Connection pooling avoids repeated handshake overhead
- Simple pools work but lack production features
- `deadpool` provides RAII-style automatic connection management
- Configure pool size based on expected concurrency
- L4 pooling is trickier than L7 due to lack of request boundaries
- Next: Timeouts and error handling for robust proxies

---

**Previous:** [Part 2 Milestone](../part2/chapter2_3.md)
**Next:** [Chapter 3.2: Timeouts and Error Handling](chapter3_2.md)
