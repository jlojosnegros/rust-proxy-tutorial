# Chapter 1.3: Shared State and Synchronization

## Learning Objectives

By the end of this chapter, you will:
- Understand interior mutability and why it's needed in async Rust
- Know when to use `Arc<Mutex<T>>` vs `Arc<RwLock<T>>` vs atomics
- Handle concurrent access patterns safely
- Understand lock contention and its performance implications
- Compare Envoy's thread-local storage approach with shared state

## Theory

### The Problem: Sharing Data Between Tasks

In Chapter 1.2, our tasks were independent - each handled one connection with no shared state. Real servers need shared state:

- **Connection counter**: How many active connections?
- **Configuration**: Shared settings across all connections
- **Metrics**: Aggregate statistics from all handlers
- **Rate limiting**: Global or per-client request counts

### Rust's Ownership Model and Concurrency

Rust's ownership rules prevent data races at compile time:

```rust
let data = vec![1, 2, 3];

// This WON'T compile - can't move into two places
tokio::spawn(async move { println!("{:?}", data); });
tokio::spawn(async move { println!("{:?}", data); }); // Error!
```

We need **shared ownership** and **interior mutability**.

### Arc: Shared Ownership

`Arc<T>` (Atomically Reference Counted) allows multiple owners:

```rust
use std::sync::Arc;

let data = Arc::new(vec![1, 2, 3]);

// Clone creates another owner, not a copy of the data
let data1 = data.clone();
let data2 = data.clone();

tokio::spawn(async move { println!("{:?}", data1); });
tokio::spawn(async move { println!("{:?}", data2); });
```

But `Arc<T>` only provides **shared read access**. For mutation, we need more.

### Interior Mutability

Rust's borrowing rules are checked at compile time. But sometimes we need mutation through a shared reference - this is called **interior mutability**.

```mermaid
graph TD
    subgraph "Compile-time checking"
        A[&mut T] --> B[Exclusive mutable access]
    end

    subgraph "Runtime checking"
        C[RefCell<T>] --> D[Single-thread mutation]
        E[Mutex<T>] --> F[Multi-thread mutation]
        G[RwLock<T>] --> H[Multi-reader OR single-writer]
    end
```

### Mutex: Exclusive Access

`Mutex<T>` provides exclusive access - only one task can hold the lock:

```rust
use std::sync::Arc;
use tokio::sync::Mutex;

let counter = Arc::new(Mutex::new(0));

// Clone for the spawned task
let counter_clone = counter.clone();

tokio::spawn(async move {
    let mut guard = counter_clone.lock().await;
    *guard += 1;
    // Guard dropped here, lock released
});
```

**Important**: Use `tokio::sync::Mutex` for async code, not `std::sync::Mutex`!

```rust
// std::sync::Mutex - blocks the entire OS thread
let guard = mutex.lock().unwrap();  // BAD in async

// tokio::sync::Mutex - yields to executor while waiting
let guard = mutex.lock().await;  // GOOD in async
```

### RwLock: Multiple Readers OR Single Writer

When reads vastly outnumber writes, `RwLock` performs better:

```rust
use std::sync::Arc;
use tokio::sync::RwLock;

let config = Arc::new(RwLock::new(Config::default()));

// Multiple readers can read simultaneously
let config_reader = config.clone();
tokio::spawn(async move {
    let guard = config_reader.read().await;
    println!("Config: {:?}", *guard);
});

// Writers get exclusive access
let config_writer = config.clone();
tokio::spawn(async move {
    let mut guard = config_writer.write().await;
    guard.update_setting();
});
```

### Atomics: Lock-Free Operations

For simple counters, atomics avoid locking entirely:

```rust
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

let counter = Arc::new(AtomicUsize::new(0));

let counter_clone = counter.clone();
tokio::spawn(async move {
    counter_clone.fetch_add(1, Ordering::Relaxed);
});

// No locks, no blocking, very fast
println!("Count: {}", counter.load(Ordering::Relaxed));
```

**When to use atomics:**
- Simple numeric operations (increment, decrement, compare-and-swap)
- Statistics collection
- Flags (bool via AtomicBool)

**Ordering options** (simplified):
- `Relaxed`: No ordering guarantees, fastest
- `SeqCst`: Strictest ordering, slowest (but still fast)
- For counters, `Relaxed` is usually fine

### Choosing the Right Synchronization Primitive

| Scenario | Use |
|----------|-----|
| Simple counter | `AtomicUsize` |
| Boolean flag | `AtomicBool` |
| Complex state, mostly reads | `RwLock<T>` |
| Complex state, balanced reads/writes | `Mutex<T>` |
| Per-task data | No synchronization needed |

---

## Study: How ztunnel Shares State

### Workload Manager

ztunnel shares workload information across connections. From the codebase:

```rust
// Simplified from ztunnel
pub struct WorkloadManager {
    workloads: Arc<RwLock<HashMap<Workload, WorkloadInfo>>>,
}

impl WorkloadManager {
    pub async fn get_workload(&self, id: &Workload) -> Option<WorkloadInfo> {
        let guard = self.workloads.read().await;
        guard.get(id).cloned()
    }

    pub async fn update_workload(&self, id: Workload, info: WorkloadInfo) {
        let mut guard = self.workloads.write().await;
        guard.insert(id, info);
    }
}
```

### Connection Tracking

For connection counts and metrics:

```rust
// Metrics counters are typically atomics
pub struct Metrics {
    active_connections: AtomicUsize,
    total_bytes_sent: AtomicUsize,
    total_bytes_received: AtomicUsize,
}
```

---

## Exercise 1: Connection Counter

### Requirements

Add a connection counter to the async echo server:
1. Track the number of active connections
2. Log current/total connections on connect/disconnect
3. Expose the count via a simple command

### Starter Code

```rust
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct ServerState {
    active_connections: AtomicUsize,
    total_connections: AtomicUsize,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // EXERCISE: Create shared state with Arc

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    loop {
        let (stream, addr) = listener.accept().await?;

        // EXERCISE: Increment counters, log, spawn handler
    }
}

async fn handle_client(
    mut stream: TcpStream,
    state: Arc<ServerState>,
) -> std::io::Result<()> {
    // EXERCISE: Implement echo loop
    // EXERCISE: Decrement active_connections on disconnect

    Ok(())
}
```

---

## Solution 1: Connection Counter

```rust
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct ServerState {
    active_connections: AtomicUsize,
    total_connections: AtomicUsize,
}

impl ServerState {
    fn new() -> Self {
        Self {
            active_connections: AtomicUsize::new(0),
            total_connections: AtomicUsize::new(0),
        }
    }

    fn connection_started(&self) -> (usize, usize) {
        let total = self.total_connections.fetch_add(1, Ordering::Relaxed) + 1;
        let active = self.active_connections.fetch_add(1, Ordering::Relaxed) + 1;
        (active, total)
    }

    fn connection_ended(&self) -> usize {
        self.active_connections.fetch_sub(1, Ordering::Relaxed) - 1
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let state = Arc::new(ServerState::new());

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    loop {
        let (stream, addr) = listener.accept().await?;

        let (active, total) = state.connection_started();
        println!(
            "Client {} connected (active: {}, total: {})",
            addr, active, total
        );

        let state = state.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_client(stream, state.clone()).await {
                eprintln!("Error handling {}: {}", addr, e);
            }
            let remaining = state.connection_ended();
            println!("Client {} disconnected (active: {})", addr, remaining);
        });
    }
}

async fn handle_client(
    mut stream: TcpStream,
    _state: Arc<ServerState>,
) -> std::io::Result<()> {
    let mut buffer = [0u8; 1024];

    loop {
        let bytes_read = stream.read(&mut buffer).await?;

        if bytes_read == 0 {
            break;
        }

        stream.write_all(&buffer[..bytes_read]).await?;
    }

    Ok(())
}
```

---

## Exercise 2: Shared Configuration

### Requirements

Add runtime-configurable settings:
1. Create a `Config` struct with `max_message_size` field
2. Share config across all connections using `RwLock`
3. Add a special command: if client sends "CONFIG", return current config
4. Add another command: "SET_MAX <n>" to update max message size

### Why RwLock?

Config is read on every message but updated rarely. RwLock allows concurrent reads.

---

## Solution 2: Shared Configuration

```rust
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;

#[derive(Debug, Clone)]
struct Config {
    max_message_size: usize,
    server_name: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_message_size: 1024,
            server_name: String::from("RustProxy Tutorial"),
        }
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let config = Arc::new(RwLock::new(Config::default()));

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    loop {
        let (stream, addr) = listener.accept().await?;
        println!("Client connected from {}", addr);

        let config = config.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_client(stream, config).await {
                eprintln!("Error handling {}: {}", addr, e);
            }
        });
    }
}

async fn handle_client(
    stream: TcpStream,
    config: Arc<RwLock<Config>>,
) -> std::io::Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();

    loop {
        line.clear();
        let bytes_read = reader.read_line(&mut line).await?;

        if bytes_read == 0 {
            break;
        }

        let trimmed = line.trim();

        if trimmed == "CONFIG" {
            // Read lock - multiple readers allowed
            let cfg = config.read().await;
            let response = format!(
                "Config: max_message_size={}, server_name={}\n",
                cfg.max_message_size, cfg.server_name
            );
            writer.write_all(response.as_bytes()).await?;
        } else if trimmed.starts_with("SET_MAX ") {
            if let Ok(new_size) = trimmed[8..].parse::<usize>() {
                // Write lock - exclusive access
                let mut cfg = config.write().await;
                cfg.max_message_size = new_size;
                let response = format!("Updated max_message_size to {}\n", new_size);
                writer.write_all(response.as_bytes()).await?;
            } else {
                writer.write_all(b"Invalid number\n").await?;
            }
        } else {
            // Check message size against config
            let max_size = config.read().await.max_message_size;
            if line.len() > max_size {
                writer
                    .write_all(b"Message too large\n")
                    .await?;
            } else {
                writer.write_all(line.as_bytes()).await?;
            }
        }
    }

    Ok(())
}
```

---

## Deep Dive: Lock Contention

### What is Lock Contention?

When multiple tasks want the same lock, they must wait. High contention hurts performance:

```mermaid
sequenceDiagram
    participant Task1
    participant Lock
    participant Task2
    participant Task3

    Task1->>Lock: acquire
    Lock-->>Task1: granted
    Task2->>Lock: acquire
    Note over Task2: waiting...
    Task3->>Lock: acquire
    Note over Task3: waiting...
    Task1->>Lock: release
    Lock-->>Task2: granted
    Task2->>Lock: release
    Lock-->>Task3: granted
```

### Reducing Contention

1. **Hold locks briefly**: Do work outside the lock when possible

```rust
// Bad - doing work while holding lock
{
    let guard = data.lock().await;
    let result = expensive_computation(&guard);
    send_to_network(result).await;  // Network I/O while locked!
}

// Good - release lock before I/O
let result = {
    let guard = data.lock().await;
    expensive_computation(&guard)
};  // Lock released here
send_to_network(result).await;
```

2. **Use RwLock for read-heavy workloads**

3. **Shard the data**: Instead of one lock for everything, split into multiple locks

```rust
// Instead of one big HashMap
Arc<Mutex<HashMap<K, V>>>

// Use multiple shards
struct ShardedMap<K, V> {
    shards: [Mutex<HashMap<K, V>>; 16],
}

impl<K: Hash, V> ShardedMap<K, V> {
    fn get_shard(&self, key: &K) -> &Mutex<HashMap<K, V>> {
        let hash = calculate_hash(key);
        &self.shards[hash % 16]
    }
}
```

4. **Use atomics for simple data**: No locking at all

---

## Reflection: Envoy's Thread-Local Storage

### Envoy's Approach

Envoy takes a different approach to shared state. Instead of locks, it uses **thread-local storage (TLS)**:

```cpp
// Envoy pattern (C++)
class SomeManager {
    // Each worker thread has its own copy
    ThreadLocal::SlotPtr tls_slot_;

    void updateConfig(ConfigPtr config) {
        // Post update to all threads
        tls_slot_->set([config](Event::Dispatcher&) {
            return std::make_shared<ThreadLocalData>(config);
        });
    }
};
```

**How it works:**
1. Main thread owns the "source of truth" configuration
2. Updates are posted to all worker threads
3. Each worker has its own copy - no locks for reads
4. Updates are eventually consistent

**Benefits:**
- No read-side locking (hot path is lock-free)
- Better cache locality
- Simpler reasoning within a thread

**Tradeoffs:**
- More memory (N copies of data)
- Eventual consistency (brief period where threads see different values)
- More complex update mechanism

### When to Use Each Approach

| Approach | Best For |
|----------|----------|
| Shared + Locks | Small data, infrequent updates |
| Thread-Local | Large data, hot read paths |
| Atomics | Simple counters, flags |
| Message Passing | Complex coordination |

---

## Exercises for Further Practice

1. **Connection limiter**: Refuse new connections when active count exceeds 100

2. **Per-client rate limiting**: Track requests per client IP using `HashMap<IpAddr, AtomicUsize>`

3. **Metrics aggregation**: Collect bytes sent/received per connection, aggregate to global totals

4. **Hot reload simulation**: Every 10 seconds, update a config value and log that all connections see the new value

5. **Implement sharded map**: Create a simple sharded HashMap and compare performance with single Mutex

---

## Summary

- `Arc<T>` enables shared ownership across tasks
- `Mutex<T>` provides exclusive access (use `tokio::sync::Mutex` for async)
- `RwLock<T>` allows multiple readers OR one writer
- Atomics are lock-free but limited to simple operations
- Hold locks briefly, especially before I/O operations
- Envoy uses thread-local storage to avoid read-side locking
- Next: Graceful shutdown for production-ready servers

---

**Previous:** [Chapter 1.2: Async I/O with Tokio](chapter1_2.md)
**Next:** [Chapter 1.4: Graceful Shutdown](chapter1_4.md)
