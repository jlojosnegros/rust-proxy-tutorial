# Chapter 1.2: Async I/O with Tokio

## Learning Objectives

By the end of this chapter, you will:
- Understand why async I/O is necessary for high-performance servers
- Know how event loops (epoll/kqueue) work at a conceptual level
- Understand Futures, async/await, and the Tokio runtime
- Migrate the echo server to async, handling thousands of connections
- Understand `Pin`, `Unpin`, and why async functions return `impl Future`

## Theory

### The Problem with Blocking I/O

In Chapter 1.1, we used blocking I/O:

```rust
let bytes_read = stream.read(&mut buffer)?;  // Blocks until data arrives
```

When `read()` blocks, the entire thread waits. With thread-per-connection, we need N threads for N connections. As we saw, this doesn't scale.

### Event-Driven I/O: The Solution

Instead of blocking, we can ask the operating system: "Tell me when ANY of these sockets has data ready."

**Linux**: `epoll` system call
**macOS/BSD**: `kqueue` system call
**Windows**: `IOCP` (I/O Completion Ports)

These mechanisms let a single thread monitor thousands of file descriptors efficiently.

```mermaid
flowchart LR
    subgraph "Thread-per-Connection"
        T1[Thread 1] --> C1[Conn 1]
        T2[Thread 2] --> C2[Conn 2]
        T3[Thread 3] --> C3[Conn 3]
        TN[Thread N] --> CN[Conn N]
    end

    subgraph "Event Loop"
        EL[Single Thread] --> EP[epoll/kqueue]
        EP --> CA[Conn A]
        EP --> CB[Conn B]
        EP --> CC[Conn C]
        EP --> CM[Conn M]
    end
```

### How epoll Works (Conceptually)

```rust
// Pseudocode - not real Rust
let epoll = epoll_create();

// Register interest in events
epoll_ctl(epoll, ADD, socket1, READ);
epoll_ctl(epoll, ADD, socket2, READ);
epoll_ctl(epoll, ADD, socket3, READ);

loop {
    // Wait for ANY registered event
    // This is the ONLY blocking call - and it's efficient
    let events = epoll_wait(epoll);

    for event in events {
        if event.socket == socket1 && event.is_readable() {
            // socket1 has data - read it NOW (non-blocking)
            handle_socket1();
        }
        // ... handle other events
    }
}
```

**Key insight**: One blocking call (`epoll_wait`) handles all sockets. When it returns, we know exactly which sockets are ready.

### Futures: Representing Async Work

A **Future** represents a value that might not be available yet:

```rust
trait Future {
    type Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output>;
}

enum Poll<T> {
    Ready(T),    // Value is available now
    Pending,     // Not ready yet, will notify when ready
}
```

When you call `poll()`:
- `Ready(value)` means the async operation completed
- `Pending` means "I'm not done; I'll wake you when I am"

### async/await: Syntactic Sugar

Writing raw Futures is tedious. Rust's `async`/`await` syntax generates state machines automatically:

```rust
// This async function...
async fn fetch_data() -> String {
    let data = read_from_network().await;
    process(data).await
}

// ...compiles to something like this (simplified):
enum FetchDataFuture {
    Start,
    WaitingForNetwork(NetworkFuture),
    WaitingForProcess(ProcessFuture),
    Done,
}

impl Future for FetchDataFuture {
    type Output = String;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<String> {
        // State machine that advances through states
        // Each .await becomes a state transition
    }
}
```

### The Tokio Runtime

Futures don't execute themselves. You need an **executor** (also called a runtime) to poll them. Tokio provides:

1. **Reactor**: Wraps epoll/kqueue, wakes tasks when I/O is ready
2. **Executor**: Polls futures when they're woken
3. **Task scheduler**: Efficiently schedules many tasks across threads

```rust
#[tokio::main]
async fn main() {
    // This macro sets up the Tokio runtime
    // Your async code runs here
}
```

### Single-Threaded vs Multi-Threaded Runtime

```rust
// Multi-threaded (default) - uses all CPU cores
#[tokio::main]
async fn main() { }

// Single-threaded - one OS thread
#[tokio::main(flavor = "current_thread")]
async fn main() { }
```

**When to use single-threaded:**
- Simpler mental model (no Send/Sync requirements)
- Lower latency for some workloads
- ztunnel uses this for its sidecar proxy

**When to use multi-threaded:**
- CPU-intensive async tasks
- Better throughput on multi-core systems
- Envoy uses one event loop per worker thread

### Understanding Pin

When a Future is polled, its memory location must not change. This is because Futures can contain self-references (pointers to their own fields).

```rust
// Simplified example of why Pin matters
async fn example() {
    let data = vec![1, 2, 3];
    let reference = &data;  // Points to data
    some_async_op().await;  // If we moved here, reference would be invalid
    println!("{:?}", reference);
}
```

`Pin<&mut T>` guarantees that `T` won't move in memory. Most of the time, you don't need to think about this - `async`/`await` handles it.

---

## Study: How ztunnel Uses Tokio

Before implementing, let's look at how ztunnel sets up its runtime.

### ztunnel's Runtime Configuration

From `ztunnel/src/main.rs` and related files:

```rust
// ztunnel uses a current_thread runtime for each proxy worker
let rt = tokio::runtime::Builder::new_current_thread()
    .enable_all()
    .build()?;
```

**Why current_thread?**
- ztunnel runs as a sidecar with limited resources
- Simpler to reason about (no cross-thread synchronization)
- Lower latency for small requests

### Key Tokio Patterns in ztunnel

1. **Accepting connections**:
```rust
loop {
    let (stream, addr) = listener.accept().await?;
    tokio::spawn(async move {
        handle_connection(stream).await;
    });
}
```

2. **Bidirectional copy**:
```rust
tokio::io::copy_bidirectional(&mut client, &mut server).await?;
```

3. **Timeouts**:
```rust
tokio::time::timeout(Duration::from_secs(10), operation).await?
```

---

## Exercise 1: Basic Async Echo Server

### Requirements

Convert the single-connection echo server to async:
1. Use `tokio::net::TcpListener` and `TcpStream`
2. Handle one connection asynchronously
3. Compare the code structure with the sync version

### Setup

```bash
cargo new echo_server_async
cd echo_server_async
```

Add to `Cargo.toml`:
```toml
[dependencies]
tokio = { version = "1", features = ["full"] }
```

### Starter Code

```rust
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // EXERCISE: Bind to 127.0.0.1:8080

    // EXERCISE: Accept a connection

    // EXERCISE: Echo loop using async read/write

    Ok(())
}
```

### Hints

- `listener.accept().await?` instead of `listener.accept()?`
- `stream.read(&mut buffer).await?` instead of `stream.read(&mut buffer)?`
- `stream.write_all(&data).await?` instead of `stream.write_all(&data)?`

---

## Solution 1: Basic Async Echo Server

```rust
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    // Accept a single connection
    let (mut stream, addr) = listener.accept().await?;
    println!("Client connected from {}", addr);

    let mut buffer = [0u8; 1024];

    loop {
        // Read asynchronously - doesn't block the thread
        let bytes_read = stream.read(&mut buffer).await?;

        if bytes_read == 0 {
            println!("Client disconnected");
            break;
        }

        println!("Received {} bytes", bytes_read);

        // Write asynchronously
        stream.write_all(&buffer[..bytes_read]).await?;
    }

    Ok(())
}
```

**Key Differences from Sync Version:**
- `#[tokio::main]` sets up the runtime
- `async fn main()` instead of `fn main()`
- `.await` after each I/O operation
- Uses `tokio::net` instead of `std::net`
- Uses `AsyncReadExt`/`AsyncWriteExt` instead of `Read`/`Write`

---

## Exercise 2: Concurrent Connections with spawn

### Requirements

Handle multiple connections concurrently WITHOUT threads:
1. Use `tokio::spawn()` to create tasks (not OS threads!)
2. Each task handles one connection
3. Demonstrate that one thread handles all connections

### Key Concept

`tokio::spawn()` creates a **task**, not a thread. Tasks are lightweight (just a Future + state). You can spawn millions of tasks on a single thread.

```rust
// Threads: heavy, OS-managed, limited
std::thread::spawn(|| { ... });  // ~1-30K limit

// Tasks: lightweight, runtime-managed, millions possible
tokio::spawn(async { ... });  // Millions on one thread
```

---

## Solution 2: Concurrent Connections with spawn

```rust
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    loop {
        // Accept connection
        let (stream, addr) = listener.accept().await?;
        println!("Client connected from {}", addr);

        // Spawn a task for this connection
        // Unlike threads, tasks are very cheap to create
        tokio::spawn(async move {
            if let Err(e) = handle_client(stream).await {
                eprintln!("Error handling {}: {}", addr, e);
            }
        });
    }
}

async fn handle_client(mut stream: TcpStream) -> std::io::Result<()> {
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

**Comparison with Threaded Version:**

| Aspect | Threads | Tasks |
|--------|---------|-------|
| Creation | `std::thread::spawn` | `tokio::spawn` |
| Cost | ~1MB stack, kernel object | ~few hundred bytes |
| Limit | ~10K-30K | Millions |
| Sync | Blocks OS thread | Yields to executor |

---

## Exercise 3: Load Test - 10,000 Connections

### Requirements

Prove that async handles more connections than threads:
1. Create a load testing client
2. Open 10,000 concurrent connections
3. Send/receive data on each
4. Measure success rate and memory usage

### Load Test Client

```rust
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let target_connections = 10_000;
    let successful = Arc::new(AtomicUsize::new(0));
    let failed = Arc::new(AtomicUsize::new(0));

    let mut handles = vec![];

    for i in 0..target_connections {
        let successful = successful.clone();
        let failed = failed.clone();

        let handle = tokio::spawn(async move {
            match test_connection(i).await {
                Ok(_) => successful.fetch_add(1, Ordering::Relaxed),
                Err(_) => failed.fetch_add(1, Ordering::Relaxed),
            };
        });

        handles.push(handle);
    }

    // Wait for all connections
    for handle in handles {
        let _ = handle.await;
    }

    println!("Successful: {}", successful.load(Ordering::Relaxed));
    println!("Failed: {}", failed.load(Ordering::Relaxed));

    Ok(())
}

async fn test_connection(id: usize) -> std::io::Result<()> {
    let mut stream = TcpStream::connect("127.0.0.1:8080").await?;

    let msg = format!("Hello from connection {}", id);
    stream.write_all(msg.as_bytes()).await?;

    let mut buffer = [0u8; 1024];
    let n = stream.read(&mut buffer).await?;

    assert_eq!(&buffer[..n], msg.as_bytes());
    Ok(())
}
```

### Running the Test

1. Start the async server
2. Run the load test client
3. Check results

You should see close to 10,000 successful connections. With the threaded version from Chapter 1.1, you'd hit OS limits much sooner.

---

## Deep Dive: Async Internals

### How Tokio Schedules Tasks

```mermaid
flowchart TD
    subgraph "Tokio Runtime"
        Reactor[Reactor - epoll/kqueue]
        Executor[Task Executor]
        Queue[Run Queue]
    end

    Reactor -->|IO Ready| Executor
    Executor -->|Poll| Task1[Task 1]
    Executor -->|Poll| Task2[Task 2]
    Task1 -->|Pending| Queue
    Task2 -->|Ready| Done[Complete]
    Queue -->|Next| Executor
```

1. **I/O Event**: epoll reports socket is readable
2. **Waker Called**: Associated task is woken
3. **Task Queued**: Task added to run queue
4. **Poll**: Executor polls the task's Future
5. **Ready or Pending**: Either completes or goes back to waiting

### The Send + 'static Bound

`tokio::spawn` requires the Future to be `Send + 'static`:

```rust
// This works - no references to outside data
tokio::spawn(async {
    // ...
});

// This works - data is moved in
let data = vec![1, 2, 3];
tokio::spawn(async move {
    println!("{:?}", data);
});

// This FAILS - reference isn't 'static
let data = vec![1, 2, 3];
tokio::spawn(async {
    println!("{:?}", &data);  // Error!
});
```

**Why?**
- `Send`: Task might run on different threads
- `'static`: Task lifetime is unknown; can't have dangling references

---

## Reflection: Connection to ztunnel and Envoy

### ztunnel's Approach

ztunnel uses `current_thread` runtime:
- One thread per proxy instance
- Simpler (no `Send` bounds needed for local work)
- Appropriate for sidecar pattern (many small instances)

### Envoy's Approach

Envoy uses one event loop per worker thread:
- Multiple worker threads (typically one per CPU core)
- Each worker handles thousands of connections
- Uses libevent (C library) instead of Tokio
- Similar concepts: non-blocking I/O, event-driven

### What We Learned

| Concept | Application |
|---------|-------------|
| Event loops | Core of all high-performance servers |
| Futures | Represent async operations |
| Tasks vs Threads | Lightweight concurrency |
| Tokio runtime | Rust's async executor |

---

## Exercises for Further Practice

1. **Timeout handling**: Add a 30-second idle timeout that closes inactive connections

2. **Connection limit**: Limit to 100 concurrent connections; reject new ones with a message

3. **Metrics**: Track total bytes read/written across all connections

4. **Graceful rejection**: When at capacity, accept the connection, send "Server busy", then close

5. **Single-threaded vs Multi-threaded**: Run benchmarks with both runtime flavors

---

## Summary

- Blocking I/O doesn't scale; event-driven I/O does
- `epoll`/`kqueue` let one thread monitor thousands of sockets
- Futures represent pending async work
- `async`/`await` is syntactic sugar for state machines
- Tokio provides the runtime to execute async code
- `tokio::spawn` creates lightweight tasks, not OS threads
- Next: Sharing state between tasks safely

---

**Previous:** [Chapter 1.1: TCP Sockets in Rust](chapter1_1.md)
**Next:** [Chapter 1.3: Shared State and Synchronization](chapter1_3.md)
