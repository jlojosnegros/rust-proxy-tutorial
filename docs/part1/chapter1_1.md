# Chapter 1.1: TCP Sockets in Rust

## Learning Objectives

By the end of this chapter, you will:
- Understand TCP fundamentals (3-way handshake, streams, ports)
- Know how the Berkeley sockets API works
- Implement a synchronous TCP echo server
- Handle multiple connections with threads
- Understand why threads have limitations at scale

## Theory

### What is TCP?

TCP (Transmission Control Protocol) is a **connection-oriented, reliable** protocol that provides ordered, error-checked delivery of bytes between applications.

```mermaid
sequenceDiagram
    participant Client
    participant Server

    Note over Client,Server: TCP 3-Way Handshake
    Client->>Server: SYN (seq=x)
    Server->>Client: SYN-ACK (seq=y, ack=x+1)
    Client->>Server: ACK (ack=y+1)

    Note over Client,Server: Connection Established
    Client->>Server: Data
    Server->>Client: ACK
    Server->>Client: Data
    Client->>Server: ACK

    Note over Client,Server: Connection Termination
    Client->>Server: FIN
    Server->>Client: ACK
    Server->>Client: FIN
    Client->>Server: ACK
```

**Key TCP Properties:**

1. **Connection-oriented**: Before sending data, client and server establish a connection via 3-way handshake
2. **Reliable**: Lost packets are retransmitted, duplicates are discarded
3. **Ordered**: Data arrives in the order it was sent
4. **Stream-based**: No message boundaries - it's a continuous stream of bytes
5. **Flow control**: Sender doesn't overwhelm slow receivers
6. **Congestion control**: Adapts to network conditions

### The Berkeley Sockets API

The sockets API originated in BSD Unix (1983) and became the standard network programming interface. Even modern abstractions like Rust's `std::net` are thin wrappers over these system calls.

**Core Concepts:**

| Concept | Description |
|---------|-------------|
| **Socket** | An endpoint for communication (file descriptor) |
| **Bind** | Associate socket with local address (IP:port) |
| **Listen** | Mark socket as passive (accepting connections) |
| **Accept** | Wait for and accept incoming connection |
| **Connect** | Initiate connection to remote address |
| **Read/Write** | Send and receive data |
| **Close** | Terminate the connection |

**Server Flow:**
```
socket() → bind() → listen() → accept() → read/write → close()
```

**Client Flow:**
```
socket() → connect() → read/write → close()
```

### How `std::net` Wraps System Calls

Rust's `std::net` module provides safe abstractions over raw sockets:

```rust
// TcpListener wraps: socket() + bind() + listen()
let listener = TcpListener::bind("127.0.0.1:8080")?;

// accept() returns a TcpStream (the connected socket)
let (stream, addr) = listener.accept()?;

// TcpStream wraps read()/write() via std::io::Read/Write traits
stream.read(&mut buffer)?;
stream.write(&data)?;

// Drop implements close()
drop(stream);
```

### Port Numbers

- Ports 0-1023: "Well-known" ports (require root on Unix)
- Ports 1024-49151: "Registered" ports
- Ports 49152-65535: "Dynamic/ephemeral" ports

For development, use ports > 1024 to avoid permission issues.

### The Echo Protocol

The simplest network protocol: whatever the client sends, the server sends back. It's perfect for learning because:
- No parsing needed
- Easy to test manually with `nc` (netcat)
- Isolates networking concerns from application logic

---

## Exercise 1: Single-Connection Echo Server

### Requirements

Build an echo server that:
1. Listens on `127.0.0.1:8080`
2. Accepts one connection
3. Echoes all received data back to the client
4. Closes when the client disconnects

### Hints

- Use `TcpListener::bind()` and `listener.accept()`
- Use a loop to continuously read and write
- `stream.read()` returns 0 when the client closes the connection
- Use `std::io::Read` and `std::io::Write` traits

### Starter Code

Create a new project:

```bash
cargo new echo_server_sync
cd echo_server_sync
```

```rust
// src/main.rs
use std::io::{Read, Write};
use std::net::TcpListener;

fn main() -> std::io::Result<()> {
    // TODO: Bind to 127.0.0.1:8080

    // TODO: Accept a connection

    // TODO: Loop: read into buffer, write buffer back

    // TODO: Exit when read returns 0

    Ok(())
}
```

### Testing

In one terminal:
```bash
cargo run
```

In another terminal:
```bash
nc localhost 8080
# Type messages, they should echo back
# Press Ctrl+C to disconnect
```

---

## Solution 1: Single-Connection Echo Server

```rust
// src/main.rs
use std::io::{Read, Write};
use std::net::TcpListener;

fn main() -> std::io::Result<()> {
    // Create a TCP listener socket
    // bind() combines socket() + bind() + listen() system calls
    let listener = TcpListener::bind("127.0.0.1:8080")?;
    println!("Server listening on 127.0.0.1:8080");

    // Accept a single connection
    // This blocks until a client connects
    // Returns the connected socket (TcpStream) and client's address
    let (mut stream, addr) = listener.accept()?;
    println!("Client connected from {}", addr);

    // Buffer for reading data
    // 1024 bytes is a reasonable starting size
    let mut buffer = [0u8; 1024];

    loop {
        // Read data from the client
        // read() blocks until data is available or connection closes
        // Returns the number of bytes read
        let bytes_read = stream.read(&mut buffer)?;

        // 0 bytes means the client closed the connection
        if bytes_read == 0 {
            println!("Client disconnected");
            break;
        }

        println!("Received {} bytes", bytes_read);

        // Echo the data back
        // write_all ensures all bytes are written
        // (write might write fewer bytes than requested)
        stream.write_all(&buffer[..bytes_read])?;
    }

    Ok(())
}
```

**Key Points:**

1. `read()` is **blocking** - it waits until data arrives or the connection closes
2. `read()` returns `Ok(0)` when the peer closes the connection (EOF)
3. We slice the buffer `&buffer[..bytes_read]` to only write what we read
4. `write_all()` vs `write()`: `write()` might write fewer bytes; `write_all()` keeps trying

---

## Exercise 2: Multi-Connection with Threads

### The Problem

Try this with your single-connection server:

1. Start the server
2. Connect with `nc localhost 8080`
3. In a third terminal, try `nc localhost 8080`

The second client **blocks** until the first disconnects! This is unacceptable for a real server.

### Requirements

Modify the server to:
1. Accept multiple connections concurrently
2. Each connection runs in its own thread
3. Log which thread is handling each connection

### Hints

- Use `std::thread::spawn()`
- The main thread should loop forever accepting connections
- Each spawned thread handles one connection
- Be careful with ownership: `stream` must move into the closure

### Starter Code

```rust
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080")?;
    println!("Server listening on 127.0.0.1:8080");

    // TODO: Loop forever accepting connections
    for stream in listener.incoming() {
        let stream = stream?;

        // TODO: Spawn a thread to handle this connection
        // TODO: Move the handling logic into the thread
    }

    Ok(())
}

fn handle_client(/* TODO */) {
    // TODO: Move the echo logic here
}
```

---

## Solution 2: Multi-Connection with Threads

```rust
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080")?;
    println!("Server listening on 127.0.0.1:8080");

    // Loop forever accepting connections
    // incoming() returns an iterator of Result<TcpStream>
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                // Spawn a new thread for each connection
                // move || takes ownership of stream
                thread::spawn(move || {
                    if let Err(e) = handle_client(stream) {
                        eprintln!("Error handling client: {}", e);
                    }
                });
            }
            Err(e) => {
                eprintln!("Error accepting connection: {}", e);
            }
        }
    }

    Ok(())
}

fn handle_client(mut stream: TcpStream) -> std::io::Result<()> {
    let addr = stream.peer_addr()?;
    let thread_id = thread::current().id();
    println!("[{:?}] Client connected from {}", thread_id, addr);

    let mut buffer = [0u8; 1024];

    loop {
        let bytes_read = stream.read(&mut buffer)?;

        if bytes_read == 0 {
            println!("[{:?}] Client {} disconnected", thread_id, addr);
            break;
        }

        println!("[{:?}] Received {} bytes from {}", thread_id, bytes_read, addr);
        stream.write_all(&buffer[..bytes_read])?;
    }

    Ok(())
}
```

**Key Points:**

1. `thread::spawn(move || ...)` creates a new OS thread
2. `move` keyword transfers ownership of `stream` to the closure
3. Each thread gets a unique `ThreadId` (not the OS thread ID)
4. The main thread never exits - it loops forever accepting

---

## Deep Dive: Why Threads Are Expensive

### Resource Costs

Each thread consumes:

| Resource | Typical Value | 10,000 Connections |
|----------|---------------|-------------------|
| Stack memory | 2-8 MB | 20-80 GB |
| Kernel data structures | ~1 KB | 10 MB |
| Context switch overhead | ~1-10 μs | Constant thrashing |

### The C10K Problem

In 1999, Dan Kegel posed the "C10K Problem": how do you handle 10,000 concurrent connections?

**Thread-per-connection limitations:**
- 10,000 threads × 2MB stack = 20GB RAM just for stacks
- Context switching becomes a bottleneck
- Cache thrashing as threads compete for CPU

**Modern servers handle millions of connections** - clearly not with one thread each.

### Experiment: Thread Limits

Try this on your system:

```rust
use std::thread;

fn main() {
    let mut handles = vec![];

    for i in 0.. {
        match thread::Builder::new()
            .stack_size(1024 * 1024) // 1MB stack
            .spawn(move || {
                // Do nothing, just exist
                loop { thread::park(); }
            }) {
            Ok(handle) => handles.push(handle),
            Err(e) => {
                println!("Failed at thread {}: {}", i, e);
                break;
            }
        }
    }
}
```

On most systems, you'll hit limits around 1,000-30,000 threads.

### The Solution: Event-Driven I/O

Instead of one thread per connection:
- Use a small thread pool
- Register interest in events (data available, connection ready)
- React to events as they happen

This is what we'll learn in **Chapter 1.2** with async I/O and Tokio.

---

## Reflection: Connection to Envoy

### How Envoy Handles Connections

Envoy is a **single-process, multi-threaded** proxy:

1. **Worker threads**: Fixed number (typically one per CPU core)
2. **Event loop per worker**: Each worker runs an event loop (libevent-based)
3. **Connections distributed**: Kernel distributes connections across workers via `SO_REUSEPORT`

```
┌─────────────────────────────────────────┐
│                Envoy                     │
├─────────┬─────────┬─────────┬───────────┤
│ Worker 1│ Worker 2│ Worker 3│ Worker N  │
│ (event  │ (event  │ (event  │ (event    │
│  loop)  │  loop)  │  loop)  │  loop)    │
└─────────┴─────────┴─────────┴───────────┘
```

Each worker handles **thousands of connections** on a single thread using async I/O.

### What We Learned

| Concept | Relevance |
|---------|-----------|
| TCP handshake | Every Envoy connection starts here |
| Blocking I/O | Why Envoy DOESN'T use it |
| Thread-per-connection | Why Envoy uses event loops instead |
| C10K problem | Motivates Envoy's entire architecture |

### Looking Ahead

In the next chapter, we'll replace blocking I/O with **async I/O using Tokio**. This will let us handle thousands of connections per thread, just like Envoy.

---

## Exercises for Further Practice

1. **Add a connection counter**: Track how many total connections have been accepted (hint: `AtomicUsize`)

2. **Add timestamps**: Log when each connection starts and ends, with duration

3. **Limit concurrent connections**: Only allow 10 simultaneous connections; reject others with an error message

4. **Uppercase echo**: Echo back the data, but converted to uppercase

5. **Echo with prefix**: Prepend each echoed message with "ECHO: "

---

## Summary

- TCP is a connection-oriented, reliable byte stream protocol
- `std::net::TcpListener` and `TcpStream` wrap the sockets API
- A simple echo server reads and writes in a loop
- Thread-per-connection works but doesn't scale
- Next: async I/O to handle thousands of connections efficiently

---

**Next Chapter:** [Chapter 1.2: Async I/O with Tokio](chapter1_2.md)
