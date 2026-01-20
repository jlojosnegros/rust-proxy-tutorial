# RustProxy Tutorial

A hands-on tutorial for learning networking, Rust, and proxy architecture by building an L7 proxy with Envoy-like functionality.

## Philosophy

This is a **learning project**, not a production proxy. Each chapter:

1. **Theory**: Deep explanation of concepts, trade-offs, and internals
2. **Study Reference**: ztunnel/Envoy code to read before implementing
3. **Exercise**: What to build, with requirements and hints
4. **Solution**: Complete working code with explanatory comments
5. **Reflection**: Connections to real-world proxy implementations

## Prerequisites

- Basic Rust knowledge (ownership, borrowing, Result/Option, structs, traits)
- Command line familiarity
- Curiosity about networking

## Tutorial Structure

| Part | Chapters | Focus |
|------|----------|-------|
| **Part 1: Foundations** | 4 | Rust + Async + TCP basics |
| **Part 2: Basic L4** | 3 | Simple TCP forwarding |
| **Part 3: Production L4** | 10 | Real-world features |
| **Part 4: L4→L7 Transition** | 4 | Protocol awareness |
| **Part 5: Basic L7** | 4 | HTTP reverse proxy |
| **Part 6: Advanced L7** | 7 | Filters, HTTP/2, gRPC |
| **Part 7: Dynamic Config** | 4 | xDS-like updates |

**Total: 36 chapters**

## Quick Start

```bash
# Clone this tutorial
cd rustproxy-tutorial

# Start with Part 1, Chapter 1
cd exercises/part1/chapter1_1

# Read the chapter docs
cat ../../../docs/part1/chapter1_1.md

# Try the exercises, then compare with solutions
cd ../../../solutions/part1/chapter1_1
```

## Part Overview

### Part 1: Foundations (Applied Networking in Rust)
Build async networking intuition. Start with blocking TCP, understand why async matters, master Tokio patterns.

### Part 2: Basic L4 Proxy
Forward TCP connections. Understand what "L4 proxy" means and why it's simpler than L7.

### Part 3: Production-Ready L4 Proxy
Add connection pooling, TLS, load balancing, health checking, metrics. Make it deployable.

### Part 4: Transition to L7
Learn protocol detection and HTTP parsing. Bridge the gap between bytes and structured messages.

### Part 5: Basic L7 HTTP Proxy
Build an HTTP-aware reverse proxy with routing by host and path.

### Part 6: Advanced L7 Features
Implement filter chains (Envoy's core abstraction), rate limiting, compression, HTTP/2, gRPC.

### Part 7: Dynamic Configuration
Build xDS-lite for runtime configuration updates.

## Learning Resources

- [ztunnel source code](https://github.com/istio/ztunnel) - Rust L4 proxy for Istio
- [Envoy source code](https://github.com/envoyproxy/envoy) - C++ L7 proxy
- [Tokio tutorial](https://tokio.rs/tokio/tutorial) - Async Rust
- [The Rust Book](https://doc.rust-lang.org/book/) - Rust fundamentals

## Progress Tracking

Use this checklist to track your progress:

- [ ] **Part 1: Foundations**
  - [ ] Chapter 1.1: TCP Sockets in Rust
  - [ ] Chapter 1.2: Async I/O with Tokio
  - [ ] Chapter 1.3: Shared State and Synchronization
  - [ ] Chapter 1.4: Graceful Shutdown
  - [ ] Part 1 Milestone: Async Echo Server

- [ ] **Part 2: Basic L4 Proxy**
  - [ ] Chapter 2.1: TCP Forwarding
  - [ ] Chapter 2.2: Bidirectional Proxying
  - [ ] Chapter 2.3: Configuration
  - [ ] Part 2 Milestone: Configurable L4 Proxy

- [ ] **Part 3: Production L4**
  - [ ] Chapter 3.1: Connection Pooling
  - [ ] Chapter 3.2: Timeouts and Error Handling
  - [ ] Chapter 3.3: Observability - Logging
  - [ ] Chapter 3.4: Observability - Metrics
  - [ ] Chapter 3.5: TLS Client
  - [ ] Chapter 3.6: TLS Server
  - [ ] Chapter 3.7: mTLS (Mutual TLS)
  - [ ] Chapter 3.8: Load Balancing
  - [ ] Chapter 3.9: Health Checking
  - [ ] Chapter 3.10: Configuration Reload

*Continue in docs/progress.md...*
