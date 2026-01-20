# Chapter 3.10: Configuration Reload

## Learning Objectives

- Implement hot configuration reload
- Handle graceful connection draining during reload
- Watch configuration files for changes
- Understand Envoy's hot restart vs ztunnel's approach

## Theory

### Why Hot Reload?

- Update routing rules without downtime
- Change upstream endpoints dynamically
- Rotate TLS certificates
- Enable/disable features

### Reload Strategies

| Strategy | Downtime | Complexity | Connection Handling |
|----------|----------|------------|---------------------|
| Restart | Brief | Low | Drop all |
| Signal-based | None | Medium | Drain + reload |
| File watch | None | Medium | Atomic swap |
| xDS (dynamic) | None | High | Seamless |

### Implementation Pattern

```rust
use notify::{Watcher, RecursiveMode, watcher};
use std::sync::mpsc::channel;

// Watch for config file changes
let (tx, rx) = channel();
let mut watcher = watcher(tx, Duration::from_secs(2))?;
watcher.watch("config.yaml", RecursiveMode::NonRecursive)?;

loop {
    match rx.recv() {
        Ok(DebouncedEvent::Write(_)) => {
            println!("Config changed, reloading...");
            let new_config = load_config()?;
            config_holder.swap(Arc::new(new_config));
        }
        _ => {}
    }
}
```

### Atomic Configuration Swap

```rust
use arc_swap::ArcSwap;

let config = ArcSwap::new(Arc::new(initial_config));

// In handler:
let current = config.load();

// On reload:
config.store(Arc::new(new_config));
```

## Study: ztunnel Connection Manager

ztunnel drains connections during configuration changes:

```rust
pub async fn drain(&self) {
    self.drain_tx.send(DrainState::Draining).unwrap();

    // Wait for connections with timeout
    tokio::time::timeout(
        self.drain_timeout,
        self.wait_for_connections(),
    ).await;
}
```

## Exercises

1. Implement config file watching with `notify` crate
2. Use `arc_swap` for atomic configuration updates
3. Add SIGHUP handler for manual reload trigger
4. Implement graceful drain during reload

---

## Part 3 Complete!

You've built a production-ready L4 proxy with:
- Connection pooling
- Timeouts and retries
- Structured logging
- Prometheus metrics
- TLS client and server
- Mutual TLS
- Load balancing
- Health checking
- Configuration reload

**Next:** [Part 4: Transition to L7](../part4/chapter4_1.md) - Protocol detection and HTTP awareness

---

**Previous:** [Chapter 3.9: Health Checking](chapter3_9.md)
**Next:** [Part 4: Transition to L7](../part4/chapter4_1.md)
