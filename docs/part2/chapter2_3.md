# Chapter 2.3: Configuration

## Learning Objectives

By the end of this chapter, you will:
- Parse YAML/TOML configuration files with serde
- Design a configuration structure for a proxy
- Support multiple listeners and upstreams
- Implement port-based routing
- Understand Envoy's configuration model

## Theory

### Why Configuration?

Hard-coded values don't scale:
- Can't change behavior without recompiling
- Different environments need different settings
- Multiple listeners/upstreams need flexible mapping

A configurable proxy separates **what to do** (code) from **how to do it** (config).

### Configuration File Formats

| Format | Pros | Cons |
|--------|------|------|
| **YAML** | Human-readable, widely used | Whitespace-sensitive |
| **TOML** | Simple, Rust-native | Less common |
| **JSON** | Universal | Verbose, no comments |
| **Environment vars** | 12-factor app friendly | Limited structure |

We'll use YAML (like Envoy/Kubernetes) but the concepts apply to any format.

### Envoy's Configuration Model

Envoy has a hierarchical configuration:

```yaml
static_resources:
  listeners:
    - name: listener_0
      address:
        socket_address:
          address: 0.0.0.0
          port_value: 8080
      filter_chains:
        - filters:
            - name: envoy.filters.network.tcp_proxy
              typed_config:
                cluster: upstream_cluster

  clusters:
    - name: upstream_cluster
      endpoints:
        - lb_endpoints:
            - endpoint:
                address:
                  socket_address:
                    address: 127.0.0.1
                    port_value: 9090
```

**Key concepts:**
- **Listener**: Where to accept connections
- **Cluster**: Group of upstream endpoints
- **Filter**: What to do with connections

We'll build a simplified version of this model.

### Serde: Serialization/Deserialization

Serde is Rust's standard for (de)serialization:

```rust
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
struct Config {
    listen_port: u16,
    upstream_host: String,
    upstream_port: u16,
}

// Parse from YAML
let config: Config = serde_yaml::from_str(&yaml_content)?;

// Parse from TOML
let config: Config = toml::from_str(&toml_content)?;
```

---

## Exercise 1: Simple Configuration File

### Requirements

Add configuration file support:
1. Read config from `config.yaml`
2. Configure listen address and upstream address
3. Fall back to defaults if no config file

### Configuration Format

```yaml
# config.yaml
listen:
  address: "127.0.0.1"
  port: 8080

upstream:
  address: "127.0.0.1"
  port: 9090
```

### Dependencies

Add to `Cargo.toml`:
```toml
[dependencies]
tokio = { version = "1", features = ["full"] }
serde = { version = "1", features = ["derive"] }
serde_yaml = "0.9"
```

---

## Solution 1: Simple Configuration File

```rust
use serde::Deserialize;
use std::fs;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug, Deserialize)]
struct Config {
    listen: Address,
    upstream: Address,
}

#[derive(Debug, Deserialize, Clone)]
struct Address {
    address: String,
    port: u16,
}

impl Address {
    fn to_string(&self) -> String {
        format!("{}:{}", self.address, self.port)
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: Address {
                address: "127.0.0.1".to_string(),
                port: 8080,
            },
            upstream: Address {
                address: "127.0.0.1".to_string(),
                port: 9090,
            },
        }
    }
}

fn load_config() -> Config {
    match fs::read_to_string("config.yaml") {
        Ok(content) => {
            match serde_yaml::from_str(&content) {
                Ok(config) => {
                    println!("Loaded configuration from config.yaml");
                    config
                }
                Err(e) => {
                    eprintln!("Failed to parse config.yaml: {}. Using defaults.", e);
                    Config::default()
                }
            }
        }
        Err(_) => {
            println!("No config.yaml found. Using defaults.");
            Config::default()
        }
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let config = load_config();
    println!("Configuration: {:?}", config);

    let listener = TcpListener::bind(config.listen.to_string()).await?;
    println!("Proxy listening on {}", config.listen.to_string());

    let upstream_addr = config.upstream.to_string();

    loop {
        let (client, addr) = listener.accept().await?;
        println!("[{}] Client connected", addr);

        let upstream_addr = upstream_addr.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(client, &upstream_addr).await {
                eprintln!("[{}] Error: {}", addr, e);
            }
        });
    }
}

async fn handle_connection(
    mut client: TcpStream,
    upstream_addr: &str,
) -> std::io::Result<()> {
    let mut upstream = TcpStream::connect(upstream_addr).await?;
    let (up, down) = copy_bidirectional(&mut client, &mut upstream).await?;
    println!("Transfer: {} up, {} down", up, down);
    Ok(())
}
```

---

## Exercise 2: Multiple Listeners

### Requirements

Support multiple listeners with different upstreams:
1. Each listener maps to a specific upstream
2. Configuration specifies multiple listener→upstream pairs
3. Start all listeners concurrently

### Configuration Format

```yaml
# config.yaml
listeners:
  - name: web
    listen:
      address: "127.0.0.1"
      port: 8080
    upstream:
      address: "127.0.0.1"
      port: 9080

  - name: api
    listen:
      address: "127.0.0.1"
      port: 8081
    upstream:
      address: "127.0.0.1"
      port: 9081

  - name: grpc
    listen:
      address: "127.0.0.1"
      port: 8082
    upstream:
      address: "127.0.0.1"
      port: 9082
```

---

## Solution 2: Multiple Listeners

```rust
use serde::Deserialize;
use std::fs;
use std::sync::Arc;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug, Deserialize)]
struct Config {
    listeners: Vec<ListenerConfig>,
}

#[derive(Debug, Deserialize, Clone)]
struct ListenerConfig {
    name: String,
    listen: Address,
    upstream: Address,
}

#[derive(Debug, Deserialize, Clone)]
struct Address {
    address: String,
    port: u16,
}

impl Address {
    fn to_socket_addr(&self) -> String {
        format!("{}:{}", self.address, self.port)
    }
}

fn load_config() -> Config {
    let content = fs::read_to_string("config.yaml")
        .expect("Failed to read config.yaml");
    serde_yaml::from_str(&content)
        .expect("Failed to parse config.yaml")
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let config = load_config();
    println!("Loaded {} listeners", config.listeners.len());

    let mut handles = vec![];

    for listener_config in config.listeners {
        let handle = tokio::spawn(async move {
            if let Err(e) = run_listener(listener_config).await {
                eprintln!("Listener error: {}", e);
            }
        });
        handles.push(handle);
    }

    // Wait for all listeners (they run forever)
    for handle in handles {
        let _ = handle.await;
    }

    Ok(())
}

async fn run_listener(config: ListenerConfig) -> std::io::Result<()> {
    let listener = TcpListener::bind(config.listen.to_socket_addr()).await?;
    println!(
        "[{}] Listening on {} -> {}",
        config.name,
        config.listen.to_socket_addr(),
        config.upstream.to_socket_addr()
    );

    let upstream_addr = Arc::new(config.upstream.to_socket_addr());
    let name = Arc::new(config.name);

    loop {
        let (client, addr) = listener.accept().await?;

        let upstream_addr = upstream_addr.clone();
        let name = name.clone();

        tokio::spawn(async move {
            println!("[{}] {} connected", name, addr);
            if let Err(e) = handle_connection(client, &upstream_addr).await {
                eprintln!("[{}] {} error: {}", name, addr, e);
            }
            println!("[{}] {} disconnected", name, addr);
        });
    }
}

async fn handle_connection(
    mut client: TcpStream,
    upstream_addr: &str,
) -> std::io::Result<()> {
    let mut upstream = TcpStream::connect(upstream_addr).await?;
    copy_bidirectional(&mut client, &mut upstream).await?;
    Ok(())
}
```

---

## Deep Dive: Configuration Validation

### Validate at Load Time

Catch errors early, not at runtime:

```rust
impl Config {
    fn validate(&self) -> Result<(), String> {
        if self.listeners.is_empty() {
            return Err("At least one listener is required".to_string());
        }

        for (i, listener) in self.listeners.iter().enumerate() {
            if listener.name.is_empty() {
                return Err(format!("Listener {} has no name", i));
            }

            if listener.listen.port == 0 {
                return Err(format!(
                    "Listener '{}' has invalid port 0",
                    listener.name
                ));
            }

            // Check for duplicate listen addresses
            for (j, other) in self.listeners.iter().enumerate() {
                if i != j && listener.listen.to_socket_addr() == other.listen.to_socket_addr() {
                    return Err(format!(
                        "Duplicate listen address: {}",
                        listener.listen.to_socket_addr()
                    ));
                }
            }
        }

        Ok(())
    }
}
```

### Environment Variable Override

Support environment variables for container deployment:

```rust
impl Address {
    fn from_env_or_config(
        env_addr: &str,
        env_port: &str,
        default: &Address,
    ) -> Self {
        Address {
            address: std::env::var(env_addr)
                .unwrap_or_else(|_| default.address.clone()),
            port: std::env::var(env_port)
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(default.port),
        }
    }
}
```

---

## Reflection: Envoy's Configuration Philosophy

### Static vs Dynamic

Envoy supports both:

**Static** (what we're building):
- Configuration loaded at startup
- Changes require restart
- Simple, predictable

**Dynamic** (xDS):
- Configuration updated at runtime via gRPC
- No restart needed
- Complex, powerful

We'll implement dynamic configuration in Part 7.

### Configuration as Code

Modern practice: store config in version control:
- Config changes are reviewed like code
- History and rollback
- CI/CD can validate config

---

## Part 2 Milestone: Configurable L4 Proxy

Combining all of Part 2, here's our configurable proxy:

```yaml
# config.yaml
listeners:
  - name: http-proxy
    listen:
      address: "0.0.0.0"
      port: 8080
    upstream:
      address: "httpbin.org"
      port: 80

  - name: redis-proxy
    listen:
      address: "0.0.0.0"
      port: 6379
    upstream:
      address: "localhost"
      port: 16379

settings:
  connect_timeout_ms: 5000
  idle_timeout_ms: 60000
  max_connections: 1000
```

This proxy can:
- Listen on multiple ports
- Route to different upstreams
- Configure timeouts
- Limit connections

---

## Exercises for Further Practice

1. **TOML support**: Add alternative TOML configuration parsing

2. **Command-line override**: Use `clap` to override config via CLI flags

3. **Config reload**: Watch config file and reload on changes (SIGHUP)

4. **Schema validation**: Use `schemars` to generate JSON schema for config

5. **Secrets handling**: Load upstream credentials from environment variables

---

## Summary

- Serde provides flexible serialization for any format
- Configuration separates behavior from code
- Multiple listeners enable multi-protocol proxies
- Validate configuration at load time
- Environment variables enable container deployment
- Next: Part 3 adds production features (TLS, metrics, health checks)

---

**Previous:** [Chapter 2.2: Bidirectional Proxying](chapter2_2.md)
**Next:** [Part 3: Production-Ready L4 Proxy](../part3/chapter3_1.md)
