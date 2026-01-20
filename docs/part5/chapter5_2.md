# Chapter 5.2: Virtual Hosts

## Learning Objectives

By the end of this chapter, you will:
- Route requests based on Host header
- Configure multiple backends per host
- Handle default/fallback routing
- Return 404 for unknown hosts

## Theory

### What are Virtual Hosts?

Virtual hosting allows one server/proxy to serve multiple domains:

```mermaid
flowchart LR
    C[Client] --> P[Proxy :80]
    P -->|Host: api.example.com| A[API Server]
    P -->|Host: web.example.com| W[Web Server]
    P -->|Host: *| D[Default]
```

### Routing Logic

```rust
fn select_upstream(host: &str, config: &Config) -> Option<&Upstream> {
    // Exact match first
    if let Some(upstream) = config.vhosts.get(host) {
        return Some(upstream);
    }

    // Wildcard match (*.example.com)
    for (pattern, upstream) in &config.vhosts {
        if pattern.starts_with("*.") {
            let suffix = &pattern[1..]; // .example.com
            if host.ends_with(suffix) {
                return Some(upstream);
            }
        }
    }

    // Default fallback
    config.vhosts.get("*")
}
```

---

## Implementation

```rust
use std::collections::HashMap;
use serde::Deserialize;

#[derive(Debug, Deserialize, Clone)]
struct VirtualHost {
    host: String,
    upstream: String,
}

#[derive(Debug, Deserialize)]
struct Config {
    listen: String,
    default_upstream: Option<String>,
    virtual_hosts: Vec<VirtualHost>,
}

struct Router {
    hosts: HashMap<String, String>,
    default: Option<String>,
}

impl Router {
    fn from_config(config: &Config) -> Self {
        let mut hosts = HashMap::new();
        for vh in &config.virtual_hosts {
            hosts.insert(vh.host.clone(), vh.upstream.clone());
        }
        Self {
            hosts,
            default: config.default_upstream.clone(),
        }
    }

    fn route(&self, host: &str) -> Option<&str> {
        // Remove port if present
        let host = host.split(':').next().unwrap_or(host);

        // Exact match
        if let Some(upstream) = self.hosts.get(host) {
            return Some(upstream);
        }

        // Wildcard match
        for (pattern, upstream) in &self.hosts {
            if pattern.starts_with("*.") {
                let suffix = &pattern[1..];
                if host.ends_with(suffix) {
                    return Some(upstream);
                }
            }
        }

        // Default
        self.default.as_deref()
    }
}
```

### Configuration

```yaml
listen: "0.0.0.0:8080"
default_upstream: "127.0.0.1:9000"

virtual_hosts:
  - host: "api.example.com"
    upstream: "127.0.0.1:9001"

  - host: "web.example.com"
    upstream: "127.0.0.1:9002"

  - host: "*.staging.example.com"
    upstream: "127.0.0.1:9003"
```

---

## 404 for Unknown Hosts

```rust
async fn handle_request(req: &HttpRequest, router: &Router) -> HttpResponse {
    let host = req.headers.get("host").map(|s| s.as_str()).unwrap_or("");

    match router.route(host) {
        Some(upstream) => {
            // Forward to upstream
            forward_request(req, upstream).await
        }
        None => {
            // No matching virtual host
            HttpResponse {
                version: "HTTP/1.1".to_string(),
                status: 404,
                reason: "Not Found".to_string(),
                headers: HashMap::new(),
                body: Bytes::from("No virtual host configured for this domain"),
            }
        }
    }
}
```

---

## Summary

- Virtual hosts enable multi-tenant proxies
- Match on Host header for routing
- Support wildcards for subdomains
- Next: Path-based routing

---

**Previous:** [Chapter 5.1: HTTP Reverse Proxy](chapter5_1.md)
**Next:** [Chapter 5.3: Path-Based Routing](chapter5_3.md)
