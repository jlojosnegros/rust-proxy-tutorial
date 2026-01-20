# Chapter 3.4: Observability - Metrics

## Learning Objectives

By the end of this chapter, you will:
- Understand the types of metrics: counters, gauges, histograms
- Expose Prometheus metrics from a proxy
- Track connection counts, bytes transferred, latencies
- Create a `/metrics` HTTP endpoint
- Understand Envoy's metrics model

## Theory

### Why Metrics?

Logs tell you **what happened**. Metrics tell you **how much** and **how fast**.

| Question | Logs | Metrics |
|----------|------|---------|
| Why did request X fail? | ✅ | ❌ |
| What's the error rate? | ❌ | ✅ |
| What's the p99 latency? | ❌ | ✅ |
| Is traffic increasing? | ❌ | ✅ |

### Metric Types

```mermaid
graph LR
    subgraph Counter
        C[Only increases]
        C --> C1[Total requests]
        C --> C2[Total bytes]
        C --> C3[Error count]
    end

    subgraph Gauge
        G[Can increase or decrease]
        G --> G1[Active connections]
        G --> G2[Pool size]
        G --> G3[Memory usage]
    end

    subgraph Histogram
        H[Distribution of values]
        H --> H1[Request latency]
        H --> H2[Response sizes]
        H --> H3[Queue wait time]
    end
```

| Type | Behavior | Example |
|------|----------|---------|
| **Counter** | Monotonically increasing | `requests_total` |
| **Gauge** | Can go up or down | `connections_active` |
| **Histogram** | Bucketed distribution | `request_duration_seconds` |

### Prometheus Format

Prometheus scrapes metrics from HTTP endpoints in a text format:

```
# HELP proxy_requests_total Total number of requests
# TYPE proxy_requests_total counter
proxy_requests_total{status="success"} 1234
proxy_requests_total{status="error"} 56

# HELP proxy_connections_active Current active connections
# TYPE proxy_connections_active gauge
proxy_connections_active 42

# HELP proxy_request_duration_seconds Request latency histogram
# TYPE proxy_request_duration_seconds histogram
proxy_request_duration_seconds_bucket{le="0.01"} 100
proxy_request_duration_seconds_bucket{le="0.1"} 450
proxy_request_duration_seconds_bucket{le="1.0"} 498
proxy_request_duration_seconds_bucket{le="+Inf"} 500
proxy_request_duration_seconds_sum 45.67
proxy_request_duration_seconds_count 500
```

### Labels

Labels add dimensions to metrics:

```
# Without labels - one metric
requests_total 1000

# With labels - multiple series
requests_total{upstream="service-a"} 600
requests_total{upstream="service-b"} 400
```

**Warning**: High cardinality labels (like user_id) can explode memory usage.

---

## Exercise 1: Basic Metrics

### Requirements

Add metrics to the proxy:
1. Counter: total connections
2. Gauge: active connections
3. Counter: total bytes sent/received
4. Expose on `/metrics` endpoint

### Dependencies

```toml
[dependencies]
tokio = { version = "1", features = ["full"] }
prometheus = "0.13"
hyper = { version = "1", features = ["server", "http1"] }
hyper-util = { version = "0.1", features = ["tokio"] }
http-body-util = "0.1"
```

---

## Solution 1: Basic Metrics

```rust
use prometheus::{
    register_counter, register_gauge, Counter, Encoder, Gauge, TextEncoder,
};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;

struct Metrics {
    connections_total: Counter,
    connections_active: Gauge,
    bytes_sent: Counter,
    bytes_received: Counter,
}

impl Metrics {
    fn new() -> Self {
        Self {
            connections_total: register_counter!(
                "proxy_connections_total",
                "Total number of connections"
            )
            .unwrap(),
            connections_active: register_gauge!(
                "proxy_connections_active",
                "Current active connections"
            )
            .unwrap(),
            bytes_sent: register_counter!(
                "proxy_bytes_sent_total",
                "Total bytes sent to clients"
            )
            .unwrap(),
            bytes_received: register_counter!(
                "proxy_bytes_received_total",
                "Total bytes received from clients"
            )
            .unwrap(),
        }
    }
}

async fn metrics_handler(
    _req: Request<hyper::body::Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let encoder = TextEncoder::new();
    let metric_families = prometheus::gather();
    let mut buffer = Vec::new();
    encoder.encode(&metric_families, &mut buffer).unwrap();

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", encoder.format_type())
        .body(Full::new(Bytes::from(buffer)))
        .unwrap())
}

async fn run_metrics_server(addr: SocketAddr) {
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    println!("Metrics server on http://{}/metrics", addr);

    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let io = TokioIo::new(stream);

        tokio::spawn(async move {
            let service = service_fn(metrics_handler);
            if let Err(e) = http1::Builder::new().serve_connection(io, service).await {
                eprintln!("Metrics server error: {}", e);
            }
        });
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let metrics = Arc::new(Metrics::new());

    // Start metrics server
    tokio::spawn(run_metrics_server("127.0.0.1:9090".parse().unwrap()));

    // Start proxy
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        let metrics = metrics.clone();

        metrics.connections_total.inc();
        metrics.connections_active.inc();

        tokio::spawn(async move {
            let result = handle_connection(client, metrics.clone()).await;

            metrics.connections_active.dec();

            if let Err(e) = result {
                eprintln!("[{}] Error: {}", addr, e);
            }
        });
    }
}

async fn handle_connection(
    mut client: TcpStream,
    metrics: Arc<Metrics>,
) -> std::io::Result<()> {
    let mut upstream = TcpStream::connect("127.0.0.1:8081").await?;

    let (up, down) = copy_bidirectional(&mut client, &mut upstream).await?;

    metrics.bytes_received.inc_by(up as f64);
    metrics.bytes_sent.inc_by(down as f64);

    Ok(())
}
```

### Testing

```bash
# Start the proxy
cargo run

# Check metrics
curl http://localhost:9090/metrics
```

---

## Exercise 2: Latency Histogram

### Requirements

Add request duration tracking:
1. Measure time from connection start to end
2. Use histogram with buckets: 1ms, 10ms, 100ms, 1s, 10s
3. Calculate p50, p95, p99 from histogram

---

## Solution 2: Latency Histogram

```rust
use prometheus::{
    register_counter, register_gauge, register_histogram, Counter, Encoder,
    Gauge, Histogram, TextEncoder,
};
use std::sync::Arc;
use std::time::Instant;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

struct Metrics {
    connections_total: Counter,
    connections_active: Gauge,
    bytes_sent: Counter,
    bytes_received: Counter,
    request_duration: Histogram,
}

impl Metrics {
    fn new() -> Self {
        Self {
            connections_total: register_counter!(
                "proxy_connections_total",
                "Total connections"
            )
            .unwrap(),
            connections_active: register_gauge!(
                "proxy_connections_active",
                "Active connections"
            )
            .unwrap(),
            bytes_sent: register_counter!(
                "proxy_bytes_sent_total",
                "Bytes sent"
            )
            .unwrap(),
            bytes_received: register_counter!(
                "proxy_bytes_received_total",
                "Bytes received"
            )
            .unwrap(),
            request_duration: register_histogram!(
                "proxy_request_duration_seconds",
                "Request duration in seconds",
                vec![0.001, 0.01, 0.1, 1.0, 10.0]
            )
            .unwrap(),
        }
    }
}

async fn handle_connection(
    mut client: TcpStream,
    metrics: Arc<Metrics>,
) -> std::io::Result<()> {
    let start = Instant::now();

    let mut upstream = TcpStream::connect("127.0.0.1:8081").await?;
    let (up, down) = copy_bidirectional(&mut client, &mut upstream).await?;

    let duration = start.elapsed();

    metrics.bytes_received.inc_by(up as f64);
    metrics.bytes_sent.inc_by(down as f64);
    metrics.request_duration.observe(duration.as_secs_f64());

    println!(
        "Request: {} bytes up, {} bytes down, {:.3}s",
        up,
        down,
        duration.as_secs_f64()
    );

    Ok(())
}

// ... rest of main() same as before
```

### Prometheus Queries

```promql
# Request rate
rate(proxy_connections_total[5m])

# Error rate (if you add error counter)
rate(proxy_errors_total[5m]) / rate(proxy_connections_total[5m])

# p99 latency
histogram_quantile(0.99, rate(proxy_request_duration_seconds_bucket[5m]))

# Average latency
rate(proxy_request_duration_seconds_sum[5m]) / rate(proxy_request_duration_seconds_count[5m])

# Bytes per second
rate(proxy_bytes_sent_total[5m])
```

---

## Reflection: Envoy's Metrics

Envoy exposes thousands of metrics. Key categories:

```
# Downstream (client-facing)
envoy_http_downstream_rq_total
envoy_http_downstream_cx_active

# Upstream (backend-facing)
envoy_cluster_upstream_rq_total
envoy_cluster_upstream_cx_connect_timeout

# Internal
envoy_server_memory_allocated
envoy_server_uptime
```

Envoy uses **StatsD** format internally, convertible to Prometheus via `envoy.stats.sinks`.

### ztunnel Metrics

ztunnel exposes metrics for:
- Connection counts by workload
- Bytes by source/destination
- mTLS handshake success/failure
- HBONE tunnel metrics

---

## Best Practices

### Naming Conventions

```
# Good
proxy_connections_total
proxy_request_duration_seconds
proxy_bytes_received_total

# Bad
connectionCount      # Not snake_case
requests             # No unit, not descriptive
proxy_latency_ms     # Use base units (seconds, not ms)
```

### Label Guidelines

**Do:**
- Use low-cardinality labels (status, method, upstream)
- Keep label values bounded

**Don't:**
- Use high-cardinality labels (user_id, request_id)
- Include timestamps in labels

---

## Summary

- Counters track totals, gauges track current values, histograms track distributions
- Prometheus format is human-readable text
- Labels add dimensions but beware of cardinality
- Histograms enable percentile calculations
- Expose `/metrics` endpoint for scraping
- Next: TLS for secure connections

---

**Previous:** [Chapter 3.3: Observability - Logging](chapter3_3.md)
**Next:** [Chapter 3.5: TLS Client](chapter3_5.md)
