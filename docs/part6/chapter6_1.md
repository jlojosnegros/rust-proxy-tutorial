# Chapter 6.1: Filter Architecture

## Learning Objectives

By the end of this chapter, you will:
- Understand the filter/middleware pattern
- Design the `HttpFilter` trait
- Learn Envoy's filter execution model
- Implement a basic filter interface

## Theory

### What are Filters?

Filters are modular units that process HTTP requests and responses. They form a **chain of responsibility**:

```mermaid
flowchart LR
    subgraph "Filter Chain"
        F1[Auth Filter] --> F2[Rate Limit]
        F2 --> F3[Logging]
        F3 --> F4[Router]
    end

    Client --> F1
    F4 --> Upstream
```

### Why Filters?

| Benefit | Description |
|---------|-------------|
| **Modularity** | Each filter does one thing well |
| **Reusability** | Same filter works across routes |
| **Composability** | Mix and match filters per route |
| **Testability** | Test filters in isolation |

### Envoy's Filter Model

Envoy has three filter types:

1. **Listener Filters**: Pre-connection (TLS, proxy protocol)
2. **Network Filters**: L4 (TCP proxy, rate limit)
3. **HTTP Filters**: L7 (auth, routing, transforms)

We'll focus on HTTP filters.

### Filter Execution Flow

```mermaid
sequenceDiagram
    participant Client
    participant F1 as Filter 1
    participant F2 as Filter 2
    participant Router
    participant Upstream

    Client->>F1: Request
    F1->>F2: decodeHeaders()
    F2->>Router: decodeHeaders()
    Router->>Upstream: Forward

    Upstream->>Router: Response
    Router->>F2: encodeHeaders()
    F2->>F1: encodeHeaders()
    F1->>Client: Response
```

### Filter Status Codes

Filters return status to control flow:

| Status | Meaning |
|--------|---------|
| `Continue` | Pass to next filter |
| `StopIteration` | Pause chain, wait for async |
| `StopAllIterationAndBuffer` | Buffer data, stop |
| `StopAllIterationAndWatermark` | Apply backpressure |

---

## Implementation

### The HttpFilter Trait

```rust
use bytes::Bytes;
use std::collections::HashMap;

/// Result of filter execution
#[derive(Debug, Clone, PartialEq)]
pub enum FilterStatus {
    /// Continue to the next filter
    Continue,
    /// Stop processing, filter will resume later
    StopIteration,
}

/// Headers representation
pub type Headers = HashMap<String, String>;

/// HTTP request metadata
#[derive(Debug, Clone)]
pub struct RequestInfo {
    pub method: String,
    pub path: String,
    pub version: String,
}

/// HTTP response metadata
#[derive(Debug, Clone)]
pub struct ResponseInfo {
    pub status: u16,
    pub reason: String,
}

/// Callbacks for filter to interact with connection
pub trait FilterCallbacks {
    /// Send a direct response, bypassing upstream
    fn send_local_reply(&mut self, status: u16, body: &str);

    /// Get request info
    fn request_info(&self) -> &RequestInfo;

    /// Add data to be sent downstream
    fn add_downstream_data(&mut self, data: Bytes);
}

/// The main HTTP filter trait
pub trait HttpFilter: Send + Sync {
    /// Filter name for logging/metrics
    fn name(&self) -> &'static str;

    /// Called when request headers are received
    fn decode_headers(
        &mut self,
        headers: &mut Headers,
        end_stream: bool,
        callbacks: &mut dyn FilterCallbacks,
    ) -> FilterStatus {
        let _ = (headers, end_stream, callbacks);
        FilterStatus::Continue
    }

    /// Called when request body chunk is received
    fn decode_data(
        &mut self,
        data: &mut Bytes,
        end_stream: bool,
        callbacks: &mut dyn FilterCallbacks,
    ) -> FilterStatus {
        let _ = (data, end_stream, callbacks);
        FilterStatus::Continue
    }

    /// Called when response headers are received
    fn encode_headers(
        &mut self,
        headers: &mut Headers,
        end_stream: bool,
        callbacks: &mut dyn FilterCallbacks,
    ) -> FilterStatus {
        let _ = (headers, end_stream, callbacks);
        FilterStatus::Continue
    }

    /// Called when response body chunk is received
    fn encode_data(
        &mut self,
        data: &mut Bytes,
        end_stream: bool,
        callbacks: &mut dyn FilterCallbacks,
    ) -> FilterStatus {
        let _ = (data, end_stream, callbacks);
        FilterStatus::Continue
    }

    /// Called when filter is destroyed
    fn on_destroy(&mut self) {}
}
```

### A Simple Logging Filter

```rust
use tracing::info;

pub struct LoggingFilter {
    request_start: Option<std::time::Instant>,
}

impl LoggingFilter {
    pub fn new() -> Self {
        Self { request_start: None }
    }
}

impl HttpFilter for LoggingFilter {
    fn name(&self) -> &'static str {
        "logging"
    }

    fn decode_headers(
        &mut self,
        headers: &Headers,
        _end_stream: bool,
        callbacks: &mut dyn FilterCallbacks,
    ) -> FilterStatus {
        self.request_start = Some(std::time::Instant::now());

        let info = callbacks.request_info();
        info!(
            method = %info.method,
            path = %info.path,
            host = headers.get("host").map(|s| s.as_str()).unwrap_or("-"),
            "request started"
        );

        FilterStatus::Continue
    }

    fn encode_headers(
        &mut self,
        _headers: &mut Headers,
        _end_stream: bool,
        callbacks: &mut dyn FilterCallbacks,
    ) -> FilterStatus {
        let duration = self.request_start
            .map(|s| s.elapsed())
            .unwrap_or_default();

        let info = callbacks.request_info();
        info!(
            method = %info.method,
            path = %info.path,
            duration_ms = duration.as_millis(),
            "request completed"
        );

        FilterStatus::Continue
    }
}
```

### Filter Factory Pattern

```rust
use std::sync::Arc;

/// Configuration for a filter
pub trait FilterConfig: Send + Sync {
    fn filter_type(&self) -> &'static str;
}

/// Factory that creates filter instances
pub trait FilterFactory: Send + Sync {
    /// Create a new filter instance per request
    fn create_filter(&self) -> Box<dyn HttpFilter>;

    /// Filter name
    fn name(&self) -> &'static str;
}

/// Registry of filter factories
pub struct FilterRegistry {
    factories: HashMap<String, Arc<dyn FilterFactory>>,
}

impl FilterRegistry {
    pub fn new() -> Self {
        Self {
            factories: HashMap::new(),
        }
    }

    pub fn register(&mut self, factory: Arc<dyn FilterFactory>) {
        self.factories.insert(factory.name().to_string(), factory);
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn FilterFactory>> {
        self.factories.get(name).cloned()
    }
}
```

---

## Study: Envoy's Filter Interface

From Envoy's `envoy/http/filter.h`:

```cpp
class StreamDecoderFilter {
public:
  virtual FilterHeadersStatus decodeHeaders(RequestHeaderMap& headers,
                                            bool end_stream) PURE;
  virtual FilterDataStatus decodeData(Buffer::Instance& data,
                                      bool end_stream) PURE;
  virtual FilterTrailersStatus decodeTrailers(RequestTrailerMap& trailers) PURE;
};

class StreamEncoderFilter {
public:
  virtual FilterHeadersStatus encodeHeaders(ResponseHeaderMap& headers,
                                            bool end_stream) PURE;
  virtual FilterDataStatus encodeData(Buffer::Instance& data,
                                      bool end_stream) PURE;
};
```

Key observations:
- Separate interfaces for decode (request) and encode (response)
- `end_stream` indicates if this is the last data
- Return status controls filter chain execution

---

## Summary

- Filters provide modular request/response processing
- The `HttpFilter` trait defines the filter interface
- Filters return status to control chain execution
- Factory pattern enables per-request filter instances
- Next: Building a filter chain manager

---

**Previous:** [Chapter 5.4: Using Hyper](../part5/chapter5_4.md)
**Next:** [Chapter 6.2: Implement Filter Chain](chapter6_2.md)
