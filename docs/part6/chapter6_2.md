# Chapter 6.2: Implement Filter Chain

## Learning Objectives

By the end of this chapter, you will:
- Build a filter chain manager
- Execute filters in order
- Handle filter status codes
- Implement short-circuit behavior

## Theory

### Filter Chain Execution

```mermaid
flowchart LR
    subgraph "Request Path (Decode)"
        R[Request] --> F1D[Filter 1]
        F1D --> F2D[Filter 2]
        F2D --> F3D[Filter 3]
        F3D --> UP[Upstream]
    end

    subgraph "Response Path (Encode)"
        UP --> F3E[Filter 3]
        F3E --> F2E[Filter 2]
        F2E --> F1E[Filter 1]
        F1E --> C[Client]
    end
```

### Status Code Handling

| Status | Action |
|--------|--------|
| `Continue` | Call next filter |
| `StopIteration` | Pause, filter will call `continueDecoding()` later |

### Short-Circuit Responses

A filter can send a direct response without reaching upstream:

```mermaid
sequenceDiagram
    participant Client
    participant Auth as Auth Filter
    participant Router

    Client->>Auth: Request
    Note over Auth: Check auth header
    Auth-->>Client: 401 Unauthorized
    Note over Router: Never called
```

---

## Implementation

### Filter Chain Manager

```rust
use bytes::Bytes;
use std::collections::HashMap;

/// Filter status codes
#[derive(Debug, Clone, PartialEq)]
pub enum FilterStatus {
    Continue,
    StopIteration,
}

/// Headers type
pub type Headers = HashMap<String, String>;

/// Request information
#[derive(Debug, Clone)]
pub struct RequestInfo {
    pub method: String,
    pub path: String,
    pub version: String,
}

/// Response to send directly to client
#[derive(Debug, Clone)]
pub struct LocalReply {
    pub status: u16,
    pub headers: Headers,
    pub body: Bytes,
}

/// Callbacks for filter to interact with the connection
pub struct FilterCallbacksImpl {
    pub request_info: RequestInfo,
    pub local_reply: Option<LocalReply>,
}

impl FilterCallbacksImpl {
    pub fn new(request_info: RequestInfo) -> Self {
        Self {
            request_info,
            local_reply: None,
        }
    }

    pub fn send_local_reply(&mut self, status: u16, body: &str) {
        let mut headers = HashMap::new();
        headers.insert("content-type".to_string(), "text/plain".to_string());
        headers.insert("content-length".to_string(), body.len().to_string());

        self.local_reply = Some(LocalReply {
            status,
            headers,
            body: Bytes::from(body.to_string()),
        });
    }

    pub fn request_info(&self) -> &RequestInfo {
        &self.request_info
    }

    pub fn has_local_reply(&self) -> bool {
        self.local_reply.is_some()
    }
}

/// HTTP Filter trait (simplified)
pub trait HttpFilter: Send + Sync {
    fn name(&self) -> &'static str;

    fn decode_headers(
        &mut self,
        headers: &mut Headers,
        end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        let _ = (headers, end_stream, callbacks);
        FilterStatus::Continue
    }

    fn decode_data(
        &mut self,
        data: &mut Bytes,
        end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        let _ = (data, end_stream, callbacks);
        FilterStatus::Continue
    }

    fn encode_headers(
        &mut self,
        headers: &mut Headers,
        end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        let _ = (headers, end_stream, callbacks);
        FilterStatus::Continue
    }

    fn encode_data(
        &mut self,
        data: &mut Bytes,
        end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        let _ = (data, end_stream, callbacks);
        FilterStatus::Continue
    }
}

/// Manages execution of the filter chain
pub struct FilterChain {
    filters: Vec<Box<dyn HttpFilter>>,
}

impl FilterChain {
    pub fn new(filters: Vec<Box<dyn HttpFilter>>) -> Self {
        Self { filters }
    }

    /// Execute decode_headers on all filters
    pub fn decode_headers(
        &mut self,
        headers: &mut Headers,
        end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        for filter in &mut self.filters {
            let status = filter.decode_headers(headers, end_stream, callbacks);

            // Check if filter sent a local reply
            if callbacks.has_local_reply() {
                return FilterStatus::StopIteration;
            }

            if status == FilterStatus::StopIteration {
                return status;
            }
        }
        FilterStatus::Continue
    }

    /// Execute decode_data on all filters
    pub fn decode_data(
        &mut self,
        data: &mut Bytes,
        end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        for filter in &mut self.filters {
            let status = filter.decode_data(data, end_stream, callbacks);

            if callbacks.has_local_reply() {
                return FilterStatus::StopIteration;
            }

            if status == FilterStatus::StopIteration {
                return status;
            }
        }
        FilterStatus::Continue
    }

    /// Execute encode_headers on all filters (reverse order)
    pub fn encode_headers(
        &mut self,
        headers: &mut Headers,
        end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        for filter in self.filters.iter_mut().rev() {
            let status = filter.encode_headers(headers, end_stream, callbacks);

            if status == FilterStatus::StopIteration {
                return status;
            }
        }
        FilterStatus::Continue
    }

    /// Execute encode_data on all filters (reverse order)
    pub fn encode_data(
        &mut self,
        data: &mut Bytes,
        end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        for filter in self.filters.iter_mut().rev() {
            let status = filter.encode_data(data, end_stream, callbacks);

            if status == FilterStatus::StopIteration {
                return status;
            }
        }
        FilterStatus::Continue
    }
}
```

### Example Usage

```rust
// Create filters
let filters: Vec<Box<dyn HttpFilter>> = vec![
    Box::new(LoggingFilter::new()),
    Box::new(AuthFilter::new("secret-token")),
    Box::new(AddHeaderFilter::new("X-Proxy", "RustProxy")),
];

// Create chain
let mut chain = FilterChain::new(filters);

// Process request
let request_info = RequestInfo {
    method: "GET".to_string(),
    path: "/api/users".to_string(),
    version: "HTTP/1.1".to_string(),
};

let mut callbacks = FilterCallbacksImpl::new(request_info);
let mut headers = request.headers.clone();

let status = chain.decode_headers(&mut headers, true, &mut callbacks);

if callbacks.has_local_reply() {
    // Send local reply to client
    send_response(callbacks.local_reply.unwrap());
} else if status == FilterStatus::Continue {
    // Forward to upstream
    forward_to_upstream(headers);
}
```

---

## Summary

- Filter chain executes filters in order for requests
- Response path executes filters in reverse order
- Filters can short-circuit with local replies
- Status codes control chain execution flow
- Next: Implement concrete filter examples

---

**Previous:** [Chapter 6.1: Filter Architecture](chapter6_1.md)
**Next:** [Chapter 6.3: Example Filters](chapter6_3.md)
