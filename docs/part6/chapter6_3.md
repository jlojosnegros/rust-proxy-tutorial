# Chapter 6.3: Example Filters

## Learning Objectives

By the end of this chapter, you will:
- Implement a logging filter
- Build an authentication filter
- Create a header manipulation filter
- Understand filter composition

## Theory

### Common Filter Types

| Filter | Purpose | Phase |
|--------|---------|-------|
| **Logging** | Request/response logging | Both |
| **Auth** | Authentication check | Decode |
| **Add Header** | Add headers | Either |
| **CORS** | Cross-origin handling | Both |
| **Fault Injection** | Testing resilience | Decode |

---

## Implementation

### Logging Filter

```rust
use std::time::Instant;
use tracing::info;

pub struct LoggingFilter {
    request_start: Option<Instant>,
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
        headers: &mut Headers,
        _end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        self.request_start = Some(Instant::now());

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
        headers: &mut Headers,
        _end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        let duration = self.request_start
            .map(|s| s.elapsed())
            .unwrap_or_default();

        let status = headers.get("status").map(|s| s.as_str()).unwrap_or("-");

        let info = callbacks.request_info();
        info!(
            method = %info.method,
            path = %info.path,
            status = %status,
            duration_ms = duration.as_millis(),
            "request completed"
        );

        FilterStatus::Continue
    }
}
```

### Authentication Filter

```rust
pub struct AuthFilter {
    /// Expected token value
    expected_token: String,
    /// Header name to check
    header_name: String,
}

impl AuthFilter {
    pub fn new(token: &str) -> Self {
        Self {
            expected_token: token.to_string(),
            header_name: "authorization".to_string(),
        }
    }

    pub fn with_header(mut self, header: &str) -> Self {
        self.header_name = header.to_lowercase();
        self
    }
}

impl HttpFilter for AuthFilter {
    fn name(&self) -> &'static str {
        "auth"
    }

    fn decode_headers(
        &mut self,
        headers: &mut Headers,
        _end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        // Check for auth header
        match headers.get(&self.header_name) {
            Some(value) => {
                // Extract token (handle "Bearer <token>" format)
                let token = value
                    .strip_prefix("Bearer ")
                    .unwrap_or(value);

                if token == self.expected_token {
                    FilterStatus::Continue
                } else {
                    callbacks.send_local_reply(403, "Invalid token");
                    FilterStatus::StopIteration
                }
            }
            None => {
                callbacks.send_local_reply(401, "Authorization required");
                FilterStatus::StopIteration
            }
        }
    }
}
```

### Add Header Filter

```rust
pub struct AddHeaderFilter {
    /// Headers to add to requests
    request_headers: Vec<(String, String)>,
    /// Headers to add to responses
    response_headers: Vec<(String, String)>,
}

impl AddHeaderFilter {
    pub fn new() -> Self {
        Self {
            request_headers: Vec::new(),
            response_headers: Vec::new(),
        }
    }

    pub fn add_request_header(mut self, name: &str, value: &str) -> Self {
        self.request_headers.push((name.to_string(), value.to_string()));
        self
    }

    pub fn add_response_header(mut self, name: &str, value: &str) -> Self {
        self.response_headers.push((name.to_string(), value.to_string()));
        self
    }
}

impl HttpFilter for AddHeaderFilter {
    fn name(&self) -> &'static str {
        "add-header"
    }

    fn decode_headers(
        &mut self,
        headers: &mut Headers,
        _end_stream: bool,
        _callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        for (name, value) in &self.request_headers {
            headers.insert(name.clone(), value.clone());
        }
        FilterStatus::Continue
    }

    fn encode_headers(
        &mut self,
        headers: &mut Headers,
        _end_stream: bool,
        _callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        for (name, value) in &self.response_headers {
            headers.insert(name.clone(), value.clone());
        }
        FilterStatus::Continue
    }
}
```

### CORS Filter

```rust
pub struct CorsFilter {
    allowed_origins: Vec<String>,
    allowed_methods: Vec<String>,
    allowed_headers: Vec<String>,
    allow_credentials: bool,
}

impl CorsFilter {
    pub fn new() -> Self {
        Self {
            allowed_origins: vec!["*".to_string()],
            allowed_methods: vec![
                "GET".to_string(),
                "POST".to_string(),
                "PUT".to_string(),
                "DELETE".to_string(),
                "OPTIONS".to_string(),
            ],
            allowed_headers: vec!["*".to_string()],
            allow_credentials: false,
        }
    }

    fn is_origin_allowed(&self, origin: &str) -> bool {
        self.allowed_origins.iter().any(|o| o == "*" || o == origin)
    }
}

impl HttpFilter for CorsFilter {
    fn name(&self) -> &'static str {
        "cors"
    }

    fn decode_headers(
        &mut self,
        headers: &mut Headers,
        _end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        // Handle preflight OPTIONS request
        if callbacks.request_info().method == "OPTIONS" {
            if let Some(origin) = headers.get("origin").cloned() {
                if self.is_origin_allowed(&origin) {
                    // Respond to preflight
                    callbacks.send_local_reply(204, "");
                    return FilterStatus::StopIteration;
                }
            }
        }
        FilterStatus::Continue
    }

    fn encode_headers(
        &mut self,
        headers: &mut Headers,
        _end_stream: bool,
        _callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        // Add CORS headers to response
        headers.insert(
            "access-control-allow-origin".to_string(),
            self.allowed_origins.join(", "),
        );
        headers.insert(
            "access-control-allow-methods".to_string(),
            self.allowed_methods.join(", "),
        );
        headers.insert(
            "access-control-allow-headers".to_string(),
            self.allowed_headers.join(", "),
        );

        if self.allow_credentials {
            headers.insert(
                "access-control-allow-credentials".to_string(),
                "true".to_string(),
            );
        }

        FilterStatus::Continue
    }
}
```

---

## Composing Filters

```rust
fn create_filter_chain(config: &Config) -> FilterChain {
    let mut filters: Vec<Box<dyn HttpFilter>> = Vec::new();

    // Logging always first
    filters.push(Box::new(LoggingFilter::new()));

    // CORS before auth
    if config.cors_enabled {
        filters.push(Box::new(CorsFilter::new()));
    }

    // Auth if configured
    if let Some(token) = &config.auth_token {
        filters.push(Box::new(AuthFilter::new(token)));
    }

    // Add proxy headers
    filters.push(Box::new(
        AddHeaderFilter::new()
            .add_request_header("X-Proxy", "RustProxy")
            .add_response_header("X-Powered-By", "RustProxy"),
    ));

    FilterChain::new(filters)
}
```

---

## Summary

- Logging filter tracks request timing
- Auth filter short-circuits unauthorized requests
- Header filters modify request/response headers
- CORS filter handles cross-origin requests
- Next: Rate limiting filter

---

**Previous:** [Chapter 6.2: Implement Filter Chain](chapter6_2.md)
**Next:** [Chapter 6.4: Rate Limiting Filter](chapter6_4.md)
