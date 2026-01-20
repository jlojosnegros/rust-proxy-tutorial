//! Filter implementations for Part 6

use bytes::Bytes;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Instant;
use tracing::info;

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

/// The HTTP filter trait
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

    fn encode_headers(
        &mut self,
        headers: &mut Headers,
        end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        let _ = (headers, end_stream, callbacks);
        FilterStatus::Continue
    }
}

/// Filter chain manager
pub struct FilterChain {
    filters: Vec<Box<dyn HttpFilter>>,
}

impl FilterChain {
    pub fn new(filters: Vec<Box<dyn HttpFilter>>) -> Self {
        Self { filters }
    }

    pub fn decode_headers(
        &mut self,
        headers: &mut Headers,
        end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        for filter in &mut self.filters {
            let status = filter.decode_headers(headers, end_stream, callbacks);

            if callbacks.has_local_reply() {
                return FilterStatus::StopIteration;
            }

            if status == FilterStatus::StopIteration {
                return status;
            }
        }
        FilterStatus::Continue
    }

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
}

// =============================================================================
// Logging Filter
// =============================================================================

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
        let duration = self.request_start.map(|s| s.elapsed()).unwrap_or_default();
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

// =============================================================================
// Auth Filter
// =============================================================================

pub struct AuthFilter {
    expected_token: String,
    header_name: String,
}

impl AuthFilter {
    pub fn new(token: &str) -> Self {
        Self {
            expected_token: token.to_string(),
            header_name: "authorization".to_string(),
        }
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
        match headers.get(&self.header_name) {
            Some(value) => {
                let token = value.strip_prefix("Bearer ").unwrap_or(value);

                if token == self.expected_token {
                    FilterStatus::Continue
                } else {
                    callbacks.send_local_reply(403, "Invalid token\n");
                    FilterStatus::StopIteration
                }
            }
            None => {
                callbacks.send_local_reply(401, "Authorization required\n");
                FilterStatus::StopIteration
            }
        }
    }
}

// =============================================================================
// Add Header Filter
// =============================================================================

pub struct AddHeaderFilter {
    request_headers: Vec<(String, String)>,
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
        self.request_headers
            .push((name.to_string(), value.to_string()));
        self
    }

    pub fn add_response_header(mut self, name: &str, value: &str) -> Self {
        self.response_headers
            .push((name.to_string(), value.to_string()));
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

// =============================================================================
// Rate Limit Filter
// =============================================================================

/// Token bucket rate limiter
struct TokenBucket {
    tokens: AtomicU64,
    max_tokens: u64,
    refill_rate: u64,
    last_refill: std::sync::Mutex<Instant>,
}

impl TokenBucket {
    fn new(rate: u64, burst: u64) -> Self {
        let scaled_burst = burst * 1000;
        Self {
            tokens: AtomicU64::new(scaled_burst),
            max_tokens: scaled_burst,
            refill_rate: rate * 1000,
            last_refill: std::sync::Mutex::new(Instant::now()),
        }
    }

    fn try_acquire(&self) -> bool {
        self.refill();

        loop {
            let current = self.tokens.load(Ordering::Relaxed);
            if current < 1000 {
                return false;
            }

            if self
                .tokens
                .compare_exchange_weak(current, current - 1000, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
        }
    }

    fn refill(&self) {
        let mut last = self.last_refill.lock().unwrap();
        let now = Instant::now();
        let elapsed = now.duration_since(*last);

        if elapsed.as_millis() >= 1 {
            let new_tokens = (elapsed.as_millis() as u64 * self.refill_rate) / 1000;
            if new_tokens > 0 {
                let current = self.tokens.load(Ordering::Relaxed);
                let updated = (current + new_tokens).min(self.max_tokens);
                self.tokens.store(updated, Ordering::Relaxed);
                *last = now;
            }
        }
    }
}

/// Per-client rate limiter
struct RateLimiter {
    rate: u64,
    burst: u64,
    buckets: RwLock<HashMap<String, Arc<TokenBucket>>>,
}

impl RateLimiter {
    fn new(rate: u64, burst: u64) -> Self {
        Self {
            rate,
            burst,
            buckets: RwLock::new(HashMap::new()),
        }
    }

    fn check(&self, client_id: &str) -> bool {
        let bucket = {
            let buckets = self.buckets.read().unwrap();
            if let Some(bucket) = buckets.get(client_id) {
                bucket.clone()
            } else {
                drop(buckets);
                let mut buckets = self.buckets.write().unwrap();
                let bucket = Arc::new(TokenBucket::new(self.rate, self.burst));
                buckets.insert(client_id.to_string(), bucket.clone());
                bucket
            }
        };

        bucket.try_acquire()
    }
}

pub struct RateLimitFilter {
    limiter: Arc<RateLimiter>,
    client_id_header: String,
}

impl RateLimitFilter {
    pub fn new(rate: u64, burst: u64) -> Self {
        Self {
            limiter: Arc::new(RateLimiter::new(rate, burst)),
            client_id_header: "x-forwarded-for".to_string(),
        }
    }

    fn get_client_id(&self, headers: &Headers) -> String {
        headers
            .get(&self.client_id_header)
            .cloned()
            .unwrap_or_else(|| "unknown".to_string())
    }
}

impl HttpFilter for RateLimitFilter {
    fn name(&self) -> &'static str {
        "rate-limit"
    }

    fn decode_headers(
        &mut self,
        headers: &mut Headers,
        _end_stream: bool,
        callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        let client_id = self.get_client_id(headers);

        if self.limiter.check(&client_id) {
            FilterStatus::Continue
        } else {
            callbacks.send_local_reply(429, "Rate limit exceeded\n");
            FilterStatus::StopIteration
        }
    }
}
