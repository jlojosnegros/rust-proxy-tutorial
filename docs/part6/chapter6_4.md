# Chapter 6.4: Rate Limiting Filter

## Learning Objectives

By the end of this chapter, you will:
- Understand rate limiting algorithms
- Implement a token bucket rate limiter
- Build a rate limiting filter
- Handle per-client limiting

## Theory

### Rate Limiting Algorithms

| Algorithm | Description | Use Case |
|-----------|-------------|----------|
| **Token Bucket** | Tokens replenish at fixed rate | Burst-tolerant |
| **Leaky Bucket** | Requests drain at fixed rate | Smooth output |
| **Fixed Window** | Count per time window | Simple |
| **Sliding Window** | Rolling time window | Accurate |

### Token Bucket Algorithm

```mermaid
flowchart TD
    R[Request Arrives] --> C{Tokens > 0?}
    C -->|Yes| D[Consume Token]
    D --> A[Allow Request]
    C -->|No| R2[Reject: 429]

    T[Timer] --> |Rate| ADD[Add Tokens]
    ADD --> |Max Burst| B[Bucket]
```

---

## Implementation

### Token Bucket

```rust
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Token bucket rate limiter
pub struct TokenBucket {
    /// Tokens available (scaled by 1000 for precision)
    tokens: AtomicU64,
    /// Maximum tokens (burst size)
    max_tokens: u64,
    /// Tokens per second (refill rate)
    refill_rate: u64,
    /// Last refill time
    last_refill: std::sync::Mutex<Instant>,
}

impl TokenBucket {
    /// Create a new token bucket
    ///
    /// - `rate`: Requests per second
    /// - `burst`: Maximum burst size
    pub fn new(rate: u64, burst: u64) -> Self {
        let scaled_burst = burst * 1000;
        Self {
            tokens: AtomicU64::new(scaled_burst),
            max_tokens: scaled_burst,
            refill_rate: rate * 1000,
            last_refill: std::sync::Mutex::new(Instant::now()),
        }
    }

    /// Try to acquire a token
    pub fn try_acquire(&self) -> bool {
        self.refill();

        loop {
            let current = self.tokens.load(Ordering::Relaxed);
            if current < 1000 {
                return false;
            }

            if self
                .tokens
                .compare_exchange_weak(
                    current,
                    current - 1000,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Refill tokens based on elapsed time
    fn refill(&self) {
        let mut last = self.last_refill.lock().unwrap();
        let now = Instant::now();
        let elapsed = now.duration_since(*last);

        if elapsed >= Duration::from_millis(1) {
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
```

### Per-Client Rate Limiter

```rust
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// Rate limiter that tracks per-client limits
pub struct RateLimiter {
    /// Rate limit configuration
    rate: u64,
    burst: u64,
    /// Per-client buckets
    buckets: RwLock<HashMap<String, Arc<TokenBucket>>>,
}

impl RateLimiter {
    pub fn new(rate: u64, burst: u64) -> Self {
        Self {
            rate,
            burst,
            buckets: RwLock::new(HashMap::new()),
        }
    }

    /// Check if request from client should be allowed
    pub fn check(&self, client_id: &str) -> bool {
        // Get or create bucket for client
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

    /// Clean up old buckets (call periodically)
    pub fn cleanup(&self) {
        let mut buckets = self.buckets.write().unwrap();
        // In production, track last access time and remove stale entries
        buckets.retain(|_, _| true);
    }
}
```

### Rate Limiting Filter

```rust
use std::sync::Arc;

pub struct RateLimitFilter {
    limiter: Arc<RateLimiter>,
    /// Header to identify clients (default: X-Forwarded-For)
    client_id_header: String,
}

impl RateLimitFilter {
    pub fn new(rate: u64, burst: u64) -> Self {
        Self {
            limiter: Arc::new(RateLimiter::new(rate, burst)),
            client_id_header: "x-forwarded-for".to_string(),
        }
    }

    pub fn with_client_header(mut self, header: &str) -> Self {
        self.client_id_header = header.to_lowercase();
        self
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
            callbacks.send_local_reply(429, "Rate limit exceeded");
            FilterStatus::StopIteration
        }
    }
}
```

### Configuration

```yaml
rate_limit:
  rate: 100        # requests per second
  burst: 10        # burst size
  client_header: "x-forwarded-for"  # client identification
```

---

## Testing

```bash
# Start proxy with rate limiting
cargo run

# Rapid requests (should see 429 after burst)
for i in {1..20}; do
    curl -w "%{http_code}\n" -s -o /dev/null http://localhost:8080/
done

# Output: 200 200 200 ... 429 429 429
```

---

## Summary

- Token bucket allows burst then limits to rate
- Per-client limiting prevents one client from starving others
- 429 Too Many Requests is the standard response
- Next: Compression filter

---

**Previous:** [Chapter 6.3: Example Filters](chapter6_3.md)
**Next:** [Chapter 6.5: Compression Filter](chapter6_5.md)
