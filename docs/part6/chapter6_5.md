# Chapter 6.5: Compression Filter

## Learning Objectives

By the end of this chapter, you will:
- Implement response compression
- Handle content negotiation
- Use gzip compression
- Understand when to compress

## Theory

### Content Negotiation

```mermaid
sequenceDiagram
    participant Client
    participant Proxy
    participant Upstream

    Client->>Proxy: Accept-Encoding: gzip, deflate
    Proxy->>Upstream: Request
    Upstream->>Proxy: Content-Type: application/json
    Note over Proxy: Compress if appropriate
    Proxy->>Client: Content-Encoding: gzip
```

### When to Compress

| Compress | Don't Compress |
|----------|----------------|
| text/html | image/png |
| application/json | image/jpeg |
| text/css | video/* |
| application/javascript | Already compressed |

### Minimum Size

Don't compress small responses - overhead may exceed benefit:

```rust
const MIN_COMPRESS_SIZE: usize = 1024; // 1KB
```

---

## Implementation

### Compression Filter

```rust
use bytes::Bytes;
use flate2::write::GzEncoder;
use flate2::Compression;
use std::io::Write;

/// Response compression filter
pub struct CompressionFilter {
    /// Minimum response size to compress
    min_size: usize,
    /// Content types to compress
    compressible_types: Vec<String>,
    /// Whether client accepts gzip
    client_accepts_gzip: bool,
    /// Original content type
    content_type: Option<String>,
    /// Buffer for response body
    body_buffer: Vec<u8>,
}

impl CompressionFilter {
    pub fn new() -> Self {
        Self {
            min_size: 1024,
            compressible_types: vec![
                "text/".to_string(),
                "application/json".to_string(),
                "application/javascript".to_string(),
                "application/xml".to_string(),
            ],
            client_accepts_gzip: false,
            content_type: None,
            body_buffer: Vec::new(),
        }
    }

    pub fn with_min_size(mut self, size: usize) -> Self {
        self.min_size = size;
        self
    }

    fn should_compress(&self, content_type: &str, size: usize) -> bool {
        if size < self.min_size {
            return false;
        }

        self.compressible_types
            .iter()
            .any(|t| content_type.starts_with(t))
    }

    fn compress(&self, data: &[u8]) -> Result<Vec<u8>, std::io::Error> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(data)?;
        encoder.finish()
    }
}

impl HttpFilter for CompressionFilter {
    fn name(&self) -> &'static str {
        "compression"
    }

    fn decode_headers(
        &mut self,
        headers: &mut Headers,
        _end_stream: bool,
        _callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        // Check if client accepts gzip
        if let Some(accept) = headers.get("accept-encoding") {
            self.client_accepts_gzip = accept.contains("gzip");
        }

        // Remove Accept-Encoding to prevent upstream from compressing
        headers.remove("accept-encoding");

        FilterStatus::Continue
    }

    fn encode_headers(
        &mut self,
        headers: &mut Headers,
        end_stream: bool,
        _callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        // Store content type for later
        self.content_type = headers.get("content-type").cloned();

        // If no body, nothing to compress
        if end_stream {
            return FilterStatus::Continue;
        }

        // Check if already compressed
        if headers.contains_key("content-encoding") {
            self.client_accepts_gzip = false;
        }

        FilterStatus::Continue
    }

    fn encode_data(
        &mut self,
        data: &mut Bytes,
        end_stream: bool,
        _callbacks: &mut FilterCallbacksImpl,
    ) -> FilterStatus {
        // If client doesn't accept gzip, pass through
        if !self.client_accepts_gzip {
            return FilterStatus::Continue;
        }

        // Buffer the data
        self.body_buffer.extend_from_slice(data);

        // If not end of stream, wait for more data
        if !end_stream {
            *data = Bytes::new(); // Clear data, we'll send compressed version later
            return FilterStatus::Continue;
        }

        // End of stream - decide if we should compress
        let content_type = self.content_type.as_deref().unwrap_or("");

        if self.should_compress(content_type, self.body_buffer.len()) {
            match self.compress(&self.body_buffer) {
                Ok(compressed) => {
                    // Only use if smaller
                    if compressed.len() < self.body_buffer.len() {
                        *data = Bytes::from(compressed);
                        // Note: In real implementation, we'd also update
                        // Content-Encoding and Content-Length headers
                    } else {
                        *data = Bytes::from(std::mem::take(&mut self.body_buffer));
                    }
                }
                Err(_) => {
                    *data = Bytes::from(std::mem::take(&mut self.body_buffer));
                }
            }
        } else {
            *data = Bytes::from(std::mem::take(&mut self.body_buffer));
        }

        FilterStatus::Continue
    }
}
```

### Streaming Compression

For large responses, compress in chunks:

```rust
use flate2::write::GzEncoder;
use std::io::Write;

pub struct StreamingCompressor {
    encoder: GzEncoder<Vec<u8>>,
}

impl StreamingCompressor {
    pub fn new() -> Self {
        Self {
            encoder: GzEncoder::new(Vec::new(), Compression::default()),
        }
    }

    pub fn compress_chunk(&mut self, data: &[u8]) -> Vec<u8> {
        self.encoder.write_all(data).unwrap();
        self.encoder.get_mut().drain(..).collect()
    }

    pub fn finish(self) -> Vec<u8> {
        self.encoder.finish().unwrap()
    }
}
```

### Dependencies

```toml
[dependencies]
flate2 = "1"
bytes = "1"
```

---

## Configuration

```yaml
compression:
  enabled: true
  min_size: 1024  # bytes
  algorithms:
    - gzip
    - deflate
  content_types:
    - text/*
    - application/json
    - application/javascript
```

---

## Summary

- Compression reduces bandwidth for text content
- Check Accept-Encoding to negotiate
- Don't compress small responses or already-compressed content
- Buffer response for optimal compression
- Next: HTTP/2 deep dive

---

**Previous:** [Chapter 6.4: Rate Limiting Filter](chapter6_4.md)
**Next:** [Chapter 6.6: HTTP/2 Deep Dive](chapter6_6.md)
