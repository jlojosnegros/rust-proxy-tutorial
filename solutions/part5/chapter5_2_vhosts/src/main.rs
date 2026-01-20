//! Chapter 5.2: Virtual Hosts
//!
//! Route requests based on Host header to different upstreams.

use bytes::Bytes;
use serde::Deserialize;
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn, Level};

#[derive(Debug, Deserialize)]
struct Config {
    listen: String,
    default_upstream: Option<String>,
    virtual_hosts: Vec<VirtualHost>,
}

#[derive(Debug, Deserialize, Clone)]
struct VirtualHost {
    host: String,
    upstream: String,
}

/// Router that selects upstream based on Host header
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

    /// Route based on Host header
    fn route(&self, host: &str) -> Option<&str> {
        // Remove port if present (Host: example.com:8080 -> example.com)
        let host = host.split(':').next().unwrap_or(host);

        // Exact match first
        if let Some(upstream) = self.hosts.get(host) {
            return Some(upstream);
        }

        // Wildcard match (*.example.com)
        for (pattern, upstream) in &self.hosts {
            if pattern.starts_with("*.") {
                let suffix = &pattern[1..]; // .example.com
                if host.ends_with(suffix) {
                    return Some(upstream);
                }
            }
        }

        // Default fallback
        self.default.as_deref()
    }
}

#[derive(Debug)]
struct HttpRequest {
    method: String,
    path: String,
    version: String,
    headers: HashMap<String, String>,
    body: Bytes,
}

#[derive(Debug)]
struct HttpResponse {
    version: String,
    status: u16,
    reason: String,
    headers: HashMap<String, String>,
    body: Bytes,
}

impl HttpResponse {
    fn not_found() -> Self {
        let body = "No virtual host configured for this domain\n";
        let mut headers = HashMap::new();
        headers.insert("content-type".to_string(), "text/plain".to_string());
        headers.insert("content-length".to_string(), body.len().to_string());

        Self {
            version: "HTTP/1.1".to_string(),
            status: 404,
            reason: "Not Found".to_string(),
            headers,
            body: Bytes::from(body),
        }
    }

    fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(
            format!("{} {} {}\r\n", self.version, self.status, self.reason).as_bytes(),
        );
        for (name, value) in &self.headers {
            buf.extend_from_slice(format!("{}: {}\r\n", name, value).as_bytes());
        }
        buf.extend_from_slice(b"\r\n");
        buf.extend_from_slice(&self.body);
        buf
    }
}

async fn read_request(
    reader: &mut BufReader<impl AsyncBufReadExt + Unpin>,
) -> io::Result<Option<HttpRequest>> {
    let mut line = String::new();

    if reader.read_line(&mut line).await? == 0 {
        return Ok(None);
    }

    let parts: Vec<&str> = line.trim().split_whitespace().collect();
    if parts.len() != 3 {
        return Ok(None);
    }

    let method = parts[0].to_string();
    let path = parts[1].to_string();
    let version = parts[2].to_string();

    let mut headers = HashMap::new();
    loop {
        line.clear();
        reader.read_line(&mut line).await?;
        if line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.trim().split_once(':') {
            headers.insert(k.trim().to_lowercase(), v.trim().to_string());
        }
    }

    let body = if let Some(len) = headers.get("content-length") {
        let len: usize = len.parse().unwrap_or(0);
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf).await?;
        Bytes::from(buf)
    } else {
        Bytes::new()
    };

    Ok(Some(HttpRequest {
        method,
        path,
        version,
        headers,
        body,
    }))
}

async fn forward_request(
    req: &HttpRequest,
    upstream: &str,
    client_addr: &str,
) -> io::Result<HttpResponse> {
    let stream = TcpStream::connect(upstream).await?;
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    // Build request
    let mut buf = Vec::new();
    buf.extend_from_slice(format!("{} {} {}\r\n", req.method, req.path, req.version).as_bytes());

    for (name, value) in &req.headers {
        if name == "host" {
            buf.extend_from_slice(format!("Host: {}\r\n", upstream).as_bytes());
        } else {
            buf.extend_from_slice(format!("{}: {}\r\n", name, value).as_bytes());
        }
    }

    buf.extend_from_slice(format!("X-Forwarded-For: {}\r\n", client_addr).as_bytes());
    buf.extend_from_slice(b"\r\n");
    buf.extend_from_slice(&req.body);

    writer.write_all(&buf).await?;

    // Read response
    let mut line = String::new();
    reader.read_line(&mut line).await?;

    let parts: Vec<&str> = line.trim().splitn(3, ' ').collect();
    let version = parts.first().unwrap_or(&"HTTP/1.1").to_string();
    let status: u16 = parts.get(1).and_then(|s| s.parse().ok()).unwrap_or(500);
    let reason = parts.get(2).unwrap_or(&"").to_string();

    let mut headers = HashMap::new();
    loop {
        line.clear();
        reader.read_line(&mut line).await?;
        if line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.trim().split_once(':') {
            headers.insert(k.trim().to_lowercase(), v.trim().to_string());
        }
    }

    let body = if let Some(len) = headers.get("content-length") {
        let len: usize = len.parse().unwrap_or(0);
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf).await?;
        Bytes::from(buf)
    } else {
        Bytes::new()
    };

    Ok(HttpResponse {
        version,
        status,
        reason,
        headers,
        body,
    })
}

async fn handle_client(
    client: TcpStream,
    client_addr: &str,
    router: Arc<Router>,
) -> io::Result<()> {
    let (reader, mut writer) = client.into_split();
    let mut reader = BufReader::new(reader);

    loop {
        let request = match read_request(&mut reader).await? {
            Some(r) => r,
            None => break,
        };

        let host = request.headers.get("host").map(|s| s.as_str()).unwrap_or("");

        info!(
            method = %request.method,
            path = %request.path,
            host = %host,
            "routing request"
        );

        let response = match router.route(host) {
            Some(upstream) => {
                info!(upstream = %upstream, "forwarding to upstream");
                match forward_request(&request, upstream, client_addr).await {
                    Ok(resp) => resp,
                    Err(e) => {
                        warn!(error = %e, "upstream error");
                        HttpResponse {
                            version: "HTTP/1.1".to_string(),
                            status: 502,
                            reason: "Bad Gateway".to_string(),
                            headers: HashMap::new(),
                            body: Bytes::from(format!("Upstream error: {}\n", e)),
                        }
                    }
                }
            }
            None => {
                warn!(host = %host, "no virtual host configured");
                HttpResponse::not_found()
            }
        };

        writer.write_all(&response.to_bytes()).await?;

        if request.headers.get("connection") == Some(&"close".to_string()) {
            break;
        }
    }

    Ok(())
}

#[tokio::main]
async fn main() -> io::Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    // Default configuration
    let config = Config {
        listen: "127.0.0.1:8080".to_string(),
        default_upstream: Some("127.0.0.1:9000".to_string()),
        virtual_hosts: vec![
            VirtualHost {
                host: "api.localhost".to_string(),
                upstream: "127.0.0.1:9001".to_string(),
            },
            VirtualHost {
                host: "web.localhost".to_string(),
                upstream: "127.0.0.1:9002".to_string(),
            },
            VirtualHost {
                host: "*.staging.localhost".to_string(),
                upstream: "127.0.0.1:9003".to_string(),
            },
        ],
    };

    let router = Arc::new(Router::from_config(&config));
    let listener = TcpListener::bind(&config.listen).await?;

    info!("Virtual host proxy on http://{}", config.listen);
    info!("Virtual hosts:");
    for vh in &config.virtual_hosts {
        info!("  {} -> {}", vh.host, vh.upstream);
    }
    if let Some(default) = &config.default_upstream {
        info!("  * (default) -> {}", default);
    }

    loop {
        let (client, addr) = listener.accept().await?;
        let router = Arc::clone(&router);

        tokio::spawn(async move {
            if let Err(e) = handle_client(client, &addr.to_string(), router).await {
                warn!(%addr, error = %e, "client error");
            }
        });
    }
}
