//! Chapter 5.3: Path-Based Routing
//!
//! Route requests based on URL path with prefix, exact, and regex matching.

use bytes::Bytes;
use regex::Regex;
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn, Level};

/// Path matching strategy
#[derive(Debug, Clone)]
enum PathMatch {
    /// Exact path match
    Exact(String),
    /// Prefix match (path starts with)
    Prefix(String),
    /// Regex match
    Regex(Regex),
}

/// Path rewrite configuration
#[derive(Debug, Clone)]
struct PathRewrite {
    /// The replacement path/prefix
    replacement: String,
}

/// A routing rule
#[derive(Debug, Clone)]
struct Route {
    path_match: PathMatch,
    upstream: String,
    rewrite: Option<PathRewrite>,
}

impl Route {
    /// Check if this route matches the given path
    fn matches(&self, path: &str) -> bool {
        match &self.path_match {
            PathMatch::Exact(p) => path == p,
            PathMatch::Prefix(p) => path.starts_with(p),
            PathMatch::Regex(r) => r.is_match(path),
        }
    }

    /// Rewrite the path according to the route's rewrite rules
    fn rewrite_path(&self, path: &str) -> String {
        match &self.rewrite {
            Some(rewrite) => {
                if let PathMatch::Prefix(prefix) = &self.path_match {
                    // Strip prefix and add replacement
                    let stripped = path.strip_prefix(prefix).unwrap_or(path);
                    format!("{}{}", rewrite.replacement, stripped)
                } else {
                    path.to_string()
                }
            }
            None => path.to_string(),
        }
    }
}

/// Router that selects upstream based on path
struct Router {
    routes: Vec<Route>,
    default_upstream: Option<String>,
}

impl Router {
    fn new(routes: Vec<Route>, default_upstream: Option<String>) -> Self {
        Self {
            routes,
            default_upstream,
        }
    }

    /// Route based on path with priority: exact > prefix > regex > default
    fn route(&self, path: &str) -> Option<(&str, String)> {
        // Check exact matches first (highest priority)
        for route in &self.routes {
            if let PathMatch::Exact(_) = &route.path_match {
                if route.matches(path) {
                    let new_path = route.rewrite_path(path);
                    return Some((&route.upstream, new_path));
                }
            }
        }

        // Then prefix matches (sorted by length would be ideal, but order works)
        for route in &self.routes {
            if let PathMatch::Prefix(_) = &route.path_match {
                if route.matches(path) {
                    let new_path = route.rewrite_path(path);
                    return Some((&route.upstream, new_path));
                }
            }
        }

        // Then regex matches (in definition order)
        for route in &self.routes {
            if let PathMatch::Regex(_) = &route.path_match {
                if route.matches(path) {
                    let new_path = route.rewrite_path(path);
                    return Some((&route.upstream, new_path));
                }
            }
        }

        // Default fallback
        self.default_upstream
            .as_ref()
            .map(|u| (u.as_str(), path.to_string()))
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
    new_path: &str,
) -> io::Result<Vec<u8>> {
    let stream = TcpStream::connect(upstream).await?;
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    // Build request with rewritten path
    let mut buf = Vec::new();
    buf.extend_from_slice(
        format!("{} {} {}\r\n", req.method, new_path, req.version).as_bytes(),
    );

    for (name, value) in &req.headers {
        if name == "host" {
            buf.extend_from_slice(format!("Host: {}\r\n", upstream).as_bytes());
        } else {
            buf.extend_from_slice(format!("{}: {}\r\n", name, value).as_bytes());
        }
    }

    buf.extend_from_slice(b"\r\n");
    buf.extend_from_slice(&req.body);

    writer.write_all(&buf).await?;

    // Read entire response
    let mut response = Vec::new();
    let mut line = String::new();

    // Status line
    reader.read_line(&mut line).await?;
    response.extend_from_slice(line.as_bytes());

    // Headers
    loop {
        line.clear();
        reader.read_line(&mut line).await?;
        response.extend_from_slice(line.as_bytes());
        if line == "\r\n" || line == "\n" {
            break;
        }
    }

    // Body (simplified - just read what's available)
    let mut body_buf = vec![0u8; 8192];
    while let Ok(n) = reader.read(&mut body_buf).await {
        if n == 0 {
            break;
        }
        response.extend_from_slice(&body_buf[..n]);
    }

    Ok(response)
}

async fn handle_client(client: TcpStream, router: Arc<Router>) -> io::Result<()> {
    let (reader, mut writer) = client.into_split();
    let mut reader = BufReader::new(reader);

    loop {
        let request = match read_request(&mut reader).await? {
            Some(r) => r,
            None => break,
        };

        info!(
            method = %request.method,
            path = %request.path,
            "routing request"
        );

        match router.route(&request.path) {
            Some((upstream, new_path)) => {
                info!(
                    upstream = %upstream,
                    original_path = %request.path,
                    new_path = %new_path,
                    "forwarding to upstream"
                );

                match forward_request(&request, upstream, &new_path).await {
                    Ok(response) => {
                        writer.write_all(&response).await?;
                    }
                    Err(e) => {
                        warn!(error = %e, "upstream error");
                        let error_response = format!(
                            "HTTP/1.1 502 Bad Gateway\r\nContent-Type: text/plain\r\n\r\nUpstream error: {}\n",
                            e
                        );
                        writer.write_all(error_response.as_bytes()).await?;
                    }
                }
            }
            None => {
                warn!(path = %request.path, "no route found");
                let not_found = b"HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\n\r\nNo route configured\n";
                writer.write_all(not_found).await?;
            }
        }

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

    // Configure routes
    let routes = vec![
        // Exact match - highest priority
        Route {
            path_match: PathMatch::Exact("/health".to_string()),
            upstream: "127.0.0.1:9000".to_string(),
            rewrite: None,
        },
        // Prefix match with rewrite: /api/v1/users -> /users
        Route {
            path_match: PathMatch::Prefix("/api/v1/".to_string()),
            upstream: "127.0.0.1:9001".to_string(),
            rewrite: Some(PathRewrite {
                replacement: "/".to_string(),
            }),
        },
        // Regex match for user IDs
        Route {
            path_match: PathMatch::Regex(Regex::new(r"/users/\d+").unwrap()),
            upstream: "127.0.0.1:9002".to_string(),
            rewrite: None,
        },
    ];

    let router = Arc::new(Router::new(routes, Some("127.0.0.1:9000".to_string())));
    let addr = "127.0.0.1:8080";
    let listener = TcpListener::bind(addr).await?;

    info!("Path-based routing proxy on http://{}", addr);
    info!("Routes:");
    info!("  /health (exact) -> 127.0.0.1:9000");
    info!("  /api/v1/* (prefix) -> 127.0.0.1:9001 (rewrite to /*)");
    info!("  /users/[0-9]+ (regex) -> 127.0.0.1:9002");
    info!("  * (default) -> 127.0.0.1:9000");

    loop {
        let (client, addr) = listener.accept().await?;
        let router = Arc::clone(&router);

        tokio::spawn(async move {
            if let Err(e) = handle_client(client, router).await {
                warn!(%addr, error = %e, "client error");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_exact_match() {
        let route = Route {
            path_match: PathMatch::Exact("/health".to_string()),
            upstream: "localhost:9000".to_string(),
            rewrite: None,
        };

        assert!(route.matches("/health"));
        assert!(!route.matches("/health/"));
        assert!(!route.matches("/healthy"));
    }

    #[test]
    fn test_prefix_match() {
        let route = Route {
            path_match: PathMatch::Prefix("/api/".to_string()),
            upstream: "localhost:9000".to_string(),
            rewrite: None,
        };

        assert!(route.matches("/api/"));
        assert!(route.matches("/api/users"));
        assert!(!route.matches("/apiv2"));
    }

    #[test]
    fn test_path_rewrite() {
        let route = Route {
            path_match: PathMatch::Prefix("/api/v1/".to_string()),
            upstream: "localhost:9000".to_string(),
            rewrite: Some(PathRewrite {
                replacement: "/".to_string(),
            }),
        };

        assert_eq!(route.rewrite_path("/api/v1/users"), "/users");
        assert_eq!(route.rewrite_path("/api/v1/"), "/");
    }
}
