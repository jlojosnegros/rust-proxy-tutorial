//! Chapter 5.3: Path-Based Routing - Exercise
//!
//! EXERCISE: Route requests based on URL path with matching and rewriting.

use regex::Regex;
use std::io;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn, Level};

/// Path matching strategies
#[derive(Debug, Clone)]
enum PathMatch {
    Exact(String),
    Prefix(String),
    Regex(Regex),
}

/// Path rewrite configuration
#[derive(Debug, Clone)]
struct PathRewrite {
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
    /// EXERCISE: Check if this route matches the given path
    fn matches(&self, path: &str) -> bool {
        // EXERCISE: Implement matching for each PathMatch variant
        todo!("Implement path matching")
    }

    /// EXERCISE: Rewrite the path according to rewrite rules
    ///
    /// For prefix matches with rewrite:
    /// - Strip the matched prefix
    /// - Add the replacement prefix
    /// Example: /api/v1/users with prefix /api/v1/ and replacement / -> /users
    fn rewrite_path(&self, path: &str) -> String {
        // EXERCISE: Implement path rewriting
        todo!("Implement path rewriting")
    }
}

/// Router that selects upstream based on path
struct Router {
    routes: Vec<Route>,
    default_upstream: Option<String>,
}

impl Router {
    /// EXERCISE: Route based on path with priority: exact > prefix > regex > default
    fn route(&self, path: &str) -> Option<(&str, String)> {
        // EXERCISE: Implement routing with priority order
        todo!("Implement path-based routing")
    }
}

async fn handle_client(client: TcpStream, router: Arc<Router>) -> io::Result<()> {
    // EXERCISE: Read request, route by path, forward with rewritten path
    todo!("Implement path-based routing handler")
}

#[tokio::main]
async fn main() -> io::Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    let routes = vec![
        Route {
            path_match: PathMatch::Exact("/health".to_string()),
            upstream: "127.0.0.1:9000".to_string(),
            rewrite: None,
        },
        Route {
            path_match: PathMatch::Prefix("/api/v1/".to_string()),
            upstream: "127.0.0.1:9001".to_string(),
            rewrite: Some(PathRewrite {
                replacement: "/".to_string(),
            }),
        },
    ];

    let router = Arc::new(Router {
        routes,
        default_upstream: Some("127.0.0.1:9000".to_string()),
    });

    let addr = "127.0.0.1:8080";
    let listener = TcpListener::bind(addr).await?;
    info!("Path routing proxy on http://{}", addr);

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
    }
}
