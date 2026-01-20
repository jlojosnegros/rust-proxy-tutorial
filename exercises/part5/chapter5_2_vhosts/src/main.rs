//! Chapter 5.2: Virtual Hosts - Exercise
//!
//! EXERCISE: Route requests based on Host header to different upstreams.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn, Level};

/// EXERCISE: Implement virtual host configuration
struct VirtualHost {
    host: String,
    upstream: String,
}

/// EXERCISE: Implement the Router that selects upstream based on Host header
struct Router {
    hosts: HashMap<String, String>,
    default: Option<String>,
}

impl Router {
    fn from_config(hosts: Vec<VirtualHost>, default: Option<String>) -> Self {
        // EXERCISE: Build the routing table
        todo!("Build router from config")
    }

    /// EXERCISE: Route based on Host header
    ///
    /// Implement matching in this order:
    /// 1. Exact match (host == pattern)
    /// 2. Wildcard match (*.example.com matches sub.example.com)
    /// 3. Default fallback
    fn route(&self, host: &str) -> Option<&str> {
        // EXERCISE: Implement routing logic
        todo!("Implement host-based routing")
    }
}

async fn handle_client(
    client: TcpStream,
    client_addr: &str,
    router: Arc<Router>,
) -> io::Result<()> {
    // EXERCISE: Read request, extract Host header, route, forward
    todo!("Implement virtual host routing")
}

#[tokio::main]
async fn main() -> io::Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    // Configure virtual hosts
    let virtual_hosts = vec![
        VirtualHost {
            host: "api.localhost".to_string(),
            upstream: "127.0.0.1:9001".to_string(),
        },
        VirtualHost {
            host: "web.localhost".to_string(),
            upstream: "127.0.0.1:9002".to_string(),
        },
    ];

    let router = Arc::new(Router::from_config(
        virtual_hosts,
        Some("127.0.0.1:9000".to_string()),
    ));

    let addr = "127.0.0.1:8080";
    let listener = TcpListener::bind(addr).await?;
    info!("Virtual host proxy on http://{}", addr);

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
