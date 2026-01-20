//! Part 7: Dynamic Configuration
//!
//! A complete example of dynamic configuration management.

mod config;
mod snapshot;

use config::*;
use snapshot::*;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tracing::{info, warn, Level};

/// A simple HTTP handler for the dynamically configured proxy
async fn handle_connection(
    mut client: TcpStream,
    _snapshot: Arc<ConfigSnapshot>,
    client_addr: SocketAddr,
) {
    let mut buf = vec![0u8; 1024];

    match client.read(&mut buf).await {
        Ok(n) if n > 0 => {
            let request = String::from_utf8_lossy(&buf[..n]);
            info!(%client_addr, "received request: {}", request.lines().next().unwrap_or("-"));

            // Simple response
            let response = b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\nDynamic Config Proxy!\n";
            let _ = client.write_all(response).await;
        }
        _ => {}
    }
}

/// Run a listener with the given configuration
async fn run_listener(
    config: ListenerConfig,
    mut snapshot_rx: watch::Receiver<Arc<ConfigSnapshot>>,
) {
    let listener = match TcpListener::bind(config.address).await {
        Ok(l) => l,
        Err(e) => {
            warn!(listener = %config.name, error = %e, "failed to bind");
            return;
        }
    };

    info!(listener = %config.name, addr = %config.address, "listener started");

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((client, addr)) => {
                        let snapshot = snapshot_rx.borrow().clone();
                        tokio::spawn(handle_connection(client, snapshot, addr));
                    }
                    Err(e) => {
                        warn!(error = %e, "accept error");
                    }
                }
            }
            _ = snapshot_rx.changed() => {
                // Configuration changed, could reload filters here
                info!(listener = %config.name, "configuration updated");
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    // Create snapshot manager
    let manager = SnapshotManager::new();

    // Initial configuration
    info!("creating initial configuration...");
    manager.begin_update("v1".to_string());

    manager.set_cluster(ClusterConfig {
        name: "backend".to_string(),
        cluster_type: ClusterType::Static,
        lb_policy: LoadBalancerPolicy::RoundRobin,
        endpoints: Some(vec![EndpointConfig {
            address: "127.0.0.1:9090".parse().unwrap(),
            weight: Some(1),
        }]),
        connect_timeout: Some("5s".to_string()),
        health_checks: None,
    })?;

    manager.set_listener(ListenerConfig {
        name: "http".to_string(),
        address: "127.0.0.1:8080".parse().unwrap(),
        filter_chains: vec![],
    })?;

    manager.commit().map_err(|e| format!("{:?}", e))?;
    info!("initial configuration applied");

    // Get snapshot receiver
    let snapshot_rx = manager.subscribe();

    // Start listener
    let current = manager.current();
    for listener_config in current.listeners.values() {
        let config = listener_config.clone();
        let rx = snapshot_rx.clone();
        tokio::spawn(async move {
            run_listener(config, rx).await;
        });
    }

    // Simulate dynamic updates
    let manager_clone = Arc::clone(&manager);
    tokio::spawn(async move {
        tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;

        info!("performing configuration update...");

        manager_clone.begin_update("v2".to_string());

        // Add another cluster
        let _ = manager_clone.set_cluster(ClusterConfig {
            name: "backend-v2".to_string(),
            cluster_type: ClusterType::Static,
            lb_policy: LoadBalancerPolicy::RoundRobin,
            endpoints: Some(vec![EndpointConfig {
                address: "127.0.0.1:9091".parse().unwrap(),
                weight: Some(1),
            }]),
            connect_timeout: Some("5s".to_string()),
            health_checks: None,
        });

        match manager_clone.commit() {
            Ok(()) => info!("configuration v2 applied"),
            Err(errors) => warn!(?errors, "configuration update failed"),
        }
    });

    info!("proxy running on http://127.0.0.1:8080");
    info!("configuration will update automatically in 10 seconds");

    // Run forever
    tokio::signal::ctrl_c().await?;
    info!("shutting down");

    Ok(())
}
