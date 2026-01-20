// Part 1 Milestone: Production Echo Server
//
// This combines all concepts from Part 1:
// - Chapter 1.1: TCP sockets
// - Chapter 1.2: Async I/O with Tokio
// - Chapter 1.3: Shared state with Arc, atomics, RwLock
// - Chapter 1.4: Graceful shutdown with CancellationToken

mod config;
mod handler;
mod metrics;
mod server;

use std::sync::Arc;
use std::time::Duration;

use tokio::signal;
use tokio::sync::RwLock;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use config::Config;
use metrics::Metrics;

pub struct ServerState {
    pub metrics: Metrics,
    pub config: RwLock<Config>,
    pub shutdown: CancellationToken,
}

impl ServerState {
    pub fn new() -> Self {
        Self {
            metrics: Metrics::new(),
            config: RwLock::new(Config::default()),
            shutdown: CancellationToken::new(),
        }
    }

    pub async fn drain(&self, timeout_secs: u64) {
        info!("Starting connection drain...");

        let drain_result = timeout(Duration::from_secs(timeout_secs), async {
            loop {
                let active = self.metrics.active_connections();
                if active == 0 {
                    break;
                }
                info!("Waiting for {} connections to drain...", active);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        })
        .await;

        match drain_result {
            Ok(_) => info!("All connections drained successfully"),
            Err(_) => {
                let remaining = self.metrics.active_connections();
                warn!("Drain timeout, {} connections remaining", remaining);
            }
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => info!("Received Ctrl+C"),
        _ = terminate => info!("Received SIGTERM"),
    }
}

#[tokio::main]
async fn main() {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive(tracing::Level::INFO.into()),
        )
        .init();

    info!("Starting RustProxy Milestone 1");

    // Create shared state
    let state = Arc::new(ServerState::new());

    // Start echo service
    let echo_state = state.clone();
    let echo_handle = tokio::spawn(async move {
        if let Err(e) = server::run_echo_server(echo_state, "127.0.0.1:8080").await {
            error!("Echo server error: {}", e);
        }
    });

    // Start health/metrics service
    let health_state = state.clone();
    let health_handle = tokio::spawn(async move {
        if let Err(e) = server::run_health_server(health_state, "127.0.0.1:8081").await {
            error!("Health server error: {}", e);
        }
    });

    info!("Echo server listening on 127.0.0.1:8080");
    info!("Health server listening on 127.0.0.1:8081");
    info!("Press Ctrl+C to shutdown");

    // Wait for shutdown signal
    shutdown_signal().await;

    info!("Shutdown signal received, initiating graceful shutdown...");

    // Signal all handlers to stop
    state.shutdown.cancel();

    // Wait for connections to drain
    let drain_timeout = state.config.read().await.drain_timeout_secs;
    state.drain(drain_timeout).await;

    // Abort the server tasks
    echo_handle.abort();
    health_handle.abort();

    // Print final metrics
    let total = state.metrics.total_connections();
    let bytes_in = state.metrics.bytes_received();
    let bytes_out = state.metrics.bytes_sent();
    info!(
        "Final stats: {} total connections, {} bytes in, {} bytes out",
        total, bytes_in, bytes_out
    );

    info!("Server shut down");
}
