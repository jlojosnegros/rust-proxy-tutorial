// Server module
// Demonstrates async TCP server patterns

use std::sync::Arc;

use tokio::net::TcpListener;
use tracing::error;

use crate::handler::{handle_echo_connection, handle_health_connection};
use crate::ServerState;

pub async fn run_echo_server(state: Arc<ServerState>, addr: &str) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((stream, addr)) => {
                        let state = state.clone();
                        let addr_str = addr.to_string();
                        tokio::spawn(async move {
                            handle_echo_connection(stream, state, addr_str).await;
                        });
                    }
                    Err(e) => {
                        error!("Accept error: {}", e);
                    }
                }
            }

            _ = state.shutdown.cancelled() => {
                break;
            }
        }
    }

    Ok(())
}

pub async fn run_health_server(state: Arc<ServerState>, addr: &str) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((stream, _addr)) => {
                        let state = state.clone();
                        tokio::spawn(async move {
                            handle_health_connection(stream, state).await;
                        });
                    }
                    Err(e) => {
                        error!("Health accept error: {}", e);
                    }
                }
            }

            _ = state.shutdown.cancelled() => {
                break;
            }
        }
    }

    Ok(())
}
