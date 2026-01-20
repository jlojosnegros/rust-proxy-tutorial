// Connection handler module
// Demonstrates async handling with graceful shutdown

use std::sync::Arc;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tracing::{debug, info, warn};

use crate::ServerState;

pub async fn handle_echo_connection(stream: TcpStream, state: Arc<ServerState>, addr: String) {
    state.metrics.connection_started();
    info!("Client {} connected (active: {})", addr, state.metrics.active_connections());

    let result = echo_loop(stream, state.clone()).await;

    if let Err(e) = result {
        debug!("Connection {} error: {}", addr, e);
    }

    state.metrics.connection_ended();
    info!("Client {} disconnected (active: {})", addr, state.metrics.active_connections());
}

async fn echo_loop(stream: TcpStream, state: Arc<ServerState>) -> std::io::Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();

    let shutdown = state.shutdown.clone();

    loop {
        line.clear();

        tokio::select! {
            result = reader.read_line(&mut line) => {
                let bytes_read = result?;

                if bytes_read == 0 {
                    // Client disconnected
                    break;
                }

                state.metrics.record_bytes_received(bytes_read);

                // Check message size limit
                let max_size = state.config.read().await.max_message_size;
                if line.len() > max_size {
                    let error_msg = format!("Message too large (max {} bytes)\n", max_size);
                    writer.write_all(error_msg.as_bytes()).await?;
                    state.metrics.record_bytes_sent(error_msg.len());
                    continue;
                }

                // Handle special commands
                let trimmed = line.trim();

                if trimmed == "STATS" {
                    let snapshot = state.metrics.snapshot();
                    let response = serde_json::to_string_pretty(&snapshot).unwrap() + "\n";
                    writer.write_all(response.as_bytes()).await?;
                    state.metrics.record_bytes_sent(response.len());
                } else if trimmed == "CONFIG" {
                    let config = state.config.read().await.clone();
                    let response = serde_json::to_string_pretty(&config).unwrap() + "\n";
                    writer.write_all(response.as_bytes()).await?;
                    state.metrics.record_bytes_sent(response.len());
                } else if trimmed.starts_with("SET_MAX ") {
                    if let Ok(new_size) = trimmed[8..].parse::<usize>() {
                        state.config.write().await.max_message_size = new_size;
                        let response = format!("Updated max_message_size to {}\n", new_size);
                        writer.write_all(response.as_bytes()).await?;
                        state.metrics.record_bytes_sent(response.len());
                    } else {
                        writer.write_all(b"Invalid number\n").await?;
                        state.metrics.record_bytes_sent(15);
                    }
                } else {
                    // Echo back
                    writer.write_all(line.as_bytes()).await?;
                    state.metrics.record_bytes_sent(line.len());
                }
            }

            _ = shutdown.cancelled() => {
                // Graceful shutdown - send goodbye message
                warn!("Shutdown signal received, closing connection");
                let _ = writer.write_all(b"Server shutting down, goodbye!\n").await;
                break;
            }
        }
    }

    Ok(())
}

pub async fn handle_health_connection(stream: TcpStream, state: Arc<ServerState>) {
    let result = health_request(stream, state).await;
    if let Err(e) = result {
        debug!("Health check error: {}", e);
    }
}

async fn health_request(mut stream: TcpStream, state: Arc<ServerState>) -> std::io::Result<()> {
    let mut buffer = [0u8; 1024];
    let n = stream.read(&mut buffer).await?;

    let request = String::from_utf8_lossy(&buffer[..n]);
    let path = request
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("/");

    let response = match path {
        "/health" => {
            let body = r#"{"status":"healthy"}"#;
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            )
        }
        "/metrics" => {
            let snapshot = state.metrics.snapshot();
            let body = serde_json::to_string(&snapshot).unwrap();
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            )
        }
        _ => {
            let body = r#"{"error":"not found"}"#;
            format!(
                "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            )
        }
    };

    stream.write_all(response.as_bytes()).await?;

    Ok(())
}

use tokio::io::AsyncReadExt;
