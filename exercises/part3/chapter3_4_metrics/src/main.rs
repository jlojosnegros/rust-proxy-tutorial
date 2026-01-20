// Chapter 3.4 Exercise: Prometheus Metrics
//
// Requirements:
// 1. Counter: total connections
// 2. Gauge: active connections
// 3. Counter: total bytes sent/received
// 4. Histogram: request duration
// 5. Expose on /metrics endpoint (port 9090)

use prometheus::{register_counter, register_gauge, Counter, Gauge};
use std::sync::Arc;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

struct Metrics {
    connections_total: Counter,
    connections_active: Gauge,
    bytes_sent: Counter,
    bytes_received: Counter,
}

impl Metrics {
    fn new() -> Self {
        Self {
            connections_total: register_counter!(
                "proxy_connections_total",
                "Total connections"
            )
            .unwrap(),
            connections_active: register_gauge!(
                "proxy_connections_active",
                "Active connections"
            )
            .unwrap(),
            bytes_sent: register_counter!(
                "proxy_bytes_sent_total",
                "Bytes sent"
            )
            .unwrap(),
            bytes_received: register_counter!(
                "proxy_bytes_received_total",
                "Bytes received"
            )
            .unwrap(),
        }
    }
}

// EXERCISE: Implement metrics HTTP server on port 9090
// Endpoint /metrics should return prometheus text format

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let metrics = Arc::new(Metrics::new());

    // EXERCISE: Spawn metrics server task

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        let metrics = metrics.clone();

        // EXERCISE: Increment connection counters

        tokio::spawn(async move {
            let result = handle_connection(client, metrics.clone()).await;

            // EXERCISE: Decrement active connections

            if let Err(e) = result {
                eprintln!("[{}] Error: {}", addr, e);
            }
        });
    }
}

async fn handle_connection(
    mut client: TcpStream,
    metrics: Arc<Metrics>,
) -> std::io::Result<()> {
    let mut upstream = TcpStream::connect("127.0.0.1:8081").await?;

    let (up, down) = copy_bidirectional(&mut client, &mut upstream).await?;

    // EXERCISE: Record bytes transferred

    let _ = metrics; // Remove when implementing
    Ok(())
}
