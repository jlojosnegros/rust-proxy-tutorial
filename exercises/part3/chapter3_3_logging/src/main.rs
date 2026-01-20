// Chapter 3.3 Exercise: Structured Logging with tracing
//
// Requirements:
// 1. Log connection lifecycle (connect, disconnect)
// 2. Log bytes transferred with structured fields
// 3. Add request correlation IDs
// 4. Support log level filtering via RUST_LOG env var

use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, error, Level};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

static REQUEST_COUNTER: AtomicU64 = AtomicU64::new(0);

fn generate_request_id() -> String {
    let count = REQUEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("req-{:08x}", count)
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // EXERCISE: Initialize tracing subscriber with EnvFilter

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    info!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        let request_id = generate_request_id();

        // EXERCISE: Create a span with request_id and client_addr
        // EXERCISE: Spawn handler instrumented with the span

        info!(request_id = %request_id, client = %addr, "Connection accepted");

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client).await {
                error!(error = %e, "Connection failed");
            }
        });
    }
}

async fn handle_connection(mut client: TcpStream) -> std::io::Result<()> {
    let mut upstream = TcpStream::connect("127.0.0.1:9090").await?;

    // EXERCISE: Log upstream connection

    let (up, down) = copy_bidirectional(&mut client, &mut upstream).await?;

    // EXERCISE: Log transfer complete with bytes_up and bytes_down fields

    Ok(())
}
