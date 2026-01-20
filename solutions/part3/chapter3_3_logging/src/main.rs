// Chapter 3.3 Solution: Structured Logging with tracing

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tracing::{debug, error, info, info_span, warn, Instrument, Level};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

static REQUEST_COUNTER: AtomicU64 = AtomicU64::new(0);

fn generate_request_id() -> String {
    let count = REQUEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("req-{:08x}", count)
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // Initialize tracing with env filter
    tracing_subscriber::registry()
        .with(fmt::layer().with_target(true))
        .with(EnvFilter::from_default_env().add_directive(Level::INFO.into()))
        .init();

    info!("Proxy starting");

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    info!(addr = "127.0.0.1:8080", "Listening");

    loop {
        let (client, addr) = listener.accept().await?;
        let request_id = generate_request_id();

        // Create span with request context
        let span = info_span!(
            "request",
            request_id = %request_id,
            client_addr = %addr,
        );

        tokio::spawn(
            async move {
                info!("Request started");

                match handle_connection(client).await {
                    Ok((up, down)) => {
                        info!(bytes_up = up, bytes_down = down, "Request completed");
                    }
                    Err(e) => {
                        error!(error = %e, "Request failed");
                    }
                }
            }
            .instrument(span),
        );
    }
}

async fn handle_connection(mut client: TcpStream) -> std::io::Result<(u64, u64)> {
    debug!("Connecting to upstream");

    let upstream_result = timeout(
        Duration::from_secs(5),
        TcpStream::connect("127.0.0.1:9090"),
    )
    .await;

    let mut upstream = match upstream_result {
        Ok(Ok(stream)) => {
            debug!("Upstream connected");
            stream
        }
        Ok(Err(e)) => {
            error!(error = %e, "Upstream connection failed");
            return Err(e);
        }
        Err(_) => {
            warn!("Upstream connection timeout");
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "connect timeout",
            ));
        }
    };

    let (up, down) = copy_bidirectional(&mut client, &mut upstream).await?;
    info!(bytes_up = up, bytes_down = down, "Transfer complete");

    Ok((up, down))
}
