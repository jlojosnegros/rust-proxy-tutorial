// Chapter 3.4 Solution: Prometheus Metrics

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use prometheus::{
    register_counter, register_gauge, register_histogram, Counter, Encoder, Gauge,
    Histogram, TextEncoder,
};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

struct Metrics {
    connections_total: Counter,
    connections_active: Gauge,
    bytes_sent: Counter,
    bytes_received: Counter,
    request_duration: Histogram,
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
            bytes_sent: register_counter!("proxy_bytes_sent_total", "Bytes sent").unwrap(),
            bytes_received: register_counter!(
                "proxy_bytes_received_total",
                "Bytes received"
            )
            .unwrap(),
            request_duration: register_histogram!(
                "proxy_request_duration_seconds",
                "Request duration",
                vec![0.001, 0.01, 0.1, 1.0, 10.0]
            )
            .unwrap(),
        }
    }
}

async fn metrics_handler(
    _req: Request<hyper::body::Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let encoder = TextEncoder::new();
    let metric_families = prometheus::gather();
    let mut buffer = Vec::new();
    encoder.encode(&metric_families, &mut buffer).unwrap();

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", encoder.format_type())
        .body(Full::new(Bytes::from(buffer)))
        .unwrap())
}

async fn run_metrics_server(addr: SocketAddr) {
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    println!("Metrics server on http://{}/metrics", addr);

    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let io = TokioIo::new(stream);

        tokio::spawn(async move {
            let service = service_fn(metrics_handler);
            if let Err(e) = http1::Builder::new().serve_connection(io, service).await {
                eprintln!("Metrics error: {}", e);
            }
        });
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let metrics = Arc::new(Metrics::new());

    // Start metrics server
    tokio::spawn(run_metrics_server("127.0.0.1:9090".parse().unwrap()));

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        let metrics = metrics.clone();

        metrics.connections_total.inc();
        metrics.connections_active.inc();

        tokio::spawn(async move {
            let result = handle_connection(client, metrics.clone()).await;
            metrics.connections_active.dec();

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
    let start = Instant::now();

    let mut upstream = TcpStream::connect("127.0.0.1:8081").await?;
    let (up, down) = copy_bidirectional(&mut client, &mut upstream).await?;

    let duration = start.elapsed();

    metrics.bytes_received.inc_by(up as f64);
    metrics.bytes_sent.inc_by(down as f64);
    metrics.request_duration.observe(duration.as_secs_f64());

    println!(
        "Request: {} up, {} down, {:.3}s",
        up,
        down,
        duration.as_secs_f64()
    );

    Ok(())
}
