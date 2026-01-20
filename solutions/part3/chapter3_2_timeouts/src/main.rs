// Chapter 3.2 Solution 1: Comprehensive Timeouts

use std::time::Duration;
use thiserror::Error;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Error, Debug)]
pub enum ProxyError {
    #[error("connect timeout after {0:?}")]
    ConnectTimeout(Duration),

    #[error("connect failed: {0}")]
    ConnectFailed(#[source] std::io::Error),

    #[error("request timeout after {0:?}")]
    RequestTimeout(Duration),

    #[error("proxy error: {0}")]
    ProxyFailed(#[source] std::io::Error),
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy with timeouts listening on 127.0.0.1:8080");
    println!(
        "Timeouts: connect={}s, request={}s",
        CONNECT_TIMEOUT.as_secs(),
        REQUEST_TIMEOUT.as_secs()
    );

    loop {
        let (client, addr) = listener.accept().await?;

        tokio::spawn(async move {
            match handle_connection(client).await {
                Ok((up, down)) => {
                    println!("[{}] Complete: {} up, {} down", addr, up, down);
                }
                Err(e) => {
                    eprintln!("[{}] Error: {}", addr, e);
                }
            }
        });
    }
}

async fn handle_connection(mut client: TcpStream) -> Result<(u64, u64), ProxyError> {
    // Connect with timeout
    let upstream = match timeout(CONNECT_TIMEOUT, TcpStream::connect("127.0.0.1:9090")).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(e)) => return Err(ProxyError::ConnectFailed(e)),
        Err(_) => return Err(ProxyError::ConnectTimeout(CONNECT_TIMEOUT)),
    };

    let mut upstream = upstream;

    // Proxy with request timeout
    match timeout(REQUEST_TIMEOUT, copy_bidirectional(&mut client, &mut upstream)).await {
        Ok(Ok((up, down))) => Ok((up, down)),
        Ok(Err(e)) => Err(ProxyError::ProxyFailed(e)),
        Err(_) => Err(ProxyError::RequestTimeout(REQUEST_TIMEOUT)),
    }
}
