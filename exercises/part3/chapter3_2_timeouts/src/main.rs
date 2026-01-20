// Chapter 3.2 Exercise 1: Comprehensive Timeouts
//
// Requirements:
// 1. Connect timeout: 5 seconds
// 2. Request timeout: 60 seconds
// 3. Proper error types using thiserror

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

    loop {
        let (client, addr) = listener.accept().await?;

        tokio::spawn(async move {
            match handle_connection(client).await {
                Ok((up, down)) => println!("[{}] {} up, {} down", addr, up, down),
                Err(e) => eprintln!("[{}] Error: {}", addr, e),
            }
        });
    }
}

async fn handle_connection(mut client: TcpStream) -> Result<(u64, u64), ProxyError> {
    // EXERCISE: Connect with timeout
    // Use timeout(CONNECT_TIMEOUT, TcpStream::connect(...))
    // Handle Ok(Ok(stream)), Ok(Err(e)), Err(_timeout)

    // EXERCISE: Proxy with request timeout
    // Use timeout(REQUEST_TIMEOUT, copy_bidirectional(...))

    let mut upstream = TcpStream::connect("127.0.0.1:9090")
        .await
        .map_err(ProxyError::ConnectFailed)?;

    copy_bidirectional(&mut client, &mut upstream)
        .await
        .map_err(ProxyError::ProxyFailed)
}
