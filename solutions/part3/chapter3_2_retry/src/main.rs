// Chapter 3.2 Solution 2: Retry with Exponential Backoff

use rand::Rng;
use std::time::Duration;
use thiserror::Error;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const BASE_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_RETRIES: u32 = 3;

#[derive(Error, Debug)]
pub enum ProxyError {
    #[error("connect failed after {attempts} attempts: {source}")]
    ConnectFailed {
        attempts: u32,
        #[source]
        source: std::io::Error,
    },

    #[error("connect timeout")]
    ConnectTimeout,

    #[error("proxy error: {0}")]
    ProxyFailed(#[source] std::io::Error),
}

async fn connect_with_retry(addr: &str) -> Result<TcpStream, ProxyError> {
    let mut last_error = None;

    for attempt in 0..MAX_RETRIES {
        if attempt > 0 {
            // Exponential backoff with jitter
            let base_delay = BASE_RETRY_DELAY * 2u32.pow(attempt - 1);
            let jitter = rand::thread_rng().gen_range(0..50);
            let delay = base_delay + Duration::from_millis(jitter);

            println!("Retry {} after {:?}", attempt, delay);
            sleep(delay).await;
        }

        match timeout(CONNECT_TIMEOUT, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => {
                if attempt > 0 {
                    println!("Connected after {} retries", attempt);
                }
                return Ok(stream);
            }
            Ok(Err(e)) => {
                println!("Connect attempt {} failed: {}", attempt + 1, e);
                last_error = Some(e);
            }
            Err(_) => {
                // Timeout - don't retry
                return Err(ProxyError::ConnectTimeout);
            }
        }
    }

    Err(ProxyError::ConnectFailed {
        attempts: MAX_RETRIES,
        source: last_error.unwrap(),
    })
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy with retry listening on 127.0.0.1:8080");
    println!("Max retries: {}, base delay: {:?}", MAX_RETRIES, BASE_RETRY_DELAY);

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
    let mut upstream = connect_with_retry("127.0.0.1:9090").await?;

    copy_bidirectional(&mut client, &mut upstream)
        .await
        .map_err(ProxyError::ProxyFailed)
}
