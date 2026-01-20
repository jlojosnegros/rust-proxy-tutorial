// Chapter 2.2 Solution 2: Connection Timeout

use std::time::Duration;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        println!("[{}] Client connected", addr);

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

async fn handle_connection(mut client: TcpStream) -> std::io::Result<(u64, u64)> {
    // Connect with timeout
    let upstream_result = timeout(
        CONNECT_TIMEOUT,
        TcpStream::connect("127.0.0.1:9090"),
    )
    .await;

    let mut upstream = match upstream_result {
        Ok(Ok(stream)) => {
            println!("Connected to upstream");
            stream
        }
        Ok(Err(e)) => {
            eprintln!("Failed to connect to upstream: {}", e);
            return Err(e);
        }
        Err(_) => {
            eprintln!("Upstream connection timeout after {:?}", CONNECT_TIMEOUT);
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "upstream connection timeout",
            ));
        }
    };

    // Proxy with idle timeout
    let result = timeout(
        IDLE_TIMEOUT,
        copy_bidirectional(&mut client, &mut upstream),
    )
    .await;

    match result {
        Ok(Ok((up, down))) => Ok((up, down)),
        Ok(Err(e)) => Err(e),
        Err(_) => {
            eprintln!("Idle timeout - no data for {:?}", IDLE_TIMEOUT);
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "idle timeout",
            ))
        }
    }
}
