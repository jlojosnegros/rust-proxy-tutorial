// Chapter 2.2 Exercise 2: Connection Timeout
//
// Requirements:
// 1. 5-second timeout for connecting to upstream
// 2. 60-second idle timeout (close if no data flows)
// 3. Log timeout events
//
// Hints:
// - Use tokio::time::timeout to wrap the connect call
// - Use timeout around copy_bidirectional for idle timeout
// - Handle the Elapsed error from timeout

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
    // EXERCISE: Connect with timeout
    // Wrap TcpStream::connect in timeout(CONNECT_TIMEOUT, ...)
    // Handle both Ok(Ok(stream)), Ok(Err(e)), and Err (timeout)

    // EXERCISE: Proxy with idle timeout
    // Wrap copy_bidirectional in timeout(IDLE_TIMEOUT, ...)

    let _ = client; // Remove when implementing
    Ok((0, 0))
}
