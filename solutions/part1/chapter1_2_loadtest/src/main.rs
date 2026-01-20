// Chapter 1.2 Solution 3: Load Test - 10,000 Connections

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let target_connections = 10_000;
    let successful = Arc::new(AtomicUsize::new(0));
    let failed = Arc::new(AtomicUsize::new(0));

    let mut handles = vec![];

    println!("Starting load test with {} connections...", target_connections);

    for i in 0..target_connections {
        let successful = successful.clone();
        let failed = failed.clone();

        let handle = tokio::spawn(async move {
            match test_connection(i).await {
                Ok(_) => {
                    successful.fetch_add(1, Ordering::Relaxed);
                }
                Err(_) => {
                    failed.fetch_add(1, Ordering::Relaxed);
                }
            };
        });

        handles.push(handle);
    }

    // Wait for all connections to complete
    for handle in handles {
        let _ = handle.await;
    }

    println!("\n=== Results ===");
    println!("Successful: {}", successful.load(Ordering::Relaxed));
    println!("Failed: {}", failed.load(Ordering::Relaxed));

    Ok(())
}

async fn test_connection(id: usize) -> std::io::Result<()> {
    // Connect to the server
    let mut stream = TcpStream::connect("127.0.0.1:8080").await?;

    // Send a message with the connection ID
    let msg = format!("Hello from connection {}", id);
    stream.write_all(msg.as_bytes()).await?;

    // Read the echoed response
    let mut buffer = [0u8; 1024];
    let n = stream.read(&mut buffer).await?;

    // Verify the response matches
    assert_eq!(&buffer[..n], msg.as_bytes());

    Ok(())
}
