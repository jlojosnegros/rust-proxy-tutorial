// Chapter 1.2 Exercise 3: Load Test - 10,000 Connections
//
// Requirements:
// 1. Open 10,000 concurrent connections to the server
// 2. Send/receive data on each
// 3. Measure success rate
//
// This proves that async handles more connections than threads!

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
    // EXERCISE: Connect to the server
    // Hint: TcpStream::connect("127.0.0.1:8080").await?

    // EXERCISE: Send a message with the connection ID
    // Hint: stream.write_all(msg.as_bytes()).await?

    // EXERCISE: Read the echoed response

    // EXERCISE: Verify the response matches what was sent

    println!("Connection {} successful", id);
    Ok(())
}
