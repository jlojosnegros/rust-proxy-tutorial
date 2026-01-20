// Chapter 1.4 Solution 1: Signal Handler

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::signal;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    loop {
        tokio::select! {
            // Branch 1: Accept new connection
            result = listener.accept() => {
                match result {
                    Ok((stream, addr)) => {
                        println!("Client connected: {}", addr);
                        tokio::spawn(async move {
                            if let Err(e) = handle_client(stream).await {
                                eprintln!("Error: {}", e);
                            }
                        });
                    }
                    Err(e) => eprintln!("Accept error: {}", e),
                }
            }

            // Branch 2: Shutdown signal received
            _ = signal::ctrl_c() => {
                println!("\nShutdown signal received");
                break;
            }
        }
    }

    println!("Server shut down");
    Ok(())
}

async fn handle_client(mut stream: TcpStream) -> std::io::Result<()> {
    let mut buffer = [0u8; 1024];

    loop {
        let n = stream.read(&mut buffer).await?;
        if n == 0 {
            break;
        }
        stream.write_all(&buffer[..n]).await?;
    }

    Ok(())
}
