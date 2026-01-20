// Chapter 2.2 Solution 1: Using copy_bidirectional

use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        println!("[{}] Client connected", addr);

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client).await {
                eprintln!("[{}] Error: {}", addr, e);
            }
            println!("[{}] Connection closed", addr);
        });
    }
}

async fn handle_connection(mut client: TcpStream) -> std::io::Result<()> {
    // Connect to upstream
    let mut upstream = TcpStream::connect("127.0.0.1:9090").await?;
    println!("Connected to upstream");

    // Proxy data bidirectionally - this single call handles everything!
    let (client_to_upstream, upstream_to_client) =
        copy_bidirectional(&mut client, &mut upstream).await?;

    println!(
        "Transfer complete: {} bytes up, {} bytes down",
        client_to_upstream, upstream_to_client
    );

    Ok(())
}
