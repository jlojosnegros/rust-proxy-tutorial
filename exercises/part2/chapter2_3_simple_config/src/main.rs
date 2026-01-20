// Chapter 2.3 Exercise 1: Simple Configuration File
//
// Requirements:
// 1. Read config from config.yaml
// 2. Configure listen address and upstream address
// 3. Fall back to defaults if no config file

use serde::Deserialize;
use std::fs;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug, Deserialize)]
struct Config {
    listen: Address,
    upstream: Address,
}

#[derive(Debug, Deserialize, Clone)]
struct Address {
    address: String,
    port: u16,
}

// EXERCISE: Implement to_string for Address
impl Address {
    fn to_string(&self) -> String {
        // Return format "address:port"
        format!("{}:{}", self.address, self.port)
    }
}

// EXERCISE: Implement Default for Config
impl Default for Config {
    fn default() -> Self {
        Self {
            listen: Address {
                address: "127.0.0.1".to_string(),
                port: 8080,
            },
            upstream: Address {
                address: "127.0.0.1".to_string(),
                port: 9090,
            },
        }
    }
}

fn load_config() -> Config {
    // EXERCISE: Try to read and parse config.yaml
    // Fall back to Config::default() if file not found or parse error
    Config::default()
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let config = load_config();
    println!("Configuration: {:?}", config);

    // EXERCISE: Use config.listen for the listener address
    // EXERCISE: Use config.upstream for connecting to upstream

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Proxy listening on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        println!("[{}] Client connected", addr);

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client).await {
                eprintln!("[{}] Error: {}", addr, e);
            }
        });
    }
}

async fn handle_connection(mut client: TcpStream) -> std::io::Result<()> {
    let mut upstream = TcpStream::connect("127.0.0.1:9090").await?;
    copy_bidirectional(&mut client, &mut upstream).await?;
    Ok(())
}
