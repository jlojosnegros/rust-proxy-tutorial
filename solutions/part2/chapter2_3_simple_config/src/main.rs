// Chapter 2.3 Solution 1: Simple Configuration File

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

impl Address {
    fn to_string(&self) -> String {
        format!("{}:{}", self.address, self.port)
    }
}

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
    match fs::read_to_string("config.yaml") {
        Ok(content) => match serde_yaml::from_str(&content) {
            Ok(config) => {
                println!("Loaded configuration from config.yaml");
                config
            }
            Err(e) => {
                eprintln!("Failed to parse config.yaml: {}. Using defaults.", e);
                Config::default()
            }
        },
        Err(_) => {
            println!("No config.yaml found. Using defaults.");
            Config::default()
        }
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let config = load_config();
    println!("Configuration: {:?}", config);

    let listener = TcpListener::bind(config.listen.to_string()).await?;
    println!("Proxy listening on {}", config.listen.to_string());

    let upstream_addr = config.upstream.to_string();

    loop {
        let (client, addr) = listener.accept().await?;
        println!("[{}] Client connected", addr);

        let upstream_addr = upstream_addr.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(client, &upstream_addr).await {
                eprintln!("[{}] Error: {}", addr, e);
            }
        });
    }
}

async fn handle_connection(
    mut client: TcpStream,
    upstream_addr: &str,
) -> std::io::Result<()> {
    let mut upstream = TcpStream::connect(upstream_addr).await?;
    let (up, down) = copy_bidirectional(&mut client, &mut upstream).await?;
    println!("Transfer: {} up, {} down", up, down);
    Ok(())
}
