// Chapter 2.3 Solution 2: Multiple Listeners

use serde::Deserialize;
use std::fs;
use std::sync::Arc;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug, Deserialize)]
struct Config {
    listeners: Vec<ListenerConfig>,
}

#[derive(Debug, Deserialize, Clone)]
struct ListenerConfig {
    name: String,
    listen: Address,
    upstream: Address,
}

#[derive(Debug, Deserialize, Clone)]
struct Address {
    address: String,
    port: u16,
}

impl Address {
    fn to_socket_addr(&self) -> String {
        format!("{}:{}", self.address, self.port)
    }
}

fn load_config() -> Config {
    let content =
        fs::read_to_string("config.yaml").expect("Failed to read config.yaml");
    serde_yaml::from_str(&content).expect("Failed to parse config.yaml")
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let config = load_config();
    println!("Loaded {} listeners", config.listeners.len());

    let mut handles = vec![];

    for listener_config in config.listeners {
        let handle = tokio::spawn(async move {
            if let Err(e) = run_listener(listener_config).await {
                eprintln!("Listener error: {}", e);
            }
        });
        handles.push(handle);
    }

    // Wait for all listeners (they run forever)
    for handle in handles {
        let _ = handle.await;
    }

    Ok(())
}

async fn run_listener(config: ListenerConfig) -> std::io::Result<()> {
    let listener = TcpListener::bind(config.listen.to_socket_addr()).await?;
    println!(
        "[{}] Listening on {} -> {}",
        config.name,
        config.listen.to_socket_addr(),
        config.upstream.to_socket_addr()
    );

    let upstream_addr = Arc::new(config.upstream.to_socket_addr());
    let name = Arc::new(config.name);

    loop {
        let (client, addr) = listener.accept().await?;

        let upstream_addr = upstream_addr.clone();
        let name = name.clone();

        tokio::spawn(async move {
            println!("[{}] {} connected", name, addr);
            if let Err(e) = handle_connection(client, &upstream_addr).await {
                eprintln!("[{}] {} error: {}", name, addr, e);
            }
            println!("[{}] {} disconnected", name, addr);
        });
    }
}

async fn handle_connection(
    mut client: TcpStream,
    upstream_addr: &str,
) -> std::io::Result<()> {
    let mut upstream = TcpStream::connect(upstream_addr).await?;
    copy_bidirectional(&mut client, &mut upstream).await?;
    Ok(())
}
