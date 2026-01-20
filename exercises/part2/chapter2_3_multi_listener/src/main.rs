// Chapter 2.3 Exercise 2: Multiple Listeners
//
// Requirements:
// 1. Support multiple listeners with different upstreams
// 2. Each listener maps to a specific upstream
// 3. Start all listeners concurrently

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
    let content = fs::read_to_string("config.yaml")
        .expect("Failed to read config.yaml");
    serde_yaml::from_str(&content)
        .expect("Failed to parse config.yaml")
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let config = load_config();
    println!("Loaded {} listeners", config.listeners.len());

    // EXERCISE: Start a task for each listener
    // Use tokio::spawn and store the handles
    // Then wait for all handles

    for listener_config in config.listeners {
        println!("Would start: {}", listener_config.name);
        // EXERCISE: Spawn run_listener(listener_config)
    }

    Ok(())
}

async fn run_listener(config: ListenerConfig) -> std::io::Result<()> {
    // EXERCISE: Bind to config.listen address
    // EXERCISE: Accept connections in a loop
    // EXERCISE: For each connection, spawn handle_connection with upstream address
    Ok(())
}

async fn handle_connection(
    mut client: TcpStream,
    upstream_addr: &str,
) -> std::io::Result<()> {
    let mut upstream = TcpStream::connect(upstream_addr).await?;
    copy_bidirectional(&mut client, &mut upstream).await?;
    Ok(())
}
