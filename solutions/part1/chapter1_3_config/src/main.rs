// Chapter 1.3 Solution 2: Shared Configuration

use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;

#[derive(Debug, Clone)]
struct Config {
    max_message_size: usize,
    server_name: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_message_size: 1024,
            server_name: String::from("RustProxy Tutorial"),
        }
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let config = Arc::new(RwLock::new(Config::default()));

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    loop {
        let (stream, addr) = listener.accept().await?;
        println!("Client connected from {}", addr);

        let config = config.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_client(stream, config).await {
                eprintln!("Error handling {}: {}", addr, e);
            }
        });
    }
}

async fn handle_client(
    stream: TcpStream,
    config: Arc<RwLock<Config>>,
) -> std::io::Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();

    loop {
        line.clear();
        let bytes_read = reader.read_line(&mut line).await?;

        if bytes_read == 0 {
            break;
        }

        let trimmed = line.trim();

        if trimmed == "CONFIG" {
            // Read lock - multiple readers allowed
            let cfg = config.read().await;
            let response = format!(
                "Config: max_message_size={}, server_name={}\n",
                cfg.max_message_size, cfg.server_name
            );
            writer.write_all(response.as_bytes()).await?;
        } else if trimmed.starts_with("SET_MAX ") {
            if let Ok(new_size) = trimmed[8..].parse::<usize>() {
                // Write lock - exclusive access
                let mut cfg = config.write().await;
                cfg.max_message_size = new_size;
                let response = format!("Updated max_message_size to {}\n", new_size);
                writer.write_all(response.as_bytes()).await?;
            } else {
                writer.write_all(b"Invalid number\n").await?;
            }
        } else {
            // Check message size against config
            let max_size = config.read().await.max_message_size;
            if line.len() > max_size {
                writer.write_all(b"Message too large\n").await?;
            } else {
                writer.write_all(line.as_bytes()).await?;
            }
        }
    }

    Ok(())
}
