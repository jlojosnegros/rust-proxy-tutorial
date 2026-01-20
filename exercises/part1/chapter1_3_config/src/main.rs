// Chapter 1.3 Exercise 2: Shared Configuration
//
// Requirements:
// 1. Create a Config struct with max_message_size field
// 2. Share config across all connections using RwLock
// 3. Special command: "CONFIG" returns current config
// 4. Special command: "SET_MAX <n>" updates max message size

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
    // EXERCISE: Create shared config with Arc<RwLock<Config>>

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Server listening on 127.0.0.1:8080");

    loop {
        let (stream, addr) = listener.accept().await?;
        println!("Client connected from {}", addr);

        // EXERCISE: Clone config and spawn handler task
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

        // EXERCISE: Handle "CONFIG" command
        // Use config.read().await to get read access

        // EXERCISE: Handle "SET_MAX <n>" command
        // Use config.write().await to get write access

        // EXERCISE: For other messages, check against max_message_size
        // and echo back if within limit

        writer.write_all(line.as_bytes()).await?;
    }

    let _ = config; // Remove when implementing
    Ok(())
}
