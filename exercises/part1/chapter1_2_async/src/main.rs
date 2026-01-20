// Chapter 1.2 Exercise 1: Basic Async Echo Server
//
// Requirements:
// 1. Use tokio::net::TcpListener and TcpStream
// 2. Handle one connection asynchronously
// 3. Compare the code structure with the sync version
//
// Key differences from sync:
// - #[tokio::main] sets up the runtime
// - async fn main() instead of fn main()
// - .await after each I/O operation
// - Uses tokio::net instead of std::net
// - Uses AsyncReadExt/AsyncWriteExt instead of Read/Write

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // EXERCISE: Bind to 127.0.0.1:8080 (use .await)

    // EXERCISE: Print listening message

    // EXERCISE: Accept a connection (use .await)

    // EXERCISE: Create buffer and implement echo loop
    // Remember: use .await after read() and write_all()

    println!("Implement the async echo server!");

    Ok(())
}
