// Chapter 1.1 Exercise 1: Single-Connection Echo Server
//
// Requirements:
// 1. Listen on 127.0.0.1:8080
// 2. Accept one connection
// 3. Echo all received data back to the client
// 4. Close when the client disconnects
//
// Hints:
// - Use TcpListener::bind() and listener.accept()
// - Use a loop to continuously read and write
// - stream.read() returns 0 when the client closes the connection
// - Use std::io::Read and std::io::Write traits
//
// Test with: nc localhost 8080

use std::io::{Read, Write};
use std::net::TcpListener;

fn main() -> std::io::Result<()> {
    // EXERCISE: Bind to 127.0.0.1:8080
    // Hint: let listener = TcpListener::bind("127.0.0.1:8080")?;

    // EXERCISE: Print a message indicating the server is listening

    // EXERCISE: Accept a connection
    // Hint: let (mut stream, addr) = listener.accept()?;

    // EXERCISE: Create a buffer for reading data
    // Hint: let mut buffer = [0u8; 1024];

    // EXERCISE: Loop - read into buffer, write buffer back
    // - Use stream.read(&mut buffer)?
    // - Check if bytes_read == 0 (client disconnected)
    // - Use stream.write_all(&buffer[..bytes_read])?

    println!("Implement the echo server!");

    Ok(())
}
