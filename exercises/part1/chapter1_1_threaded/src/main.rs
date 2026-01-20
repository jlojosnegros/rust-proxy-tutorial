// Chapter 1.1 Exercise 2: Multi-Connection Echo Server with Threads
//
// Requirements:
// 1. Accept multiple connections concurrently
// 2. Each connection runs in its own thread
// 3. Log which thread is handling each connection
//
// Hints:
// - Use std::thread::spawn()
// - The main thread should loop forever accepting connections
// - Each spawned thread handles one connection
// - Be careful with ownership: stream must move into the closure
//
// Test with multiple nc sessions:
//   Terminal 1: nc localhost 8080
//   Terminal 2: nc localhost 8080
// Both should work simultaneously!

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080")?;
    println!("Server listening on 127.0.0.1:8080");

    // EXERCISE: Loop forever accepting connections
    for stream in listener.incoming() {
        let stream = stream?;

        // EXERCISE: Spawn a thread to handle this connection
        // Hint: thread::spawn(move || { ... });
        // Remember to use 'move' to transfer ownership of stream

        println!("Spawn a thread for this connection!");
    }

    Ok(())
}

fn handle_client(mut stream: TcpStream) -> std::io::Result<()> {
    // EXERCISE: Get the client address with stream.peer_addr()?
    // EXERCISE: Get the thread ID with thread::current().id()
    // EXERCISE: Implement the echo loop (same as Exercise 1)
    // EXERCISE: Log with thread ID to show which thread handles each connection

    let _ = stream; // Remove this line when implementing
    println!("Implement handle_client!");
    Ok(())
}
