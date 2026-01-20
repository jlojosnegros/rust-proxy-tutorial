// Chapter 1.1 Solution 2: Multi-Connection Echo Server with Threads

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080")?;
    println!("Server listening on 127.0.0.1:8080");

    // Loop forever accepting connections
    // incoming() returns an iterator of Result<TcpStream>
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                // Spawn a new thread for each connection
                // move || takes ownership of stream
                thread::spawn(move || {
                    if let Err(e) = handle_client(stream) {
                        eprintln!("Error handling client: {}", e);
                    }
                });
            }
            Err(e) => {
                eprintln!("Error accepting connection: {}", e);
            }
        }
    }

    Ok(())
}

fn handle_client(mut stream: TcpStream) -> std::io::Result<()> {
    let addr = stream.peer_addr()?;
    let thread_id = thread::current().id();
    println!("[{:?}] Client connected from {}", thread_id, addr);

    let mut buffer = [0u8; 1024];

    loop {
        let bytes_read = stream.read(&mut buffer)?;

        if bytes_read == 0 {
            println!("[{:?}] Client {} disconnected", thread_id, addr);
            break;
        }

        println!("[{:?}] Received {} bytes from {}", thread_id, bytes_read, addr);
        stream.write_all(&buffer[..bytes_read])?;
    }

    Ok(())
}
