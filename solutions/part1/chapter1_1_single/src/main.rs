// Chapter 1.1 Solution 1: Single-Connection Echo Server

use std::io::{Read, Write};
use std::net::TcpListener;

fn main() -> std::io::Result<()> {
    // Create a TCP listener socket
    // bind() combines socket() + bind() + listen() system calls
    let listener = TcpListener::bind("127.0.0.1:8080")?;
    println!("Server listening on 127.0.0.1:8080");

    // Accept a single connection
    // This blocks until a client connects
    // Returns the connected socket (TcpStream) and client's address
    let (mut stream, addr) = listener.accept()?;
    println!("Client connected from {}", addr);

    // Buffer for reading data
    // 1024 bytes is a reasonable starting size
    let mut buffer = [0u8; 1024];

    loop {
        // Read data from the client
        // read() blocks until data is available or connection closes
        // Returns the number of bytes read
        let bytes_read = stream.read(&mut buffer)?;

        // 0 bytes means the client closed the connection
        if bytes_read == 0 {
            println!("Client disconnected");
            break;
        }

        println!("Received {} bytes", bytes_read);

        // Echo the data back
        // write_all ensures all bytes are written
        // (write might write fewer bytes than requested)
        stream.write_all(&buffer[..bytes_read])?;
    }

    Ok(())
}
