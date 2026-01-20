// Chapter 3.5 Solution: TLS Client Connection

use std::sync::Arc;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;

fn create_tls_config() -> Arc<ClientConfig> {
    // Load Mozilla's root certificates
    let mut root_store = RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    let config = ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();

    Arc::new(config)
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let tls_config = create_tls_config();

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("TLS proxy listening on 127.0.0.1:8080");
    println!("Proxying to https://httpbin.org:443");

    loop {
        let (client, addr) = listener.accept().await?;
        let tls_config = tls_config.clone();

        println!("[{}] Client connected", addr);

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client, tls_config).await {
                eprintln!("[{}] Error: {}", addr, e);
            }
        });
    }
}

async fn handle_connection(
    mut client: TcpStream,
    tls_config: Arc<ClientConfig>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Connect to upstream (plain TCP first)
    let upstream = TcpStream::connect("httpbin.org:443").await?;

    // Wrap in TLS
    let connector = TlsConnector::from(tls_config);
    let server_name = "httpbin.org".try_into()?;
    let mut tls_upstream = connector.connect(server_name, upstream).await?;

    println!("TLS handshake complete");

    // Proxy data
    let (up, down) = copy_bidirectional(&mut client, &mut tls_upstream).await?;
    println!("Transfer: {} up, {} down", up, down);

    Ok(())
}
