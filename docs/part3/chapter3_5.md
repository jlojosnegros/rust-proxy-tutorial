# Chapter 3.5: TLS Client

## Learning Objectives

By the end of this chapter, you will:
- Understand TLS fundamentals (handshake, certificates, trust)
- Connect to TLS-enabled upstreams with `tokio-rustls`
- Configure certificate validation
- Handle certificate errors gracefully
- Understand how ztunnel handles outbound TLS

## Theory

### Why TLS?

Without TLS, network traffic is:
- **Readable**: Anyone on the network can see data
- **Modifiable**: Attackers can alter messages
- **Spoofable**: No proof of server identity

TLS provides:
- **Confidentiality**: Encryption prevents eavesdropping
- **Integrity**: MAC prevents tampering
- **Authentication**: Certificates prove identity

### TLS Handshake

```mermaid
sequenceDiagram
    participant Client
    participant Server

    Client->>Server: ClientHello (supported ciphers, random)
    Server->>Client: ServerHello (chosen cipher, random)
    Server->>Client: Certificate
    Server->>Client: ServerHelloDone

    Note over Client: Verify certificate chain
    Note over Client: Generate pre-master secret

    Client->>Server: ClientKeyExchange (encrypted pre-master)
    Client->>Server: ChangeCipherSpec
    Client->>Server: Finished (encrypted)

    Server->>Client: ChangeCipherSpec
    Server->>Client: Finished (encrypted)

    Note over Client,Server: Application Data (encrypted)
```

### Certificate Chain

```
Root CA (trusted, in OS/browser)
    └── Intermediate CA
            └── Server Certificate (example.com)
```

The client verifies:
1. Server cert is signed by Intermediate CA
2. Intermediate CA is signed by Root CA
3. Root CA is in trusted store
4. Server cert matches requested hostname (SNI)
5. Certificate is not expired or revoked

### rustls vs native-tls

| Crate | Backend | Pros | Cons |
|-------|---------|------|------|
| `rustls` | Pure Rust | Secure by default, portable | Fewer cipher suites |
| `native-tls` | OpenSSL/Schannel | Wide compatibility | Platform-dependent |

ztunnel uses rustls for its security properties.

---

## Study: ztunnel's TLS Handling

From `ztunnel/src/tls/workload.rs`:

```rust
// Simplified outbound TLS connector
pub struct OutboundConnector {
    config: Arc<ClientConfig>,
}

impl OutboundConnector {
    pub async fn connect(
        &self,
        stream: TcpStream,
        server_name: &str,
    ) -> Result<TlsStream<TcpStream>> {
        let server_name = ServerName::try_from(server_name)?;
        let connector = TlsConnector::from(self.config.clone());
        let tls_stream = connector.connect(server_name, stream).await?;
        Ok(tls_stream)
    }
}
```

---

## Exercise 1: TLS Client Connection

### Requirements

Connect to a TLS-enabled upstream:
1. Use `tokio-rustls` for TLS
2. Use system root certificates
3. Validate server certificate
4. Proxy data over TLS

### Dependencies

```toml
[dependencies]
tokio = { version = "1", features = ["full"] }
tokio-rustls = "0.25"
rustls = "0.22"
webpki-roots = "0.26"
```

---

## Solution 1: TLS Client Connection

```rust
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
```

### Testing

```bash
# Start the proxy
cargo run

# In another terminal, make an HTTP request through the proxy
curl -x http://localhost:8080 https://httpbin.org/get
```

---

## Exercise 2: Skip Certificate Verification (Testing Only)

### Requirements

For testing with self-signed certificates:
1. Create a custom certificate verifier that accepts all certs
2. Add warning when verification is disabled
3. Make it configurable (don't use in production!)

---

## Solution 2: Skip Certificate Verification

```rust
use std::sync::Arc;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use tokio_rustls::rustls::{ClientConfig, DigitallySignedStruct, Error, SignatureScheme};
use tokio_rustls::TlsConnector;

// WARNING: This verifier accepts ANY certificate!
// Never use in production!
#[derive(Debug)]
struct InsecureServerCertVerifier;

impl ServerCertVerifier for InsecureServerCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        // Accept any certificate
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::ECDSA_NISTP521_SHA512,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PSS_SHA512,
            SignatureScheme::ED25519,
        ]
    }
}

fn create_insecure_tls_config() -> Arc<ClientConfig> {
    eprintln!("WARNING: TLS certificate verification is DISABLED!");
    eprintln!("This should NEVER be used in production!");

    let config = ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(InsecureServerCertVerifier))
        .with_no_client_auth();

    Arc::new(config)
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // For testing only!
    let tls_config = create_insecure_tls_config();

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Insecure TLS proxy on 127.0.0.1:8080");

    loop {
        let (client, addr) = listener.accept().await?;
        let tls_config = tls_config.clone();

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
    let upstream = TcpStream::connect("localhost:8443").await?;
    let connector = TlsConnector::from(tls_config);
    let server_name = "localhost".try_into()?;
    let mut tls_upstream = connector.connect(server_name, upstream).await?;

    copy_bidirectional(&mut client, &mut tls_upstream).await?;
    Ok(())
}
```

---

## Deep Dive: ALPN and Protocol Negotiation

Application-Layer Protocol Negotiation (ALPN) allows selecting protocols during TLS handshake:

```rust
let mut config = ClientConfig::builder()
    .with_root_certificates(root_store)
    .with_no_client_auth();

// Negotiate HTTP/2 or HTTP/1.1
config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
```

This is essential for HTTP/2 over TLS.

---

## Reflection: ztunnel's mTLS

ztunnel uses mutual TLS (mTLS) where both client and server present certificates. We'll cover this in Chapter 3.7. Key differences:

- **One-way TLS**: Only server has certificate (this chapter)
- **Mutual TLS**: Both sides have certificates (Chapter 3.7)

ztunnel uses SPIFFE identities embedded in certificates to identify workloads.

---

## Summary

- TLS provides encryption, integrity, and authentication
- `tokio-rustls` provides async TLS for Tokio
- Always validate certificates in production
- Skip verification only for testing with self-signed certs
- ALPN enables protocol negotiation
- Next: TLS server for accepting encrypted connections

---

**Previous:** [Chapter 3.4: Observability - Metrics](chapter3_4.md)
**Next:** [Chapter 3.6: TLS Server](chapter3_6.md)
