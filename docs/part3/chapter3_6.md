# Chapter 3.6: TLS Server

## Learning Objectives

- Accept TLS connections from clients
- Load and configure server certificates
- Handle SNI (Server Name Indication) for virtual hosting
- Understand certificate and key formats

## Theory

### Server-Side TLS

While Chapter 3.5 covered connecting TO TLS servers, this chapter covers accepting TLS connections FROM clients.

```mermaid
flowchart LR
    Client -->|TLS| Proxy -->|TLS or Plain| Upstream
```

### Certificate Formats

| Format | Extension | Description |
|--------|-----------|-------------|
| PEM | .pem, .crt | Base64 encoded, most common |
| DER | .der | Binary format |
| PKCS#12 | .p12, .pfx | Contains cert + private key |

### SNI (Server Name Indication)

SNI allows hosting multiple TLS sites on one IP:

```
Client sends: TLS ClientHello with SNI="api.example.com"
Server selects: Certificate for api.example.com
```

## Key Implementation

```rust
use tokio_rustls::rustls::{ServerConfig, Certificate, PrivateKey};
use tokio_rustls::TlsAcceptor;

fn create_server_config(cert_path: &str, key_path: &str) -> Arc<ServerConfig> {
    let cert_file = File::open(cert_path).unwrap();
    let key_file = File::open(key_path).unwrap();

    let certs = certs(&mut BufReader::new(cert_file))
        .map(|r| r.unwrap())
        .collect();
    let keys = pkcs8_private_keys(&mut BufReader::new(key_file))
        .map(|r| r.unwrap())
        .collect::<Vec<_>>();

    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, keys.into_iter().next().unwrap().into())
        .unwrap();

    Arc::new(config)
}

// Accept TLS connections
let acceptor = TlsAcceptor::from(config);
let tls_stream = acceptor.accept(tcp_stream).await?;
```

## Exercises

1. Create self-signed certificate with OpenSSL
2. Accept TLS connections and proxy to plain TCP upstream
3. Implement SNI-based routing to different upstreams

---

**Previous:** [Chapter 3.5: TLS Client](chapter3_5.md)
**Next:** [Chapter 3.7: mTLS (Mutual TLS)](chapter3_7.md)
