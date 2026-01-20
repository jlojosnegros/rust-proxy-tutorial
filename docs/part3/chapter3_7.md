# Chapter 3.7: mTLS (Mutual TLS)

## Learning Objectives

- Understand mutual TLS authentication
- Implement client certificate verification
- Work with SPIFFE identities (like ztunnel)
- Handle certificate hot-reload

## Theory

### Mutual TLS vs One-Way TLS

| Aspect | One-Way TLS | Mutual TLS |
|--------|-------------|------------|
| Server cert | Required | Required |
| Client cert | Not required | Required |
| Authentication | Server only | Both sides |
| Use case | Public websites | Service mesh |

### SPIFFE Identities

SPIFFE (Secure Production Identity Framework for Everyone) embeds identity in X.509 certificates:

```
Subject Alternative Name (SAN):
  URI: spiffe://cluster.local/ns/default/sa/my-service
```

ztunnel uses SPIFFE to authenticate workloads in Istio.

## Key Implementation

```rust
// Server requiring client certificates
let config = ServerConfig::builder()
    .with_client_cert_verifier(client_cert_verifier)
    .with_single_cert(server_certs, server_key)?;

// Client presenting certificate
let config = ClientConfig::builder()
    .with_root_certificates(root_store)
    .with_client_auth_cert(client_certs, client_key)?;
```

## Study: ztunnel's Identity

From `ztunnel/src/identity/`:

```rust
pub struct Identity {
    pub trust_domain: String,
    pub namespace: String,
    pub service_account: String,
}

impl Identity {
    pub fn to_spiffe_uri(&self) -> String {
        format!(
            "spiffe://{}/ns/{}/sa/{}",
            self.trust_domain, self.namespace, self.service_account
        )
    }
}
```

## Exercises

1. Generate CA + client/server certificates
2. Implement mTLS between proxy and upstream
3. Extract and log client identity from certificate

---

**Previous:** [Chapter 3.6: TLS Server](chapter3_6.md)
**Next:** [Chapter 3.8: Load Balancing](chapter3_8.md)
