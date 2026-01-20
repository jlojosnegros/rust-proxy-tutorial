# Chapter 7.2: Simple Discovery API

## Learning Objectives

By the end of this chapter, you will:
- Implement a simple Listener Discovery Service (LDS)
- Build a gRPC-based control plane
- Handle configuration subscriptions
- Update listeners dynamically

## Theory

### xDS Protocol Basics

```mermaid
sequenceDiagram
    participant Proxy as Envoy/Proxy
    participant CP as Control Plane

    Proxy->>CP: Subscribe (resource_type, resources)
    CP->>Proxy: Push (version, resources)
    Proxy->>CP: ACK (version) or NACK (error)

    Note over CP: Configuration changes
    CP->>Proxy: Push (new_version, resources)
```

### Subscription Types

| Type | Description |
|------|-------------|
| **Wildcard** | Subscribe to all resources of a type |
| **Explicit** | Subscribe to named resources |

### Version Handling

- Each response has a version string
- Proxy sends ACK with version when applied
- Proxy sends NACK with error on failure
- Control plane tracks versions per resource type

---

## Implementation

### Discovery Request/Response

```rust
use serde::{Deserialize, Serialize};

/// Discovery request from proxy to control plane
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveryRequest {
    /// Protocol version
    pub version_info: String,
    /// Node identifier
    pub node: NodeInfo,
    /// Resource type being requested
    pub type_url: String,
    /// Specific resources (empty = wildcard)
    pub resource_names: Vec<String>,
    /// Error detail for NACK
    pub error_detail: Option<String>,
}

/// Node identification
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    /// Node ID
    pub id: String,
    /// Cluster name
    pub cluster: String,
    /// Metadata
    pub metadata: std::collections::HashMap<String, String>,
}

/// Discovery response from control plane to proxy
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveryResponse {
    /// Version of this response
    pub version_info: String,
    /// Resources
    pub resources: Vec<Resource>,
    /// Resource type
    pub type_url: String,
    /// Nonce for ACK/NACK
    pub nonce: String,
}

/// A configuration resource
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Resource {
    /// Resource name
    pub name: String,
    /// Resource version
    pub version: String,
    /// Resource data (JSON-encoded config)
    pub data: serde_json::Value,
}
```

### LDS Control Plane

```rust
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use tokio::sync::broadcast;

/// Listener Discovery Service
pub struct LdsServer {
    /// Current listeners
    listeners: RwLock<HashMap<String, ListenerConfig>>,
    /// Current version
    version: RwLock<u64>,
    /// Update broadcaster
    updates: broadcast::Sender<DiscoveryResponse>,
}

impl LdsServer {
    pub fn new() -> Arc<Self> {
        let (tx, _) = broadcast::channel(16);
        Arc::new(Self {
            listeners: RwLock::new(HashMap::new()),
            version: RwLock::new(0),
            updates: tx,
        })
    }

    /// Add or update a listener
    pub fn set_listener(&self, config: ListenerConfig) {
        let mut listeners = self.listeners.write().unwrap();
        listeners.insert(config.name.clone(), config);

        self.increment_version_and_notify();
    }

    /// Remove a listener
    pub fn remove_listener(&self, name: &str) {
        let mut listeners = self.listeners.write().unwrap();
        listeners.remove(name);

        self.increment_version_and_notify();
    }

    /// Subscribe to updates
    pub fn subscribe(&self) -> broadcast::Receiver<DiscoveryResponse> {
        self.updates.subscribe()
    }

    /// Get current snapshot
    pub fn snapshot(&self) -> DiscoveryResponse {
        let listeners = self.listeners.read().unwrap();
        let version = self.version.read().unwrap();

        let resources: Vec<Resource> = listeners
            .values()
            .map(|l| Resource {
                name: l.name.clone(),
                version: version.to_string(),
                data: serde_json::to_value(l).unwrap(),
            })
            .collect();

        DiscoveryResponse {
            version_info: version.to_string(),
            resources,
            type_url: "type.googleapis.com/envoy.config.listener.v3.Listener".to_string(),
            nonce: uuid::Uuid::new_v4().to_string(),
        }
    }

    fn increment_version_and_notify(&self) {
        let mut version = self.version.write().unwrap();
        *version += 1;

        let response = self.snapshot();
        let _ = self.updates.send(response);
    }
}
```

### LDS Client (Proxy Side)

```rust
use std::sync::Arc;
use tokio::sync::mpsc;

/// LDS client that connects to control plane
pub struct LdsClient {
    /// Control plane address
    server_addr: String,
    /// Node info
    node: NodeInfo,
    /// Channel to receive updates
    updates_tx: mpsc::Sender<Vec<ListenerConfig>>,
}

impl LdsClient {
    pub fn new(
        server_addr: String,
        node: NodeInfo,
        updates_tx: mpsc::Sender<Vec<ListenerConfig>>,
    ) -> Self {
        Self {
            server_addr,
            node,
            updates_tx,
        }
    }

    /// Start the discovery loop
    pub async fn run(self) -> Result<(), Box<dyn std::error::Error>> {
        use tokio::time::{interval, Duration};

        let mut poll_interval = interval(Duration::from_secs(5));
        let mut current_version = String::new();

        loop {
            poll_interval.tick().await;

            // In real implementation, this would be a streaming gRPC connection
            // For simplicity, we poll via HTTP
            match self.fetch_listeners(&current_version).await {
                Ok(Some(response)) => {
                    if response.version_info != current_version {
                        // Parse listeners from response
                        let listeners: Vec<ListenerConfig> = response
                            .resources
                            .iter()
                            .filter_map(|r| serde_json::from_value(r.data.clone()).ok())
                            .collect();

                        // Send to proxy
                        if self.updates_tx.send(listeners).await.is_err() {
                            break;
                        }

                        current_version = response.version_info;
                    }
                }
                Ok(None) => {
                    // No changes
                }
                Err(e) => {
                    tracing::warn!(error = %e, "LDS fetch failed");
                }
            }
        }

        Ok(())
    }

    async fn fetch_listeners(
        &self,
        current_version: &str,
    ) -> Result<Option<DiscoveryResponse>, Box<dyn std::error::Error>> {
        let client = reqwest::Client::new();

        let request = DiscoveryRequest {
            version_info: current_version.to_string(),
            node: self.node.clone(),
            type_url: "type.googleapis.com/envoy.config.listener.v3.Listener".to_string(),
            resource_names: vec![], // Wildcard
            error_detail: None,
        };

        let resp = client
            .post(&format!("{}/v3/discovery:listeners", self.server_addr))
            .json(&request)
            .send()
            .await?;

        if resp.status().is_success() {
            let response: DiscoveryResponse = resp.json().await?;
            Ok(Some(response))
        } else {
            Ok(None)
        }
    }
}
```

### Dynamic Listener Manager

```rust
use tokio::sync::mpsc;
use std::collections::HashMap;
use std::net::SocketAddr;

/// Manages dynamic listeners
pub struct ListenerManager {
    /// Active listeners
    listeners: HashMap<String, ListenerHandle>,
    /// Update receiver
    updates: mpsc::Receiver<Vec<ListenerConfig>>,
}

struct ListenerHandle {
    config: ListenerConfig,
    shutdown_tx: tokio::sync::oneshot::Sender<()>,
}

impl ListenerManager {
    pub fn new(updates: mpsc::Receiver<Vec<ListenerConfig>>) -> Self {
        Self {
            listeners: HashMap::new(),
            updates,
        }
    }

    pub async fn run(mut self) {
        while let Some(new_configs) = self.updates.recv().await {
            self.reconcile(new_configs).await;
        }
    }

    async fn reconcile(&mut self, new_configs: Vec<ListenerConfig>) {
        let new_names: std::collections::HashSet<_> =
            new_configs.iter().map(|c| c.name.clone()).collect();

        // Remove listeners that are no longer in config
        let to_remove: Vec<_> = self
            .listeners
            .keys()
            .filter(|name| !new_names.contains(*name))
            .cloned()
            .collect();

        for name in to_remove {
            if let Some(handle) = self.listeners.remove(&name) {
                tracing::info!(listener = %name, "removing listener");
                let _ = handle.shutdown_tx.send(());
            }
        }

        // Add or update listeners
        for config in new_configs {
            if let Some(existing) = self.listeners.get(&config.name) {
                // Check if config changed
                if existing.config.address != config.address {
                    // Need to restart listener
                    if let Some(handle) = self.listeners.remove(&config.name) {
                        let _ = handle.shutdown_tx.send(());
                    }
                    self.start_listener(config).await;
                }
            } else {
                // New listener
                self.start_listener(config).await;
            }
        }
    }

    async fn start_listener(&mut self, config: ListenerConfig) {
        let name = config.name.clone();
        let addr = config.address;

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();

        tracing::info!(listener = %name, addr = %addr, "starting listener");

        let config_clone = config.clone();
        tokio::spawn(async move {
            if let Err(e) = run_listener(config_clone, shutdown_rx).await {
                tracing::error!(listener = %name, error = %e, "listener error");
            }
        });

        self.listeners.insert(
            name,
            ListenerHandle {
                config,
                shutdown_tx,
            },
        );
    }
}

async fn run_listener(
    config: ListenerConfig,
    mut shutdown: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind(config.address).await?;

    loop {
        tokio::select! {
            result = listener.accept() => {
                let (socket, addr) = result?;
                tracing::debug!(listener = %config.name, client = %addr, "accepted connection");
                // Handle connection based on filter chain...
            }
            _ = &mut shutdown => {
                tracing::info!(listener = %config.name, "shutting down");
                break;
            }
        }
    }

    Ok(())
}
```

---

## Summary

- xDS uses subscribe/push model for config updates
- LDS manages listener configuration dynamically
- Proxy reconciles current vs desired state
- Listeners can be added/removed without restart
- Next: Cluster Discovery Service

---

**Previous:** [Chapter 7.1: Configuration Model](chapter7_1.md)
**Next:** [Chapter 7.3: Cluster Discovery](chapter7_3.md)
