# Chapter 7.3: Cluster Discovery

## Learning Objectives

By the end of this chapter, you will:
- Implement Cluster Discovery Service (CDS)
- Handle endpoint updates (EDS)
- Support blue-green deployments
- Manage cluster health states

## Theory

### CDS and EDS Relationship

```mermaid
flowchart TD
    CP[Control Plane] --> CDS[CDS: Cluster Config]
    CP --> EDS[EDS: Endpoints]

    CDS --> C1[Cluster: api-v1]
    CDS --> C2[Cluster: api-v2]

    EDS --> E1[Endpoints: api-v1]
    EDS --> E2[Endpoints: api-v2]

    C1 --> E1
    C2 --> E2
```

### Blue-Green Deployment

```mermaid
sequenceDiagram
    participant CP as Control Plane
    participant Proxy
    participant Blue as Blue (v1)
    participant Green as Green (v2)

    Note over Proxy: 100% -> Blue

    CP->>Proxy: Add Green cluster
    CP->>Proxy: Route 10% -> Green

    Note over Proxy: 90% Blue, 10% Green

    CP->>Proxy: Route 50% -> Green
    CP->>Proxy: Route 100% -> Green

    Note over Proxy: 100% -> Green

    CP->>Proxy: Remove Blue cluster
```

### Endpoint States

| State | Description |
|-------|-------------|
| **HEALTHY** | Passing health checks |
| **UNHEALTHY** | Failing health checks |
| **DRAINING** | Finishing existing connections |
| **TIMEOUT** | Health check timeout |

---

## Implementation

### Cluster Manager

```rust
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use tokio::sync::watch;

/// Manages cluster configuration and endpoints
pub struct ClusterManager {
    /// Cluster configurations
    clusters: RwLock<HashMap<String, ClusterState>>,
    /// Cluster update notifier
    updates: watch::Sender<u64>,
}

/// Runtime state of a cluster
pub struct ClusterState {
    pub config: ClusterConfig,
    pub endpoints: Vec<EndpointState>,
    pub version: u64,
}

/// Runtime state of an endpoint
#[derive(Debug, Clone)]
pub struct EndpointState {
    pub config: EndpointConfig,
    pub health: EndpointHealth,
    pub active_connections: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub enum EndpointHealth {
    Healthy,
    Unhealthy,
    Draining,
    Unknown,
}

impl ClusterManager {
    pub fn new() -> Arc<Self> {
        let (tx, _) = watch::channel(0);
        Arc::new(Self {
            clusters: RwLock::new(HashMap::new()),
            updates: tx,
        })
    }

    /// Get a cluster by name
    pub fn get_cluster(&self, name: &str) -> Option<ClusterState> {
        self.clusters.read().unwrap().get(name).cloned()
    }

    /// Update cluster configuration
    pub fn set_cluster(&self, config: ClusterConfig) {
        let mut clusters = self.clusters.write().unwrap();

        let endpoints = config
            .endpoints
            .as_ref()
            .map(|eps| {
                eps.iter()
                    .map(|e| EndpointState {
                        config: e.clone(),
                        health: EndpointHealth::Unknown,
                        active_connections: 0,
                    })
                    .collect()
            })
            .unwrap_or_default();

        let version = clusters
            .get(&config.name)
            .map(|c| c.version + 1)
            .unwrap_or(1);

        clusters.insert(
            config.name.clone(),
            ClusterState {
                config,
                endpoints,
                version,
            },
        );

        drop(clusters);
        self.notify_update();
    }

    /// Update endpoints for a cluster (EDS)
    pub fn set_endpoints(&self, cluster_name: &str, endpoints: Vec<EndpointConfig>) {
        let mut clusters = self.clusters.write().unwrap();

        if let Some(cluster) = clusters.get_mut(cluster_name) {
            cluster.endpoints = endpoints
                .into_iter()
                .map(|e| EndpointState {
                    config: e,
                    health: EndpointHealth::Unknown,
                    active_connections: 0,
                })
                .collect();
            cluster.version += 1;
        }

        drop(clusters);
        self.notify_update();
    }

    /// Update endpoint health status
    pub fn update_endpoint_health(
        &self,
        cluster_name: &str,
        endpoint_addr: std::net::SocketAddr,
        health: EndpointHealth,
    ) {
        let mut clusters = self.clusters.write().unwrap();

        if let Some(cluster) = clusters.get_mut(cluster_name) {
            for endpoint in &mut cluster.endpoints {
                if endpoint.config.address == endpoint_addr {
                    endpoint.health = health;
                    break;
                }
            }
        }
    }

    /// Remove a cluster
    pub fn remove_cluster(&self, name: &str) {
        let mut clusters = self.clusters.write().unwrap();
        clusters.remove(name);
        drop(clusters);
        self.notify_update();
    }

    /// Subscribe to cluster updates
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.updates.subscribe()
    }

    /// Get all healthy endpoints for a cluster
    pub fn healthy_endpoints(&self, cluster_name: &str) -> Vec<EndpointState> {
        self.clusters
            .read()
            .unwrap()
            .get(cluster_name)
            .map(|c| {
                c.endpoints
                    .iter()
                    .filter(|e| e.health == EndpointHealth::Healthy)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    fn notify_update(&self) {
        let _ = self.updates.send_modify(|v| *v += 1);
    }
}

impl Clone for ClusterState {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            endpoints: self.endpoints.clone(),
            version: self.version,
        }
    }
}
```

### CDS Client

```rust
use tokio::sync::mpsc;

pub struct CdsClient {
    server_addr: String,
    node: NodeInfo,
    cluster_manager: Arc<ClusterManager>,
}

impl CdsClient {
    pub fn new(
        server_addr: String,
        node: NodeInfo,
        cluster_manager: Arc<ClusterManager>,
    ) -> Self {
        Self {
            server_addr,
            node,
            cluster_manager,
        }
    }

    pub async fn run(self) -> Result<(), Box<dyn std::error::Error>> {
        use tokio::time::{interval, Duration};

        let mut poll_interval = interval(Duration::from_secs(5));
        let mut current_version = String::new();

        loop {
            poll_interval.tick().await;

            match self.fetch_clusters(&current_version).await {
                Ok(Some(response)) => {
                    if response.version_info != current_version {
                        // Apply cluster updates
                        for resource in response.resources {
                            if let Ok(config) =
                                serde_json::from_value::<ClusterConfig>(resource.data)
                            {
                                self.cluster_manager.set_cluster(config);
                            }
                        }
                        current_version = response.version_info;
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(error = %e, "CDS fetch failed");
                }
            }
        }
    }

    async fn fetch_clusters(
        &self,
        current_version: &str,
    ) -> Result<Option<DiscoveryResponse>, Box<dyn std::error::Error>> {
        let client = reqwest::Client::new();

        let request = DiscoveryRequest {
            version_info: current_version.to_string(),
            node: self.node.clone(),
            type_url: "type.googleapis.com/envoy.config.cluster.v3.Cluster".to_string(),
            resource_names: vec![],
            error_detail: None,
        };

        let resp = client
            .post(&format!("{}/v3/discovery:clusters", self.server_addr))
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

### Load Balancer with Dynamic Endpoints

```rust
use std::sync::atomic::{AtomicUsize, Ordering};

/// Load balancer that uses ClusterManager for endpoints
pub struct DynamicLoadBalancer {
    cluster_name: String,
    cluster_manager: Arc<ClusterManager>,
    round_robin_index: AtomicUsize,
}

impl DynamicLoadBalancer {
    pub fn new(cluster_name: String, cluster_manager: Arc<ClusterManager>) -> Self {
        Self {
            cluster_name,
            cluster_manager,
            round_robin_index: AtomicUsize::new(0),
        }
    }

    /// Select next healthy endpoint
    pub fn select(&self) -> Option<std::net::SocketAddr> {
        let endpoints = self.cluster_manager.healthy_endpoints(&self.cluster_name);

        if endpoints.is_empty() {
            return None;
        }

        let policy = self
            .cluster_manager
            .get_cluster(&self.cluster_name)
            .map(|c| c.config.lb_policy)
            .unwrap_or(LoadBalancerPolicy::RoundRobin);

        match policy {
            LoadBalancerPolicy::RoundRobin => {
                let idx = self.round_robin_index.fetch_add(1, Ordering::Relaxed);
                Some(endpoints[idx % endpoints.len()].config.address)
            }
            LoadBalancerPolicy::Random => {
                use rand::Rng;
                let idx = rand::thread_rng().gen_range(0..endpoints.len());
                Some(endpoints[idx].config.address)
            }
            LoadBalancerPolicy::LeastRequest => {
                // Select endpoint with fewest active connections
                endpoints
                    .iter()
                    .min_by_key(|e| e.active_connections)
                    .map(|e| e.config.address)
            }
            _ => Some(endpoints[0].config.address),
        }
    }
}
```

---

## Blue-Green Deployment Example

```rust
// Control plane side
async fn blue_green_deploy(
    cds: &CdsServer,
    old_cluster: &str,
    new_cluster: &str,
    new_endpoints: Vec<EndpointConfig>,
) {
    // 1. Add new cluster with new endpoints
    cds.set_cluster(ClusterConfig {
        name: new_cluster.to_string(),
        cluster_type: ClusterType::Static,
        lb_policy: LoadBalancerPolicy::RoundRobin,
        endpoints: Some(new_endpoints),
        connect_timeout: Some("5s".to_string()),
        health_checks: None,
    });

    // 2. Wait for health checks to pass
    tokio::time::sleep(Duration::from_secs(30)).await;

    // 3. Update route to point to new cluster
    // (via RDS update)

    // 4. Wait for old connections to drain
    tokio::time::sleep(Duration::from_secs(60)).await;

    // 5. Remove old cluster
    cds.remove_cluster(old_cluster);
}
```

---

## Summary

- CDS manages cluster configuration
- EDS provides dynamic endpoint updates
- ClusterManager tracks health and connections
- Load balancer uses healthy endpoints only
- Blue-green deployments swap clusters atomically
- Next: Atomic configuration updates

---

**Previous:** [Chapter 7.2: Simple Discovery API](chapter7_2.md)
**Next:** [Chapter 7.4: Atomic Config Updates](chapter7_4.md)
