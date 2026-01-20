# Chapter 7.4: Atomic Config Updates

## Learning Objectives

By the end of this chapter, you will:
- Understand configuration consistency requirements
- Implement atomic configuration snapshots
- Handle graceful configuration transitions
- Implement rollback on failure

## Theory

### Configuration Consistency

When updating multiple resources, we need consistency:

```mermaid
flowchart TD
    subgraph "Inconsistent Update"
        L1[Listener] --> R1[Route: cluster_v2]
        R1 --> C1[Cluster: cluster_v1 only!]
        C1 --> X[404: cluster_v2 not found]
    end

    subgraph "Atomic Update"
        L2[Listener] --> R2[Route: cluster_v2]
        R2 --> C2[Cluster: cluster_v2]
        C2 --> OK[Success]
    end
```

### Snapshot-Based Updates

| Approach | Description |
|----------|-------------|
| **Per-Resource** | Update individual resources |
| **Snapshot** | Update all resources atomically |
| **Eventual** | Accept temporary inconsistency |

### Configuration Versions

```
Snapshot v1:
  - Listener A → Route R1 → Cluster C1

Snapshot v2:
  - Listener A → Route R2 → Cluster C2

Transition: v1 → v2 (atomic swap)
```

---

## Implementation

### Configuration Snapshot

```rust
use std::collections::HashMap;
use std::sync::Arc;

/// An atomic configuration snapshot
#[derive(Debug, Clone)]
pub struct ConfigSnapshot {
    /// Snapshot version
    pub version: String,
    /// Listener configurations
    pub listeners: HashMap<String, ListenerConfig>,
    /// Cluster configurations
    pub clusters: HashMap<String, ClusterConfig>,
    /// Route configurations (by listener name)
    pub routes: HashMap<String, RouteConfig>,
}

impl ConfigSnapshot {
    pub fn new(version: String) -> Self {
        Self {
            version,
            listeners: HashMap::new(),
            clusters: HashMap::new(),
            routes: HashMap::new(),
        }
    }

    /// Validate the snapshot for consistency
    pub fn validate(&self) -> Result<(), Vec<String>> {
        let mut errors = Vec::new();

        // Check that all referenced clusters exist
        for (listener_name, route_config) in &self.routes {
            for vh in &route_config.virtual_hosts {
                for route in &vh.routes {
                    let cluster_name = &route.route.cluster;
                    if !self.clusters.contains_key(cluster_name) {
                        errors.push(format!(
                            "Listener '{}' references unknown cluster '{}'",
                            listener_name, cluster_name
                        ));
                    }
                }
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}
```

### Snapshot Manager

```rust
use std::sync::RwLock;
use tokio::sync::watch;

/// Manages configuration snapshots with atomic updates
pub struct SnapshotManager {
    /// Current active snapshot
    current: RwLock<Arc<ConfigSnapshot>>,
    /// Pending snapshot being built
    pending: RwLock<Option<ConfigSnapshot>>,
    /// Snapshot update notifier
    updates: watch::Sender<Arc<ConfigSnapshot>>,
    /// Update history for rollback
    history: RwLock<Vec<Arc<ConfigSnapshot>>>,
    /// Maximum history size
    max_history: usize,
}

impl SnapshotManager {
    pub fn new() -> Arc<Self> {
        let initial = Arc::new(ConfigSnapshot::new("0".to_string()));
        let (tx, _) = watch::channel(Arc::clone(&initial));

        Arc::new(Self {
            current: RwLock::new(initial),
            pending: RwLock::new(None),
            updates: tx,
            history: RwLock::new(Vec::new()),
            max_history: 5,
        })
    }

    /// Get current snapshot
    pub fn current(&self) -> Arc<ConfigSnapshot> {
        Arc::clone(&*self.current.read().unwrap())
    }

    /// Subscribe to snapshot updates
    pub fn subscribe(&self) -> watch::Receiver<Arc<ConfigSnapshot>> {
        self.updates.subscribe()
    }

    /// Start building a new snapshot
    pub fn begin_update(&self, version: String) {
        let current = self.current();
        let mut pending = ConfigSnapshot::new(version);

        // Copy current config as base
        pending.listeners = current.listeners.clone();
        pending.clusters = current.clusters.clone();
        pending.routes = current.routes.clone();

        *self.pending.write().unwrap() = Some(pending);
    }

    /// Add/update a listener in pending snapshot
    pub fn set_listener(&self, config: ListenerConfig) -> Result<(), String> {
        let mut pending = self.pending.write().unwrap();
        let pending = pending
            .as_mut()
            .ok_or("No pending update. Call begin_update first.")?;

        pending.listeners.insert(config.name.clone(), config);
        Ok(())
    }

    /// Add/update a cluster in pending snapshot
    pub fn set_cluster(&self, config: ClusterConfig) -> Result<(), String> {
        let mut pending = self.pending.write().unwrap();
        let pending = pending
            .as_mut()
            .ok_or("No pending update. Call begin_update first.")?;

        pending.clusters.insert(config.name.clone(), config);
        Ok(())
    }

    /// Add/update routes in pending snapshot
    pub fn set_routes(&self, listener_name: String, config: RouteConfig) -> Result<(), String> {
        let mut pending = self.pending.write().unwrap();
        let pending = pending
            .as_mut()
            .ok_or("No pending update. Call begin_update first.")?;

        pending.routes.insert(listener_name, config);
        Ok(())
    }

    /// Commit pending snapshot atomically
    pub fn commit(&self) -> Result<(), Vec<String>> {
        let pending = self.pending.write().unwrap().take();
        let pending = pending.ok_or_else(|| vec!["No pending update to commit".to_string()])?;

        // Validate before committing
        pending.validate()?;

        let new_snapshot = Arc::new(pending);

        // Save current to history
        {
            let current = self.current();
            let mut history = self.history.write().unwrap();
            history.push(current);

            // Trim history
            while history.len() > self.max_history {
                history.remove(0);
            }
        }

        // Atomically swap to new snapshot
        *self.current.write().unwrap() = Arc::clone(&new_snapshot);

        // Notify subscribers
        let _ = self.updates.send(new_snapshot);

        Ok(())
    }

    /// Abort pending snapshot
    pub fn abort(&self) {
        *self.pending.write().unwrap() = None;
    }

    /// Rollback to previous snapshot
    pub fn rollback(&self) -> Result<(), String> {
        let mut history = self.history.write().unwrap();
        let previous = history.pop().ok_or("No previous snapshot to rollback to")?;

        *self.current.write().unwrap() = Arc::clone(&previous);
        let _ = self.updates.send(previous);

        Ok(())
    }
}
```

### Configuration Applier

```rust
/// Applies configuration snapshots to the proxy
pub struct ConfigApplier {
    snapshot_manager: Arc<SnapshotManager>,
    listener_manager: Arc<ListenerManager>,
    cluster_manager: Arc<ClusterManager>,
}

impl ConfigApplier {
    pub fn new(
        snapshot_manager: Arc<SnapshotManager>,
        listener_manager: Arc<ListenerManager>,
        cluster_manager: Arc<ClusterManager>,
    ) -> Self {
        Self {
            snapshot_manager,
            listener_manager,
            cluster_manager,
        }
    }

    /// Watch for snapshot updates and apply them
    pub async fn run(self) {
        let mut updates = self.snapshot_manager.subscribe();

        while updates.changed().await.is_ok() {
            let snapshot = updates.borrow().clone();
            self.apply_snapshot(&snapshot).await;
        }
    }

    async fn apply_snapshot(&self, snapshot: &ConfigSnapshot) {
        tracing::info!(version = %snapshot.version, "applying configuration snapshot");

        // Apply clusters first (dependencies)
        for config in snapshot.clusters.values() {
            self.cluster_manager.set_cluster(config.clone());
        }

        // Then apply listeners
        let listener_configs: Vec<_> = snapshot.listeners.values().cloned().collect();
        self.listener_manager.reconcile(listener_configs).await;

        tracing::info!(version = %snapshot.version, "configuration applied successfully");
    }
}
```

### Graceful Transition

```rust
/// Handles graceful transition between configurations
pub struct GracefulTransition {
    /// Drain timeout for old connections
    drain_timeout: Duration,
}

impl GracefulTransition {
    pub fn new(drain_timeout: Duration) -> Self {
        Self { drain_timeout }
    }

    /// Transition from old to new configuration
    pub async fn transition<F, Fut>(
        &self,
        old_config: &ConfigSnapshot,
        new_config: &ConfigSnapshot,
        apply: F,
    ) -> Result<(), TransitionError>
    where
        F: FnOnce(&ConfigSnapshot) -> Fut,
        Fut: std::future::Future<Output = Result<(), String>>,
    {
        // 1. Start draining old listeners that will be removed
        let listeners_to_drain: Vec<_> = old_config
            .listeners
            .keys()
            .filter(|name| !new_config.listeners.contains_key(*name))
            .cloned()
            .collect();

        tracing::info!(
            count = listeners_to_drain.len(),
            "draining removed listeners"
        );

        // 2. Apply new configuration
        apply(new_config).await.map_err(TransitionError::Apply)?;

        // 3. Wait for drain timeout
        if !listeners_to_drain.is_empty() {
            tracing::info!(
                timeout_secs = self.drain_timeout.as_secs(),
                "waiting for connections to drain"
            );
            tokio::time::sleep(self.drain_timeout).await;
        }

        Ok(())
    }
}

#[derive(Debug)]
pub enum TransitionError {
    Apply(String),
    Drain(String),
}
```

### Usage Example

```rust
async fn update_configuration(
    manager: Arc<SnapshotManager>,
    new_listeners: Vec<ListenerConfig>,
    new_clusters: Vec<ClusterConfig>,
) -> Result<(), String> {
    // Start transaction
    manager.begin_update("v2".to_string());

    // Add all resources
    for cluster in new_clusters {
        manager.set_cluster(cluster)?;
    }

    for listener in new_listeners {
        manager.set_listener(listener)?;
    }

    // Commit atomically (validates and swaps)
    match manager.commit() {
        Ok(()) => {
            tracing::info!("configuration updated successfully");
            Ok(())
        }
        Err(errors) => {
            tracing::error!(?errors, "configuration validation failed");
            // Rollback is automatic (pending was cleared)
            Err(format!("Validation failed: {:?}", errors))
        }
    }
}
```

---

## Tutorial Complete!

Congratulations! You've built:

1. **Part 1**: Async TCP foundations
2. **Part 2**: Basic L4 proxy
3. **Part 3**: Production-ready L4 with TLS, metrics, health checks
4. **Part 4**: Protocol detection and HTTP parsing
5. **Part 5**: HTTP reverse proxy with routing
6. **Part 6**: Filter chain, rate limiting, HTTP/2, gRPC
7. **Part 7**: Dynamic configuration with atomic updates

You now have the knowledge to understand and contribute to projects like Envoy and ztunnel!

---

**Previous:** [Chapter 7.3: Cluster Discovery](chapter7_3.md)
