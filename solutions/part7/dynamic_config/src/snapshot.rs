//! Configuration snapshot management

use crate::config::*;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use tokio::sync::watch;

/// An atomic configuration snapshot
#[derive(Debug, Clone)]
pub struct ConfigSnapshot {
    pub version: String,
    pub listeners: HashMap<String, ListenerConfig>,
    pub clusters: HashMap<String, ClusterConfig>,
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

/// Manages configuration snapshots with atomic updates
pub struct SnapshotManager {
    current: RwLock<Arc<ConfigSnapshot>>,
    pending: RwLock<Option<ConfigSnapshot>>,
    updates: watch::Sender<Arc<ConfigSnapshot>>,
    history: RwLock<Vec<Arc<ConfigSnapshot>>>,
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
