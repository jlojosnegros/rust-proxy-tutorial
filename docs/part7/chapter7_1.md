# Chapter 7.1: Configuration Model

## Learning Objectives

By the end of this chapter, you will:
- Understand Envoy's configuration model
- Learn the xDS API concepts
- Design configuration data structures
- Implement static configuration loading

## Theory

### Envoy Configuration Hierarchy

```mermaid
flowchart TD
    B[Bootstrap] --> L[Listeners]
    B --> C[Clusters]
    L --> FC[Filter Chains]
    FC --> F[Filters]
    C --> E[Endpoints]
    C --> H[Health Checks]
```

### Key Configuration Resources

| Resource | Description | xDS API |
|----------|-------------|---------|
| **Listener** | Network listener (port, address) | LDS |
| **Route** | Request routing rules | RDS |
| **Cluster** | Upstream service group | CDS |
| **Endpoint** | Cluster member (IP:port) | EDS |
| **Secret** | TLS certificates | SDS |

### Static vs Dynamic Configuration

| Aspect | Static | Dynamic (xDS) |
|--------|--------|---------------|
| Source | Config file | Control plane |
| Updates | Restart required | Hot reload |
| Discovery | Manual | Automatic |
| Complexity | Low | High |

### xDS Protocol Flow

```mermaid
sequenceDiagram
    participant Envoy
    participant ControlPlane

    Envoy->>ControlPlane: DiscoveryRequest (LDS)
    ControlPlane->>Envoy: DiscoveryResponse (Listeners)

    Envoy->>ControlPlane: DiscoveryRequest (CDS)
    ControlPlane->>Envoy: DiscoveryResponse (Clusters)

    Envoy->>ControlPlane: DiscoveryRequest (EDS)
    ControlPlane->>Envoy: DiscoveryResponse (Endpoints)
```

---

## Implementation

### Configuration Data Structures

```rust
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;

/// Top-level configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Config {
    /// Listeners to create
    pub listeners: Vec<ListenerConfig>,
    /// Cluster definitions
    pub clusters: Vec<ClusterConfig>,
}

/// Listener configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ListenerConfig {
    /// Unique name
    pub name: String,
    /// Listen address
    pub address: SocketAddr,
    /// Filter chain
    pub filter_chains: Vec<FilterChainConfig>,
}

/// Filter chain configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FilterChainConfig {
    /// Optional filter chain match
    pub filter_chain_match: Option<FilterChainMatch>,
    /// Filters to apply
    pub filters: Vec<FilterConfig>,
}

/// Filter chain matching rules
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FilterChainMatch {
    /// Match on server name (SNI)
    pub server_names: Option<Vec<String>>,
    /// Match on destination port
    pub destination_port: Option<u16>,
}

/// Filter configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "name")]
pub enum FilterConfig {
    #[serde(rename = "http_connection_manager")]
    HttpConnectionManager(HttpConnectionManagerConfig),
    #[serde(rename = "tcp_proxy")]
    TcpProxy(TcpProxyConfig),
}

/// HTTP connection manager filter config
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct HttpConnectionManagerConfig {
    /// Route configuration
    pub route_config: RouteConfig,
    /// HTTP filters
    pub http_filters: Vec<HttpFilterConfig>,
}

/// Route configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RouteConfig {
    /// Virtual hosts
    pub virtual_hosts: Vec<VirtualHostConfig>,
}

/// Virtual host configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct VirtualHostConfig {
    /// Virtual host name
    pub name: String,
    /// Domains to match
    pub domains: Vec<String>,
    /// Routes
    pub routes: Vec<RouteEntryConfig>,
}

/// Route entry configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RouteEntryConfig {
    /// Match conditions
    pub match_config: RouteMatchConfig,
    /// Route action
    pub route: RouteActionConfig,
}

/// Route match configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RouteMatchConfig {
    /// Prefix match
    pub prefix: Option<String>,
    /// Exact path match
    pub path: Option<String>,
}

/// Route action configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RouteActionConfig {
    /// Target cluster
    pub cluster: String,
    /// Optional timeout
    pub timeout: Option<String>,
}

/// HTTP filter configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct HttpFilterConfig {
    /// Filter name
    pub name: String,
    /// Filter-specific config
    #[serde(flatten)]
    pub config: HashMap<String, serde_yaml::Value>,
}

/// TCP proxy filter config
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TcpProxyConfig {
    /// Target cluster
    pub cluster: String,
}

/// Cluster configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ClusterConfig {
    /// Unique name
    pub name: String,
    /// Cluster type
    pub cluster_type: ClusterType,
    /// Load balancing policy
    pub lb_policy: LoadBalancerPolicy,
    /// Endpoints (for STATIC type)
    pub endpoints: Option<Vec<EndpointConfig>>,
    /// Connect timeout
    pub connect_timeout: Option<String>,
    /// Health check config
    pub health_checks: Option<Vec<HealthCheckConfig>>,
}

/// Cluster type
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ClusterType {
    Static,
    StrictDns,
    LogicalDns,
    Eds,
}

/// Load balancer policy
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum LoadBalancerPolicy {
    RoundRobin,
    Random,
    LeastRequest,
    RingHash,
}

/// Endpoint configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EndpointConfig {
    /// Endpoint address
    pub address: SocketAddr,
    /// Optional weight
    pub weight: Option<u32>,
}

/// Health check configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct HealthCheckConfig {
    /// Check interval
    pub interval: String,
    /// Timeout
    pub timeout: String,
    /// Unhealthy threshold
    pub unhealthy_threshold: u32,
    /// Healthy threshold
    pub healthy_threshold: u32,
    /// Check type
    #[serde(flatten)]
    pub check_type: HealthCheckType,
}

/// Health check type
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthCheckType {
    TcpHealthCheck {},
    HttpHealthCheck { path: String },
}
```

### Configuration Loader

```rust
use std::fs;
use std::path::Path;

impl Config {
    /// Load configuration from YAML file
    pub fn load<P: AsRef<Path>>(path: P) -> Result<Self, ConfigError> {
        let content = fs::read_to_string(path)?;
        let config: Config = serde_yaml::from_str(&content)?;
        config.validate()?;
        Ok(config)
    }

    /// Validate configuration
    pub fn validate(&self) -> Result<(), ConfigError> {
        // Check for duplicate listener names
        let mut listener_names = std::collections::HashSet::new();
        for listener in &self.listeners {
            if !listener_names.insert(&listener.name) {
                return Err(ConfigError::DuplicateListener(listener.name.clone()));
            }
        }

        // Check for duplicate cluster names
        let mut cluster_names = std::collections::HashSet::new();
        for cluster in &self.clusters {
            if !cluster_names.insert(&cluster.name) {
                return Err(ConfigError::DuplicateCluster(cluster.name.clone()));
            }
        }

        // Validate cluster references in routes
        for listener in &self.listeners {
            for chain in &listener.filter_chains {
                for filter in &chain.filters {
                    if let FilterConfig::HttpConnectionManager(hcm) = filter {
                        for vh in &hcm.route_config.virtual_hosts {
                            for route in &vh.routes {
                                if !cluster_names.contains(&route.route.cluster) {
                                    return Err(ConfigError::UnknownCluster(
                                        route.route.cluster.clone(),
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }

        Ok(())
    }
}

#[derive(Debug)]
pub enum ConfigError {
    IoError(std::io::Error),
    ParseError(serde_yaml::Error),
    DuplicateListener(String),
    DuplicateCluster(String),
    UnknownCluster(String),
}

impl From<std::io::Error> for ConfigError {
    fn from(e: std::io::Error) -> Self {
        ConfigError::IoError(e)
    }
}

impl From<serde_yaml::Error> for ConfigError {
    fn from(e: serde_yaml::Error) -> Self {
        ConfigError::ParseError(e)
    }
}
```

### Example Configuration File

```yaml
listeners:
  - name: http_listener
    address: "0.0.0.0:8080"
    filter_chains:
      - filters:
          - name: http_connection_manager
            route_config:
              virtual_hosts:
                - name: api
                  domains: ["api.example.com"]
                  routes:
                    - match_config:
                        prefix: "/"
                      route:
                        cluster: api_cluster
                        timeout: "30s"

clusters:
  - name: api_cluster
    cluster_type: STATIC
    lb_policy: ROUND_ROBIN
    connect_timeout: "5s"
    endpoints:
      - address: "127.0.0.1:9001"
        weight: 1
      - address: "127.0.0.1:9002"
        weight: 1
    health_checks:
      - interval: "10s"
        timeout: "5s"
        unhealthy_threshold: 3
        healthy_threshold: 1
        http_health_check:
          path: "/health"
```

---

## Summary

- Configuration follows Envoy's resource model
- Listeners contain filter chains
- Clusters define upstream service groups
- Static config is loaded from YAML
- Next: Implementing dynamic listener discovery

---

**Previous:** [Part 6 Complete](../part6/chapter6_7.md)
**Next:** [Chapter 7.2: Simple Discovery API](chapter7_2.md)
