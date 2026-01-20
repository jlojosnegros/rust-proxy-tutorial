//! Configuration data structures

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;

/// Listener configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ListenerConfig {
    pub name: String,
    pub address: SocketAddr,
    pub filter_chains: Vec<FilterChainConfig>,
}

/// Filter chain configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FilterChainConfig {
    pub filter_chain_match: Option<FilterChainMatch>,
    pub filters: Vec<FilterConfig>,
}

/// Filter chain matching rules
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FilterChainMatch {
    pub server_names: Option<Vec<String>>,
    pub destination_port: Option<u16>,
}

/// Filter configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FilterConfig {
    pub name: String,
    pub config: HashMap<String, serde_json::Value>,
}

/// Route configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RouteConfig {
    pub virtual_hosts: Vec<VirtualHostConfig>,
}

/// Virtual host configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct VirtualHostConfig {
    pub name: String,
    pub domains: Vec<String>,
    pub routes: Vec<RouteEntryConfig>,
}

/// Route entry configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RouteEntryConfig {
    pub match_config: RouteMatchConfig,
    pub route: RouteActionConfig,
}

/// Route match configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RouteMatchConfig {
    pub prefix: Option<String>,
    pub path: Option<String>,
}

/// Route action configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RouteActionConfig {
    pub cluster: String,
    pub timeout: Option<String>,
}

/// Cluster configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ClusterConfig {
    pub name: String,
    pub cluster_type: ClusterType,
    pub lb_policy: LoadBalancerPolicy,
    pub endpoints: Option<Vec<EndpointConfig>>,
    pub connect_timeout: Option<String>,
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
    pub address: SocketAddr,
    pub weight: Option<u32>,
}

/// Health check configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct HealthCheckConfig {
    pub interval: String,
    pub timeout: String,
    pub unhealthy_threshold: u32,
    pub healthy_threshold: u32,
}
