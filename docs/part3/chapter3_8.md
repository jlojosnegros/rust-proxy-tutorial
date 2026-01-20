# Chapter 3.8: Load Balancing

## Learning Objectives

- Implement multiple upstream endpoints
- Understand load balancing algorithms
- Implement round-robin, random, and least-connections
- Add weighted load balancing

## Theory

### Load Balancing Algorithms

| Algorithm | Description | Use Case |
|-----------|-------------|----------|
| Round Robin | Rotate through endpoints | Equal capacity servers |
| Random | Random selection | Simple, stateless |
| Least Connections | Pick least busy | Varying request durations |
| Weighted | Consider endpoint capacity | Mixed server sizes |
| Consistent Hash | Same client → same server | Caching, sessions |

### Implementation Pattern

```rust
pub trait LoadBalancer: Send + Sync {
    fn select(&self, endpoints: &[Endpoint]) -> Option<&Endpoint>;
}

pub struct RoundRobinBalancer {
    counter: AtomicUsize,
}

impl LoadBalancer for RoundRobinBalancer {
    fn select(&self, endpoints: &[Endpoint]) -> Option<&Endpoint> {
        if endpoints.is_empty() {
            return None;
        }
        let idx = self.counter.fetch_add(1, Ordering::Relaxed);
        Some(&endpoints[idx % endpoints.len()])
    }
}
```

## Study: Envoy's Load Balancing

From `envoy/upstream/load_balancer.h`:

```cpp
enum class LoadBalancerType {
    RoundRobin,
    LeastRequest,
    Random,
    RingHash,
    Maglev,
    ClusterProvided,
};
```

Envoy also supports:
- Priority levels
- Locality-aware routing
- Panic threshold

## Exercises

1. Implement round-robin load balancer
2. Add least-connections balancer
3. Implement weighted selection
4. Add health-aware selection (skip unhealthy)

---

**Previous:** [Chapter 3.7: mTLS](chapter3_7.md)
**Next:** [Chapter 3.9: Health Checking](chapter3_9.md)
