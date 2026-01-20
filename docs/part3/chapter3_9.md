# Chapter 3.9: Health Checking

## Learning Objectives

- Understand active vs passive health checking
- Implement TCP health checks
- Implement HTTP health checks
- Integrate health state with load balancing

## Theory

### Active vs Passive Health Checking

| Type | Mechanism | Pros | Cons |
|------|-----------|------|------|
| Active | Periodic probes | Proactive detection | Extra traffic |
| Passive | Monitor real requests | No extra traffic | Slower detection |

### Health States

```mermaid
stateDiagram-v2
    [*] --> Healthy
    Healthy --> Unhealthy: N failures
    Unhealthy --> Healthy: M successes
    Unhealthy --> Ejected: Timeout
    Ejected --> Unhealthy: Retry
```

### Circuit Breaker Pattern

Prevent cascading failures by stopping requests to failing upstreams:

```rust
pub struct CircuitBreaker {
    failure_count: AtomicUsize,
    state: AtomicU8,  // Closed, Open, HalfOpen
    threshold: usize,
    reset_timeout: Duration,
}
```

## Study: Envoy Health Checking

```yaml
health_checks:
  - timeout: 1s
    interval: 5s
    healthy_threshold: 2
    unhealthy_threshold: 3
    http_health_check:
      path: /healthz
```

## Exercises

1. Implement TCP health check (can connect?)
2. Implement HTTP health check (GET /health returns 200?)
3. Add circuit breaker to load balancer
4. Implement outlier detection (passive health checking)

---

**Previous:** [Chapter 3.8: Load Balancing](chapter3_8.md)
**Next:** [Chapter 3.10: Configuration Reload](chapter3_10.md)
