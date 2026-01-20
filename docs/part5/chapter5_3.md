# Chapter 5.3: Path-Based Routing

## Learning Objectives

By the end of this chapter, you will:
- Route requests based on URL path
- Implement prefix and exact path matching
- Use regex for complex patterns
- Rewrite paths before forwarding

## Theory

### Path Matching Strategies

| Strategy | Example Pattern | Matches |
|----------|----------------|---------|
| Exact | `/api/v1/users` | Only that exact path |
| Prefix | `/api/` | `/api/`, `/api/users`, `/api/v1/x` |
| Regex | `/users/\d+` | `/users/123`, `/users/456` |

### Route Priority

When multiple routes match, use priority order:

1. Exact matches (highest priority)
2. Longest prefix match
3. Regex matches (in definition order)
4. Default route (lowest priority)

### Path Rewriting

Common patterns:
- Strip prefix: `/api/users` → `/users`
- Add prefix: `/users` → `/v2/users`
- Replace: `/old/path` → `/new/path`

---

## Implementation

```rust
use regex::Regex;

#[derive(Debug, Clone)]
enum PathMatch {
    Exact(String),
    Prefix(String),
    Regex(Regex),
}

#[derive(Debug, Clone)]
struct Route {
    path_match: PathMatch,
    upstream: String,
    rewrite: Option<PathRewrite>,
}

#[derive(Debug, Clone)]
struct PathRewrite {
    pattern: String,
    replacement: String,
}

impl Route {
    fn matches(&self, path: &str) -> bool {
        match &self.path_match {
            PathMatch::Exact(p) => path == p,
            PathMatch::Prefix(p) => path.starts_with(p),
            PathMatch::Regex(r) => r.is_match(path),
        }
    }

    fn rewrite_path(&self, path: &str) -> String {
        match &self.rewrite {
            Some(rewrite) => {
                if let PathMatch::Prefix(prefix) = &self.path_match {
                    // Strip prefix and add replacement
                    let stripped = path.strip_prefix(prefix).unwrap_or(path);
                    format!("{}{}", rewrite.replacement, stripped)
                } else {
                    path.to_string()
                }
            }
            None => path.to_string(),
        }
    }
}

struct Router {
    routes: Vec<Route>,
    default_upstream: Option<String>,
}

impl Router {
    fn route(&self, path: &str) -> Option<(&str, String)> {
        // Check exact matches first
        for route in &self.routes {
            if let PathMatch::Exact(_) = &route.path_match {
                if route.matches(path) {
                    let new_path = route.rewrite_path(path);
                    return Some((&route.upstream, new_path));
                }
            }
        }

        // Then prefix matches (longest first - assuming sorted)
        for route in &self.routes {
            if let PathMatch::Prefix(_) = &route.path_match {
                if route.matches(path) {
                    let new_path = route.rewrite_path(path);
                    return Some((&route.upstream, new_path));
                }
            }
        }

        // Then regex
        for route in &self.routes {
            if let PathMatch::Regex(_) = &route.path_match {
                if route.matches(path) {
                    let new_path = route.rewrite_path(path);
                    return Some((&route.upstream, new_path));
                }
            }
        }

        // Default
        self.default_upstream.as_ref().map(|u| (u.as_str(), path.to_string()))
    }
}
```

### Configuration

```yaml
routes:
  # Exact match - highest priority
  - path: "/health"
    match_type: exact
    upstream: "127.0.0.1:9000"

  # Prefix match with rewrite
  - path: "/api/v1/"
    match_type: prefix
    upstream: "127.0.0.1:9001"
    rewrite:
      replacement: "/"  # /api/v1/users -> /users

  # Regex match
  - path: "/users/[0-9]+"
    match_type: regex
    upstream: "127.0.0.1:9002"

default_upstream: "127.0.0.1:9003"
```

---

## Summary

- Path routing enables microservices architecture
- Priority: exact > prefix > regex > default
- Path rewriting transforms URLs before forwarding
- Next: Using Hyper for production HTTP

---

**Previous:** [Chapter 5.2: Virtual Hosts](chapter5_2.md)
**Next:** [Chapter 5.4: Using Hyper](chapter5_4.md)
