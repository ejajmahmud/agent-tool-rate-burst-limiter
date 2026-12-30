# Agent Tool Rate Burst Limiter ⚡

<p align="center">
  <img src="assets/architecture.svg" alt="Agent Tool Rate Burst Limiter Architecture" width="100%">
</p>

<p align="center">
  <a href="https://github.com/ejajmahmud/agent-tool-rate-burst-limiter/releases"><img src="https://img.shields.io/github/v/release/ejajmahmud/agent-tool-rate-burst-limiter?color=blue&label=version" alt="GitHub release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/python-3.9+-3776AB.svg?style=flat&logo=python&logoColor=white" alt="Python 3.9+"></a>
  <a href="https://github.com/ejajmahmud/agent-tool-rate-burst-limiter/actions"><img src="https://img.shields.io/badge/tests-passing-brightgreen.svg" alt="Tests"></a>
</p>

**Agent Tool Rate Burst Limiter** is a production-ready developer tool and connector: Enforces hierarchical token-bucket and sliding-window rate limits per tool, session, and external domain with deterministic retry-after.

---

## 🚀 Problem Statement

Runaway agent retry loops can hammer paid APIs, exhaust external domain quotas, or trigger cascading failures when rate limiting lacks atomic multi-scope checks across session, tool, and target domain.

---

## ⚡ Architecture Flow

```mermaid
flowchart LR
    Call["Tool Call (session, tool, url)"] --> Pre["Pre-Check All 3 Scopes"]
    Pre --> Sess["Session Bucket + Window"]
    Pre --> Tool["Tool Bucket + Window"]
    Pre --> Dom["Domain Bucket + Window"]
    Sess --> Gate{"All Allowed?"}
    Tool --> Gate
    Dom --> Gate
    Gate -->|Yes| Commit["Consume & Record"]
    Gate -->|No| Reject["Deny + max(retry_after)"]
```

---

## 📊 Performance Benchmarks

| Metric | Naive Counter | Single-Scope Limiter | Hierarchical Burst Limiter | Improvement |
|---|---|---|---|---|
| Partial Quota Leak on Deny | Leaks upstream quota | N/A | Atomic 2-phase pre-check | **Zero wasted quota** |
| Retry Storm Containment | Fixed sleep backoff | Tool-only cap | Session + Tool + Domain | **Stops multi-tool storms** |
| Retry-After Precision | Rounded integer | Approximate | Exact float seconds | **Deterministic scheduling** |

---

## 🛠️ Installation & Quickstart

```bash
pip install agent_tool_rate_burst_limiter
```

### Python API

```python
from agent_tool_rate_burst_limiter import HierarchicalRateLimiter, LimiterPolicy, RateRule

policy = LimiterPolicy(
    session_rule=RateRule(capacity=5, refill_per_sec=1.0, window_seconds=60, max_window_requests=10),
    tool_rules={"http_get": RateRule(capacity=2, refill_per_sec=0.5, window_seconds=10, max_window_requests=3)},
)
limiter = HierarchicalRateLimiter(policy)
d1 = limiter.acquire(session_id="s1", tool_name="http_get", target_url="https://api.example.com/v1")
print(d1.allowed, d1.remaining_tokens)
```

### CLI Usage

```bash
agent-tool-rate-burst-limiter --help
```

---

## 📄 License

MIT License © 2026 Ejaj Mahmud
