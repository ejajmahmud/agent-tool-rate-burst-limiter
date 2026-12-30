"""Core hierarchical token-bucket and sliding-window rate limiter."""
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Deque, Dict, List, Optional, Sequence
from urllib.parse import urlparse


class RateLimitError(ValueError):
    """Raised when rate limit rules or tool call inputs are invalid."""


@dataclass(frozen=True)
class RateRule:
    """Combined token-bucket and sliding-window quota rule."""

    capacity: float
    refill_per_sec: float
    window_seconds: float = 60.0
    max_window_requests: int = 30

    def validate(self) -> None:
        if self.capacity <= 0:
            raise RateLimitError("RateRule.capacity must be > 0")
        if self.refill_per_sec <= 0:
            raise RateLimitError("RateRule.refill_per_sec must be > 0")
        if self.window_seconds <= 0:
            raise RateLimitError("RateRule.window_seconds must be > 0")
        if self.max_window_requests <= 0:
            raise RateLimitError("RateRule.max_window_requests must be > 0")


@dataclass(frozen=True)
class LimiterPolicy:
    """Hierarchical policy across session, tool, and target domain scopes."""

    session_rule: Optional[RateRule] = None
    default_tool_rule: Optional[RateRule] = None
    tool_rules: Dict[str, RateRule] = field(default_factory=dict)
    default_domain_rule: Optional[RateRule] = None
    domain_rules: Dict[str, RateRule] = field(default_factory=dict)


@dataclass(frozen=True)
class LimitDecision:
    """Deterministic admission result for a tool call."""

    allowed: bool
    scope: str
    key: str
    remaining_tokens: float
    retry_after_sec: float
    reason: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "allowed": self.allowed,
            "scope": self.scope,
            "key": self.key,
            "remaining_tokens": round(self.remaining_tokens, 4),
            "retry_after_sec": round(self.retry_after_sec, 4),
            "reason": self.reason,
        }


class _BucketWindowState:
    def __init__(self, rule: RateRule, now: float) -> None:
        self.rule = rule
        self.tokens = float(rule.capacity)
        self.last_refill = now
        self.window: Deque[float] = deque()

    def _sync(self, now: float) -> None:
        if now > self.last_refill:
            elapsed = now - self.last_refill
            self.tokens = min(float(self.rule.capacity), self.tokens + elapsed * self.rule.refill_per_sec)
            self.last_refill = now
        cutoff = now - self.rule.window_seconds
        while self.window and self.window[0] <= cutoff:
            self.window.popleft()

    def check(self, now: float, cost: float) -> Optional[float]:
        """Return None if allowed, or retry_after_sec > 0 if denied."""
        self._sync(now)
        wait_times: List[float] = []
        if self.tokens + 1e-9 < cost:
            deficit = cost - self.tokens
            wait_times.append(deficit / self.rule.refill_per_sec)
        if len(self.window) >= self.rule.max_window_requests:
            oldest = self.window[0]
            wait_times.append(max(0.0, (oldest + self.rule.window_seconds) - now))
        if wait_times:
            return max(wait_times)
        return None

    def consume(self, now: float, cost: float) -> float:
        self._sync(now)
        self.tokens = max(0.0, self.tokens - cost)
        self.window.append(now)
        return self.tokens


def _extract_domain(target_url: Optional[str]) -> Optional[str]:
    if not target_url:
        return None
    raw = target_url.strip()
    if not raw:
        return None
    parsed = urlparse(raw if "://" in raw else f"https://{raw}")
    host = (parsed.hostname or "").lower()
    return host or None


class HierarchicalRateLimiter:
    """Two-phase atomic hierarchical limiter for session, tool, and domain scopes."""

    def __init__(self, policy: LimiterPolicy, clock: Optional[Callable[[], float]] = None) -> None:
        self.policy = policy
        if policy.session_rule:
            policy.session_rule.validate()
        if policy.default_tool_rule:
            policy.default_tool_rule.validate()
        if policy.default_domain_rule:
            policy.default_domain_rule.validate()
        for rule in policy.tool_rules.values():
            rule.validate()
        for rule in policy.domain_rules.values():
            rule.validate()
        self._clock = clock
        self._monotonic_time = 0.0
        self._states: Dict[str, _BucketWindowState] = {}

    def _now(self, explicit_ts: Optional[float]) -> float:
        if explicit_ts is not None:
            if explicit_ts < 0:
                raise RateLimitError("timestamp must be >= 0")
            return float(explicit_ts)
        if self._clock is not None:
            return float(self._clock())
        return self._monotonic_time

    def _get_state(self, bucket_key: str, rule: RateRule, now: float) -> _BucketWindowState:
        state = self._states.get(bucket_key)
        if state is None:
            state = _BucketWindowState(rule, now)
            self._states[bucket_key] = state
        return state

    def acquire(
        self,
        session_id: str,
        tool_name: str,
        target_url: Optional[str] = None,
        cost: float = 1.0,
        timestamp: Optional[float] = None,
    ) -> LimitDecision:
        """Atomically evaluate session, tool, and domain limits before consuming tokens."""
        if not session_id or not session_id.strip():
            raise RateLimitError("session_id must be non-empty")
        if not tool_name or not tool_name.strip():
            raise RateLimitError("tool_name must be non-empty")
        if cost <= 0:
            raise RateLimitError("cost must be > 0")

        now = self._now(timestamp)
        checks: List[tuple] = []

        if self.policy.session_rule is not None:
            checks.append(("session", f"session:{session_id.strip()}", self.policy.session_rule))

        tool_key = tool_name.strip()
        tool_rule = self.policy.tool_rules.get(tool_key, self.policy.default_tool_rule)
        if tool_rule is not None:
            if cost > tool_rule.capacity:
                return LimitDecision(
                    allowed=False,
                    scope="tool",
                    key=tool_key,
                    remaining_tokens=0.0,
                    retry_after_sec=float("inf"),
                    reason=f"Call cost {cost} exceeds tool capacity {tool_rule.capacity}",
                )
            checks.append(("tool", f"tool:{session_id.strip()}:{tool_key}", tool_rule))

        domain = _extract_domain(target_url)
        if domain is not None:
            dom_rule = self.policy.domain_rules.get(domain, self.policy.default_domain_rule)
            if dom_rule is not None:
                checks.append(("domain", f"domain:{domain}", dom_rule))

        if not checks:
            return LimitDecision(
                allowed=True,
                scope="none",
                key=tool_key,
                remaining_tokens=0.0,
                retry_after_sec=0.0,
                reason="No rate rules matched",
            )

        # Phase 1: pre-check all scopes without mutating any bucket
        blocking: List[tuple] = []
        states: List[tuple] = []
        for scope, bkey, rule in checks:
            st = self._get_state(bkey, rule, now)
            wait = st.check(now, cost)
            states.append((scope, bkey, st))
            if wait is not None:
                blocking.append((wait, scope, bkey, st.tokens))

        if blocking:
            blocking.sort(key=lambda item: item[0], reverse=True)
            max_wait, b_scope, b_key, b_tokens = blocking[0]
            return LimitDecision(
                allowed=False,
                scope=b_scope,
                key=b_key,
                remaining_tokens=b_tokens,
                retry_after_sec=max_wait,
                reason=f"Rate limit exceeded on {b_scope} ({b_key})",
            )

        # Phase 2: commit consumption across all scopes
        min_remaining = float("inf")
        for _, _, st in states:
            rem = st.consume(now, cost)
            if rem < min_remaining:
                min_remaining = rem

        return LimitDecision(
            allowed=True,
            scope="all",
            key=f"{session_id.strip()}:{tool_key}",
            remaining_tokens=min_remaining if min_remaining != float("inf") else 0.0,
            retry_after_sec=0.0,
            reason="Allowed",
        )

    def evaluate_batch(self, events: Sequence[Dict[str, Any]]) -> List[LimitDecision]:
        """Replay a sequence of tool call dicts and return admission decisions."""
        decisions: List[LimitDecision] = []
        for ev in events:
            if not isinstance(ev, dict):
                raise RateLimitError("Each event must be a dict")
            decisions.append(
                self.acquire(
                    session_id=str(ev["session_id"]),
                    tool_name=str(ev["tool_name"]),
                    target_url=ev.get("target_url"),
                    cost=float(ev.get("cost", 1.0)),
                    timestamp=float(ev["timestamp"]) if "timestamp" in ev and ev["timestamp"] is not None else None,
                )
            )
        return decisions
