import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from agent_tool_rate_burst_limiter import (
    HierarchicalRateLimiter,
    LimiterPolicy,
    RateLimitError,
    RateRule,
)
from agent_tool_rate_burst_limiter.cli import main


class TestAgentToolRateBurstLimiter(unittest.TestCase):
    def test_token_bucket_burst_and_deterministic_retry_after(self):
        policy = LimiterPolicy(
            tool_rules={"search": RateRule(capacity=2, refill_per_sec=0.5, window_seconds=60, max_window_requests=10)}
        )
        lim = HierarchicalRateLimiter(policy)
        self.assertTrue(lim.acquire("s1", "search", timestamp=0.0).allowed)
        self.assertTrue(lim.acquire("s1", "search", timestamp=0.0).allowed)
        denied = lim.acquire("s1", "search", timestamp=0.0)
        self.assertFalse(denied.allowed)
        self.assertAlmostEqual(denied.retry_after_sec, 2.0)
        self.assertTrue(lim.acquire("s1", "search", timestamp=2.0).allowed)

    def test_sliding_window_blocks_even_when_tokens_refilled(self):
        policy = LimiterPolicy(
            tool_rules={"mail": RateRule(capacity=5, refill_per_sec=10.0, window_seconds=10.0, max_window_requests=2)}
        )
        lim = HierarchicalRateLimiter(policy)
        self.assertTrue(lim.acquire("s1", "mail", timestamp=1.0).allowed)
        self.assertTrue(lim.acquire("s1", "mail", timestamp=2.0).allowed)
        denied = lim.acquire("s1", "mail", timestamp=3.0)
        self.assertFalse(denied.allowed)
        self.assertAlmostEqual(denied.retry_after_sec, 8.0)
        self.assertTrue(lim.acquire("s1", "mail", timestamp=11.0).allowed)

    def test_atomic_rejection_does_not_drain_other_scopes(self):
        policy = LimiterPolicy(
            session_rule=RateRule(capacity=2, refill_per_sec=1.0, window_seconds=60, max_window_requests=10),
            domain_rules={"api.evil.test": RateRule(capacity=1, refill_per_sec=0.1, window_seconds=60, max_window_requests=10)},
        )
        lim = HierarchicalRateLimiter(policy)
        self.assertTrue(lim.acquire("s1", "fetch", "https://api.evil.test/1", timestamp=0.0).allowed)
        # Second call to same domain fails at domain scope; session must still retain its remaining 1 token
        denied = lim.acquire("s1", "fetch", "https://api.evil.test/2", timestamp=0.0)
        self.assertFalse(denied.allowed)
        self.assertEqual(denied.scope, "domain")
        other = lim.acquire("s1", "other_tool", "https://safe.example.com", timestamp=0.0)
        self.assertTrue(other.allowed)

    def test_cross_session_domain_protection(self):
        policy = LimiterPolicy(
            domain_rules={"shared.api.com": RateRule(capacity=1, refill_per_sec=0.5, window_seconds=60, max_window_requests=5)}
        )
        lim = HierarchicalRateLimiter(policy)
        self.assertTrue(lim.acquire("s1", "fetch", "https://shared.api.com/a", timestamp=0.0).allowed)
        denied = lim.acquire("s2", "fetch", "https://shared.api.com/b", timestamp=0.0)
        self.assertFalse(denied.allowed)
        self.assertEqual(denied.scope, "domain")

    def test_invalid_rules_and_inputs_raise_error(self):
        with self.assertRaises(RateLimitError):
            RateRule(capacity=0, refill_per_sec=1.0).validate()
        lim = HierarchicalRateLimiter(LimiterPolicy())
        with self.assertRaises(RateLimitError):
            lim.acquire("", "tool")
        with self.assertRaises(RateLimitError):
            lim.acquire("s1", "tool", cost=0)

    def test_cli_demo_and_input(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["--demo", "--json"])
        self.assertEqual(rc, 0)
        demo = json.loads(buf.getvalue())
        self.assertEqual([d["allowed"] for d in demo["decisions"]], [True, True, False, True])

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "events.json"
            p.write_text(
                json.dumps([{"session_id": "s", "tool_name": "web_fetch", "timestamp": 0.0}]),
                encoding="utf-8",
            )
            out = io.StringIO()
            with redirect_stdout(out):
                rc2 = main(["--input", str(p), "--json"])
            self.assertEqual(rc2, 0)
            self.assertTrue(json.loads(out.getvalue())["all_allowed"])


if __name__ == "__main__":
    unittest.main()
