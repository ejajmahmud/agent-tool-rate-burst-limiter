"""CLI entrypoint for agent-tool-rate-burst-limiter."""
import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from .core import HierarchicalRateLimiter, LimiterPolicy, RateLimitError, RateRule


def _demo_events() -> List[Dict[str, Any]]:
    return [
        {"session_id": "sess-1", "tool_name": "web_fetch", "target_url": "https://api.github.com/repos", "timestamp": 0.0},
        {"session_id": "sess-1", "tool_name": "web_fetch", "target_url": "https://api.github.com/users", "timestamp": 0.1},
        {"session_id": "sess-1", "tool_name": "web_fetch", "target_url": "https://api.github.com/orgs", "timestamp": 0.2},
        {"session_id": "sess-1", "tool_name": "web_fetch", "target_url": "https://api.github.com/gists", "timestamp": 5.0},
    ]


def _default_policy() -> LimiterPolicy:
    return LimiterPolicy(
        session_rule=RateRule(capacity=10, refill_per_sec=1.0, window_seconds=60, max_window_requests=20),
        tool_rules={"web_fetch": RateRule(capacity=2, refill_per_sec=0.5, window_seconds=30, max_window_requests=5)},
        domain_rules={"api.github.com": RateRule(capacity=2, refill_per_sec=0.5, window_seconds=60, max_window_requests=5)},
    )


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="agent-tool-rate-burst-limiter",
        description="Simulate and enforce hierarchical rate limits across agent sessions, tools, and domains.",
    )
    parser.add_argument("--demo", action="store_true", help="Run built-in retry storm simulation")
    parser.add_argument("--input", type=str, help="Path to JSON file containing {'events': [...]} or event list")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    args = parser.parse_args(argv)

    limiter = HierarchicalRateLimiter(_default_policy())

    if args.demo:
        decisions = [d.to_dict() for d in limiter.evaluate_batch(_demo_events())]
        if args.json:
            print(json.dumps({"demo": True, "decisions": decisions}, indent=2))
        else:
            for idx, d in enumerate(decisions, start=1):
                print(f"call[{idx}] allowed={d['allowed']} scope={d['scope']} retry_after={d['retry_after_sec']}")
        return 0

    if not args.input:
        parser.error("Provide --input <path> or --demo")

    try:
        raw = json.loads(Path(args.input).read_text(encoding="utf-8"))
        events = raw["events"] if isinstance(raw, dict) and "events" in raw else raw
        if not isinstance(events, list):
            raise RateLimitError("Input JSON must be a list of events or {'events': [...]}")
        decisions = [d.to_dict() for d in limiter.evaluate_batch(events)]
    except (OSError, json.JSONDecodeError, KeyError, TypeError, RateLimitError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2

    all_allowed = all(d["allowed"] for d in decisions)
    if args.json:
        print(json.dumps({"all_allowed": all_allowed, "decisions": decisions}, indent=2))
    else:
        for idx, d in enumerate(decisions, start=1):
            print(f"[{idx}] allowed={d['allowed']} scope={d['scope']} retry_after={d['retry_after_sec']} ({d['reason']})")
    return 0 if all_allowed else 1


if __name__ == "__main__":
    raise SystemExit(main())
