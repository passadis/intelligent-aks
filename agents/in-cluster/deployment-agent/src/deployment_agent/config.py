"""Thresholds and settings, read from environment variables (populated from the agent's ConfigMap).

Rules (CLAUDE.md Step 12) for a Deployment annotated ``agents.io/auto-rollback: "true"``, evaluated
while a new rollout is monitored (5 minutes, longer while it is still rolling out):

| rule                     | rolls back when                                                         |
|--------------------------|-------------------------------------------------------------------------|
| error-rate-regression    | error rate >= baseline * 1.5 (and >= ERROR_RATE_FLOOR)                  |
| latency-regression       | p99 >= baseline * 2 (and at least LATENCY_MIN_INCREASE_MS slower)       |
| new-pods-crashlooping    | > 50% of the new ReplicaSet's pods in CrashLoopBackOff                  |
| rollout-stuck            | no progress for 3 minutes (or Kubernetes reports ProgressDeadlineExceeded) |

Error rate / p99 need traffic: MIN_REQUESTS in the window and in the pre-deploy baseline.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass


def _int(env: Mapping[str, str], key: str, default: int) -> int:
    raw = env.get(key)
    return int(raw) if raw not in (None, "") else default


def _float(env: Mapping[str, str], key: str, default: float) -> float:
    raw = env.get(key)
    return float(raw) if raw not in (None, "") else default


@dataclass(frozen=True)
class Config:
    loop_interval_seconds: int = 15  # evaluation of the rollouts being monitored (detection is event-driven)
    watched_namespaces: tuple[str, ...] = ("web-apps",)
    monitor_seconds: int = 300  # watch a new rollout this long ...
    max_monitor_seconds: int = 1800  # ... and never longer than this
    stuck_seconds: int = 180
    crashloop_fraction: float = 0.5
    error_rate_increase: float = 0.5  # +50% vs baseline
    error_rate_floor: float = 0.02  # ignore error rates below 2%
    latency_increase: float = 1.0  # +100% vs baseline
    latency_min_increase_ms: float = 50.0
    min_requests: int = 20  # in the current window and in the baseline
    baseline_window: str = "30m"  # pre-deploy baseline: this window, ending when the rollout started
    unblock_request_interval_seconds: int = 14400  # re-ask for an unblock approval while still blocked
    escalation_cooldown_seconds: int = 1800
    observation_cooldown_seconds: int = 600
    prometheus_url: str | None = None
    metrics_port: int = 9000

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Config:
        e = os.environ if env is None else env
        ns = tuple(n.strip() for n in e.get("WATCHED_NAMESPACES", "web-apps").split(",") if n.strip())
        return cls(
            loop_interval_seconds=_int(e, "LOOP_INTERVAL_SECONDS", 15),
            watched_namespaces=ns or ("web-apps",),
            monitor_seconds=_int(e, "MONITOR_SECONDS", 300),
            max_monitor_seconds=_int(e, "MAX_MONITOR_SECONDS", 1800),
            stuck_seconds=_int(e, "STUCK_SECONDS", 180),
            crashloop_fraction=_float(e, "CRASHLOOP_FRACTION", 0.5),
            error_rate_increase=_float(e, "ERROR_RATE_INCREASE", 0.5),
            error_rate_floor=_float(e, "ERROR_RATE_FLOOR", 0.02),
            latency_increase=_float(e, "LATENCY_INCREASE", 1.0),
            latency_min_increase_ms=_float(e, "LATENCY_MIN_INCREASE_MS", 50.0),
            min_requests=_int(e, "MIN_REQUESTS", 20),
            baseline_window=e.get("BASELINE_WINDOW") or "30m",
            unblock_request_interval_seconds=_int(e, "UNBLOCK_REQUEST_INTERVAL_SECONDS", 14400),
            escalation_cooldown_seconds=_int(e, "ESCALATION_COOLDOWN_SECONDS", 1800),
            observation_cooldown_seconds=_int(e, "OBSERVATION_COOLDOWN_SECONDS", 600),
            prometheus_url=e.get("PROMETHEUS_URL") or None,
            metrics_port=_int(e, "METRICS_PORT", 9000),
        )
