"""Thresholds and settings, read from environment variables (populated from the agent's ConfigMap)."""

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
    loop_interval_seconds: int = 30
    watched_namespaces: tuple[str, ...] = ("web-apps",)
    # CrashLoopBackOff
    crashloop_restart_threshold: int = 5  # restarts > N with the same error -> restart pod
    crashloop_escalate_threshold: int = 10  # restarts > N -> human
    max_restarts_per_owner_per_hour: int = 3  # agent-initiated restarts per workload before escalating
    # restarts window
    restart_window: str = "15m"
    restart_window_threshold: int = 3  # restarts > N within the window -> observation
    # OOMKilled
    oom_memory_increase_pct: float = 25.0
    default_max_memory: str = "2Gi"  # cap when the deployment has no agents.io/max-memory annotation
    # Pending
    pending_scale_seconds: int = 120  # insufficient resources -> scaling request
    pending_escalate_seconds: int = 300  # still pending / nothing fits -> node pool agent
    # de-duplication
    escalation_cooldown_seconds: int = 1800
    observation_cooldown_seconds: int = 600
    # plumbing
    prometheus_url: str | None = None
    metrics_port: int = 9000

    @property
    def namespace_regex(self) -> str:
        return "|".join(self.watched_namespaces)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Config:
        e = os.environ if env is None else env
        ns = tuple(n.strip() for n in e.get("WATCHED_NAMESPACES", "web-apps").split(",") if n.strip())
        return cls(
            loop_interval_seconds=_int(e, "LOOP_INTERVAL_SECONDS", 30),
            watched_namespaces=ns or ("web-apps",),
            crashloop_restart_threshold=_int(e, "CRASHLOOP_RESTART_THRESHOLD", 5),
            crashloop_escalate_threshold=_int(e, "CRASHLOOP_ESCALATE_THRESHOLD", 10),
            max_restarts_per_owner_per_hour=_int(e, "MAX_RESTARTS_PER_OWNER_PER_HOUR", 3),
            restart_window=e.get("RESTART_WINDOW", "15m"),
            restart_window_threshold=_int(e, "RESTART_WINDOW_THRESHOLD", 3),
            oom_memory_increase_pct=_float(e, "OOM_MEMORY_INCREASE_PCT", 25.0),
            default_max_memory=e.get("DEFAULT_MAX_MEMORY", "2Gi"),
            pending_scale_seconds=_int(e, "PENDING_SCALE_SECONDS", 120),
            pending_escalate_seconds=_int(e, "PENDING_ESCALATE_SECONDS", 300),
            escalation_cooldown_seconds=_int(e, "ESCALATION_COOLDOWN_SECONDS", 1800),
            observation_cooldown_seconds=_int(e, "OBSERVATION_COOLDOWN_SECONDS", 600),
            prometheus_url=e.get("PROMETHEUS_URL") or None,
            metrics_port=_int(e, "METRICS_PORT", 9000),
        )
