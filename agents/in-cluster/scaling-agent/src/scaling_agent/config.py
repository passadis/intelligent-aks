"""Thresholds and settings, read from environment variables (populated from the agent's ConfigMap).

``agents.io/scaling-strategy`` on a Deployment selects a profile:

| strategy               | scale up when CPU >  | step              | spike factor | scale down after CPU < 25% for |
|------------------------|----------------------|-------------------|--------------|--------------------------------|
| conservative (default) | 75% for 5 min        | ceil(current*0.3) | 3x baseline  | 15 min                         |
| aggressive             | 65% for 5 min        | ceil(current*0.5) | 2x baseline  | 30 min                         |
| off                    | agent observes only, takes no action                                                   |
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
class Strategy:
    name: str
    cpu_high: float  # sustained utilisation (fraction of requests) that triggers a scale-up
    cpu_high_window: str
    cpu_low: float
    cpu_low_window: str
    scale_up_factor: float  # step = ceil(current * factor)
    spike_factor: float  # request rate > factor x baseline -> preemptive scale-up


@dataclass(frozen=True)
class Config:
    loop_interval_seconds: int = 60
    watched_namespaces: tuple[str, ...] = ("web-apps",)
    # CPU (conservative / default profile = CLAUDE.md Step 9)
    cpu_high: float = 0.75
    cpu_high_window: str = "5m"
    cpu_low: float = 0.25
    cpu_low_window: str = "15m"
    scale_up_factor: float = 0.3
    # aggressive profile
    aggressive_cpu_high: float = 0.65
    aggressive_scale_up_factor: float = 0.5
    aggressive_cpu_low_window: str = "30m"
    aggressive_spike_factor: float = 2.0
    # HPA flapping
    flapping_changes: int = 4  # > N replica changes ...
    flapping_window: str = "10m"  # ... within this window
    hpa_relax_seconds: int = 1800  # an agent-raised HPA minReplicas steps back down after this
    # memory
    memory_high: float = 0.85  # working set / request
    memory_increase_pct: float = 15.0
    default_max_memory: str = "2Gi"  # cap when the deployment has no agents.io/max-memory annotation
    # request-rate spikes
    spike_factor: float = 3.0
    spike_min_rps: float = 1.0  # ignore spikes below this rate (noise); also the baseline floor
    baseline_window: str = "1h"
    # de-duplication
    escalation_cooldown_seconds: int = 1800
    observation_cooldown_seconds: int = 600
    # plumbing
    prometheus_url: str | None = None
    metrics_port: int = 9000

    def strategy(self, name: str) -> Strategy:
        if name == "aggressive":
            return Strategy(
                "aggressive",
                self.aggressive_cpu_high,
                self.cpu_high_window,
                self.cpu_low,
                self.aggressive_cpu_low_window,
                self.aggressive_scale_up_factor,
                self.aggressive_spike_factor,
            )
        return Strategy(
            "conservative",
            self.cpu_high,
            self.cpu_high_window,
            self.cpu_low,
            self.cpu_low_window,
            self.scale_up_factor,
            self.spike_factor,
        )

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Config:
        e = os.environ if env is None else env
        ns = tuple(n.strip() for n in e.get("WATCHED_NAMESPACES", "web-apps").split(",") if n.strip())
        return cls(
            loop_interval_seconds=_int(e, "LOOP_INTERVAL_SECONDS", 60),
            watched_namespaces=ns or ("web-apps",),
            cpu_high=_float(e, "CPU_HIGH", 0.75),
            cpu_high_window=e.get("CPU_HIGH_WINDOW") or "5m",
            cpu_low=_float(e, "CPU_LOW", 0.25),
            cpu_low_window=e.get("CPU_LOW_WINDOW") or "15m",
            scale_up_factor=_float(e, "SCALE_UP_FACTOR", 0.3),
            aggressive_cpu_high=_float(e, "AGGRESSIVE_CPU_HIGH", 0.65),
            aggressive_scale_up_factor=_float(e, "AGGRESSIVE_SCALE_UP_FACTOR", 0.5),
            aggressive_cpu_low_window=e.get("AGGRESSIVE_CPU_LOW_WINDOW") or "30m",
            aggressive_spike_factor=_float(e, "AGGRESSIVE_SPIKE_FACTOR", 2.0),
            flapping_changes=_int(e, "FLAPPING_CHANGES", 4),
            flapping_window=e.get("FLAPPING_WINDOW") or "10m",
            hpa_relax_seconds=_int(e, "HPA_RELAX_SECONDS", 1800),
            memory_high=_float(e, "MEMORY_HIGH", 0.85),
            memory_increase_pct=_float(e, "MEMORY_INCREASE_PCT", 15.0),
            default_max_memory=e.get("DEFAULT_MAX_MEMORY") or "2Gi",
            spike_factor=_float(e, "SPIKE_FACTOR", 3.0),
            spike_min_rps=_float(e, "SPIKE_MIN_RPS", 1.0),
            baseline_window=e.get("BASELINE_WINDOW") or "1h",
            escalation_cooldown_seconds=_int(e, "ESCALATION_COOLDOWN_SECONDS", 1800),
            observation_cooldown_seconds=_int(e, "OBSERVATION_COOLDOWN_SECONDS", 600),
            prometheus_url=e.get("PROMETHEUS_URL") or None,
            metrics_port=_int(e, "METRICS_PORT", 9000),
        )
