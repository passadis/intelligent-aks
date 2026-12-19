"""Settings, read from environment variables (set on the Azure Container App by Terraform).

| rule (CLAUDE.md Step 13)                                   | setting                                         |
|------------------------------------------------------------|-------------------------------------------------|
| avg pool utilisation > 80% for 10 min -> autoscaler max +2 | HIGH_UTILIZATION, HIGH_WINDOW, MAX_STEP         |
| unschedulable pods + autoscaler at max -> max +2, notify   | UNSCHEDULABLE_SECONDS, MAX_STEP                 |
| avg utilisation < 30% for 30 min, nodes > min -> max down  | LOW_UTILIZATION, LOW_WINDOW, POOL_BASELINE_MAX  |
| new max > 15 nodes -> approval                             | shared_contracts NODE_POOL_APPROVAL_THRESHOLD   |
| node NotReady > 5 min -> cordon + drain                    | NOTREADY_SECONDS                                |
| cluster on N-2 -> upgrade, approval                        | VERSION_CHECK_SECONDS                           |

Utilisation is pod requests / node allocatable (CPU and memory) per pool - what the scheduler and the
cluster autoscaler work with. "High" means CPU *or* memory stayed above the threshold for the whole
window; "low" means both stayed below it.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field


def _int(env: Mapping[str, str], key: str, default: int) -> int:
    raw = env.get(key)
    return int(raw) if raw not in (None, "") else default


def _float(env: Mapping[str, str], key: str, default: float) -> float:
    raw = env.get(key)
    return float(raw) if raw not in (None, "") else default


def _csv(raw: str | None, default: tuple[str, ...]) -> tuple[str, ...]:
    if raw is None:
        return default
    return tuple(p.strip() for p in raw.split(",") if p.strip())


def _pairs(raw: str | None) -> dict[str, int]:
    """``"workload=8,batch=4"`` -> {"workload": 8, "batch": 4}"""
    out: dict[str, int] = {}
    for part in (raw or "").split(","):
        if "=" in part:
            k, v = part.split("=", 1)
            out[k.strip()] = int(v)
    return out


@dataclass(frozen=True)
class Config:
    subscription_id: str = ""
    resource_group: str = ""
    cluster_name: str = ""
    prometheus_url: str = ""  # Azure Monitor workspace PromQL endpoint (remote-written by kube-prometheus-stack)
    loop_interval_seconds: int = 300
    # pools whose autoscaler this agent tunes; other pools are only observed (NotReady nodes are handled in all)
    managed_pools: tuple[str, ...] = ("workload",)
    # the max Terraform sets: the low-utilisation rule lowers the max back to it, never below
    pool_baseline_max: dict[str, int] = field(default_factory=lambda: {"workload": 8})
    high_utilization: float = 0.80
    high_window: str = "10m"
    low_utilization: float = 0.30
    low_window: str = "30m"
    max_step: int = 2  # autoscaler max +/- per action
    near_max_nodes: int = 1  # high utilisation raises the max only when nodes >= max - this
    unschedulable_seconds: int = 120
    notready_seconds: int = 300
    drain_grace_seconds: int = 30
    version_check_seconds: int = 86400
    agent_event_poll_seconds: int = 30
    observation_cooldown_seconds: int = 1800
    escalation_cooldown_seconds: int = 3600
    watched_namespaces: tuple[str, ...] = ("*",)  # pods of every namespace count (Pending pods, drains)
    port: int = 8080

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Config:
        e = os.environ if env is None else env
        d = cls()
        return cls(
            subscription_id=e.get("AZURE_SUBSCRIPTION_ID", ""),
            resource_group=e.get("AKS_RESOURCE_GROUP", ""),
            cluster_name=e.get("AKS_CLUSTER_NAME", ""),
            prometheus_url=e.get("PROMETHEUS_URL", ""),
            loop_interval_seconds=_int(e, "LOOP_INTERVAL_SECONDS", d.loop_interval_seconds),
            managed_pools=_csv(e.get("MANAGED_POOLS"), d.managed_pools),
            pool_baseline_max=_pairs(e["POOL_BASELINE_MAX"]) if "POOL_BASELINE_MAX" in e else d.pool_baseline_max,
            high_utilization=_float(e, "HIGH_UTILIZATION", d.high_utilization),
            high_window=e.get("HIGH_WINDOW", d.high_window),
            low_utilization=_float(e, "LOW_UTILIZATION", d.low_utilization),
            low_window=e.get("LOW_WINDOW", d.low_window),
            max_step=_int(e, "MAX_STEP", d.max_step),
            near_max_nodes=_int(e, "NEAR_MAX_NODES", d.near_max_nodes),
            unschedulable_seconds=_int(e, "UNSCHEDULABLE_SECONDS", d.unschedulable_seconds),
            notready_seconds=_int(e, "NOTREADY_SECONDS", d.notready_seconds),
            drain_grace_seconds=_int(e, "DRAIN_GRACE_SECONDS", d.drain_grace_seconds),
            version_check_seconds=_int(e, "VERSION_CHECK_SECONDS", d.version_check_seconds),
            agent_event_poll_seconds=_int(e, "AGENT_EVENT_POLL_SECONDS", d.agent_event_poll_seconds),
            observation_cooldown_seconds=_int(e, "OBSERVATION_COOLDOWN_SECONDS", d.observation_cooldown_seconds),
            escalation_cooldown_seconds=_int(e, "ESCALATION_COOLDOWN_SECONDS", d.escalation_cooldown_seconds),
            port=_int(e, "PORT", d.port),
        )
