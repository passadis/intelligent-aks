"""Settings, read from environment variables (set on the Azure Container App by Terraform).

Correlation rules (CLAUDE.md Step 15) and their settings:

* 3+ agents report issues on the same node -> cordon it: NODE_HOTSPOT_AGENTS, CORRELATION_WINDOW_SECONDS.
* scaling agent + pod health agent both escalate about one workload -> capacity first: the scaling agent
  is asked to scale up by SCALE_UP_FACTOR (through its own guardrails), the node pool agent gets a
  capacity request if nodes are full, and pod-health escalations on the workload are superseded.
* deployment agent rolled back + low traffic -> bad deploy, not capacity: the request rate through the
  ingress over TRAFFIC_WINDOW at the rollback is at most LOW_TRAFFIC_RATIO x its BASELINE_LOOKBACK
  average before the deploy; capacity escalations on the workload are rejected for SUPPRESS_SECONDS.

Incidents (Azure Table Storage, TABLE_ENDPOINT / TABLE_NAME) are resolved once every AgentEvent in them
is handled and nothing new arrived for QUIET_SECONDS.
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
    subscription_id: str = ""
    resource_group: str = ""
    cluster_name: str = ""
    prometheus_url: str = ""  # Azure Monitor workspace PromQL endpoint
    table_endpoint: str = ""  # https://<account>.table.core.windows.net (empty: in-memory, nothing persisted)
    table_name: str = "incidents"
    event_namespace: str = "agents"
    loop_interval_seconds: int = 30
    correlation_window_seconds: int = 1800
    lookback_seconds: int = 7200  # AgentEvents older than this are not correlated (after a restart)
    retention_seconds: int = 86400  # resolved incidents stay in memory (and in /metrics) this long
    node_hotspot_agents: int = 3
    scale_up_factor: float = 0.3
    low_traffic_ratio: float = 1.0
    traffic_window: str = "10m"
    baseline_lookback: str = "1h"
    deploy_monitor_seconds: int = 300  # the deployment agent watches a rollout this long before rolling back
    suppress_seconds: int = 3600
    quiet_seconds: int = 900
    agent_event_poll_seconds: int = 30
    observation_cooldown_seconds: int = 1800
    escalation_cooldown_seconds: int = 3600
    watched_namespaces: tuple[str, ...] = ("*",)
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
            table_endpoint=e.get("TABLE_ENDPOINT", "").rstrip("/"),
            table_name=e.get("TABLE_NAME", d.table_name),
            event_namespace=e.get("AGENT_EVENT_NAMESPACE", d.event_namespace),
            loop_interval_seconds=_int(e, "LOOP_INTERVAL_SECONDS", d.loop_interval_seconds),
            correlation_window_seconds=_int(e, "CORRELATION_WINDOW_SECONDS", d.correlation_window_seconds),
            lookback_seconds=_int(e, "LOOKBACK_SECONDS", d.lookback_seconds),
            retention_seconds=_int(e, "RETENTION_SECONDS", d.retention_seconds),
            node_hotspot_agents=_int(e, "NODE_HOTSPOT_AGENTS", d.node_hotspot_agents),
            scale_up_factor=_float(e, "SCALE_UP_FACTOR", d.scale_up_factor),
            low_traffic_ratio=_float(e, "LOW_TRAFFIC_RATIO", d.low_traffic_ratio),
            traffic_window=e.get("TRAFFIC_WINDOW", d.traffic_window),
            baseline_lookback=e.get("BASELINE_LOOKBACK", d.baseline_lookback),
            deploy_monitor_seconds=_int(e, "DEPLOY_MONITOR_SECONDS", d.deploy_monitor_seconds),
            suppress_seconds=_int(e, "SUPPRESS_SECONDS", d.suppress_seconds),
            quiet_seconds=_int(e, "QUIET_SECONDS", d.quiet_seconds),
            agent_event_poll_seconds=_int(e, "AGENT_EVENT_POLL_SECONDS", d.agent_event_poll_seconds),
            observation_cooldown_seconds=_int(e, "OBSERVATION_COOLDOWN_SECONDS", d.observation_cooldown_seconds),
            escalation_cooldown_seconds=_int(e, "ESCALATION_COOLDOWN_SECONDS", d.escalation_cooldown_seconds),
            port=_int(e, "PORT", d.port),
        )
