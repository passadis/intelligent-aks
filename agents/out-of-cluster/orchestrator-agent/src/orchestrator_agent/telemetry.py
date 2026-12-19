"""Orchestrator metrics (scraped by the in-cluster Prometheus over the VNet; Grafana remediation-log).

* ``agents_orchestrator_incident_opened_timestamp_seconds`` / ``..._incident_duration_seconds``: one series
  per incident in memory (open ones and those resolved within RETENTION_SECONDS), labelled with its id,
  kind, subject, status, severity and source agents - the incident table.
* ``agents_orchestrator_incident_detection_seconds`` (MTTD): problem onset -> first escalation. Onset is
  the earliest of the age the escalating agent reported (Pending for, NotReady for, rollout stalled for)
  and the first earlier agent action / escalation on the same subject.
* ``agents_orchestrator_incident_resolution_seconds`` (MTTR): incident opened -> its last activity
  (the last event handled or action taken), observed when the incident is resolved.
"""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

DURATION_BUCKETS = (30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 14400, 43200, 86400)
INCIDENT_LABELS = ["incident_id", "kind", "subject", "status", "severity", "source_agents"]

INCIDENTS = Gauge("agents_orchestrator_incidents", "Incidents in memory", ["kind", "status"])
INCIDENT_OPENED = Gauge(
    "agents_orchestrator_incident_opened_timestamp_seconds", "When the incident was opened", INCIDENT_LABELS
)
INCIDENT_DURATION = Gauge(
    "agents_orchestrator_incident_duration_seconds", "Open: age; resolved: opened -> last activity", INCIDENT_LABELS
)
OPENED = Counter("agents_orchestrator_incidents_opened_total", "Incidents opened", ["source_agent"])
RESOLVED_TOTAL = Counter("agents_orchestrator_incidents_resolved_total", "Incidents resolved", ["kind"])
DETECTION = Histogram(
    "agents_orchestrator_incident_detection_seconds",
    "Problem onset -> first escalation (MTTD)",
    ["source_agent"],
    buckets=DURATION_BUCKETS,
)
RESOLUTION = Histogram(
    "agents_orchestrator_incident_resolution_seconds",
    "Incident opened -> last activity, at resolution (MTTR)",
    ["kind"],
    buckets=DURATION_BUCKETS,
)
CORRELATIONS = Counter("agents_orchestrator_correlations_total", "Correlation outcomes", ["rule"])
SIGNALS = Gauge("agents_orchestrator_signals", "AgentEvents in the correlation lookback", ["kind"])
TABLE_ERRORS = Gauge("agents_orchestrator_table_write_errors", "Failed incident writes since start")
PENDING_APPROVALS = Gauge(
    "agents_orchestrator_pending_approvals", "Approval requests waiting for a human", ["source_agent"]
)
AGENT_EVENTS = Gauge("agents_orchestrator_agentevents", "AgentEvents in the cluster", ["kind", "phase"])
