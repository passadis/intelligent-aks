"""Correlation rules (CLAUDE.md Step 15), applied to the AgentEvent feed every loop.

* **Incidents**: every escalation from any agent joins the open incident of its subject (workload, else
  node, else resource); actions join an open incident of their subject. A rollback opens one.
* **node-hotspot**: issues (escalations / actions) from ``NODE_HOTSPOT_AGENTS`` (3) or more distinct
  agents on one node (the node itself, or pods on it) within the correlation window -> cordon the node
  (``ActionExecutor.cordon_node``: protection, blast radius - at least 2 schedulable nodes stay - cooldown;
  blocked -> approval request).
* **capacity-first**: the scaling agent and the pod health agent both escalate about one workload within
  the window -> one capacity incident; the scaling agent is asked (DecisionEvent) to scale it up by
  ``SCALE_UP_FACTOR`` - the HPA's minReplicas when an HPA exists, else the replicas - through its own
  guardrails; the node pool agent gets a capacity request if the escalations show nodes are full; pending
  pod-health escalations on the workload are superseded (approval requests are left to the human).
  Already at max replicas -> a human is told.
* **bad-deploy**: the deployment agent rolled a Deployment back and the ingress request rate around the
  rollback was not above its baseline before the deploy -> a bad deploy, not capacity: capacity
  escalations on the workload are rejected for ``SUPPRESS_SECONDS`` and a human (the owner channel) is told.

Escalations addressed to the orchestrator that no rule takes go to a human ("no-rule-matched"; the
Phase 4 LLM reasoning layer plugs in there).
"""

from __future__ import annotations

import logging
import math
import time
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from kubernetes.client.exceptions import ApiException

from agent_shared.loop import Decision, deployment_ref, node_ref
from agent_shared.metrics import NGINX_LATENCY, PrometheusError, upstream_regex
from shared_contracts import guardrails as gr
from shared_contracts.actions import ActionType
from shared_contracts.events import HUMAN, AgentEventPhase, ResourceRef, Severity

from . import AGENT_NAME
from .config import Config
from .incidents import MITIGATED, RESOLVED, Incident, IncidentBook, iso
from .signals import Resolver, Signal, Snapshot, split_workload
from .telemetry import DETECTION, OPENED, RESOLUTION, RESOLVED_TOTAL

log = logging.getLogger(__name__)

SCALING, POD_HEALTH, DEPLOYMENT, NODE_POOL = "scaling-agent", "pod-health-agent", "deployment-agent", "node-pool-agent"
# escalations that ask for capacity (more replicas or nodes): rejected while a bad deploy is suppressed
CAPACITY_RULES = (
    "capacity-request",
    "pending-no-fit",
    "pending-insufficient-resources",
    "cpu-high-at-max",
    "memory-high-at-max",
)
NODES_FULL_RULES = ("capacity-request", "pending-no-fit", "pending-insufficient-resources")
OWNER_CHANNEL_ANNOTATION = "agents.io/owner-channel"


@dataclass
class Delegation(Decision):
    """Ask another agent to act (a DecisionEvent addressed to it): its guardrails apply."""

    to: str = SCALING
    incident_id: str = ""


@dataclass
class StatusPatch(Decision):
    """Close a pending AgentEvent of another agent (superseded / rejected), if it is still pending."""

    event_name: str = ""
    resource_version: str | None = None
    phase: AgentEventPhase = AgentEventPhase.RESOLVED
    incident_id: str = ""


@dataclass(frozen=True)
class ScalePlan:
    action: ActionType | None  # None: already at max
    params: dict[str, Any]
    current: int
    target: int
    why: str


class Cluster:
    """Reads the correlation rules need: Deployments, HPAs, Services, nodes and ingress traffic."""

    def __init__(self, cfg: Config, k8s: Any, prom: Any) -> None:
        self.cfg, self.k8s, self.prom = cfg, k8s, prom

    def deployment(self, namespace: str, name: str) -> Any | None:
        try:
            return self.k8s.get_deployment(namespace, name)
        except ApiException as exc:
            if exc.status == 404:
                return None
            raise

    def owner_channel(self, dep: Any) -> str | None:
        return gr.get_annotations(dep).get(OWNER_CHANNEL_ANNOTATION) if dep is not None else None

    def node_schedulable(self, name: str) -> bool | None:
        """True / False (cordoned); None when the node is gone."""
        try:
            node = self.k8s.get_node(name)
        except ApiException as exc:
            if exc.status == 404:
                return None
            raise
        return not (node.spec and node.spec.unschedulable)

    def scale_plan(self, namespace: str, name: str) -> ScalePlan | None:
        """Scale up by ``ceil(current * SCALE_UP_FACTOR)`` (at least 1), capped at the max."""
        dep = self.deployment(namespace, name)
        if dep is None:
            return None
        cap = gr.max_replicas(dep)
        hpa = self.k8s.find_hpa_for_deployment(namespace, name)
        if hpa is not None:
            current = (hpa.status.current_replicas if hpa.status else None) or dep.spec.replicas or 1
            limit = min(hpa.spec.max_replicas, cap)
            target = min(current + max(1, math.ceil(current * self.cfg.scale_up_factor)), limit)
            if target <= max(current, hpa.spec.min_replicas or 1):
                return ScalePlan(None, {}, current, current, f"HPA at {current} replicas, max {limit}")
            return ScalePlan(
                ActionType.ADJUST_HPA,
                {"min_replicas": target},
                current,
                target,
                f"HPA {hpa.metadata.name} minReplicas {hpa.spec.min_replicas} -> {target}",
            )
        current = dep.spec.replicas if dep.spec.replicas is not None else 1
        target = min(current + max(1, math.ceil(current * self.cfg.scale_up_factor)), cap)
        if target <= current:
            return ScalePlan(None, {}, current, current, f"{current} replicas, max-replicas {cap}")
        return ScalePlan(ActionType.SCALE_DEPLOYMENT, {"replicas": target}, current, target, f"{current} -> {target}")

    def traffic(self, namespace: str, name: str, at: float) -> tuple[float, float] | None:
        """(requests/s over TRAFFIC_WINDOW ending at the rollback, baseline requests/s over the
        BASELINE_LOOKBACK before the deploy started); None when unknown. No Service / no ingress = (0, 0)."""
        dep = self.deployment(namespace, name)
        if dep is None:
            return None
        labels = (dep.spec.template.metadata.labels or {}) if dep.spec.template.metadata else {}
        services = [
            svc.metadata.name
            for svc in self.k8s.list_services(namespace)
            if (svc.spec.selector or {}) and all(labels.get(k) == v for k, v in (svc.spec.selector or {}).items())
        ]
        if not services:
            return 0.0, 0.0
        up = "|".join(upstream_regex(namespace, s) for s in services)
        rate = f'sum(rate({NGINX_LATENCY}_count{{upstream=~"{up}"}}[5m]))'
        try:
            current = self.prom.query_value(
                f'sum(rate({NGINX_LATENCY}_count{{upstream=~"{up}"}}[{self.cfg.traffic_window}]))', default=0.0, at=at
            )
            baseline = self.prom.query_value(
                f"avg_over_time(({rate})[{self.cfg.baseline_lookback}:5m])",
                default=0.0,
                at=at - self.cfg.deploy_monitor_seconds,
            )
        except PrometheusError as exc:
            log.warning("traffic of %s/%s unknown: %s", namespace, name, exc)
            return None
        return current or 0.0, baseline or 0.0


def subject_of(s: Signal) -> str:
    if s.workload:
        return s.workload
    if s.node and s.target is not None and s.target.kind == "Node":
        return f"node/{s.node}"
    return s.target.key if s.target is not None else "cluster"


def workload_ref(workload: str) -> ResourceRef:
    ns, kind, name = split_workload(workload)
    if kind == "Deployment":
        return deployment_ref(ns, name)
    return ResourceRef(kind=kind, name=name, namespace=ns, api_version="apps/v1")


class Correlator:
    """The rule engine (``evaluate(snapshot) -> [Decision]``); keeps the incident book up to date."""

    def __init__(
        self,
        cfg: Config,
        book: IncidentBook,
        cluster: Cluster,
        resolver: Resolver,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.cfg, self.book, self.cluster, self.resolver, self.clock = cfg, book, cluster, resolver, clock
        self.seen: dict[str, float] = {}
        self.patched: set[str] = set()

    # ------------------------------------------------------------ entry
    def evaluate(self, snap: Snapshot) -> list[Decision]:
        if not snap.listed:
            return []
        now = snap.taken
        if not self.seen:  # after a restart: what the incident log already has is not new
            self.seen = dict.fromkeys(self.book.known_events(), now)
        new = [s for s in snap.signals if s.name not in self.seen]
        for s in new:
            self.seen[s.name] = s.at
            self._record(s, now, snap.signals)
        window = [s for s in snap.signals if now - s.at <= self.cfg.correlation_window_seconds]
        out: list[Decision] = []
        out += self._bad_deploy(new, now)
        out += self._suppressed(snap.signals, now)
        out += self._capacity_first(window, snap.signals, now)
        out += self._node_hotspots(window, now)
        self._track(snap, now)
        self._resolve(snap, now)
        self._prune(now)
        return out

    # ---------------------------------------------------------- record
    def _record(self, s: Signal, now: float, signals: list[Signal]) -> None:
        subject = subject_of(s)
        rollback = s.source == DEPLOYMENT and s.action_type == ActionType.ROLLBACK_DEPLOYMENT.value
        if s.kind == "escalation" or (rollback and s.outcome == "succeeded"):
            opening = self.book.open_for(subject) is None
            inc = self.book.get_or_open(subject, now)
            if opening:
                self._detected(inc, s, signals)
        elif s.kind == "action":
            inc = self.book.open_for(subject)
            if inc is None:
                return
        else:
            return
        if not inc.add_event(s.name, s.source, s.severity, s.summary, now):
            return
        if s.kind == "escalation":
            rule = s.rules[-1] if s.rules else "?"
            inc.note(f"{s.source} escalated to {s.target_agent} ({rule}): {s.summary[:200]}", now)
        else:
            inc.note(f"{s.source} {s.action_type} {s.outcome}", now)

    @staticmethod
    def _detected(inc: Incident, s: Signal, signals: list[Signal]) -> None:
        """MTTD: problem onset (reported age, or the first earlier agent signal on the subject) ->
        the signal that opened the incident."""
        earlier = [x for x in signals if x.is_issue and x.at <= s.at and subject_of(x) == subject_of(s)]
        onset = min([s.began, *(x.began for x in earlier)])
        inc.detection_seconds = max(0.0, s.at - onset)
        OPENED.labels(s.source).inc()
        DETECTION.labels(s.source).observe(inc.detection_seconds)

    # ------------------------------------------------------- bad deploy
    def _bad_deploy(self, new: list[Signal], now: float) -> list[Decision]:
        out: list[Decision] = []
        for s in new:
            if not (
                s.source == DEPLOYMENT
                and s.action_type == ActionType.ROLLBACK_DEPLOYMENT.value
                and s.outcome == "succeeded"
                and s.workload
            ):
                continue
            inc = self.book.get_or_open(s.workload, now)
            key = f"bad-deploy:{s.name}"
            if key in inc.fired:
                continue
            inc.fired.add(key)
            ns, _, name = split_workload(s.workload)
            traffic = self.cluster.traffic(ns, name, s.at)
            if traffic is None:
                inc.note(
                    "rollback: ingress traffic unknown - not classified (capacity escalations not suppressed)", now
                )
                continue
            current, baseline = traffic
            if current > self.cfg.low_traffic_ratio * baseline:
                inc.note(
                    f"rollback with ingress traffic {current:.2f} req/s above its baseline {baseline:.2f} req/s: "
                    "load may be involved - not classified as a bad deploy",
                    now,
                )
                continue
            inc.kind = "bad-deploy"
            inc.suppressed_until = s.at + self.cfg.suppress_seconds
            if inc.severity < Severity.HIGH:
                inc.severity = Severity.HIGH
            channel = self.cluster.owner_channel(self.cluster.deployment(ns, name))
            why = (
                f"{s.workload} was rolled back by the deployment agent while ingress traffic was "
                f"{current:.2f} req/s (baseline before the deploy {baseline:.2f} req/s): a bad deploy, not a "
                f"capacity problem. Capacity escalations on it are rejected until {iso(inc.suppressed_until)}."
            )
            inc.note(f"classified bad deploy; capacity escalations suppressed until {iso(inc.suppressed_until)}", now)
            out.append(
                Decision(
                    rule="bad-deploy",
                    kind="escalation",
                    target=workload_ref(s.workload),
                    severity=Severity.HIGH,
                    escalate_to=HUMAN,
                    requires_approval=False,
                    reasoning=why + (f" Owner channel: {channel}." if channel else ""),
                    metrics={
                        "incident_id": inc.incident_id,
                        "request_rate": round(current, 3),
                        "baseline_request_rate": round(baseline, 3),
                        "suppressed_until": iso(inc.suppressed_until),
                        "owner_channel": channel,
                        "rollback_event": s.name,
                    },
                )
            )
        return out

    def _suppressed(self, signals: list[Signal], now: float) -> list[Decision]:
        """Reject pending capacity escalations on a workload classified as a bad deploy."""
        out: list[Decision] = []
        for s in signals:
            if not (s.kind == "escalation" and s.pending and not s.requires_approval and s.workload):
                continue
            if s.target_agent == AGENT_NAME or not s.has_rule(*CAPACITY_RULES) or s.name in self.patched:
                continue  # the orchestrator's own inbox is handled by on_agent_event
            inc = self.book.suppressed(s.workload, now)
            if inc is None:
                continue
            out.append(
                self._patch(s, AgentEventPhase.REJECTED, f"bad deploy, not capacity (incident {inc.incident_id})", inc)
            )
        return out

    # --------------------------------------------------- capacity first
    def _capacity_first(self, window: list[Signal], signals: list[Signal], now: float) -> list[Decision]:
        sources: dict[str, set[str]] = defaultdict(set)
        for s in window:
            if (
                s.kind == "escalation"
                and s.workload
                and s.source in (SCALING, POD_HEALTH)
                and s.at > self._fired_until(s.workload, "capacity")
            ):
                sources[s.workload].add(s.source)
        out: list[Decision] = []
        for workload, who in sources.items():
            if who != {SCALING, POD_HEALTH} or self.book.suppressed(workload, now):
                continue
            inc = self.book.get_or_open(workload, now)
            if "capacity" in inc.fired:
                continue
            inc.fired.add("capacity")
            inc.kind = "capacity"
            inc.note("capacity first: scaling-agent and pod-health-agent both escalated within the window", now)
            out += self._scale_up(workload, inc, now)
            out += self._ask_for_nodes(workload, window, inc, now)
        # supersede pending pod-health escalations on workloads with an open capacity incident
        for s in signals:
            if s.source != POD_HEALTH or s.kind != "escalation" or not s.workload or s.name in self.patched:
                continue
            inc = self.book.open_for(s.workload)
            if inc is None or "capacity" not in inc.fired or not s.pending:
                continue
            if s.requires_approval:
                self.patched.add(s.name)
                inc.note(f"approval request {s.name} left to the human", now)
                continue
            if s.target_agent == AGENT_NAME:
                continue  # inbox: on_agent_event supersedes it
            out.append(
                self._patch(
                    s,
                    AgentEventPhase.RESOLVED,
                    f"superseded by capacity incident {inc.incident_id}: scaling first",
                    inc,
                )
            )
        return out

    def _scale_up(self, workload: str, inc: Incident, now: float) -> list[Decision]:
        ns, kind, name = split_workload(workload)
        plan = self.cluster.scale_plan(ns, name) if kind == "Deployment" else None
        if plan is None:
            inc.note(f"no scale-up: {workload} is not a Deployment (or is gone)", now)
            return []
        metrics = {"incident_id": inc.incident_id, "current_replicas": plan.current, "target_replicas": plan.target}
        if plan.action is None:
            inc.note(f"no scale-up: already at max ({plan.why})", now)
            return [
                Decision(
                    rule="capacity-at-max",
                    kind="escalation",
                    target=workload_ref(workload),
                    severity=Severity.HIGH,
                    escalate_to=HUMAN,
                    requires_approval=False,
                    reasoning=f"capacity incident {inc.incident_id}: {workload} needs more replicas but is at its "
                    f"max ({plan.why}); raise agents.io/max-replicas / the HPA max, or find the bottleneck",
                    metrics=metrics,
                )
            ]
        return [
            Delegation(
                rule="capacity-first",
                kind="action",
                target=workload_ref(workload),
                severity=Severity.MEDIUM,
                action=plan.action,
                params=plan.params,
                confidence=0.8,
                reasoning=f"capacity incident {inc.incident_id}: scaling-agent and pod-health-agent both escalated "
                f"on {workload} within {self.cfg.correlation_window_seconds // 60} min; scale up first ({plan.why})",
                metrics=metrics,
                to=SCALING,
                incident_id=inc.incident_id,
            )
        ]

    def _ask_for_nodes(self, workload: str, window: list[Signal], inc: Incident, now: float) -> list[Decision]:
        mine = [s for s in window if s.workload == workload]
        if not any(s.has_rule(*NODES_FULL_RULES) for s in mine):
            return []
        if any(s.target_agent == NODE_POOL and s.has_rule("capacity-request", "pending-no-fit") for s in mine):
            inc.note("node pool agent already asked for capacity", now)
            return []
        return [
            Decision(
                rule="capacity-request",
                kind="escalation",
                target=workload_ref(workload),
                severity=Severity.MEDIUM,
                escalate_to=NODE_POOL,
                requires_approval=False,
                reasoning=f"capacity incident {inc.incident_id}: pods of {workload} do not fit on the nodes; "
                "add node capacity for the scale-up",
                metrics={"incident_id": inc.incident_id},
            )
        ]

    # ------------------------------------------------------ node hotspot
    def _node_hotspots(self, window: list[Signal], now: float) -> list[Decision]:
        by_node: dict[str, list[Signal]] = defaultdict(list)
        for s in window:
            if s.node and s.is_issue and s.at > self._fired_until(f"node/{s.node}", "node-hotspot"):
                by_node[s.node].append(s)
        out: list[Decision] = []
        for node, sigs in by_node.items():
            agents = sorted({s.source for s in sigs})
            if len(agents) < self.cfg.node_hotspot_agents:
                continue
            inc = self.book.get_or_open(f"node/{node}", now)
            for s in sigs:
                inc.add_event(s.name, s.source, s.severity, s.summary, now)
            if "node-hotspot" in inc.fired:
                continue
            inc.fired.add("node-hotspot")
            inc.kind = "node-hotspot"
            schedulable = self.cluster.node_schedulable(node)
            if schedulable is None:
                inc.note(f"node {node} is gone", now)
                continue
            if not schedulable:
                inc.note(f"node {node} is already cordoned", now)
                continue
            inc.note(f"{len(agents)} agents reported issues on node {node}: {', '.join(agents)}", now)
            out.append(
                Decision(
                    rule="node-hotspot",
                    kind="action",
                    target=node_ref(node),
                    severity=Severity.HIGH,
                    action=ActionType.CORDON_NODE,
                    confidence=0.8,
                    reasoning=f"{len(agents)} agents ({', '.join(agents)}) reported issues on node {node} within "
                    f"{self.cfg.correlation_window_seconds // 60} min (incident {inc.incident_id})",
                    metrics={"incident_id": inc.incident_id, "agents": len(agents)},
                )
            )
        return out

    # --------------------------------------------------------- lifecycle
    def _fired_until(self, subject: str, rule: str) -> float:
        """When the last resolved incident on ``subject`` in which ``rule`` fired was resolved: signals
        up to then were dealt with and do not fire the rule again."""
        return max(
            (i.resolved_at or 0.0 for i in self.book.all() if not i.open and i.subject == subject and rule in i.fired),
            default=0.0,
        )

    def _patch(self, s: Signal, phase: AgentEventPhase, message: str, inc: Incident) -> StatusPatch:
        self.patched.add(s.name)
        assert s.target is not None
        return StatusPatch(
            rule="supersede" if phase is AgentEventPhase.RESOLVED else "suppress",
            kind="observation",
            target=s.target,
            reasoning=message,
            event_name=s.name,
            resource_version=s.resource_version,
            phase=phase,
            incident_id=inc.incident_id,
        )

    def _track(self, snap: Snapshot, now: float) -> None:
        """Outcome of what the orchestrator asked other agents to do (its DecisionEvents)."""
        for inc in self.book.all():
            if not inc.open:
                continue
            for name in inc.events:
                s = snap.by_name.get(name)
                key = f"outcome:{name}"
                if s is None or s.source != AGENT_NAME or not s.terminal or key in inc.fired:
                    continue
                inc.fired.add(key)
                inc.note(f"{s.target_agent} {s.phase.value}: {s.status_message or s.summary}", now)
                if s.phase is AgentEventPhase.RESOLVED and inc.status != MITIGATED:
                    inc.status = MITIGATED

    def _resolve(self, snap: Snapshot, now: float) -> None:
        for inc in self.book.all():
            if not inc.open or now - inc.updated < self.cfg.quiet_seconds:
                continue
            if inc.suppressed_until is not None and inc.suppressed_until > now:
                continue
            states = [snap.by_name.get(n) for n in inc.events]
            if any(s is not None and s.awaiting for s in states):
                continue
            phases: dict[str, int] = defaultdict(int)
            for s in states:
                phases["expired" if s is None else s.phase.value if s.kind == "escalation" else s.kind] += 1
            RESOLUTION.labels(inc.kind).observe(max(0.0, inc.updated - inc.opened))
            RESOLVED_TOTAL.labels(inc.kind).inc()
            inc.resolution_seconds = max(0.0, inc.updated - inc.opened)
            inc.status, inc.resolved_at = RESOLVED, now
            inc.resolution_notes = (
                f"resolved after {self.cfg.quiet_seconds // 60} quiet min; "
                + ", ".join(f"{n} {p}" for p, n in sorted(phases.items()))
                + (f"; last: {inc.actions_taken[-1]}" if inc.actions_taken else "")
            )[:2000]
            inc.touch(now)
            log.info("incident %s on %s resolved", inc.incident_id, inc.subject)

    def _prune(self, now: float) -> None:
        horizon = now - self.cfg.lookback_seconds
        for name in [n for n, at in self.seen.items() if at < horizon]:
            del self.seen[name]
        self.patched &= set(self.seen)
        self.book.forget_older_than(now - max(self.cfg.lookback_seconds, self.cfg.retention_seconds))
