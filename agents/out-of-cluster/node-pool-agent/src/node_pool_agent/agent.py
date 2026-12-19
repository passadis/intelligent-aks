"""Node Pool Agent loop: the shared observe -> decide -> act loop (``agent_shared.loop``) plus the Azure
dispatch, pool gauges and its AgentEvent inbox (polled, ``agent_shared.remote.AgentEventPoller``):

* ``capacity-request`` (Scaling Agent) and ``pending-no-fit`` (Pod Health Agent) escalations: find the
  pools that could run the pod (or the Deployment's pods).
  - pod gone / scheduled meanwhile                   -> Resolved
  - no pool could run it, even on an empty node      -> Forwarded to a human (VM size / selectors)
  - a pool that could has autoscaler headroom        -> Resolved (the autoscaler adds the node)
  - every such pool is at its max, one is managed    -> raise its max (same guardrails as the loop)
  - every such pool is at its max, none is managed   -> Forwarded to a human
* DecisionEvents asking for scale_node_pool / drain_node / cordon_node (AgentLoop).

An approval request that is still Pending for the same action and target is not raised again: the
loop re-evaluates every 5 minutes, a human has an hour to answer.
"""

from __future__ import annotations

import logging
from typing import Any

from kubernetes.client.exceptions import ApiException
from prometheus_client import Gauge

from agent_shared.actions import POOL_LABEL
from agent_shared.agent_events import Handling
from agent_shared.loop import AgentLoop, Decision
from shared_contracts.actions import ActionResult, ActionType
from shared_contracts.events import (
    HUMAN,
    LABEL_REQUIRES_APPROVAL,
    LABEL_SOURCE_AGENT,
    LABEL_TARGET_AGENT,
    ActionOutcome,
    AgentEventPhase,
    AnyEvent,
    EscalationEvent,
    Severity,
    agent_event_phase,
)
from shared_contracts.guardrails import NODE_POOL_APPROVAL_THRESHOLD

from . import AGENT_NAME
from .executor import AksExecutor
from .observe import Snapshot
from .rules import pool_ref
from .scheduling import accepts, allocatable, fits_empty_node, pod_requests

log = logging.getLogger(__name__)

CAPACITY_RULES = ("capacity-request", "pending-no-fit")

POOL = ["pool"]
NODES = Gauge("agents_nodepool_nodes", "Nodes in the pool (ARM count)", POOL)
READY = Gauge("agents_nodepool_ready_nodes", "Ready nodes in the pool (Kubernetes)", POOL)
MIN = Gauge("agents_nodepool_autoscaler_min", "Cluster autoscaler min count", POOL)
MAX = Gauge("agents_nodepool_autoscaler_max", "Cluster autoscaler max count", POOL)
UTIL = Gauge(
    "agents_nodepool_requests_utilization", "Pod requests / allocatable over the window", [*POOL, "resource", "window"]
)
PENDING = Gauge("agents_nodepool_unschedulable_pods", "Pods unschedulable for lack of resources")
NOT_READY = Gauge("agents_nodepool_notready_nodes", "NotReady nodes")
BEHIND = Gauge("agents_nodepool_kubernetes_minors_behind", "Minor versions behind the newest supported AKS minor")


class NodePoolAgent(AgentLoop):
    name = AGENT_NAME
    executor: AksExecutor

    # ------------------------------------------------------------ hooks
    last_snapshot: Snapshot | None = None

    def export(self, snap: Snapshot) -> None:
        self.last_snapshot = snap  # /status
        for g in (NODES, READY, MIN, MAX, UTIL):
            g.clear()
        for p in snap.pools:
            NODES.labels(p.name).set(p.info.count)
            READY.labels(p.name).set(p.ready_nodes)
            if p.info.min_count is not None:
                MIN.labels(p.name).set(p.info.min_count)
            if p.info.max_count is not None:
                MAX.labels(p.name).set(p.info.max_count)
            for window, values in ((self.cfg.high_window, p.high), (self.cfg.low_window, p.low)):
                for r, v in values.items():
                    UTIL.labels(p.name, r, window).set(v)
        PENDING.set(len(snap.pending))
        NOT_READY.set(len(snap.not_ready))
        if snap.versions is not None:
            BEHIND.set(snap.versions.behind)

    def dispatch(self, d: Decision) -> ActionResult:
        t, p, ex = d.target, d.params, self.executor
        common = {"reason": d.reasoning, "severity": d.severity}
        match d.action:
            case ActionType.SCALE_NODE_POOL:
                min_count = p.get("min_count")
                return ex.scale_node_pool(
                    str(p.get("node_pool") or t.name),
                    int(p["max_count"]),
                    None if min_count is None else int(min_count),
                    **common,
                )
            case ActionType.UPGRADE_CLUSTER:
                return ex.upgrade_cluster(str(p["kubernetes_version"]), **common)
            case ActionType.DRAIN_NODE:
                return ex.drain_node(t.name, int(p.get("grace_period", 30)), **common)
            case ActionType.CORDON_NODE:
                return ex.cordon_node(t.name, **common)
        return super().dispatch(d)

    def handle(self, d: Decision) -> ActionResult | None:
        if d.kind == "action" and d.action is not None and self._approval_pending(d):
            log.debug("skip %s on %s: an approval request is still pending", d.action, d.target)
            return None
        return super().handle(d)

    def _approval_pending(self, d: Decision) -> bool:
        """A Pending approval request of this agent proposes the same action on the same target."""
        if d.action is ActionType.SCALE_NODE_POOL:
            if int(d.params.get("max_count", 0)) <= NODE_POOL_APPROVAL_THRESHOLD and not d.requires_approval:
                return False  # within the threshold: no approval involved
        elif d.action is not ActionType.UPGRADE_CLUSTER:
            return False
        selector = f"{LABEL_SOURCE_AGENT}={self.name},{LABEL_TARGET_AGENT}={HUMAN},{LABEL_REQUIRES_APPROVAL}=true"
        try:
            items = self.executor.k8s.list_agent_events("agents", selector)
        except Exception as exc:
            log.warning("could not list approval requests: %s", exc)
            return False
        for obj in items:
            if agent_event_phase(obj) is not AgentEventPhase.PENDING:
                continue
            payload = (obj.get("spec") or {}).get("payload") or {}
            proposed = (payload.get("context") or {}).get("proposed_action") or {}
            target = payload.get("target_resource") or {}
            if (
                proposed.get("action_type") == d.action.value
                and target.get("kind") == d.target.kind
                and target.get("name") == d.target.name
            ):
                return True
        return False

    # ------------------------------------------------------- AgentEvents
    def on_agent_event(self, event: AnyEvent) -> Handling:
        if isinstance(event, EscalationEvent) and any(r in CAPACITY_RULES for r in event.attempted_rules):
            return self._capacity(event)
        return super().on_agent_event(event)

    def _workload_spec(self, event: EscalationEvent) -> tuple[Any, str] | Handling:
        t, k8s = event.target_resource, self.executor.k8s
        if t is None or not t.namespace:
            return Handling(AgentEventPhase.REJECTED, "no target workload in the escalation")
        try:
            if t.kind == "Pod":
                pod = k8s.get_pod(t.namespace, t.name)
                if pod.spec.node_name or (pod.status and pod.status.phase != "Pending"):
                    return Handling(AgentEventPhase.RESOLVED, f"pod {t.namespace}/{t.name} is scheduled now")
                return pod.spec, f"pod {t.namespace}/{t.name}"
            if t.kind == "Deployment":
                dep = k8s.get_deployment(t.namespace, t.name)
                return dep.spec.template.spec, f"deployment {t.namespace}/{t.name}"
        except ApiException as exc:
            if exc.status == 404:
                return Handling(AgentEventPhase.RESOLVED, f"{t.kind.lower()} {t.namespace}/{t.name} is gone")
            raise
        return Handling(AgentEventPhase.REJECTED, f"unsupported target kind {t.kind}")

    def _capacity(self, event: EscalationEvent) -> Handling:
        found = self._workload_spec(event)
        if isinstance(found, Handling):
            return found
        spec, what = found
        req = pod_requests(spec)
        nodes = self.executor.k8s.list_nodes()
        pools = self.executor.aks.list_pools()
        samples = {
            p.name: next((n for n in nodes if (n.metadata.labels or {}).get(POOL_LABEL) == p.name), None) for p in pools
        }
        accepting = [p for p in pools if samples[p.name] is not None and accepts(spec, samples[p.name])]
        fitting = [p for p in accepting if fits_empty_node(req, samples[p.name])]
        if not fitting:
            biggest = max((allocatable(samples[p.name]) for p in accepting), key=lambda a: a.memory, default=None)
            why = (
                f"{what} requests {req.describe()}, more than an empty node of pools "
                f"{', '.join(p.name for p in accepting)} offers ({biggest.describe()})"
                if accepting and biggest
                else f"no node pool accepts {what} (nodeSelector / affinity / taints)"
            )
            return self.forward(
                event,
                HUMAN,
                "no-pool-fits",
                f"{why}: more nodes cannot help; change the workload or add a node pool",
                context={"requests": {"cpu": req.cpu, "memory": req.memory}},
                severity=Severity.HIGH,
            )
        headroom = [p for p in fitting if not p.autoscaling or not p.at_max]
        if headroom:
            desc = ", ".join(f"{p.name} {p.count}/{p.max_count}" for p in headroom)
            return Handling(AgentEventPhase.RESOLVED, f"pools with autoscaler headroom can take {what}: {desc}")
        managed = [p for p in fitting if p.name in self.cfg.managed_pools]
        if not managed:
            names = ", ".join(f"{p.name} ({p.count}/{p.max_count})" for p in fitting)
            return self.forward(
                event,
                HUMAN,
                "pool-at-max-unmanaged",
                f"{what} needs a node of {names}: at the autoscaler max and not managed by {self.name}",
                severity=Severity.HIGH,
            )
        p = managed[0]
        new_max = (p.max_count or p.count) + self.cfg.max_step
        d = Decision(
            rule=f"capacity-for-{event.source_agent}",
            kind="action",
            target=pool_ref(p.name),
            action=ActionType.SCALE_NODE_POOL,
            params={"node_pool": p.name, "max_count": new_max, "min_count": None},
            reasoning=f"{event.source_agent}: {event.recommendation[:300]}; pool {p.name} is at its autoscaler "
            f"max ({p.count}/{p.max_count}): raising max to {new_max}",
            severity=Severity.MEDIUM,
        )
        if self._approval_pending(d):
            return Handling(AgentEventPhase.RESOLVED, f"an approval request to raise {p.name} is already pending")
        result = self._act(d)
        if result is None:
            return Handling(
                AgentEventPhase.RESOLVED,
                f"pool {p.name} max was raised recently (cooldown); the loop raises it again if pods stay pending",
            )
        phase = {
            ActionOutcome.SUCCEEDED: AgentEventPhase.RESOLVED,
            ActionOutcome.DRY_RUN: AgentEventPhase.RESOLVED,
            ActionOutcome.PENDING_APPROVAL: AgentEventPhase.FORWARDED,
            ActionOutcome.FAILED: AgentEventPhase.FAILED,
        }.get(result.outcome, AgentEventPhase.REJECTED)
        message = f"scale_node_pool {p.name} max {p.max_count} -> {new_max}: {result.outcome.value}"
        if result.guardrail_violations:
            message += f" ({'; '.join(result.guardrail_violations)})"
        return Handling(phase, message)
