"""Scaling Agent loop: the shared observe -> decide -> act loop (``agent_shared.loop``) plus the
scaling dispatch, per-deployment gauges (Grafana, Step 16) and its AgentEvent inbox:

* ``pending-insufficient-resources`` from the Pod Health Agent: if a pod of that shape fits on an
  eligible node now, nothing to do (Resolved); otherwise more replicas cannot help either, so the
  request goes on to the Node Pool Agent as a ``capacity-request`` (Forwarded).
* DecisionEvents asking for scale_deployment / adjust_hpa / patch_resources (AgentLoop).
"""

from __future__ import annotations

from prometheus_client import Gauge

from agent_shared.agent_events import Handling
from agent_shared.loop import AgentLoop, Decision
from shared_contracts.actions import ActionResult, ActionType
from shared_contracts.events import AgentEventPhase, AnyEvent, EscalationEvent

from . import AGENT_NAME
from .observe import Collector, Snapshot

PENDING_RULE = "pending-insufficient-resources"

LABELS = ["namespace", "deployment"]
CPU = Gauge("agents_scaling_cpu_utilization", "Deployment CPU usage / requests (5m)", LABELS)
REPLICAS = Gauge("agents_scaling_replicas", "Deployment spec.replicas", LABELS)
QUEUE = Gauge("agents_scaling_queue_depth", "Result of the agents.io/queue-metric query", LABELS)
FIT = Gauge("agents_scaling_pods_that_fit", "Extra pods of this deployment the nodes can still take", LABELS)
COUNTS = Gauge("agents_scaling_deployments", "Deployments seen by the scaling agent", ["type"])


class ScalingAgent(AgentLoop):
    name = AGENT_NAME
    collector: Collector

    def export(self, snap: Snapshot) -> None:
        for g in (CPU, REPLICAS, QUEUE, FIT):
            g.clear()
        for v in snap.deployments:
            labels = (v.namespace, v.name)
            REPLICAS.labels(*labels).set(v.replicas)
            for gauge, value in ((CPU, v.cpu_now), (QUEUE, v.queue_depth), (FIT, v.pods_that_fit)):
                if value is not None:
                    gauge.labels(*labels).set(value)
        for kind, n in snap.counts().items():
            COUNTS.labels(kind).set(n)

    def dispatch(self, d: Decision) -> ActionResult:
        t, p, ex = d.target, d.params, self.executor
        common = {"reason": d.reasoning, "severity": d.severity}
        match d.action:
            case ActionType.SCALE_DEPLOYMENT:
                return ex.scale_deployment(t.namespace, t.name, p["replicas"], **common)
            case ActionType.ADJUST_HPA:
                return ex.adjust_hpa(
                    t.namespace,
                    t.name,
                    min_replicas=p.get("min_replicas"),
                    max_replicas=p.get("max_replicas"),
                    **common,
                )
            case ActionType.PATCH_RESOURCES:
                return ex.patch_resources(
                    t.namespace,
                    t.name,
                    p["container"],
                    mem_request=p.get("mem_request"),
                    mem_limit=p.get("mem_limit"),
                    **common,
                )
        return super().dispatch(d)

    # ------------------------------------------------------- AgentEvents
    def on_agent_event(self, event: AnyEvent) -> Handling:
        if isinstance(event, EscalationEvent) and PENDING_RULE in event.attempted_rules:
            return self._pending_pod(event)
        return super().on_agent_event(event)

    def _pending_pod(self, event: EscalationEvent) -> Handling:
        t = event.target_resource
        if t is None or t.kind != "Pod" or not t.namespace:
            return Handling(AgentEventPhase.REJECTED, "escalation does not name a Pod")
        cap = self.collector.pod_capacity(t.namespace, t.name)
        if cap is None:
            return Handling(AgentEventPhase.RESOLVED, f"pod {t.namespace}/{t.name} is gone or scheduled")
        if cap.fits is None:
            return Handling(AgentEventPhase.RESOLVED, "pod requests no CPU/memory: not a capacity problem")
        if cap.fits > 0:
            return Handling(
                AgentEventPhase.RESOLVED,
                f"capacity is available now ({cap.fits} pods of this shape fit on {cap.eligible_nodes} nodes); "
                "the scheduler will place it",
            )
        owner = f"{cap.owner[0]}/{cap.owner[1]}" if cap.owner else "no owner"
        return self.forward(
            event,
            to="node-pool-agent",
            rule="capacity-request",
            recommendation=(
                f"pod {t.namespace}/{t.name} ({owner}) requests {cap.cpu:g} CPU / {cap.memory / 2**20:.0f}Mi and "
                f"fits on none of the {cap.eligible_nodes} eligible nodes: add node capacity"
            ),
            context={
                "owner": owner,
                "cpu_request": cap.cpu,
                "memory_request_bytes": cap.memory,
                "eligible_nodes": cap.eligible_nodes,
                "pods_that_fit": 0,
                "escalation": event.context,
            },
        )
