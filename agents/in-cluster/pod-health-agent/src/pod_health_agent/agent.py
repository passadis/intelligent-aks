"""Pod Health Agent loop: the shared observe -> decide -> act loop (``agent_shared.loop``) plus the
pod-health specific dispatch, finding gauges and per-workload restart budget."""

from __future__ import annotations

from prometheus_client import Gauge

from agent_shared.loop import AgentLoop, Decision
from shared_contracts.actions import ActionResult, ActionType
from shared_contracts.events import ActionOutcome

from . import AGENT_NAME
from .observe import Snapshot

FINDINGS = Gauge("agents_pod_health_findings", "Current findings by type", ["type"])


class PodHealthAgent(AgentLoop):
    name = AGENT_NAME

    def export(self, snap: Snapshot) -> None:
        for kind, n in snap.counts().items():
            FINDINGS.labels(kind).set(n)

    def on_result(self, d: Decision, result: ActionResult) -> None:
        if result.outcome is ActionOutcome.SUCCEEDED and d.action is ActionType.RESTART_POD:
            self.engine.state.record_owner_restart(d.params["owner_key"])

    def dispatch(self, d: Decision) -> ActionResult:
        t, p, ex = d.target, d.params, self.executor
        common = {"reason": d.reasoning, "severity": d.severity}
        match d.action:
            case ActionType.RESTART_POD:
                return ex.restart_pod(t.namespace, t.name, **common)
            case ActionType.PATCH_RESOURCES:
                return ex.patch_resources(
                    t.namespace,
                    t.name,
                    p["container"],
                    mem_request=p.get("mem_request"),
                    mem_limit=p.get("mem_limit"),
                    **common,
                )
            case ActionType.CORDON_NODE:
                return ex.cordon_node(t.name, **common)
            case ActionType.CLEANUP_NODE:
                return ex.cleanup_node(t.name, namespaces=self.cfg.watched_namespaces, **common)
        return super().dispatch(d)
