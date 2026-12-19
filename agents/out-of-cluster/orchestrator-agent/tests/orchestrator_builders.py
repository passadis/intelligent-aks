"""Builders for Orchestrator Agent tests: AgentEvent dicts, kubernetes-client objects and a test world
(real ActionExecutor + guardrails + Correlator + in-memory incident store, mocked Kubernetes / Prometheus)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock

from kubernetes import client
from kubernetes.client.exceptions import ApiException

from agent_shared.actions import ActionExecutor
from agent_shared.guardrails import Guardrails
from agent_shared.loop import deployment_ref, node_ref, pod_ref
from orchestrator_agent.agent import OrchestratorAgent
from orchestrator_agent.config import Config
from orchestrator_agent.incidents import IncidentBook, MemoryStore
from orchestrator_agent.main import COOLDOWNS
from orchestrator_agent.rules import Cluster, Correlator
from orchestrator_agent.signals import Collector, Resolver
from shared_contracts.events import (
    ActionEvent,
    ActionOutcome,
    DecisionEvent,
    EscalationEvent,
    ResourceRef,
    Severity,
    to_agent_event,
)
from shared_contracts.guardrails import CooldownTracker

NOW = 1_800_000_000.0  # 2027-01-15
POOL = "kubernetes.azure.com/agentpool"


def ts(epoch: float) -> datetime:
    return datetime.fromtimestamp(epoch, UTC)


def config(**kw: Any) -> Config:
    return Config(subscription_id="sub", resource_group="rg", cluster_name="aks-test", **kw)


# ------------------------------------------------------------------ AgentEvents
def agent_event(event: Any, phase: str | None = None, handled_by: str | None = None, rv: str = "1", message=""):
    obj = to_agent_event(event)
    obj["metadata"]["resourceVersion"] = rv
    if phase or handled_by:
        obj["status"] = {"phase": phase or "Pending", "handledBy": handled_by, "message": message}
    return obj


def escalation(
    source: str,
    rule: str,
    target: ResourceRef,
    to: str = "human",
    at: float = NOW - 60,
    approval: bool = False,
    severity: Severity = Severity.MEDIUM,
    **kw: Any,
) -> dict[str, Any]:
    e = EscalationEvent(
        source_agent=source,
        timestamp=ts(at),
        context={},
        attempted_rules=[rule],
        recommendation=f"{rule} on {target.name}",
        severity=severity,
        target_resource=target,
        escalate_to=to,
        requires_approval=approval,
    )
    return agent_event(e, **kw)


def action(
    source: str,
    action_type: str,
    target: ResourceRef,
    result: ActionOutcome = ActionOutcome.SUCCEEDED,
    at: float = NOW - 60,
    **kw: Any,
) -> dict[str, Any]:
    e = ActionEvent(
        source_agent=source, timestamp=ts(at), action_type=action_type, target_resource=target, result=result
    )
    return agent_event(e, **kw)


def decision(source: str, action_type: str, target: ResourceRef, to: str | None = None, at: float = NOW, **kw):
    e = DecisionEvent(
        source_agent=source,
        timestamp=ts(at),
        action_type=action_type,
        target_resource=target,
        reasoning="r",
        confidence=0.9,
        target_agent=to,
    )
    return agent_event(e, **kw)


POD_A = pod_ref("web-apps", "web-7d4b9c8f6-x2x9z")
POD_B = pod_ref("web-apps", "web-7d4b9c8f6-k8j2p")
WEB = deployment_ref("web-apps", "web")
NODE = node_ref("aks-workload-1-vmss000001")


# ------------------------------------------------------------- k8s objects
def node(name: str, pool: str = "workload", cordoned: bool = False, ready: bool = True) -> client.V1Node:
    return client.V1Node(
        metadata=client.V1ObjectMeta(name=name, labels={POOL: pool}),
        spec=client.V1NodeSpec(unschedulable=cordoned or None),
        status=client.V1NodeStatus(
            conditions=[client.V1NodeCondition(type="Ready", status="True" if ready else "False")],
            allocatable={"cpu": "4", "memory": "16Gi"},
        ),
    )


def pod(name: str, node_name: str | None = "aks-workload-1-vmss000001", ns: str = "web-apps", rs: str | None = None):
    rs = rs or name.rsplit("-", 1)[0]
    return client.V1Pod(
        metadata=client.V1ObjectMeta(
            name=name,
            namespace=ns,
            owner_references=[
                client.V1OwnerReference(api_version="apps/v1", kind="ReplicaSet", name=rs, uid="u", controller=True)
            ],
        ),
        spec=client.V1PodSpec(containers=[client.V1Container(name="app", image="x")], node_name=node_name),
    )


def deployment(
    name: str = "web", ns: str = "web-apps", replicas: int = 3, annotations: dict[str, str] | None = None
) -> client.V1Deployment:
    return client.V1Deployment(
        metadata=client.V1ObjectMeta(name=name, namespace=ns, annotations=annotations or {}),
        spec=client.V1DeploymentSpec(
            replicas=replicas,
            selector=client.V1LabelSelector(match_labels={"app": name}),
            template=client.V1PodTemplateSpec(
                metadata=client.V1ObjectMeta(labels={"app": name}),
                spec=client.V1PodSpec(containers=[client.V1Container(name="app", image="x")]),
            ),
        ),
        status=client.V1DeploymentStatus(replicas=replicas, ready_replicas=replicas),
    )


def hpa(name: str = "web", min_replicas: int = 2, max_replicas: int = 10, current: int = 4):
    return client.V2HorizontalPodAutoscaler(
        metadata=client.V1ObjectMeta(name=name, namespace="web-apps"),
        spec=client.V2HorizontalPodAutoscalerSpec(
            min_replicas=min_replicas,
            max_replicas=max_replicas,
            scale_target_ref=client.V2CrossVersionObjectReference(api_version="apps/v1", kind="Deployment", name=name),
        ),
        status=client.V2HorizontalPodAutoscalerStatus(current_replicas=current, desired_replicas=current),
    )


def service(name: str = "web", selector: dict[str, str] | None = None) -> client.V1Service:
    return client.V1Service(
        metadata=client.V1ObjectMeta(name=name, namespace="web-apps"),
        spec=client.V1ServiceSpec(selector=selector if selector is not None else {"app": "web"}),
    )


def not_found() -> ApiException:
    return ApiException(status=404, reason="Not Found")


# ------------------------------------------------------------------ the world
class ListSink:
    def __init__(self) -> None:
        self.events: list[Any] = []

    def publish(self, e: Any) -> None:
        self.events.append(e)

    def of(self, cls: type) -> list[Any]:
        return [e for e in self.events if isinstance(e, cls)]


class World:
    """An orchestrator wired like main.build(), over a fake cluster."""

    def __init__(self, monkeypatch: Any, store: MemoryStore | None = None, **cfg: Any) -> None:
        monkeypatch.delenv("AGENT_COOLDOWN_SCALE", raising=False)
        self.now = [NOW]
        self.events: list[dict[str, Any]] = []
        self.pods: dict[str, client.V1Pod] = {}
        self.deployments: dict[str, client.V1Deployment] = {"web": deployment()}
        self.hpas: dict[str, Any] = {}
        self.nodes = [node(f"aks-workload-1-vmss00000{i}") for i in range(4)]
        k8s = MagicMock(name="K8sClient")
        k8s.list_agent_events.side_effect = lambda ns, selector=None: [e for e in self.events if _matches(e, selector)]
        k8s.get_pod.side_effect = self._get_pod
        k8s.owner_workload.side_effect = lambda p: ("ReplicaSet", p.metadata.owner_references[0].name)
        k8s.get_deployment.side_effect = self._get_deployment
        k8s.find_hpa_for_deployment.side_effect = lambda ns, name: self.hpas.get(name)
        k8s.list_services.return_value = [service()]
        k8s.list_nodes.side_effect = lambda *a, **kw: self.nodes
        k8s.get_node.side_effect = self._get_node
        self.k8s = k8s
        self.prom = MagicMock(name="PrometheusClient")
        self.prom.query_value.return_value = 1.0
        self.sink = ListSink()
        self.cfg = config(**cfg)
        self.store = store or MemoryStore()
        self.book = IncidentBook(self.store, clock=self.clock)
        self.book.load(self.cfg.lookback_seconds)
        guardrails = Guardrails(tracker=CooldownTracker(clock=self.clock), cooldowns=COOLDOWNS)
        self.executor = ActionExecutor(
            "orchestrator-agent", k8s=k8s, guardrails=guardrails, sink=self.sink, dry_run=False
        )
        resolver = Resolver(k8s, clock=self.clock)
        self.correlator = Correlator(self.cfg, self.book, Cluster(self.cfg, k8s, self.prom), resolver, self.clock)
        self.agent = OrchestratorAgent(
            self.cfg,
            Collector(k8s, "agents", self.cfg.lookback_seconds, resolver, clock=self.clock),
            self.correlator,
            self.executor,
            self.sink,
            clock=self.clock,
        )

    def clock(self) -> float:
        return self.now[0]

    def _get_pod(self, ns: str, name: str) -> client.V1Pod:
        if name not in self.pods:
            raise not_found()
        return self.pods[name]

    def _get_deployment(self, ns: str, name: str) -> client.V1Deployment:
        if name not in self.deployments:
            raise not_found()
        return self.deployments[name]

    def _get_node(self, name: str) -> client.V1Node:
        found = next((n for n in self.nodes if n.metadata.name == name), None)
        if found is None:
            raise not_found()
        return found

    def add(self, *objs: dict[str, Any]) -> list[str]:
        self.events.extend(objs)
        return [o["metadata"]["name"] for o in objs]

    def run(self) -> list[Any]:
        return self.agent.run_once()

    def patched(self) -> dict[str, dict[str, Any]]:
        """{AgentEvent name: status} of the status patches the orchestrator made."""
        return {c.args[1]: c.args[2] for c in self.k8s.patch_agent_event_status.call_args_list}

    def incident(self, subject: str):
        return next(i for i in self.book.all() if i.subject == subject)


def _matches(obj: dict[str, Any], selector: str | None) -> bool:
    if not selector:
        return True
    labels = obj["metadata"].get("labels") or {}
    return all(labels.get(k) == v for k, v in (part.split("=", 1) for part in selector.split(",")))
