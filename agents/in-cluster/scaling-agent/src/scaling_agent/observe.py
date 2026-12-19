"""Observation: one ``DeploymentView`` per Deployment in the watched namespaces.

Kubernetes API: replicas, HPA bounds, container requests/limits, agents.io/* annotations, the
Service in front of the Deployment and the nodes its pods could run on.
Prometheus: CPU utilisation (now, sustained-high and sustained-low windows), memory per container,
replica churn (HPA flapping), ingress request rate vs its baseline, and the optional
``agents.io/queue-metric`` query.

Protected Deployments and ``agents.io/scaling-strategy: off`` are listed but not measured: the
rules take no action on them.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from typing import Any

from kubernetes.client.exceptions import ApiException
from kubernetes.utils import parse_quantity

from agent_shared.k8s_client import K8sClient
from agent_shared.metrics import PrometheusClient, PrometheusError
from shared_contracts.guardrails import (
    QUEUE_METRIC_ANNOTATION,
    get_annotations,
    is_protected,
    last_action_at,
    max_memory,
    max_replicas,
    min_replicas,
    scaling_strategy,
)

from .config import Config

log = logging.getLogger(__name__)


@dataclass
class HpaView:
    name: str
    min_replicas: int
    max_replicas: int
    current_replicas: int | None = None
    desired_replicas: int | None = None


@dataclass
class ContainerView:
    name: str
    mem_request: float | None = None  # bytes
    mem_limit: float | None = None  # bytes
    cpu_request: float | None = None  # cores
    memory_ratio: float | None = None  # working set / request


@dataclass
class NodeFree:
    name: str
    cpu: float  # free cores (allocatable - requested)
    memory: float  # free bytes
    labels: dict[str, str] = field(default_factory=dict)
    taints: list[Any] = field(default_factory=list)


@dataclass
class DeploymentView:
    namespace: str
    name: str
    replicas: int
    ready: int = 0
    min_replicas: int = 2
    max_replicas: int = 20
    strategy: str = "conservative"
    protected: bool = False
    max_memory: str = "2Gi"
    hpa: HpaView | None = None
    containers: list[ContainerView] = field(default_factory=list)
    # prometheus
    cpu_now: float | None = None
    cpu_min_high_window: float | None = None  # min over the scale-up window -> "above X for 5 min"
    cpu_max_low_window: float | None = None  # max over the scale-down window -> "below X for 15 min"
    replica_changes: float | None = None
    service: str | None = None
    request_rate: float | None = None
    request_baseline: float | None = None
    queue_depth: float | None = None
    # capacity
    pods_that_fit: int | None = None  # extra pods of this size the eligible nodes can still take
    last_hpa_adjust: float | None = None  # epoch of the agents' last adjust_hpa (annotation)
    measured: bool = True  # False when Prometheus failed for this deployment (no decisions)

    @property
    def managed(self) -> bool:
        return not self.protected and self.strategy != "off"

    @property
    def pod_cpu_request(self) -> float:
        return sum(c.cpu_request or 0 for c in self.containers)

    @property
    def pod_mem_request(self) -> float:
        return sum(c.mem_request or 0 for c in self.containers)


@dataclass
class Snapshot:
    deployments: list[DeploymentView] = field(default_factory=list)

    def counts(self) -> dict[str, int]:
        return {
            "deployments": len(self.deployments),
            "managed": sum(d.managed for d in self.deployments),
            "hpa_managed": sum(d.hpa is not None for d in self.deployments),
        }


@dataclass
class PodCapacity:
    """Can the cluster place one more pod shaped like a Pending pod? (AgentEvent from pod-health)"""

    owner: tuple[str, str] | None  # (kind, name)
    cpu: float  # cores requested
    memory: float  # bytes requested
    eligible_nodes: int
    fits: int | None  # pods of this shape the eligible nodes can take now; None = requests nothing


# ---------------------------------------------------------------- helpers
def _qty(value: Any) -> float | None:
    return float(parse_quantity(value)) if value not in (None, "") else None


def _tolerates(taint: Any, tolerations: list[Any]) -> bool:
    for t in tolerations or []:
        if t.effect and t.effect != taint.effect:
            continue
        if t.operator == "Exists" and (t.key is None or t.key == taint.key):
            return True
        if t.key == taint.key and (t.value or "") == (taint.value or ""):
            return True
    return False


def eligible(node: NodeFree, pod_spec: Any) -> bool:
    """Could a pod with this spec be scheduled here (taints, nodeSelector)?"""
    tolerations = getattr(pod_spec, "tolerations", None) or []
    for taint in node.taints:
        if taint.effect in ("NoSchedule", "NoExecute") and not _tolerates(taint, tolerations):
            return False
    selector = getattr(pod_spec, "node_selector", None) or {}
    return all(node.labels.get(k) == v for k, v in selector.items())


def pods_that_fit(cpu: float, memory: float, nodes: list[NodeFree]) -> int | None:
    """Extra pods requesting ``cpu`` cores / ``memory`` bytes the nodes can take. None if the pod requests nothing."""
    if not cpu and not memory:
        return None
    total = 0
    for n in nodes:
        by_cpu = math.floor(max(n.cpu, 0) / cpu) if cpu else math.inf
        by_mem = math.floor(max(n.memory, 0) / memory) if memory else math.inf
        total += int(min(by_cpu, by_mem))
    return total


def _service_for(dep: Any, services: list[Any]) -> str | None:
    labels = (dep.spec.template.metadata.labels or {}) if dep.spec.template.metadata else {}
    for svc in services:
        sel = svc.spec.selector or {}
        if sel and all(labels.get(k) == v for k, v in sel.items()):
            return svc.metadata.name
    return None


def _pod_requests(pod_spec: Any) -> tuple[float, float]:
    """(cores, bytes) requested by a pod's app containers."""
    cpu = mem = 0.0
    for c in pod_spec.containers or []:
        req = (c.resources.requests if c.resources else None) or {}
        cpu += _qty(req.get("cpu")) or 0
        mem += _qty(req.get("memory")) or 0
    return cpu, mem


def _containers(dep: Any) -> list[ContainerView]:
    out = []
    for c in dep.spec.template.spec.containers or []:
        res = c.resources
        req = (res.requests if res else None) or {}
        lim = (res.limits if res else None) or {}
        out.append(
            ContainerView(
                name=c.name,
                mem_request=_qty(req.get("memory")),
                mem_limit=_qty(lim.get("memory")),
                cpu_request=_qty(req.get("cpu")),
            )
        )
    return out


def _hpa_view(hpa: Any) -> HpaView:
    st = hpa.status
    return HpaView(
        name=hpa.metadata.name,
        min_replicas=hpa.spec.min_replicas or 1,
        max_replicas=hpa.spec.max_replicas,
        current_replicas=st.current_replicas if st else None,
        desired_replicas=st.desired_replicas if st else None,
    )


# --------------------------------------------------------------- collector
class Collector:
    def __init__(self, cfg: Config, prom: PrometheusClient, k8s: K8sClient) -> None:
        self.cfg, self.prom, self.k8s = cfg, prom, k8s

    def collect(self) -> Snapshot:
        nodes = self._node_free()
        snap = Snapshot()
        for ns in self.cfg.watched_namespaces:
            hpas = {
                h.spec.scale_target_ref.name: h
                for h in self.k8s.list_hpas(ns)
                if h.spec.scale_target_ref.kind == "Deployment"
            }
            services = self.k8s.list_services(ns)
            for dep in self.k8s.list_deployments(ns):
                view = self._view(dep, hpas.get(dep.metadata.name), services)
                if view.managed:
                    try:
                        self._measure(view, dep)
                    except PrometheusError as exc:  # skip this deployment this loop, keep the rest
                        log.warning("metrics for %s/%s unavailable: %s", ns, dep.metadata.name, exc)
                        view.measured = False
                        snap.deployments.append(view)
                        continue
                    pod_nodes = [n for n in nodes if eligible(n, dep.spec.template.spec)]
                    view.pods_that_fit = pods_that_fit(view.pod_cpu_request, view.pod_mem_request, pod_nodes)
                snap.deployments.append(view)
        return snap

    def _view(self, dep: Any, hpa: Any, services: list[Any]) -> DeploymentView:
        st = dep.status
        return DeploymentView(
            namespace=dep.metadata.namespace,
            name=dep.metadata.name,
            replicas=dep.spec.replicas if dep.spec.replicas is not None else 1,
            ready=(st.ready_replicas or 0) if st else 0,
            min_replicas=min_replicas(dep),
            max_replicas=max_replicas(dep),
            strategy=scaling_strategy(dep),
            protected=is_protected(dep),
            max_memory=max_memory(dep, self.cfg.default_max_memory),
            hpa=_hpa_view(hpa) if hpa is not None else None,
            containers=_containers(dep),
            service=_service_for(dep, services),
            last_hpa_adjust=last_action_at(dep, "adjust_hpa"),
        )

    def _measure(self, v: DeploymentView, dep: Any) -> None:
        s = self.cfg.strategy(v.strategy)
        p, ns, name = self.prom, v.namespace, v.name
        v.cpu_now = p.deployment_avg_cpu(ns, name)
        v.cpu_min_high_window = p.deployment_avg_cpu_over(ns, name, s.cpu_high_window, fn="min")
        v.cpu_max_low_window = p.deployment_avg_cpu_over(ns, name, s.cpu_low_window, fn="max")
        v.replica_changes = p.replica_changes(ns, name, self.cfg.flapping_window)
        mem = p.deployment_container_memory(ns, name)
        for c in v.containers:
            c.memory_ratio = mem.get(c.name)
        if v.service:
            v.request_rate = p.request_rate(ns, v.service)
            v.request_baseline = p.request_rate_baseline(ns, v.service, lookback=self.cfg.baseline_window)
        queue = get_annotations(dep).get(QUEUE_METRIC_ANNOTATION)
        if queue:
            try:
                v.queue_depth = p.query_value(queue)
            except PrometheusError as exc:  # a team's bad query must not break the loop
                log.warning("queue-metric of %s/%s failed: %s", ns, name, exc)

    def pod_capacity(self, namespace: str, name: str) -> PodCapacity | None:
        """None if the pod is gone or no longer Pending (scheduled since)."""
        try:
            pod = self.k8s.get_pod(namespace, name)
        except ApiException as exc:
            if exc.status == 404:
                return None
            raise
        if (pod.status and pod.status.phase != "Pending") or pod.spec.node_name:
            return None
        cpu, mem = _pod_requests(pod.spec)
        nodes = [n for n in self._node_free() if eligible(n, pod.spec)]
        return PodCapacity(
            owner=self.k8s.owner_workload(pod),
            cpu=cpu,
            memory=mem,
            eligible_nodes=len(nodes),
            fits=pods_that_fit(cpu, mem, nodes),
        )

    def _node_free(self) -> list[NodeFree]:
        cpu = self.prom.node_allocatable_vs_requested("cpu")
        mem = self.prom.node_allocatable_vs_requested("memory")
        out = []
        for n in self.k8s.list_nodes():
            ready = any(c.type == "Ready" and c.status == "True" for c in (n.status.conditions or []))
            if not ready or (n.spec and n.spec.unschedulable):
                continue
            name = n.metadata.name
            c, m = cpu.get(name), mem.get(name)
            if c is None or m is None:
                continue
            out.append(
                NodeFree(
                    name=name,
                    cpu=c["allocatable"] - c["requested"],
                    memory=m["allocatable"] - m["requested"],
                    labels=dict(n.metadata.labels or {}),
                    taints=list((n.spec.taints if n.spec else None) or []),
                )
            )
        return out
