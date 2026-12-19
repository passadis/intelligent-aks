"""Observation: one snapshot of node pools, nodes, unschedulable pods and Kubernetes versions.

Sources:

* ARM (``aks.AksClient``): pools with their autoscaler range and node count, cluster version, supported
  versions (at most once per ``version_check_seconds``);
* the Kubernetes API (as the agent's managed identity): nodes, Pending pods, pods on NotReady nodes;
* the Azure Monitor workspace (PromQL): pool utilisation = pod requests / node allocatable, as the
  minimum over the high window and the maximum over the low window.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from agent_shared.actions import MIRROR_POD_ANNOTATION, POOL_LABEL
from agent_shared.metrics import PrometheusClient, PrometheusError, duration_seconds

from .aks import AksClient, ClusterInfo, PoolInfo, VersionInfo
from .config import Config
from .scheduling import Requests, accepts, fits_empty_node, pod_requests

log = logging.getLogger(__name__)

RESOURCES = ("cpu", "memory")
INSUFFICIENT = ("Insufficient ", "Too many pods")


@dataclass
class PoolView:
    info: PoolInfo
    managed: bool
    nodes: list[Any] = field(default_factory=list)  # V1Node
    ready_nodes: int = 0
    high: dict[str, float] = field(default_factory=dict)  # resource -> min utilisation over the high window
    low: dict[str, float] = field(default_factory=dict)  # resource -> max utilisation over the low window
    low_coverage: float = 0.0  # share of the low window with samples (a short history must not scale down)

    @property
    def name(self) -> str:
        return self.info.name

    @property
    def sample_node(self) -> Any | None:
        return self.nodes[0] if self.nodes else None


@dataclass(frozen=True)
class NodeIssue:
    name: str
    pool: str | None
    not_ready_seconds: float
    cordoned: bool
    evictable_pods: int


@dataclass(frozen=True)
class PendingPod:
    namespace: str
    name: str
    age_seconds: float
    requests: Requests
    message: str
    candidate_pools: tuple[str, ...]  # pools whose nodes accept the pod and could fit it when empty


@dataclass
class Snapshot:
    cluster: ClusterInfo
    pools: list[PoolView]
    not_ready: list[NodeIssue]
    pending: list[PendingPod]
    versions: VersionInfo | None = None
    versions_checked: bool = False  # True in the snapshot that (re)checked the versions

    def pool(self, name: str) -> PoolView | None:
        return next((p for p in self.pools if p.name == name), None)


def _ts(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=UTC)).timestamp()
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _ready_condition(node: Any) -> Any | None:
    return next((c for c in (node.status.conditions if node.status else None) or [] if c.type == "Ready"), None)


def evictable(pods: list[Any]) -> int:
    """Pods a drain would still evict (same filter as ActionExecutor.drain_node)."""
    n = 0
    for pod in pods:
        owners = pod.metadata.owner_references or []
        if (
            any(o.kind == "DaemonSet" for o in owners)
            or MIRROR_POD_ANNOTATION in (pod.metadata.annotations or {})
            or pod.metadata.deletion_timestamp is not None
            or (pod.status and pod.status.phase in ("Succeeded", "Failed"))
        ):
            continue
        n += 1
    return n


def utilization_expr(pool: str, resource: str) -> str:
    """Requests of running/pending pods on the pool's nodes / the nodes' allocatable (AKS node names)."""
    nodes = f"aks-{re.escape(pool)}-.*".replace("\\", "\\\\")
    requests = (
        f'sum(kube_pod_container_resource_requests{{resource="{resource}",node=~"{nodes}"}}'
        " * on (namespace, pod) group_left() max by (namespace, pod) "
        '(kube_pod_status_phase{phase=~"Pending|Running"} == 1))'
    )
    return f'{requests} / sum(kube_node_status_allocatable{{resource="{resource}",node=~"{nodes}"}})'


class Collector:
    def __init__(
        self,
        cfg: Config,
        aks: AksClient,
        k8s: Any,
        prom: PrometheusClient,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.cfg, self.aks, self.k8s, self.prom, self.clock = cfg, aks, k8s, prom, clock
        self._versions: VersionInfo | None = None
        self._versions_at: float | None = None

    # ------------------------------------------------------------ parts
    def _utilization(self, view: PoolView) -> None:
        low_minutes = max(duration_seconds(self.cfg.low_window) // 60, 1)
        try:
            for r in RESOURCES:
                expr = utilization_expr(view.name, r)
                hi = self.prom.query_value(f"min_over_time(({expr})[{self.cfg.high_window}:1m])")
                lo = self.prom.query_value(f"max_over_time(({expr})[{self.cfg.low_window}:1m])")
                if hi is not None:
                    view.high[r] = hi
                if lo is not None:
                    view.low[r] = lo
                if r == "cpu":
                    n = self.prom.query_value(f"count_over_time(({expr})[{self.cfg.low_window}:1m])", default=0.0)
                    view.low_coverage = min((n or 0.0) / low_minutes, 1.0)
        except PrometheusError as exc:
            log.warning("utilisation of pool %s unavailable: %s", view.name, exc)
            view.high.clear()
            view.low.clear()

    def _versions_due(self, cluster: ClusterInfo) -> bool:
        now = self.clock()
        if self._versions_at is not None and now - self._versions_at < self.cfg.version_check_seconds:
            return False
        self._versions_at = now
        try:
            self._versions = self.aks.version_info(cluster.location, cluster.kubernetes_version)
        except Exception as exc:
            log.warning("Kubernetes version check failed: %s", exc)
            self._versions = None
            return False
        return True

    def _pending(self, pools: list[PoolView], now: float) -> list[PendingPod]:
        out: list[PendingPod] = []
        for pod in self.k8s.list_pods(field_selector="status.phase=Pending"):
            if pod.spec.node_name:
                continue
            cond = next(
                (c for c in (pod.status.conditions if pod.status else None) or [] if c.type == "PodScheduled"), None
            )
            if cond is None or cond.status != "False" or cond.reason != "Unschedulable":
                continue
            message = cond.message or ""
            if not any(s in message for s in INSUFFICIENT):
                continue  # PVC binding, affinity conflicts...: more nodes would not help
            since = _ts(cond.last_transition_time) or _ts(pod.metadata.creation_timestamp) or now
            req = pod_requests(pod.spec)
            candidates = tuple(
                p.name
                for p in pools
                if p.sample_node is not None
                and accepts(pod.spec, p.sample_node)
                and fits_empty_node(req, p.sample_node)
            )
            out.append(PendingPod(pod.metadata.namespace, pod.metadata.name, now - since, req, message, candidates))
        return out

    def _not_ready(self, nodes: list[Any], now: float) -> list[NodeIssue]:
        out: list[NodeIssue] = []
        for node in nodes:
            ready = _ready_condition(node)
            if ready is not None and ready.status == "True":
                continue
            since = (_ts(ready.last_transition_time) if ready else None) or _ts(node.metadata.creation_timestamp)
            cordoned = bool(node.spec and node.spec.unschedulable)
            out.append(
                NodeIssue(
                    name=node.metadata.name,
                    pool=(node.metadata.labels or {}).get(POOL_LABEL),
                    not_ready_seconds=now - since if since else 0.0,
                    cordoned=cordoned,
                    evictable_pods=evictable(self.k8s.list_pods_on_node(node.metadata.name)),
                )
            )
        return out

    # ---------------------------------------------------------- collect
    def collect(self) -> Snapshot:
        now = self.clock()
        cluster = self.aks.get_cluster()
        nodes = self.k8s.list_nodes()
        views: list[PoolView] = []
        for info in self.aks.list_pools():
            pool_nodes = [n for n in nodes if (n.metadata.labels or {}).get(POOL_LABEL) == info.name]
            view = PoolView(
                info=info,
                managed=info.name in self.cfg.managed_pools,
                nodes=pool_nodes,
                ready_nodes=sum(1 for n in pool_nodes if (c := _ready_condition(n)) and c.status == "True"),
            )
            if view.managed:
                self._utilization(view)
            views.append(view)
        checked = self._versions_due(cluster)
        return Snapshot(
            cluster=cluster,
            pools=views,
            not_ready=self._not_ready(nodes, now),
            pending=self._pending(views, now),
            versions=self._versions,
            versions_checked=checked,
        )
