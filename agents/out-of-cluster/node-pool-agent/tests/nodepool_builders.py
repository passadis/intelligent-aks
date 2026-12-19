"""Builders and fakes for the Node Pool Agent tests (kubernetes-client models, a fake ARM adapter)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from kubernetes import client

from node_pool_agent.aks import ClusterInfo, PoolInfo, VersionInfo
from node_pool_agent.config import Config
from node_pool_agent.observe import NodeIssue, PendingPod, PoolView, Snapshot
from node_pool_agent.scheduling import Requests

NOW = 1_800_000_000.0
POOL_LABEL = "kubernetes.azure.com/agentpool"


def ts(epoch: float) -> datetime:
    return datetime.fromtimestamp(epoch, UTC)


def node(
    name: str = "aks-workload-1234-vmss000000",
    pool: str = "workload",
    ready: bool = True,
    unschedulable: bool = False,
    cpu: str = "3860m",
    mem: str = "13Gi",
    taints: list[tuple[str, str, str]] | None = None,
    labels: dict[str, str] | None = None,
    ready_since: float = NOW - 3600,
) -> client.V1Node:
    return client.V1Node(
        metadata=client.V1ObjectMeta(
            name=name,
            uid=f"uid-{name}",
            labels={POOL_LABEL: pool, **(labels or {})},
            creation_timestamp=ts(NOW - 86400),
        ),
        spec=client.V1NodeSpec(
            unschedulable=unschedulable,
            taints=[client.V1Taint(key=k, value=v, effect=e) for k, v, e in taints or []],
        ),
        status=client.V1NodeStatus(
            allocatable={"cpu": cpu, "memory": mem, "pods": "110"},
            conditions=[
                client.V1NodeCondition(
                    type="Ready", status="True" if ready else "Unknown", last_transition_time=ts(ready_since)
                )
            ],
        ),
    )


def pod(
    name: str = "web-abc-12345",
    ns: str = "web-apps",
    cpu: str = "500m",
    mem: str = "512Mi",
    node_selector: dict[str, str] | None = None,
    tolerations: list[tuple[str, str, str]] | None = None,
    phase: str = "Pending",
    node_name: str | None = None,
    message: str = "0/5 nodes are available: 2 Insufficient cpu, 3 node(s) had untolerated taint.",
    reason: str = "Unschedulable",
    since: float = NOW - 600,
    owners: list[client.V1OwnerReference] | None = None,
    init: tuple[str, str] | None = None,
) -> client.V1Pod:
    containers = [
        client.V1Container(name="app", resources=client.V1ResourceRequirements(requests={"cpu": cpu, "memory": mem}))
    ]
    init_containers = (
        [
            client.V1Container(
                name="init", resources=client.V1ResourceRequirements(requests={"cpu": init[0], "memory": init[1]})
            )
        ]
        if init
        else None
    )
    conditions = (
        [
            client.V1PodCondition(
                type="PodScheduled", status="False", reason=reason, message=message, last_transition_time=ts(since)
            )
        ]
        if phase == "Pending" and not node_name
        else []
    )
    return client.V1Pod(
        metadata=client.V1ObjectMeta(
            name=name, namespace=ns, uid=f"uid-{name}", owner_references=owners, creation_timestamp=ts(since)
        ),
        spec=client.V1PodSpec(
            containers=containers,
            init_containers=init_containers,
            node_selector=node_selector,
            node_name=node_name,
            tolerations=[
                client.V1Toleration(key=k, operator=op, value=v or None, effect="NoSchedule")
                for k, op, v in tolerations or []
            ],
        ),
        status=client.V1PodStatus(phase=phase, conditions=conditions),
    )


def pool(
    name: str = "workload",
    count: int = 3,
    min_count: int | None = 2,
    max_count: int | None = 8,
    autoscaling: bool = True,
    mode: str = "User",
    state: str = "Succeeded",
) -> PoolInfo:
    return PoolInfo(
        name=name,
        mode=mode,
        count=count,
        min_count=min_count,
        max_count=max_count,
        autoscaling=autoscaling,
        vm_size="Standard_D4s_v5",
        orchestrator_version="1.37.2",
        provisioning_state=state,
        power_state="Running",
    )


def view(info: PoolInfo | None = None, managed: bool = True, nodes=None, high=None, low=None, coverage=1.0) -> PoolView:
    info = info or pool()
    return PoolView(
        info=info,
        managed=managed,
        nodes=nodes if nodes is not None else [node(pool=info.name)],
        ready_nodes=info.count,
        high=dict(high or {}),
        low=dict(low or {}),
        low_coverage=coverage,
    )


def pending(name="web-abc-12345", ns="web-apps", age=600.0, pools=("workload",)) -> PendingPod:
    return PendingPod(
        ns, name, age, Requests(0.5, 512 * 2**20), "0/5 nodes are available: 2 Insufficient cpu.", tuple(pools)
    )


CLUSTER = ClusterInfo(
    name="aks-test", location="swedencentral", kubernetes_version="1.37.2", provisioning_state="Succeeded"
)


def snapshot(pools=None, not_ready=None, pending_pods=None, versions=None, checked=False) -> Snapshot:
    return Snapshot(
        cluster=CLUSTER,
        pools=list(pools if pools is not None else [view()]),
        not_ready=list(not_ready or []),
        pending=list(pending_pods or []),
        versions=versions,
        versions_checked=checked,
    )


def issue(name="aks-workload-1234-vmss000001", pool_="workload", seconds=600.0, cordoned=False, pods=4) -> NodeIssue:
    return NodeIssue(name, pool_, seconds, cordoned, pods)


def versions(cur=(1, 35), latest=(1, 37), next_version: str | None = "1.36.4") -> VersionInfo:
    return VersionInfo(cluster_minor=cur, latest_minor=latest, behind=latest[1] - cur[1], next_version=next_version)


def config(**kw: Any) -> Config:
    return Config(subscription_id="sub", resource_group="rg", cluster_name="aks-test", **kw)


class FakeAks:
    """In-memory AksClient: pools by name; records writes."""

    def __init__(self, *pools: PoolInfo, cluster: ClusterInfo = CLUSTER) -> None:
        self.cluster = cluster.name
        self._cluster = cluster
        self.pools = {p.name: p for p in pools or (pool(),)}
        self.updates: list[tuple[str, int | None, int]] = []
        self.upgrades: list[str] = []
        self.versions: VersionInfo | None = None
        self.version_calls = 0
        self.fail: Exception | None = None

    def get_cluster(self) -> ClusterInfo:
        return self._cluster

    def list_pools(self) -> list[PoolInfo]:
        return list(self.pools.values())

    def get_pool(self, name: str) -> PoolInfo:
        return self.pools[name]

    def version_info(self, location: str, current: str) -> VersionInfo | None:
        self.version_calls += 1
        return self.versions

    def set_autoscaler_range(self, name: str, min_count: int | None, max_count: int) -> dict[str, Any]:
        if self.fail:
            raise self.fail
        p = self.pools[name]
        before = {"min_count": p.min_count, "max_count": p.max_count, "count": p.count}
        self.updates.append((name, min_count, max_count))
        self.pools[name] = PoolInfo(**{**p.__dict__, "max_count": max_count, "min_count": min_count or p.min_count})
        return {
            "before": before,
            "min_count": min_count or p.min_count,
            "max_count": max_count,
            "provisioning_state": "Succeeded",
        }

    def start_upgrade(self, version: str) -> dict[str, Any]:
        self.upgrades.append(version)
        return {
            "from_version": self._cluster.kubernetes_version,
            "to_version": version,
            "provisioning_state": "Upgrading",
        }
