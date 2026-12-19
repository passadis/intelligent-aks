from unittest.mock import MagicMock

import pytest
from kubernetes import client
from nodepool_builders import NOW, FakeAks, config, node, pod, pool, ts, versions

from agent_shared.metrics import PrometheusError
from node_pool_agent.observe import Collector, evictable, utilization_expr

AGENT_TAINT = [("role", "agent", "NoSchedule")]


class FakeProm:
    """Answers by the PromQL function; records the queries."""

    def __init__(self, high=0.5, low=0.4, count=30.0, fail=False):
        self.values = {"min_over_time": high, "max_over_time": low, "count_over_time": count}
        self.queries: list[str] = []
        self.fail = fail

    def query_value(self, promql, default=None, at=None):
        self.queries.append(promql)
        if self.fail:
            raise PrometheusError("boom")
        return next(v for k, v in self.values.items() if promql.startswith(k))


@pytest.fixture
def k8s():
    m = MagicMock()
    m.list_nodes.return_value = [
        node("aks-workload-1-vmss000000"),
        node("aks-workload-1-vmss000001"),
        node("aks-agent-1-vmss000000", pool="agent", taints=AGENT_TAINT),
    ]
    m.list_pods.return_value = []
    m.list_pods_on_node.return_value = []
    return m


def collector(k8s, aks=None, prom=None, clock=None, **cfg):
    aks = aks or FakeAks(pool(count=2), pool("agent", count=1, min_count=1, max_count=3))
    return Collector(config(**cfg), aks, k8s, prom or FakeProm(), clock=clock or (lambda: NOW))


def test_pools_with_nodes_and_utilization_for_managed_pools_only(k8s):
    prom = FakeProm(high=0.82, low=0.4, count=27.0)
    snap = collector(k8s, prom=prom).collect()
    work, agent = snap.pool("workload"), snap.pool("agent")
    assert [n.metadata.name for n in work.nodes] == ["aks-workload-1-vmss000000", "aks-workload-1-vmss000001"]
    assert work.ready_nodes == 2 and work.managed
    assert work.high == {"cpu": 0.82, "memory": 0.82}
    assert work.low == {"cpu": 0.4, "memory": 0.4}
    assert work.low_coverage == pytest.approx(0.9)
    assert not agent.managed and agent.high == {} and agent.nodes[0].metadata.name == "aks-agent-1-vmss000000"
    assert all("aks-workload-" in q for q in prom.queries)
    assert any(q.startswith("min_over_time(") and "[10m:1m]" in q for q in prom.queries)
    assert any(q.startswith("max_over_time(") and "[30m:1m]" in q for q in prom.queries)


def test_prometheus_failure_leaves_utilization_unknown(k8s):
    snap = collector(k8s, prom=FakeProm(fail=True)).collect()
    assert snap.pool("workload").high == {} and snap.pool("workload").low == {}


def test_utilization_expr_selects_pool_nodes_and_live_pods():
    expr = utilization_expr("workload", "memory")
    assert 'node=~"aks-workload-.*"' in expr
    assert 'resource="memory"' in expr
    assert 'phase=~"Pending|Running"' in expr
    assert "kube_node_status_allocatable" in expr


def test_unschedulable_pods_for_lack_of_resources_with_candidate_pools(k8s):
    k8s.list_pods.return_value = [
        pod("a", since=NOW - 300),
        pod("big", cpu="8"),  # fits no node
        pod("agentish", tolerations=[("role", "Equal", "agent")]),
        pod("pvc", message="0/5 nodes are available: pod has unbound immediate PersistentVolumeClaims."),
        pod("gated", reason="SchedulingGated"),
        pod("bound", node_name="aks-workload-1-vmss000000"),
    ]
    snap = collector(k8s).collect()
    by_name = {p.name: p for p in snap.pending}
    assert set(by_name) == {"a", "big", "agentish"}
    assert by_name["a"].age_seconds == 300 and by_name["a"].candidate_pools == ("workload",)
    assert by_name["big"].candidate_pools == ()
    assert by_name["agentish"].candidate_pools == ("workload", "agent")
    k8s.list_pods.assert_called_with(field_selector="status.phase=Pending")


def test_not_ready_nodes_with_duration_and_evictable_pods(k8s):
    k8s.list_nodes.return_value = [
        node("aks-workload-1-vmss000000"),
        node("aks-workload-1-vmss000001", ready=False, ready_since=NOW - 420, unschedulable=True),
    ]
    ds = client.V1OwnerReference(api_version="apps/v1", kind="DaemonSet", name="ds", uid="u", controller=True)
    k8s.list_pods_on_node.return_value = [pod("p1", phase="Running", node_name="x"), pod("ds", owners=[ds])]
    snap = collector(k8s).collect()
    assert len(snap.not_ready) == 1
    n = snap.not_ready[0]
    assert (n.name, n.pool, n.not_ready_seconds, n.cordoned, n.evictable_pods) == (
        "aks-workload-1-vmss000001",
        "workload",
        420,
        True,
        1,
    )


def test_evictable_skips_daemonsets_mirror_terminating_and_finished():
    ds = client.V1OwnerReference(api_version="apps/v1", kind="DaemonSet", name="ds", uid="u")
    mirror = pod("mirror", phase="Running", node_name="n")
    mirror.metadata.annotations = {"kubernetes.io/config.mirror": "x"}
    terminating = pod("t", phase="Running", node_name="n")
    terminating.metadata.deletion_timestamp = ts(NOW)
    pods = [
        pod("ok", phase="Running", node_name="n"),
        pod("d", owners=[ds]),
        mirror,
        terminating,
        pod("done", phase="Succeeded", node_name="n"),
    ]
    assert evictable(pods) == 1


def test_versions_checked_once_per_interval(k8s):
    aks = FakeAks(pool())
    aks.versions = versions()
    now = [NOW]
    c = collector(k8s, aks=aks, clock=lambda: now[0])
    first = c.collect()
    assert first.versions_checked and first.versions == aks.versions
    now[0] += 300
    second = c.collect()
    assert not second.versions_checked and second.versions == aks.versions  # cached
    now[0] += 86400
    assert c.collect().versions_checked
    assert aks.version_calls == 2


def test_version_check_failure_is_not_fatal(k8s):
    aks = FakeAks(pool())
    aks.version_info = MagicMock(side_effect=RuntimeError("ARM down"))
    snap = collector(k8s, aks=aks).collect()
    assert snap.versions is None and not snap.versions_checked
