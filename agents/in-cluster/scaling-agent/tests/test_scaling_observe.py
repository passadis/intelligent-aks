from datetime import UTC, datetime
from types import SimpleNamespace as N
from unittest.mock import MagicMock

import pytest

from agent_shared.metrics import PrometheusError
from scaling_agent.config import Config
from scaling_agent.observe import Collector, NodeFree, eligible, pods_that_fit

NS = "web-apps"
MI = 1024 * 1024
GI = 1024 * MI


def container(name="app", cpu="100m", mem="256Mi", lim="512Mi"):
    return N(name=name, resources=N(requests={"cpu": cpu, "memory": mem}, limits={"memory": lim}))


def dep(name="web", replicas=3, annotations=None, containers=None, tolerations=None, node_selector=None, labels=None):
    return N(
        metadata=N(name=name, namespace=NS, annotations=annotations or {}),
        spec=N(
            replicas=replicas,
            template=N(
                metadata=N(labels=labels or {"app": name}),
                spec=N(containers=containers or [container()], tolerations=tolerations, node_selector=node_selector),
            ),
        ),
        status=N(ready_replicas=replicas),
    )


def hpa(target="web", min_=2, max_=10, kind="Deployment"):
    return N(
        metadata=N(name=f"{target}-hpa"),
        spec=N(scale_target_ref=N(kind=kind, name=target), min_replicas=min_, max_replicas=max_),
        status=N(current_replicas=3, desired_replicas=4),
    )


def svc(name, selector):
    return N(metadata=N(name=name), spec=N(selector=selector))


def taint(key, value, effect="NoSchedule"):
    return N(key=key, value=value, effect=effect)


def tol(key=None, value=None, operator="Equal", effect=None):
    return N(key=key, value=value, operator=operator, effect=effect)


def k8s_node(name, taints=None, labels=None, ready="True", unschedulable=False):
    return N(
        metadata=N(name=name, labels=labels or {}),
        spec=N(taints=taints, unschedulable=unschedulable),
        status=N(conditions=[N(type="Ready", status=ready)]),
    )


@pytest.fixture
def prom():
    p = MagicMock()
    p.deployment_avg_cpu.return_value = 0.5
    p.deployment_avg_cpu_over.side_effect = lambda ns, name, duration, fn="min": {"min": 0.4, "max": 0.6}[fn]
    p.replica_changes.return_value = 1.0
    p.deployment_container_memory.return_value = {"app": 0.7}
    p.request_rate.return_value = 12.0
    p.request_rate_baseline.return_value = 10.0
    p.query_value.return_value = 42.0
    p.node_allocatable_vs_requested.side_effect = lambda r: {
        "cpu": {"w1": {"allocatable": 4.0, "requested": 3.5}, "sys": {"allocatable": 4.0, "requested": 0.0}},
        "memory": {
            "w1": {"allocatable": 16.0 * GI, "requested": 8.0 * GI},
            "sys": {"allocatable": 16.0 * GI, "requested": 0},
        },
    }[r]
    return p


@pytest.fixture
def k8s():
    m = MagicMock()
    m.list_deployments.return_value = [dep()]
    m.list_hpas.return_value = []
    m.list_services.return_value = [svc("other", {"app": "x"}), svc("web-svc", {"app": "web"})]
    m.list_nodes.return_value = [
        k8s_node("w1"),
        k8s_node("sys", taints=[taint("CriticalAddonsOnly", "true")]),
    ]
    return m


def collect(prom, k8s, **cfg):
    return Collector(Config(**cfg), prom, k8s).collect()


def test_view_from_api_and_prometheus(prom, k8s):
    k8s.list_deployments.return_value = [
        dep(annotations={"agents.io/min-replicas": "3", "agents.io/max-replicas": "6", "agents.io/max-memory": "1Gi"})
    ]
    (v,) = collect(prom, k8s).deployments
    assert (v.replicas, v.ready, v.min_replicas, v.max_replicas, v.max_memory) == (3, 3, 3, 6, "1Gi")
    assert (v.strategy, v.managed, v.service) == ("conservative", True, "web-svc")
    assert (v.cpu_now, v.cpu_min_high_window, v.cpu_max_low_window, v.replica_changes) == (0.5, 0.4, 0.6, 1.0)
    assert (v.request_rate, v.request_baseline) == (12.0, 10.0)
    c = v.containers[0]
    assert (c.mem_request, c.mem_limit, c.cpu_request, c.memory_ratio) == (256 * MI, 512 * MI, 0.1, 0.7)
    assert v.queue_depth is None and v.hpa is None


def test_strategy_selects_windows(prom, k8s):
    k8s.list_deployments.return_value = [dep(annotations={"agents.io/scaling-strategy": "aggressive"})]
    collect(prom, k8s)
    windows = [c.args[2] for c in prom.deployment_avg_cpu_over.call_args_list]
    assert windows == ["5m", "30m"]


def test_hpa_attached_by_target(prom, k8s):
    k8s.list_hpas.return_value = [hpa(min_=3, max_=8), hpa(target="web", kind="StatefulSet")]
    (v,) = collect(prom, k8s).deployments
    assert (v.hpa.name, v.hpa.min_replicas, v.hpa.max_replicas, v.hpa.desired_replicas) == ("web-hpa", 3, 8, 4)


@pytest.mark.parametrize("annotations", [{"agents.io/protected": "true"}, {"agents.io/scaling-strategy": "off"}])
def test_unmanaged_not_measured(prom, k8s, annotations):
    k8s.list_deployments.return_value = [dep(annotations=annotations)]
    (v,) = collect(prom, k8s).deployments
    assert not v.managed and v.cpu_now is None
    prom.deployment_avg_cpu.assert_not_called()


def test_queue_metric_annotation_queried(prom, k8s):
    k8s.list_deployments.return_value = [dep(annotations={"agents.io/queue-metric": "sum(rabbitmq_queue_messages)"})]
    (v,) = collect(prom, k8s).deployments
    assert v.queue_depth == 42.0
    prom.query_value.assert_called_with("sum(rabbitmq_queue_messages)")


def test_bad_queue_metric_does_not_break(prom, k8s):
    k8s.list_deployments.return_value = [dep(annotations={"agents.io/queue-metric": "nope("})]
    prom.query_value.side_effect = PrometheusError("parse error")
    (v,) = collect(prom, k8s).deployments
    assert v.queue_depth is None and v.measured and v.cpu_now == 0.5


def test_prometheus_failure_isolated_per_deployment(prom, k8s):
    k8s.list_deployments.return_value = [dep("a"), dep("b")]
    prom.deployment_avg_cpu.side_effect = [PrometheusError("down"), 0.3]
    a, b = collect(prom, k8s).deployments
    assert (a.measured, b.measured, b.cpu_now) == (False, True, 0.3)


def test_no_service_no_traffic_queries(prom, k8s):
    k8s.list_services.return_value = []
    (v,) = collect(prom, k8s).deployments
    assert v.service is None and v.request_rate is None
    prom.request_rate.assert_not_called()


def test_last_hpa_adjust_from_annotation(prom, k8s):
    k8s.list_deployments.return_value = [dep(annotations={"agents.io/last-action.adjust_hpa": "2027-01-15T08:00:00Z"})]
    (v,) = collect(prom, k8s).deployments
    assert v.last_hpa_adjust == datetime(2027, 1, 15, 8, tzinfo=UTC).timestamp()


# ---------------------------------------------------------------- capacity
def test_pods_that_fit_uses_eligible_nodes_only(prom, k8s):
    """w1 has 0.5 CPU / 8Gi free -> 5 pods of 100m; the tainted system node is not eligible."""
    (v,) = collect(prom, k8s).deployments
    assert v.pods_that_fit == 5


def test_tolerating_pods_also_count_tainted_nodes(prom, k8s):
    k8s.list_deployments.return_value = [dep(tolerations=[tol("CriticalAddonsOnly", operator="Exists")])]
    (v,) = collect(prom, k8s).deployments
    assert v.pods_that_fit == 5 + 40


def test_not_ready_and_cordoned_nodes_excluded(prom, k8s):
    k8s.list_nodes.return_value = [k8s_node("w1", ready="False"), k8s_node("sys", unschedulable=True)]
    (v,) = collect(prom, k8s).deployments
    assert v.pods_that_fit == 0


def test_pods_that_fit_math():
    nodes = [NodeFree("a", cpu=1.0, memory=1 * GI), NodeFree("b", cpu=-0.2, memory=4 * GI)]
    assert pods_that_fit(0.25, 512 * MI, nodes) == 2  # a: min(4, 2); b: no cpu left
    assert pods_that_fit(0.25, 0, nodes) == 4
    assert pods_that_fit(0, 0, nodes) is None


@pytest.mark.parametrize(
    ("taints", "tolerations", "selector", "labels", "ok"),
    [
        ([], [], {}, {}, True),
        ([taint("role", "agent")], [], {}, {}, False),
        ([taint("role", "agent")], [tol("role", "agent")], {}, {}, True),
        ([taint("role", "agent")], [tol("role", "other")], {}, {}, False),
        ([taint("role", "agent")], [tol(operator="Exists")], {}, {}, True),
        ([taint("role", "agent")], [tol("role", "agent", effect="NoExecute")], {}, {}, False),
        ([taint("x", "y", effect="PreferNoSchedule")], [], {}, {}, True),
        ([], [], {"pool": "work"}, {"pool": "work"}, True),
        ([], [], {"pool": "work"}, {"pool": "agent"}, False),
    ],
)
def test_eligible(taints, tolerations, selector, labels, ok):
    node = NodeFree("n", 1, 1, labels=labels, taints=taints)
    assert eligible(node, N(tolerations=tolerations, node_selector=selector)) is ok


# ------------------------------------------------- Pending pod (AgentEvent inbox)
def pending_pod(cpu="200m", mem="1Gi", phase="Pending", node=None, tolerations=None):
    return N(
        metadata=N(name="web-x", namespace=NS),
        spec=N(containers=[container(cpu=cpu, mem=mem)], node_name=node, tolerations=tolerations, node_selector=None),
        status=N(phase=phase),
    )


def test_pod_capacity(prom, k8s):
    k8s.get_pod.return_value = pending_pod()
    k8s.owner_workload.return_value = ("Deployment", "web")
    cap = Collector(Config(), prom, k8s).pod_capacity(NS, "web-x")
    # w1: 0.5 CPU free -> 2 pods of 200m (8Gi free -> 8 by memory); the system node is tainted
    assert (cap.owner, cap.cpu, cap.memory, cap.eligible_nodes, cap.fits) == (("Deployment", "web"), 0.2, GI, 1, 2)


def test_pod_capacity_none_fit(prom, k8s):
    k8s.get_pod.return_value = pending_pod(cpu="1")
    assert Collector(Config(), prom, k8s).pod_capacity(NS, "web-x").fits == 0


@pytest.mark.parametrize("pod", [pending_pod(phase="Running"), pending_pod(node="w1")])
def test_pod_capacity_scheduled_pod(prom, k8s, pod):
    k8s.get_pod.return_value = pod
    assert Collector(Config(), prom, k8s).pod_capacity(NS, "web-x") is None


def test_pod_capacity_gone(prom, k8s):
    from kubernetes.client.exceptions import ApiException

    k8s.get_pod.side_effect = ApiException(status=404)
    assert Collector(Config(), prom, k8s).pod_capacity(NS, "web-x") is None
    k8s.get_pod.side_effect = ApiException(status=500)
    with pytest.raises(ApiException):
        Collector(Config(), prom, k8s).pod_capacity(NS, "web-x")
