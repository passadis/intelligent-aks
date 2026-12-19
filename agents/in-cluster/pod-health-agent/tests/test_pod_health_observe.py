from types import SimpleNamespace as NS_
from unittest.mock import MagicMock

import pytest
from kubernetes.client.exceptions import ApiException

from pod_health_agent.config import Config
from pod_health_agent.observe import Collector, ContainerRef

NS = "web-apps"
NOW = 1_800_000_000.0


def row(value=1, **labels):
    return {"metric": labels, "value": [NOW, str(value)]}


class FakeProm:
    """Answers queries by the first matching substring; records every query."""

    def __init__(self, answers=None, pressure=None, cordoned=()):
        self.answers = answers or {}
        self.pressure = pressure or {}
        self.cordoned = cordoned
        self.queries = []

    def query(self, q):
        self.queries.append(q)
        for needle, rows in self.answers.items():
            if needle in q:
                return rows
        return []

    def query_by(self, q, label):
        self.queries.append(q)
        return dict.fromkeys(self.cordoned, 1.0)

    def node_conditions(self):
        return self.pressure


def k8s_pod(container="app", reason="Error", exit_code=1, scheduled=None):
    cs = NS_(name=container, last_state=NS_(terminated=NS_(reason=reason, exit_code=exit_code)))
    conditions = [] if scheduled is None else [NS_(type="PodScheduled", status="False", **scheduled)]
    return NS_(status=NS_(container_statuses=[cs], conditions=conditions), metadata=NS_(namespace=NS))


def k8s_deployment(req="128Mi", lim="256Mi", annotations=None):
    c = NS_(name="app", resources=NS_(requests={"memory": req}, limits={"memory": lim}))
    return NS_(spec=NS_(template=NS_(spec=NS_(containers=[c]))), metadata=NS_(annotations=annotations))


@pytest.fixture
def k8s():
    m = MagicMock()
    m.owner_workload.return_value = ("Deployment", "web")
    return m


def collector(prom, k8s, **cfg):
    return Collector(Config(**cfg), prom, k8s, clock=lambda: NOW)


def test_nothing_wrong_means_no_api_calls(k8s):
    snap = collector(FakeProm(), k8s).collect()
    assert all(v == 0 for v in snap.counts().values())
    k8s.get_pod.assert_not_called()


def test_queries_are_scoped_to_watched_namespaces(k8s):
    prom = FakeProm()
    collector(prom, k8s, watched_namespaces=("web-apps", "shop")).collect()
    scoped = [q for q in prom.queries if "kube_pod" in q]
    assert scoped and all('namespace=~"web-apps|shop"' in q for q in scoped)


def test_crashloop_enriched_from_api(k8s):
    prom = FakeProm(
        {
            "CrashLoopBackOff": [row(namespace=NS, pod="web-1", container="app")],
            "kube_pod_container_status_restarts_total{": [row(7, namespace=NS, pod="web-1", container="app")],
        }
    )
    k8s.get_pod.return_value = k8s_pod(reason="Error", exit_code=2)
    (c,) = collector(prom, k8s).collect().crashloops
    assert (c.ref, c.restarts, c.last_reason, c.exit_code) == (ContainerRef(NS, "web-1", "app"), 7, "Error", 2)
    assert (c.owner_kind, c.owner_name) == ("Deployment", "web")


def test_crashloop_pod_already_gone_is_skipped(k8s):
    prom = FakeProm({"CrashLoopBackOff": [row(namespace=NS, pod="gone", container="app")]})
    k8s.get_pod.side_effect = ApiException(status=404)
    assert collector(prom, k8s).collect().crashloops == []


def test_api_errors_other_than_404_propagate(k8s):
    prom = FakeProm({"CrashLoopBackOff": [row(namespace=NS, pod="p", container="app")]})
    k8s.get_pod.side_effect = ApiException(status=500)
    with pytest.raises(ApiException):
        collector(prom, k8s).collect()


def test_oom_reads_owner_resources_and_max_annotation(k8s):
    prom = FakeProm({"OOMKilled": [row(namespace=NS, pod="web-1", container="app")]})
    k8s.get_pod.return_value = k8s_pod()
    k8s.get_deployment.return_value = k8s_deployment(annotations={"agents.io/max-memory": "1Gi"})
    (o,) = collector(prom, k8s).collect().ooms
    assert (o.mem_request, o.mem_limit, o.max_memory, o.owner_name) == ("128Mi", "256Mi", "1Gi", "web")
    assert any("increase(kube_pod_container_status_restarts_total[15m]) > 0" in q for q in prom.queries)


def test_oom_default_max_memory(k8s):
    prom = FakeProm({"OOMKilled": [row(namespace=NS, pod="web-1", container="app")]})
    k8s.get_pod.return_value = k8s_pod()
    k8s.get_deployment.return_value = k8s_deployment()
    assert collector(prom, k8s, default_max_memory="3Gi").collect().ooms[0].max_memory == "3Gi"


def test_oom_non_deployment_owner_skips_deployment_lookup(k8s):
    prom = FakeProm({"OOMKilled": [row(namespace=NS, pod="db-0", container="db")]})
    k8s.get_pod.return_value = k8s_pod()
    k8s.owner_workload.return_value = ("StatefulSet", "documentdb")
    (o,) = collector(prom, k8s).collect().ooms
    assert o.owner_kind == "StatefulSet" and o.mem_limit is None
    k8s.get_deployment.assert_not_called()


def test_high_restarts_excludes_crashlooping_containers(k8s):
    prom = FakeProm(
        {
            "CrashLoopBackOff": [row(namespace=NS, pod="a", container="app")],
            "> 3": [row(5, namespace=NS, pod="a", container="app"), row(4, namespace=NS, pod="b", container="app")],
        }
    )
    k8s.get_pod.return_value = k8s_pod()
    snap = collector(prom, k8s).collect()
    assert [h.ref.pod for h in snap.high_restarts] == ["b"]
    assert any("> 3) and on (namespace, pod) kube_pod_info" in q for q in prom.queries)


def test_pending_age_and_scheduler_message(k8s):
    prom = FakeProm(
        {
            'phase="Pending"': [row(namespace=NS, pod="old"), row(namespace=NS, pod="new")],
            "kube_pod_created": [row(NOW - 400, namespace=NS, pod="old"), row(NOW - 30, namespace=NS, pod="new")],
        }
    )
    k8s.get_pod.return_value = k8s_pod(scheduled={"reason": "Unschedulable", "message": "0/5 Insufficient memory"})
    pending = {p.pod: p for p in collector(prom, k8s).collect().pending}
    assert pending["old"].age_seconds == 400 and pending["old"].unschedulable
    assert pending["old"].insufficient_resources
    assert pending["new"].age_seconds == 30 and pending["new"].message == ""
    k8s.get_pod.assert_called_once_with(NS, "old")  # young pods are not looked up


def test_not_ready_and_node_pressure(k8s):
    prom = FakeProm(
        {"kube_pod_status_ready": [row(namespace=NS, pod="p")]},
        pressure={"n2": ["DiskPressure", "MemoryPressure"], "n1": ["PIDPressure"]},
        cordoned=["n2"],
    )
    snap = collector(prom, k8s).collect()
    assert [(p.namespace, p.pod) for p in snap.not_ready] == [(NS, "p")]
    assert [(n.node, n.conditions, n.cordoned) for n in snap.node_pressure] == [
        ("n1", ["PIDPressure"], False),
        ("n2", ["DiskPressure", "MemoryPressure"], True),
    ]
