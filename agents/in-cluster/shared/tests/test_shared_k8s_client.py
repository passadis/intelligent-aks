from unittest.mock import MagicMock

import pytest
import urllib3
from k8s_builders import NS, deployment, hpa, replicaset
from kubernetes import client
from kubernetes.client.exceptions import ApiException

import agent_shared.k8s_client as kc


@pytest.fixture(autouse=True)
def no_backoff(monkeypatch):
    monkeypatch.setattr(kc.random, "uniform", lambda a, b: 0.0)


@pytest.fixture
def api():
    core, apps, autoscaling, custom = MagicMock(), MagicMock(), MagicMock(), MagicMock()
    return kc.K8sClient(core=core, apps=apps, autoscaling=autoscaling, custom=custom)


# ------------------------------------------------------------------- with_retry
def flaky(*errors, result="ok"):
    calls = {"n": 0}
    errs = list(errors)

    def fn():
        calls["n"] += 1
        if errs:
            raise errs.pop(0)
        return result

    return fn, calls


@pytest.mark.parametrize(
    "error",
    [
        ApiException(status=429),
        ApiException(status=503),
        ApiException(status=0),
        urllib3.exceptions.ProtocolError("reset"),
        ConnectionError("refused"),
        TimeoutError(),
    ],
)
def test_retry_on_transient_errors(error):
    sleeps = []
    fn, calls = flaky(error, error)
    assert kc.with_retry(attempts=5, sleep=sleeps.append)(fn)() == "ok"
    assert calls["n"] == 3 and len(sleeps) == 2


@pytest.mark.parametrize("status", [400, 403, 404, 409, 422])
def test_no_retry_on_client_errors(status):
    fn, calls = flaky(ApiException(status=status))
    with pytest.raises(ApiException):
        kc.with_retry(sleep=lambda s: None)(fn)()
    assert calls["n"] == 1


def test_gives_up_after_attempts():
    fn, calls = flaky(*[ApiException(status=500)] * 10)
    with pytest.raises(ApiException):
        kc.with_retry(attempts=3, sleep=lambda s: None)(fn)()
    assert calls["n"] == 3


def test_backoff_is_exponential_and_capped(monkeypatch):
    bounds = []
    monkeypatch.setattr(kc.random, "uniform", lambda a, b: bounds.append(b) or 0.0)
    fn, _ = flaky(*[ApiException(status=503)] * 6)
    kc.with_retry(attempts=7, base_delay=1, max_delay=10, sleep=lambda s: None)(fn)()
    assert bounds == [1, 2, 4, 8, 10, 10]


def test_label_selector():
    assert kc.label_selector({"b": "2", "a": "1"}) == "a=1,b=2"
    assert kc.label_selector(None) == ""


# ---------------------------------------------------------------------- client
def test_get_deployment_retries(api):
    api.apps.read_namespaced_deployment.side_effect = [ApiException(status=503), deployment()]
    assert api.get_deployment(NS, "web").metadata.name == "web"
    assert api.apps.read_namespaced_deployment.call_count == 2


def test_get_pods_for_deployment_uses_selector(api):
    api.apps.read_namespaced_deployment.return_value = deployment()
    api.core.list_namespaced_pod.return_value = MagicMock(items=["p"])
    assert api.get_pods_for_deployment(NS, "web") == ["p"]
    assert api.core.list_namespaced_pod.call_args.kwargs["label_selector"] == "app=web"


def test_list_pods_cluster_wide_on_node(api):
    api.core.list_pod_for_all_namespaces.return_value = MagicMock(items=[])
    api.list_pods_on_node("n1")
    assert api.core.list_pod_for_all_namespaces.call_args.kwargs["field_selector"] == "spec.nodeName=n1"


def test_delete_pod_tolerates_404(api):
    api.core.delete_namespaced_pod.side_effect = ApiException(status=404)
    assert api.delete_pod(NS, "gone") is False
    api.core.delete_namespaced_pod.side_effect = None
    assert api.delete_pod(NS, "here") is True


def test_evict_pod_body(api):
    api.evict_pod(NS, "web-1", grace_period=15)
    name, ns, body = api.core.create_namespaced_pod_eviction.call_args.args
    assert (name, ns, body.metadata.name, body.delete_options.grace_period_seconds) == ("web-1", NS, "web-1", 15)


def test_replicasets_owned_and_sorted(api):
    dep = deployment(uid="mine")
    api.apps.list_namespaced_replica_set.return_value = MagicMock(
        items=[
            replicaset("r3", revision=3, dep_uid="mine"),
            replicaset("other", revision=9, dep_uid="someone-else"),
            replicaset("r1", revision=1, dep_uid="mine"),
        ]
    )
    assert [rs.metadata.name for rs in api.list_replicasets_for_deployment(NS, dep)] == ["r1", "r3"]


def test_find_hpa_for_deployment(api):
    api.autoscaling.list_namespaced_horizontal_pod_autoscaler.return_value = MagicMock(
        items=[hpa("other", target="other"), hpa("web-hpa", target="web")]
    )
    assert api.find_hpa_for_deployment(NS, "web").metadata.name == "web-hpa"
    assert api.find_hpa_for_deployment(NS, "nope") is None


def test_list_hpas_and_services(api):
    api.autoscaling.list_namespaced_horizontal_pod_autoscaler.return_value = MagicMock(items=[hpa("a", target="a")])
    api.core.list_namespaced_service.return_value = MagicMock(items=["svc"])
    assert [h.metadata.name for h in api.list_hpas(NS)] == ["a"]
    assert api.list_services(NS) == ["svc"]
    api.core.list_namespaced_service.assert_called_once_with(NS)


def test_metrics_api(api):
    api.custom.list_cluster_custom_object.return_value = {"items": [{"metadata": {"name": "n1"}}]}
    assert api.get_node_metrics() == [{"metadata": {"name": "n1"}}]
    api.get_pod_metrics(NS, "p1")
    assert api.custom.get_namespaced_custom_object.call_args.args == ("metrics.k8s.io", "v1beta1", NS, "pods", "p1")


def test_get_events_field_selector(api):
    api.core.list_namespaced_event.return_value = MagicMock(items=[])
    api.get_events(NS, involved_name="web", involved_kind="Deployment")
    assert api.core.list_namespaced_event.call_args.kwargs["field_selector"] == (
        "involvedObject.name=web,involvedObject.kind=Deployment"
    )
    api.core.list_event_for_all_namespaces.return_value = MagicMock(items=[])
    api.get_events()
    assert api.core.list_event_for_all_namespaces.call_args.kwargs["field_selector"] == ""


def test_create_event_body(api):
    ref = kc.object_ref("Deployment", "web", NS, uid="u1")
    api.create_event(NS, ref, "x" * 2000, type_="Warning", reason="R" * 200, component="pod-health-agent")
    ns, body = api.core.create_namespaced_event.call_args.args
    assert ns == NS and isinstance(body, client.CoreV1Event)
    assert body.involved_object.uid == "u1" and body.metadata.generate_name == "web.agent."
    assert len(body.message) == 1024 and len(body.reason) == 128
    assert body.type == "Warning" and body.source.component == "pod-health-agent"
    assert body.first_timestamp.tzinfo is not None


def test_owner_workload_resolves_deployment(api):
    from k8s_builders import pod, replicaset

    api.apps.read_namespaced_replica_set.return_value = replicaset("web-abc12")
    assert api.owner_workload(pod()) == ("Deployment", "web")


def test_owner_workload_other_kinds(api):
    from k8s_builders import owner, pod

    assert api.owner_workload(pod(owners=[owner("StatefulSet", "db")])) == ("StatefulSet", "db")
    assert api.owner_workload(pod(owners=[])) is None
    api.apps.read_namespaced_replica_set.side_effect = ApiException(status=404)
    assert api.owner_workload(pod()) == ("ReplicaSet", "web-abc12")


# ----------------------------------------------------------------- AgentEvents
def test_agent_event_crud(api):
    aev = ("agents.io", "v1alpha1")
    api.create_agent_event("agents", {"x": 1})
    assert api.custom.create_namespaced_custom_object.call_args.args == (*aev, "agents", "agentevents", {"x": 1})

    api.custom.list_namespaced_custom_object.return_value = {"items": [{"a": 1}]}
    assert api.list_agent_events("agents", "l=v") == [{"a": 1}]
    assert api.custom.list_namespaced_custom_object.call_args.kwargs == {"label_selector": "l=v"}
    api.list_agent_events("agents")
    assert api.custom.list_namespaced_custom_object.call_args.kwargs == {}

    api.patch_agent_event_status("agents", "e1", {"phase": "Resolved"})
    assert api.custom.patch_namespaced_custom_object_status.call_args.args == (
        *aev,
        "agents",
        "agentevents",
        "e1",
        {"status": {"phase": "Resolved"}},
    )

    assert api.delete_agent_event("agents", "e1") is True
    api.custom.delete_namespaced_custom_object.side_effect = ApiException(status=404)
    assert api.delete_agent_event("agents", "e1") is False
    api.custom.delete_namespaced_custom_object.side_effect = ApiException(status=403)
    with pytest.raises(ApiException):
        api.delete_agent_event("agents", "e1")


def test_get_agent_event_and_precondition(api):
    api.custom.get_namespaced_custom_object.return_value = {"metadata": {"name": "e1"}}
    assert api.get_agent_event("agents", "e1") == {"metadata": {"name": "e1"}}
    api.custom.get_namespaced_custom_object.side_effect = ApiException(status=404)
    assert api.get_agent_event("agents", "e1") is None

    api.patch_agent_event_status("agents", "e1", {"phase": "Approved"}, resource_version="42")
    assert api.custom.patch_namespaced_custom_object_status.call_args.args[-1] == {
        "status": {"phase": "Approved"},
        "metadata": {"resourceVersion": "42"},
    }


def test_cert_manager_certificates(api):
    cm = ("cert-manager.io", "v1")
    api.get_certificate("web-apps", "store-tls")
    assert api.custom.get_namespaced_custom_object.call_args.args == (*cm, "web-apps", "certificates", "store-tls")
    api.custom.list_namespaced_custom_object.return_value = {"items": [{"a": 1}]}
    api.custom.list_cluster_custom_object.return_value = {"items": [{"b": 2}]}
    assert api.list_certificates("web-apps") == [{"a": 1}]
    assert api.list_certificates() == [{"b": 2}]
    api.patch_certificate_status("web-apps", "store-tls", {"conditions": []}, "7")
    assert api.custom.patch_namespaced_custom_object_status.call_args.args == (
        *cm,
        "web-apps",
        "certificates",
        "store-tls",
        {"status": {"conditions": []}, "metadata": {"resourceVersion": "7"}},
    )
    # a conflict is not retried: the caller re-reads the Certificate
    api.custom.patch_namespaced_custom_object_status.side_effect = ApiException(status=409)
    with pytest.raises(ApiException):
        api.patch_certificate_status("web-apps", "store-tls", {}, "7")
    assert api.custom.patch_namespaced_custom_object_status.call_count == 2
