from unittest.mock import MagicMock

import pytest
from k8s_builders import NS, container, deployment, hpa, node, owner, pod, replicaset
from kubernetes import client
from kubernetes.client.exceptions import ApiException
from prometheus_client import REGISTRY

import agent_shared.actions as act
from shared_contracts.actions import ActionType
from shared_contracts.events import ActionEvent, ActionOutcome, ResourceRef

LAST = "agents.io/last-action."


def only_event(sink) -> ActionEvent:
    assert len(sink.events) == 1
    return sink.events[0]


def k8s_event(k8s):
    """(namespace, regarding, message, type_, reason) of the single emitted K8s Event."""
    assert k8s.create_event.call_count == 1
    c = k8s.create_event.call_args
    return c.args[0], c.args[1], c.args[2], c.kwargs["type_"], c.kwargs["reason"]


# =================================================================== pipeline
def test_success_publishes_action_event_and_k8s_event(executor, k8s, sink):
    k8s.get_deployment.return_value = deployment()
    r = executor.scale_deployment(NS, "web", 5, reason="cpu 90%")

    assert r.success and r.outcome is ActionOutcome.SUCCEEDED
    ev = only_event(sink)
    assert ev.result is ActionOutcome.SUCCEEDED and ev.action_type == "scale_deployment"
    assert ev.source_agent == "test-agent"
    assert ev.target_resource == ResourceRef(
        kind="Deployment", name="web", namespace=NS, uid="dep-uid", api_version="apps/v1"
    )
    assert ev.rollback_info == r.rollback_info
    ns, regarding, msg, type_, reason = k8s_event(k8s)
    assert (ns, regarding.kind, regarding.name, type_) == (NS, "Deployment", "web", "Normal")
    assert reason == "AgentScaleDeploymentSucceeded"
    assert "[test-agent] scale_deployment succeeded" in msg and "cpu 90%" in msg


def test_blocked_action_is_logged_and_warned(executor, k8s, sink):
    k8s.get_deployment.return_value = deployment(annotations={"agents.io/protected": "true"})
    r = executor.scale_deployment(NS, "web", 5)

    assert not r.success and r.outcome is ActionOutcome.BLOCKED
    assert "protected" in r.guardrail_violations[0]
    k8s.patch_deployment.assert_not_called()
    assert only_event(sink).guardrail_violations == r.guardrail_violations
    *_, type_, reason = k8s_event(k8s)
    assert (type_, reason) == ("Warning", "AgentScaleDeploymentBlocked")


def test_failure_is_reported_and_not_put_in_cooldown(executor, k8s, sink):
    k8s.get_deployment.return_value = deployment()
    k8s.patch_deployment.side_effect = ApiException(status=409, reason="Conflict")
    r = executor.scale_deployment(NS, "web", 5)
    assert r.outcome is ActionOutcome.FAILED and r.details["error"].startswith("409 Conflict")
    assert k8s_event(k8s)[3] == "Warning"

    k8s.patch_deployment.side_effect = None
    assert executor.scale_deployment(NS, "web", 5).outcome is ActionOutcome.SUCCEEDED  # no cooldown after failure


def test_unexpected_exception_still_produces_action_event(executor, k8s, sink):
    k8s.get_deployment.return_value = deployment()
    k8s.patch_deployment.side_effect = RuntimeError("boom")
    r = executor.scale_deployment(NS, "web", 5)
    assert r.outcome is ActionOutcome.FAILED and r.details["error"] == "boom"
    assert only_event(sink).result is ActionOutcome.FAILED


def test_dry_run_changes_nothing(k8s, sink, tracker):
    ex = act.ActionExecutor("dry", k8s=k8s, guardrails=act.Guardrails(tracker=tracker), sink=sink, dry_run=True)
    k8s.get_deployment.return_value = deployment()
    r = ex.scale_deployment(NS, "web", 5)
    assert r.outcome is ActionOutcome.DRY_RUN and not r.success
    k8s.patch_deployment.assert_not_called()
    assert only_event(sink).result is ActionOutcome.DRY_RUN


def test_dry_run_from_env(k8s, sink, monkeypatch):
    monkeypatch.setenv("AGENT_DRY_RUN", "true")
    assert act.ActionExecutor("x", k8s=k8s, sink=sink).dry_run is True
    monkeypatch.setenv("AGENT_DRY_RUN", "0")
    assert act.ActionExecutor("x", k8s=k8s, sink=sink).dry_run is False


def test_major_action_goes_to_pending_approval(executor, sink):
    execute = MagicMock()
    ref = ResourceRef(kind="PersistentVolumeClaim", name="data", namespace=NS)
    r = executor._run(ActionType.DELETE_PVC, ref, execute)
    assert r.outcome is ActionOutcome.PENDING_APPROVAL and r.requires_approval
    execute.assert_not_called()
    assert only_event(sink).result is ActionOutcome.PENDING_APPROVAL


def test_k8s_event_failure_does_not_fail_the_action(executor, k8s, sink):
    k8s.get_deployment.return_value = deployment()
    k8s.create_event.side_effect = ApiException(status=403, reason="Forbidden")
    assert executor.scale_deployment(NS, "web", 5).success


def test_sink_failure_is_isolated_by_multisink():
    good, bad = MagicMock(), MagicMock()
    bad.publish.side_effect = RuntimeError("down")
    act.MultiSink(bad, good).publish("ev")
    good.publish.assert_called_once_with("ev")


def test_log_sink_writes_json(caplog):
    caplog.set_level("INFO", logger="agents.events")
    ev = ActionEvent(
        source_agent="a",
        action_type="restart_pod",
        target_resource=ResourceRef(kind="Pod", name="p", namespace=NS),
        result=ActionOutcome.SUCCEEDED,
    )
    act.LogEventSink().publish(ev)
    assert '"kind":"action"' in caplog.records[0].getMessage()


def test_prometheus_counters(executor, k8s):
    labels = {"agent": "test-agent", "action": "scale_deployment", "outcome": "blocked"}
    before = REGISTRY.get_sample_value("agents_actions_total", labels) or 0
    blocks = (
        REGISTRY.get_sample_value(
            "agents_guardrail_blocks_total", {"agent": "test-agent", "action": "scale_deployment"}
        )
        or 0
    )
    k8s.get_deployment.return_value = deployment(annotations={"agents.io/protected": "true"})
    executor.scale_deployment(NS, "web", 5)
    assert REGISTRY.get_sample_value("agents_actions_total", labels) == before + 1
    assert (
        REGISTRY.get_sample_value(
            "agents_guardrail_blocks_total", {"agent": "test-agent", "action": "scale_deployment"}
        )
        == blocks + 1
    )


# ================================================================= restart_pod
@pytest.fixture
def pod_world(k8s):
    k8s.get_pod.return_value = pod()
    k8s.apps.read_namespaced_replica_set.return_value = replicaset()
    k8s.get_deployment.return_value = deployment(ready=3)
    k8s.delete_pod.return_value = True
    return k8s


def test_restart_pod(executor, pod_world, sink):
    r = executor.restart_pod(NS, "web-abc12-xyz01", reason="CrashLoopBackOff")
    assert r.success
    pod_world.delete_pod.assert_called_once_with(NS, "web-abc12-xyz01")
    assert r.details["owner_deployment"] == "web"
    assert r.rollback_info == {
        "reversible": False,
        "note": "pod is recreated by its controller",
        "owner_deployment": "web",
    }
    assert only_event(sink).target_resource.kind == "Pod"


def test_restart_pod_cooldown(executor, pod_world, clock):
    assert executor.restart_pod(NS, "web-abc12-xyz01").success
    r = executor.restart_pod(NS, "web-abc12-xyz01")
    assert r.outcome is ActionOutcome.BLOCKED and "cooldown" in r.guardrail_violations[0]
    clock[0] += 301
    assert executor.restart_pod(NS, "web-abc12-xyz01").success


def test_restart_pod_protected_via_owner_deployment(executor, pod_world):
    pod_world.get_deployment.return_value = deployment(annotations={"agents.io/protected": "true"})
    assert executor.restart_pod(NS, "web-abc12-xyz01").outcome is ActionOutcome.BLOCKED
    pod_world.delete_pod.assert_not_called()


def test_restart_bare_pod_blocked(executor, k8s):
    k8s.get_pod.return_value = pod(owners=[])
    r = executor.restart_pod(NS, "web-abc12-xyz01")
    assert r.outcome is ActionOutcome.BLOCKED and "no controller" in r.guardrail_violations[0]


def test_restart_last_ready_replica_blocked(executor, pod_world):
    pod_world.get_deployment.return_value = deployment(ready=1)
    assert executor.restart_pod(NS, "web-abc12-xyz01").outcome is ActionOutcome.BLOCKED


def test_restart_unready_pod_allowed_even_with_one_ready_replica(executor, pod_world):
    pod_world.get_pod.return_value = pod(ready=False)
    pod_world.get_deployment.return_value = deployment(ready=1)
    assert executor.restart_pod(NS, "web-abc12-xyz01").success


def test_restart_statefulset_pod(executor, k8s):
    k8s.get_pod.return_value = pod(owners=[owner("StatefulSet", "db")])
    k8s.delete_pod.return_value = True
    r = executor.restart_pod(NS, "db-0")
    assert r.success and r.details["owner_deployment"] is None


# ============================================================ scale_deployment
def test_scale_deployment_patch_and_rollback(executor, k8s):
    k8s.get_deployment.return_value = deployment(replicas=3)
    r = executor.scale_deployment(NS, "web", 5)
    ns, name, body = k8s.patch_deployment.call_args.args
    assert (ns, name, body["spec"]) == (NS, "web", {"replicas": 5})
    assert f"{LAST}scale_deployment" in body["metadata"]["annotations"]
    assert r.details == {"from_replicas": 3, "to_replicas": 5}
    assert r.rollback_info == {"action": "scale_deployment", "namespace": NS, "deployment": "web", "replicas": 3}


def test_scale_deployment_refuses_hpa_managed(executor, k8s):
    k8s.get_deployment.return_value = deployment()
    k8s.find_hpa_for_deployment.return_value = hpa()
    r = executor.scale_deployment(NS, "web", 5)
    assert r.outcome is ActionOutcome.BLOCKED and "HPA" in r.guardrail_violations[0]


@pytest.mark.parametrize("replicas", [1, 7])
def test_scale_deployment_respects_annotations(executor, k8s, replicas):
    k8s.get_deployment.return_value = deployment(
        annotations={"agents.io/min-replicas": "2", "agents.io/max-replicas": "6"}
    )
    assert executor.scale_deployment(NS, "web", replicas).outcome is ActionOutcome.BLOCKED


def test_scale_cooldown_from_annotation(executor, k8s, clock):
    from datetime import UTC, datetime

    recent = datetime.fromtimestamp(clock[0] - 30, UTC).isoformat()
    k8s.get_deployment.return_value = deployment(annotations={f"{LAST}scale_deployment": recent})
    assert executor.scale_deployment(NS, "web", 5).outcome is ActionOutcome.BLOCKED


# ================================================================== adjust_hpa
def test_adjust_hpa(executor, k8s):
    k8s.get_deployment.return_value = deployment()
    k8s.find_hpa_for_deployment.return_value = hpa(min_=2, max_=10)
    r = executor.adjust_hpa(NS, "web", min_replicas=3, max_replicas=12)
    k8s.patch_hpa.assert_called_once_with(NS, "web", {"spec": {"minReplicas": 3, "maxReplicas": 12}})
    assert r.success and r.details["to"] == {"min": 3, "max": 12}
    assert r.rollback_info["min_replicas"] == 2 and r.rollback_info["max_replicas"] == 10


def test_adjust_hpa_keeps_unspecified_bound(executor, k8s):
    k8s.get_deployment.return_value = deployment()
    k8s.find_hpa_for_deployment.return_value = hpa(min_=2, max_=10)
    executor.adjust_hpa(NS, "web", max_replicas=14)
    assert k8s.patch_hpa.call_args.args[2] == {"spec": {"minReplicas": 2, "maxReplicas": 14}}


def test_adjust_hpa_above_annotation_max_blocked(executor, k8s):
    k8s.get_deployment.return_value = deployment(annotations={"agents.io/max-replicas": "10"})
    k8s.find_hpa_for_deployment.return_value = hpa()
    assert executor.adjust_hpa(NS, "web", max_replicas=11).outcome is ActionOutcome.BLOCKED
    k8s.patch_hpa.assert_not_called()


def test_adjust_hpa_without_hpa_fails(executor, k8s):
    k8s.get_deployment.return_value = deployment()
    r = executor.adjust_hpa(NS, "web", max_replicas=5)
    assert r.outcome is ActionOutcome.FAILED and "no HPA" in r.details["error"]


# ============================================================= patch_resources
def test_patch_resources(executor, k8s):
    k8s.get_deployment.return_value = deployment()
    k8s.list_nodes.return_value = [node()]
    r = executor.patch_resources(NS, "web", "app", mem_request="160Mi", mem_limit="320Mi")
    body = k8s.patch_deployment.call_args.args[2]
    assert body["spec"]["template"]["spec"]["containers"] == [
        {"name": "app", "resources": {"requests": {"memory": "160Mi"}, "limits": {"memory": "320Mi"}}}
    ]
    assert f"{LAST}patch_resources" in body["metadata"]["annotations"]
    assert r.rollback_info == {
        "action": "patch_resources",
        "namespace": NS,
        "deployment": "web",
        "container": "app",
        "cpu_request": "100m",
        "mem_request": "128Mi",
        "cpu_limit": "500m",
        "mem_limit": "256Mi",
    }


def test_patch_resources_request_above_limit_fails(executor, k8s):
    k8s.get_deployment.return_value = deployment(containers=[container(req={"cpu": "400m"}, lim={"cpu": "500m"})])
    r = executor.patch_resources(NS, "web", "app", cpu_request="600m")  # limit stays 500m
    assert r.outcome is ActionOutcome.FAILED and "exceed limit" in r.details["error"]
    k8s.patch_deployment.assert_not_called()


def test_patch_resources_more_than_double_blocked(executor, k8s):
    k8s.get_deployment.return_value = deployment()
    r = executor.patch_resources(NS, "web", "app", mem_request="512Mi", mem_limit="1Gi")
    assert r.outcome is ActionOutcome.BLOCKED and "grow" in r.guardrail_violations[0]


def test_patch_resources_larger_than_any_node_blocked(executor, k8s):
    k8s.get_deployment.return_value = deployment(containers=[container(req={"memory": "1Gi"}, lim={"memory": "2Gi"})])
    k8s.list_nodes.return_value = [node(mem="1500Mi")]
    r = executor.patch_resources(NS, "web", "app", mem_request="1600Mi", mem_limit="2Gi")
    assert r.outcome is ActionOutcome.BLOCKED and "allocatable" in r.guardrail_violations[0]


def test_patch_resources_unknown_container(executor, k8s):
    k8s.get_deployment.return_value = deployment()
    r = executor.patch_resources(NS, "web", "sidecar", mem_request="1Gi")
    assert r.outcome is ActionOutcome.FAILED and "not found" in r.details["error"]


# ========================================================= rollback_deployment
@pytest.fixture
def history(k8s):
    k8s.get_deployment.return_value = deployment(revision=3)
    k8s.list_replicasets_for_deployment.return_value = [
        replicaset("web-r1", revision=1, image="img:1", hash_="h1"),
        replicaset("web-r2", revision=2, image="img:2", hash_="h2"),
        replicaset("web-r3", revision=3, image="img:3", hash_="h3"),
    ]
    return k8s


def test_rollback_to_previous_revision(executor, history):
    r = executor.rollback_deployment(NS, "web")
    assert r.success and r.details["from_revision"] == 3 and r.details["to_revision"] == 2
    assert r.details["images"] == ["img:2"]
    json_patch = history.patch_deployment.call_args_list[0].args[2]
    assert json_patch[0]["op"] == "replace" and json_patch[0]["path"] == "/spec/template"
    assert json_patch[0]["value"]["metadata"]["labels"] == {"app": "web"}  # pod-template-hash stripped
    assert json_patch[0]["value"]["spec"]["containers"][0]["image"] == "img:2"
    annotation_patch = history.patch_deployment.call_args_list[1].args[2]
    assert f"{LAST}rollback_deployment" in annotation_patch["metadata"]["annotations"]
    assert r.rollback_info == {"action": "rollback_deployment", "namespace": NS, "deployment": "web", "revision": 3}


def test_rollback_to_explicit_revision(executor, history):
    assert executor.rollback_deployment(NS, "web", revision=1).details["images"] == ["img:1"]


@pytest.mark.parametrize(("revision", "error"), [(3, "already the current"), (9, "not found")])
def test_rollback_bad_revision(executor, history, revision, error):
    r = executor.rollback_deployment(NS, "web", revision=revision)
    assert r.outcome is ActionOutcome.FAILED and error in r.details["error"]
    history.patch_deployment.assert_not_called()


def test_rollback_without_history(executor, k8s):
    k8s.get_deployment.return_value = deployment(revision=1)
    k8s.list_replicasets_for_deployment.return_value = [replicaset(revision=1)]
    r = executor.rollback_deployment(NS, "web")
    assert r.outcome is ActionOutcome.FAILED and "no previous revision" in r.details["error"]


def test_rollback_protected(executor, history):
    history.get_deployment.return_value = deployment(annotations={"agents.io/protected": "true"})
    assert executor.rollback_deployment(NS, "web").outcome is ActionOutcome.BLOCKED


# ================================================================ cordon/drain
def workload_nodes(n, cordoned=()):
    return [node(f"aks-workload-{i}", unschedulable=i in cordoned) for i in range(n)] + [
        node("aks-system-0", pool="system"),
        node("aks-system-1", pool="system"),
    ]


def test_cordon_node(executor, k8s):
    k8s.list_nodes.return_value = workload_nodes(3)
    k8s.get_node.return_value = workload_nodes(3)[0]
    r = executor.cordon_node("aks-workload-0", reason="MemoryPressure")
    k8s.patch_node.assert_called_once_with("aks-workload-0", {"spec": {"unschedulable": True}})
    assert r.success and r.rollback_info == {"action": "uncordon_node", "node": "aks-workload-0"}
    ns, regarding, *_ = k8s_event(k8s)
    assert regarding.kind == "Node" and regarding.namespace is None and ns == "default"


def test_cordon_blast_radius_is_per_pool(executor, k8s):
    k8s.list_nodes.return_value = workload_nodes(2)  # 2 workload + 2 system nodes
    k8s.get_node.return_value = workload_nodes(2)[0]
    r = executor.cordon_node("aks-workload-0")
    assert r.outcome is ActionOutcome.BLOCKED and "would remain" in r.guardrail_violations[0]
    k8s.patch_node.assert_not_called()


def test_cordon_already_cordoned_has_no_rollback(executor, k8s):
    nodes = workload_nodes(3, cordoned=(0,))
    k8s.list_nodes.return_value = nodes
    k8s.get_node.return_value = nodes[0]
    r = executor.cordon_node("aks-workload-0")
    assert r.success and r.rollback_info is None


def test_uncordon_node(executor, k8s):
    k8s.get_node.return_value = node(unschedulable=True)
    r = executor.uncordon_node("aks-workload-0")
    k8s.patch_node.assert_called_once_with("aks-workload-0", {"spec": {"unschedulable": False}})
    assert r.rollback_info == {"action": "cordon_node", "node": "aks-workload-0"}
    k8s.list_nodes.assert_not_called()  # no blast radius for making capacity available


@pytest.fixture
def drain_world(k8s):
    nodes = workload_nodes(3)
    k8s.list_nodes.return_value = nodes
    k8s.get_node.return_value = nodes[0]
    k8s.list_pods_on_node.return_value = [
        pod("web-1"),
        pod("ds-1", owners=[owner("DaemonSet", "kube-proxy")]),
        pod("static-1", annotations={"kubernetes.io/config.mirror": "x"}, owners=[]),
        pod("job-1", phase="Succeeded"),
        pod("old-1", deleting=True),
        pod("web-2"),
    ]
    return k8s


def test_drain_node(executor, drain_world):
    r = executor.drain_node("aks-workload-0", grace_period=20)
    assert r.success
    drain_world.patch_node.assert_called_once_with("aks-workload-0", {"spec": {"unschedulable": True}})
    evicted = [c.args for c in drain_world.evict_pod.call_args_list]
    assert evicted == [(NS, "web-1", 20), (NS, "web-2", 20)]
    assert sorted(r.details["skipped"]) == [f"{NS}/ds-1", f"{NS}/job-1", f"{NS}/old-1", f"{NS}/static-1"]
    assert r.rollback_info == {"action": "uncordon_node", "node": "aks-workload-0"}


def test_drain_pdb_blocked_eviction_fails_action(executor, drain_world):
    drain_world.evict_pod.side_effect = [ApiException(status=429, reason="Too Many Requests"), None]
    r = executor.drain_node("aks-workload-0")
    assert r.outcome is ActionOutcome.FAILED and "could not be evicted" in r.details["error"]


def test_drain_ignores_pods_already_gone(executor, drain_world):
    drain_world.evict_pod.side_effect = [ApiException(status=404, reason="Not Found"), None]
    assert executor.drain_node("aks-workload-0").success


def test_drain_blocked_by_blast_radius(executor, k8s):
    nodes = workload_nodes(2)
    k8s.list_nodes.return_value = nodes
    k8s.get_node.return_value = nodes[0]
    assert executor.drain_node("aks-workload-0").outcome is ActionOutcome.BLOCKED
    k8s.evict_pod.assert_not_called()


# ================================================================ create_event
def test_create_event_emits_exactly_one_k8s_event(executor, k8s, sink):
    k8s.create_event.return_value = client.CoreV1Event(
        metadata=client.V1ObjectMeta(name="web.agent.x"), involved_object=client.V1ObjectReference(name="web")
    )
    regarding = client.V1ObjectReference(kind="Deployment", name="web", namespace=NS)
    r = executor.create_event(NS, regarding, "scaling requested", type="Warning", reason="ScaleRequest")
    assert r.success and r.details["event"] == "web.agent.x"
    ns, ref, msg, type_, reason = k8s_event(k8s)
    assert (ns, ref.name, msg, type_, reason) == (NS, "web", "scaling requested", "Warning", "ScaleRequest")
    assert only_event(sink).action_type == "create_event"


def test_create_event_allowed_on_protected_resources(executor, k8s):
    ref = ResourceRef(kind="StatefulSet", name="documentdb", namespace=NS)
    assert executor.create_event(NS, ref, "note").success


# ============================================================ module-level API
def test_module_functions_delegate_to_configured_executor(k8s, sink, tracker):
    ex = act.configure(agent_name="mod", k8s=k8s, guardrails=act.Guardrails(tracker=tracker), sink=sink, dry_run=False)
    assert act.executor() is ex and ex.agent == "mod"
    k8s.get_deployment.return_value = deployment()
    assert act.scale_deployment(NS, "web", 4).success
    k8s.get_node.return_value = node(unschedulable=True)
    assert act.uncordon_node("aks-workload-0").success
    assert {e.action_type for e in sink.events} == {"scale_deployment", "uncordon_node"}


# ================================================================ cleanup_node
def test_cleanup_node_deletes_only_finished_pods_in_scope(executor, k8s):
    k8s.get_node.return_value = node()
    k8s.list_pods_on_node.return_value = [
        pod("running-1"),
        pod("done-1", phase="Succeeded"),
        pod("failed-1", phase="Failed"),
        pod("sys-done", ns="kube-system", phase="Succeeded"),
    ]
    k8s.delete_pod.return_value = True
    r = executor.cleanup_node("aks-workload-0", namespaces=[NS], reason="DiskPressure")
    assert r.success
    assert [c.args for c in k8s.delete_pod.call_args_list] == [(NS, "done-1"), (NS, "failed-1")]
    assert r.details["out_of_scope"] == ["kube-system/sys-done"]
    assert r.rollback_info["reversible"] is False


def test_cleanup_node_cooldown(executor, k8s):
    k8s.get_node.return_value = node()
    k8s.list_pods_on_node.return_value = []
    assert executor.cleanup_node("aks-workload-0").success
    assert executor.cleanup_node("aks-workload-0").outcome is ActionOutcome.BLOCKED


def test_approved_context_lifts_only_the_approval_requirement(executor, sink):
    execute = MagicMock(return_value=({"deleted": True}, None))
    ref = ResourceRef(kind="PersistentVolumeClaim", name="data", namespace=NS)
    with executor.approved("ops@example.com"):
        r = executor._run(ActionType.DELETE_PVC, ref, execute)
    assert r.outcome is ActionOutcome.SUCCEEDED
    assert r.details == {"approved_by": "ops@example.com", "deleted": True}
    # outside the context the requirement is back
    assert executor._run(ActionType.DELETE_PVC, ref, execute).outcome is ActionOutcome.PENDING_APPROVAL


def test_approval_does_not_override_a_block(executor, k8s):
    k8s.get_deployment.return_value = deployment(annotations={"agents.io/protected": "true"})
    with executor.approved("ops@example.com"):
        r = executor.scale_deployment(NS, "web", 5)
    assert r.outcome is ActionOutcome.BLOCKED


# ============================================================ block / unblock
FLUX = "kustomize.toolkit.fluxcd.io/reconcile"


def test_block_deployments_disables_flux_for_the_deployment(executor, k8s, sink):
    k8s.get_deployment.return_value = deployment()
    r = executor.block_deployments(NS, "web", reason="revision 3 rolled back")
    assert r.outcome is ActionOutcome.SUCCEEDED
    ((ns, name, body), _) = k8s.patch_deployment.call_args
    ann = body["metadata"]["annotations"]
    assert (ns, name, ann[FLUX], ann["agents.io/deploys-blocked-reason"]) == (
        NS,
        "web",
        "disabled",
        "revision 3 rolled back",
    )
    assert ann["agents.io/deploys-blocked"] and f"{LAST}block_deployments" in ann
    assert "spec" not in body  # never pauses: a rollback still rolling out must finish
    assert r.rollback_info == {"action": "unblock_deployments", "namespace": NS, "deployment": "web"}


def test_block_respects_protection(executor, k8s):
    k8s.get_deployment.return_value = deployment(annotations={"agents.io/protected": "true"})
    assert executor.block_deployments(NS, "web").outcome is ActionOutcome.BLOCKED
    k8s.patch_deployment.assert_not_called()


def test_unblock_needs_approval_then_removes_the_block(executor, k8s, sink):
    k8s.get_deployment.return_value = deployment(annotations={FLUX: "disabled", "agents.io/deploys-blocked": "t0"})
    assert executor.unblock_deployments(NS, "web").outcome is ActionOutcome.PENDING_APPROVAL
    k8s.patch_deployment.assert_not_called()
    with executor.approved("ops@example.com"):
        r = executor.unblock_deployments(NS, "web")
    assert r.outcome is ActionOutcome.SUCCEEDED and r.details["approved_by"] == "ops@example.com"
    assert r.details["blocked_since"] == "t0"
    ((_, _, body), _) = k8s.patch_deployment.call_args
    ann = body["metadata"]["annotations"]
    assert (
        ann[FLUX] is None
        and ann["agents.io/deploys-blocked"] is None
        and ann["agents.io/deploys-blocked-reason"] is None
    )
