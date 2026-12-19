from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from kubernetes import client

from shared_contracts.actions import ActionType
from shared_contracts.events import ResourceRef, Severity
from shared_contracts.guardrails import (
    DEFAULT_MAX_REPLICAS,
    DEFAULT_MIN_REPLICAS,
    NODE_POOL_APPROVAL_THRESHOLD,
    CooldownTracker,
    CurrentState,
    GuardrailResult,
    blast_radius_check,
    cooldown_check,
    get_annotations,
    is_protected,
    max_replicas,
    min_replicas,
    record_action,
    requires_approval,
    resource_key,
)

NOW = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)


def dep(annotations=None, kind="Deployment"):
    """Deployment as a kubernetes-client model."""
    return client.V1Deployment(
        kind=kind,
        metadata=client.V1ObjectMeta(name="web", namespace="web-apps", annotations=annotations),
        spec=client.V1DeploymentSpec(selector=client.V1LabelSelector(), template=client.V1PodTemplateSpec()),
    )


def raw(annotations=None):
    """Deployment as a raw API dict."""
    return {"kind": "Deployment", "metadata": {"name": "web", "namespace": "web-apps", "annotations": annotations}}


def clock(at: datetime = NOW):
    t = [at.timestamp()]
    tracker = CooldownTracker(clock=lambda: t[0])
    return tracker, t


# ----------------------------------------------------------------- annotations
@pytest.mark.parametrize("make", [dep, raw])
def test_get_annotations_from_model_and_dict(make):
    assert get_annotations(make({"a": "1"})) == {"a": "1"}
    assert get_annotations(make(None)) == {}


def test_get_annotations_from_arbitrary_object_and_none():
    obj = SimpleNamespace(metadata=SimpleNamespace(annotations={"x": "y"}))
    assert get_annotations(obj) == {"x": "y"}
    assert get_annotations(None) == {}
    assert get_annotations(object()) == {}


def test_resource_key_variants():
    assert resource_key(ResourceRef(kind="Pod", name="p", namespace="ns")) == "Pod/ns/p"
    assert resource_key("custom-key") == "custom-key"
    assert resource_key(dep()) == "Deployment/web-apps/web"
    assert resource_key(raw()) == "Deployment/web-apps/web"
    assert resource_key(client.V1Node(metadata=client.V1ObjectMeta(name="n1"))) == "Unknown/_cluster/n1"
    with pytest.raises(TypeError):
        resource_key(42)


# ---------------------------------------------------------------- min/max replicas
@pytest.mark.parametrize("make", [dep, raw])
def test_replica_defaults(make):
    assert min_replicas(make()) == DEFAULT_MIN_REPLICAS == 2
    assert max_replicas(make()) == DEFAULT_MAX_REPLICAS == 20


@pytest.mark.parametrize("make", [dep, raw])
def test_replica_annotations(make):
    d = make({"agents.io/min-replicas": "3", "agents.io/max-replicas": " 8 "})
    assert (min_replicas(d), max_replicas(d)) == (3, 8)


@pytest.mark.parametrize("bad", ["abc", "-1", "", "2.5"])
def test_invalid_annotation_falls_back_to_default(bad):
    d = dep({"agents.io/min-replicas": bad, "agents.io/max-replicas": bad})
    assert (min_replicas(d), max_replicas(d)) == (2, 20)


def test_zero_min_is_allowed():
    assert min_replicas(dep({"agents.io/min-replicas": "0", "agents.io/max-replicas": "1"})) == 0


def test_inverted_bounds_are_normalised():
    d = dep({"agents.io/min-replicas": "10", "agents.io/max-replicas": "4"})
    assert (min_replicas(d), max_replicas(d)) == (4, 10)


def test_min_above_default_max():
    d = dep({"agents.io/min-replicas": "25"})
    assert (min_replicas(d), max_replicas(d)) == (20, 25)


# ------------------------------------------------------------------- protected
@pytest.mark.parametrize(
    ("value", "expected"), [("true", True), ("TRUE", True), (" True ", True), ("false", False), ("yes", False)]
)
def test_is_protected(value, expected):
    assert is_protected(dep({"agents.io/protected": value})) is expected
    assert is_protected(raw({"agents.io/protected": value})) is expected


def test_not_protected_without_annotation():
    assert is_protected(dep()) is False
    assert is_protected(None) is False


# -------------------------------------------------------------------- cooldown
def test_cooldown_fresh_resource_is_allowed():
    tracker, _ = clock()
    assert cooldown_check(dep(), "scale_deployment", 300, tracker=tracker)


def test_cooldown_blocks_then_expires():
    tracker, t = clock()
    ref = ResourceRef(kind="Deployment", name="web", namespace="web-apps")
    record_action(ref, ActionType.SCALE_DEPLOYMENT, tracker=tracker)
    assert not cooldown_check(ref, ActionType.SCALE_DEPLOYMENT, 300, tracker=tracker)
    t[0] += 299
    assert not cooldown_check(ref, "scale_deployment", 300, tracker=tracker)
    t[0] += 1
    assert cooldown_check(ref, "scale_deployment", 300, tracker=tracker)


def test_cooldown_is_per_action_and_per_resource():
    tracker, _ = clock()
    a = ResourceRef(kind="Deployment", name="a", namespace="ns")
    b = ResourceRef(kind="Deployment", name="b", namespace="ns")
    record_action(a, "scale_deployment", tracker=tracker)
    assert cooldown_check(a, "patch_resources", 300, tracker=tracker)
    assert cooldown_check(b, "scale_deployment", 300, tracker=tracker)


def test_cooldown_from_annotation_survives_restart():
    tracker, _ = clock()  # empty tracker = freshly restarted agent
    recent = (NOW - timedelta(seconds=60)).strftime("%Y-%m-%dT%H:%M:%SZ")
    old = (NOW - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    assert not cooldown_check(dep({"agents.io/last-action.scale_deployment": recent}), "scale_deployment", 300, tracker)
    assert cooldown_check(dep({"agents.io/last-action.scale_deployment": old}), "scale_deployment", 300, tracker)


def test_cooldown_annotation_read_from_source_when_resource_is_a_ref():
    tracker, _ = clock()
    recent = (NOW - timedelta(seconds=10)).isoformat()
    ref = ResourceRef(kind="Deployment", name="web", namespace="web-apps")
    src = dep({"agents.io/last-action.patch_resources": recent})
    assert cooldown_check(ref, "patch_resources", 300, tracker=tracker)  # ref alone has no annotations
    assert not cooldown_check(ref, "patch_resources", 300, tracker=tracker, source=src)


def test_cooldown_ignores_garbage_annotation():
    tracker, _ = clock()
    assert cooldown_check(
        dep({"agents.io/last-action.scale_deployment": "yesterday"}), "scale_deployment", 300, tracker
    )


def test_tracker_clear():
    tracker, _ = clock()
    record_action("k", "restart_pod", tracker=tracker)
    tracker.clear()
    assert tracker.last("k", "restart_pod") is None


# -------------------------------------------------------------------- approval
@pytest.mark.parametrize(
    "action", ["upgrade_cluster", "change_network_policy", "delete_pvc", "escalate", "unblock_deployments"]
)
def test_major_actions_require_approval(action):
    assert requires_approval(action, Severity.LOW)


@pytest.mark.parametrize(
    "action",
    [
        "restart_pod",
        "scale_deployment",
        "adjust_hpa",
        "patch_resources",
        "rollback_deployment",
        "cordon_node",
        "drain_node",
        "create_event",
        "notify",
        "renew_certificate",
        "block_deployments",
    ],
)
def test_autonomous_actions_do_not_require_approval(action):
    for sev in Severity:
        assert not requires_approval(action, sev)


def test_unsupported_action_requires_approval():
    assert requires_approval("format_disk", "info")


def test_novel_disruptive_action_requires_approval():
    assert requires_approval("drain_node", "medium", {"novel": True})
    assert not requires_approval("scale_deployment", "medium", {"novel": True})


@pytest.mark.parametrize(
    ("target", "expected"),
    [(NODE_POOL_APPROVAL_THRESHOLD, False), (NODE_POOL_APPROVAL_THRESHOLD + 1, True), (None, True), ("16", True)],
)
def test_node_pool_threshold(target, expected):
    ctx = {} if target is None else {"target_node_count": target}
    assert requires_approval("scale_node_pool", "low", ctx) is expected


def test_invalid_severity_raises():
    with pytest.raises(ValueError):
        requires_approval("restart_pod", "apocalyptic")


# ----------------------------------------------------------------- blast radius
def test_guardrail_result_truthiness():
    assert GuardrailResult(allowed=True)
    assert not GuardrailResult(allowed=False, violations=["x"])


def test_blast_radius_unknown_facts_are_not_checked():
    for at in ActionType:
        if at is ActionType.DELETE_PVC:
            continue
        assert blast_radius_check(at, CurrentState()).allowed, at


def test_blast_radius_unsupported_action():
    r = blast_radius_check("nuke", {})
    assert not r.allowed and "unsupported" in r.violations[0]


@pytest.mark.parametrize("action", ["cordon_node", "drain_node"])
@pytest.mark.parametrize(
    ("state", "allowed"),
    [
        ({"schedulable_nodes": 3, "target_node_schedulable": True}, True),
        ({"schedulable_nodes": 2, "target_node_schedulable": True}, False),  # would leave 1
        ({"schedulable_nodes": 2, "target_node_schedulable": False}, True),  # target already out
        ({"schedulable_nodes": 1, "target_node_schedulable": False}, False),
        ({"schedulable_nodes": 5, "total_nodes": 6, "cordoned_nodes": 3, "target_node_schedulable": True}, False),
        ({"schedulable_nodes": 5, "total_nodes": 6, "cordoned_nodes": 2, "target_node_schedulable": True}, True),
    ],
)
def test_blast_radius_nodes(action, state, allowed):
    assert blast_radius_check(action, state).allowed is allowed


def test_blast_radius_cordon_message():
    r = blast_radius_check("cordon_node", {"schedulable_nodes": 2, "target_node_schedulable": True})
    assert r.violations == ["only 1 schedulable node(s) would remain (< 2)"]


@pytest.mark.parametrize(
    ("state", "allowed"),
    [
        ({"pod_has_controller": True, "target_pod_ready": True, "ready_replicas": 3}, True),
        ({"pod_has_controller": False}, False),
        ({"pod_has_controller": True, "target_pod_ready": True, "ready_replicas": 1}, False),
        ({"pod_has_controller": True, "target_pod_ready": False, "ready_replicas": 1}, True),  # crashlooping pod
    ],
)
def test_blast_radius_restart(state, allowed):
    assert blast_radius_check("restart_pod", state).allowed is allowed


@pytest.mark.parametrize(
    ("state", "allowed"),
    [
        ({"target_replicas": 4, "min_replicas": 2, "max_replicas": 6}, True),
        ({"target_replicas": 1, "min_replicas": 2, "max_replicas": 6}, False),
        ({"target_replicas": 7, "min_replicas": 2, "max_replicas": 6}, False),
        ({"target_replicas": 4, "min_replicas": 2, "max_replicas": 6, "hpa_managed": True}, False),
    ],
)
def test_blast_radius_scale(state, allowed):
    assert blast_radius_check("scale_deployment", state).allowed is allowed


@pytest.mark.parametrize(
    ("state", "allowed"),
    [
        ({"hpa_min_replicas": 2, "hpa_max_replicas": 10, "min_replicas": 2, "max_replicas": 10}, True),
        ({"hpa_min_replicas": 1, "hpa_max_replicas": 10, "min_replicas": 2, "max_replicas": 10}, False),
        ({"hpa_min_replicas": 2, "hpa_max_replicas": 11, "min_replicas": 2, "max_replicas": 10}, False),
        ({"hpa_min_replicas": 5, "hpa_max_replicas": 4}, False),
    ],
)
def test_blast_radius_adjust_hpa(state, allowed):
    assert blast_radius_check("adjust_hpa", state).allowed is allowed


GI = 1024**3


@pytest.mark.parametrize(
    ("state", "allowed"),
    [
        ({"current_memory_request": 1 * GI, "new_memory_request": 1.25 * GI}, True),
        ({"current_memory_request": 1 * GI, "new_memory_request": 2 * GI}, True),  # exactly 2x
        ({"current_memory_request": 1 * GI, "new_memory_request": 2.1 * GI}, False),
        (
            {"current_memory_request": 8 * GI, "new_memory_request": 10 * GI, "max_node_allocatable_memory": 9 * GI},
            False,
        ),
        ({"current_cpu_request": 100, "new_cpu_request": 300}, False),
        ({"current_cpu_request": 1000, "new_cpu_request": 1500, "max_node_allocatable_cpu": 3860}, True),
        ({"new_memory_request": 64 * GI}, True),  # no current/cap known
    ],
)
def test_blast_radius_patch_resources(state, allowed):
    assert blast_radius_check("patch_resources", state).allowed is allowed


def test_blast_radius_node_pool_and_pvc():
    assert not blast_radius_check("scale_node_pool", {"target_node_count": 0}).allowed
    assert blast_radius_check("scale_node_pool", {"target_node_count": 3}).allowed
    assert not blast_radius_check("delete_pvc", {}).allowed


def test_max_memory_annotation():
    from shared_contracts.guardrails import max_memory

    assert max_memory(dep(annotations={"agents.io/max-memory": " 1Gi "})) == "1Gi"
    assert max_memory(dep()) == "2Gi"
    assert max_memory(dep(), default="512Mi") == "512Mi"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("aggressive", "aggressive"),
        ("OFF", "off"),
        ("conservative", "conservative"),
        ("bogus", "conservative"),
        (None, "conservative"),
    ],
)
def test_scaling_strategy(value, expected):
    from shared_contracts.guardrails import scaling_strategy

    ann = {"agents.io/scaling-strategy": value} if value else {}
    assert scaling_strategy(dep(annotations=ann)) == expected


def test_tracker_forget_one_key():
    tracker, _ = clock()
    record_action("a", "restart_pod", tracker=tracker)
    record_action("b", "restart_pod", tracker=tracker)
    tracker.forget("a", "restart_pod")
    tracker.forget("missing", "restart_pod")
    assert tracker.last("a", "restart_pod") is None and tracker.last("b", "restart_pod") is not None
