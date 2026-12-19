import pytest
from k8s_builders import deployment, hpa, node

from agent_shared.guardrails import DEFAULT_COOLDOWNS, Guardrails, deployment_state, node_state
from shared_contracts.actions import ActionType
from shared_contracts.events import ResourceRef

REF = ResourceRef(kind="Deployment", name="web", namespace="web-apps")


@pytest.fixture
def g(tracker, monkeypatch):
    monkeypatch.delenv("AGENT_COOLDOWN_SCALE", raising=False)
    return Guardrails(tracker=tracker)


def test_allowed_verdict(g):
    v = g.evaluate("scale_deployment", REF, obj=deployment())
    assert v.allowed and not v.requires_approval and not v.violations and bool(v)


def test_unsupported_action(g):
    v = g.evaluate("explode", REF)
    assert not v.allowed and v.requires_approval


def test_protected_target(g):
    v = g.evaluate("restart_pod", REF, obj=deployment(annotations={"agents.io/protected": "true"}))
    assert not v.allowed and "protected" in v.violations[0]


def test_protected_owner(g):
    v = g.evaluate(
        "restart_pod", REF, obj=None, protect_objects=(deployment(annotations={"agents.io/protected": "true"}),)
    )
    assert not v.allowed


@pytest.mark.parametrize("action", ["create_event", "notify", "escalate"])
def test_observe_actions_ignore_protection(g, action):
    v = g.evaluate(action, REF, obj=deployment(annotations={"agents.io/protected": "true"}))
    assert v.allowed


def test_cooldown_recorded_and_enforced(g, clock):
    g.record("scale_deployment", REF)
    assert not g.evaluate("scale_deployment", REF).allowed
    clock[0] += DEFAULT_COOLDOWNS[ActionType.SCALE_DEPLOYMENT]
    assert g.evaluate("scale_deployment", REF).allowed


def test_custom_cooldowns_and_scale(tracker, monkeypatch):
    monkeypatch.setenv("AGENT_COOLDOWN_SCALE", "0.1")
    g = Guardrails(tracker=tracker, cooldowns={ActionType.SCALE_DEPLOYMENT: 1000})
    assert g.cooldowns[ActionType.SCALE_DEPLOYMENT] == 100
    assert g.cooldowns[ActionType.RESTART_POD] == 30


def test_blast_radius_is_included(g):
    v = g.evaluate("scale_deployment", REF, state={"target_replicas": 50, "max_replicas": 20})
    assert not v.allowed and "max-replicas" in v.violations[0]


def test_approval_is_flagged_not_blocked(g):
    v = g.evaluate("delete_pvc", REF)
    assert v.requires_approval and not v.violations and not bool(v)


def test_violations_accumulate(g):
    g.record("scale_deployment", REF)
    v = g.evaluate(
        "scale_deployment",
        REF,
        obj=deployment(annotations={"agents.io/protected": "true"}),
        state={"hpa_managed": True},
    )
    assert len(v.violations) == 3


# ---------------------------------------------------------------- state builders
def test_node_state_counts():
    nodes = [node("a"), node("b", unschedulable=True), node("c", ready=False), node("d")]
    s = node_state(nodes, "a")
    assert (s.total_nodes, s.schedulable_nodes, s.cordoned_nodes, s.target_node_schedulable) == (4, 2, 1, True)
    assert s.max_node_allocatable_memory == 16 * 1024**3
    assert s.max_node_allocatable_cpu == 3860


def test_node_state_pool_filter():
    nodes = [node("w0"), node("w1"), node("s0", pool="system"), node("s1", pool="system"), node("s2", pool="system")]
    s = node_state(nodes, "w0", pool_label="kubernetes.azure.com/agentpool")
    assert (s.total_nodes, s.schedulable_nodes) == (2, 2)


def test_node_state_unknown_target():
    assert node_state([node("a")], "zzz").target_node_schedulable is None
    assert node_state([], None).max_node_allocatable_memory is None


def test_deployment_state():
    d = deployment(replicas=4, ready=3, annotations={"agents.io/min-replicas": "3", "agents.io/max-replicas": "9"})
    s = deployment_state(d, hpa(), target_replicas=5)
    assert (s.desired_replicas, s.ready_replicas, s.min_replicas, s.max_replicas) == (4, 3, 3, 9)
    assert s.hpa_managed is True and s.target_replicas == 5
    assert deployment_state(d).hpa_managed is False


def test_in_cooldown(g, clock):
    assert not g.in_cooldown("scale_deployment", REF)
    g.record("scale_deployment", REF)
    assert g.in_cooldown("scale_deployment", REF)
    assert not g.in_cooldown("create_event", REF)  # no cooldown configured
    clock[0] += 10_000
    assert not g.in_cooldown("scale_deployment", REF)


def test_evaluate_hydrates_tracker_from_annotation(g, clock):
    """After an agent restart the tracker is empty; the annotation on the live object must make
    the object-less in_cooldown() pre-check return True (no decide->blocked loop every cycle)."""
    from datetime import UTC, datetime

    stamp = datetime.fromtimestamp(clock[0] - 60, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    dep = deployment(annotations={"agents.io/last-action.patch_resources": stamp})
    assert not g.in_cooldown("patch_resources", REF)
    verdict = g.evaluate("patch_resources", REF, obj=dep)
    assert not verdict.allowed and any("cooldown" in v for v in verdict.violations)
    assert g.in_cooldown("patch_resources", REF)
