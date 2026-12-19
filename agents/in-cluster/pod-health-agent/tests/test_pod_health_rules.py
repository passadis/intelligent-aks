import pytest

from pod_health_agent.config import Config
from pod_health_agent.observe import (
    ContainerRef,
    CrashLoop,
    HighRestarts,
    NodePressure,
    NotReadyPod,
    OOMKill,
    PendingPod,
    Snapshot,
)
from pod_health_agent.rules import RuleEngine, RuleState
from shared_contracts.actions import ActionType

NS = "web-apps"
REF = ContainerRef(NS, "web-abc12-xyz01", "app")


@pytest.fixture
def clock():
    return [1_800_000_000.0]


@pytest.fixture
def engine(clock):
    return RuleEngine(Config(), RuleState(clock=lambda: clock[0]))


def snap(**kw):
    return Snapshot(taken_at=0, **kw)


def only(decisions):
    assert len(decisions) == 1, decisions
    return decisions[0]


def crash(restarts, reason="Error", code=1, owner=("Deployment", "web")):
    return CrashLoop(REF, restarts, reason, code, *owner)


# ------------------------------------------------------------------ crashloop
def test_crashloop_below_threshold_is_observed(engine):
    d = only(engine.evaluate(snap(crashloops=[crash(3)])))
    assert (d.kind, d.rule, d.observation_type) == ("observation", "observe-crashloop", "CrashLoopBackOff")


def test_crashloop_same_error_restarts_pod(engine):
    d = only(engine.evaluate(snap(crashloops=[crash(6)])))
    assert (d.kind, d.rule, d.action) == ("action", "crashloop-restart", ActionType.RESTART_POD)
    assert d.target.kind == "Pod" and d.target.name == REF.pod
    assert d.params["owner_key"] == "Deployment/web-apps/web"
    assert not d.requires_approval


def test_crashloop_over_ten_escalates_with_approval(engine):
    d = only(engine.evaluate(snap(crashloops=[crash(11)])))
    assert (d.kind, d.rule, d.escalate_to, d.requires_approval) == ("escalation", "crashloop-escalate", "human", True)


def test_oom_crashloop_is_not_restarted(engine):
    d = only(engine.evaluate(snap(crashloops=[crash(6, "OOMKilled", 137)])))
    assert (d.kind, d.rule) == ("observation", "observe-crashloop-oom")
    assert only(engine.evaluate(snap(crashloops=[crash(11, "OOMKilled", 137)]))).rule == "crashloop-escalate"


def test_crashloop_differing_errors_go_to_orchestrator(engine):
    engine.evaluate(snap(crashloops=[crash(4, "Error", 1)]))
    d = only(engine.evaluate(snap(crashloops=[crash(6, "Error", 137)])))
    assert (d.rule, d.escalate_to) == ("crashloop-varied-errors", "orchestrator-agent")


def test_restart_budget_per_workload(engine, clock):
    for _ in range(3):
        engine.state.record_owner_restart("Deployment/web-apps/web")
    d = only(engine.evaluate(snap(crashloops=[crash(6)])))
    assert (d.rule, d.requires_approval) == ("crashloop-restart-budget", True)
    clock[0] += 3601
    assert only(engine.evaluate(snap(crashloops=[crash(6)]))).rule == "crashloop-restart"


def test_error_history_forgotten_when_container_recovers(engine):
    engine.evaluate(snap(crashloops=[crash(4, "Error", 1)]))
    engine.evaluate(snap())  # recovered
    assert only(engine.evaluate(snap(crashloops=[crash(6, "Error", 137)]))).rule == "crashloop-restart"


# ------------------------------------------------------------------------ OOM
def oom(req="128Mi", lim="256Mi", max_memory="2Gi", owner=("Deployment", "web")):
    return OOMKill(REF, *owner, mem_request=req, mem_limit=lim, max_memory=max_memory)


def test_oom_increases_memory_by_25_percent(engine):
    d = only(engine.evaluate(snap(ooms=[oom()])))
    assert (d.kind, d.rule, d.action) == ("action", "oom-increase-memory", ActionType.PATCH_RESOURCES)
    assert d.target.kind == "Deployment" and d.target.name == "web"
    assert d.params == {"container": "app", "mem_request": "160Mi", "mem_limit": "320Mi"}


def test_oom_increase_is_capped_at_max(engine):
    d = only(engine.evaluate(snap(ooms=[oom(req="1Gi", lim="1800Mi", max_memory="2Gi")])))
    assert d.params["mem_limit"] == "2048Mi" and d.params["mem_request"] == "1280Mi"


def test_oom_request_only(engine):
    d = only(engine.evaluate(snap(ooms=[oom(req="100Mi", lim=None)])))
    assert d.params == {"container": "app", "mem_request": "125Mi"}


@pytest.mark.parametrize(
    ("kw", "rule"),
    [
        ({"lim": "2Gi"}, "oom-at-max"),
        ({"lim": "3Gi"}, "oom-at-max"),
        ({"req": None, "lim": None}, "oom-no-memory-settings"),
        ({"owner": ("StatefulSet", "documentdb")}, "oom-unmanaged-owner"),
        ({"owner": (None, None)}, "oom-unmanaged-owner"),
    ],
)
def test_oom_escalations(engine, kw, rule):
    d = only(engine.evaluate(snap(ooms=[oom(**kw)])))
    assert (d.kind, d.rule, d.requires_approval) == ("escalation", rule, True)


# -------------------------------------------------------------------- pending
INSUFFICIENT = "0/5 nodes are available: 2 Insufficient cpu, 3 node(s) had untolerated taint"


@pytest.mark.parametrize(
    ("age", "message", "unschedulable", "expected"),
    [
        (60, INSUFFICIENT, True, None),
        (150, INSUFFICIENT, True, ("pending-insufficient-resources", "scaling-agent")),
        (150, "", False, ("observe-pending", None)),
        (400, INSUFFICIENT, True, ("pending-no-fit", "node-pool-agent")),
        (
            400,
            "0/5 nodes are available: 5 node(s) didn't match Pod's node affinity",
            True,
            ("pending-no-fit", "node-pool-agent"),
        ),
    ],
)
def test_pending(engine, age, message, unschedulable, expected):
    out = engine.evaluate(snap(pending=[PendingPod(NS, "p", age, message, unschedulable)]))
    if expected is None:
        assert out == []
        return
    d = only(out)
    assert d.rule == expected[0]
    if expected[1]:
        assert d.escalate_to == expected[1] and not d.requires_approval


# ---------------------------------------------------------------------- nodes
def rules_of(decisions):
    return sorted((d.rule, d.kind, d.action) for d in decisions)


def test_memory_pressure_cordons_and_alerts(engine):
    out = engine.evaluate(snap(node_pressure=[NodePressure("n1", ["MemoryPressure"])]))
    assert rules_of(out) == [
        ("node-memory-pressure", "action", ActionType.CORDON_NODE),
        ("node-memory-pressure-alert", "escalation", None),
    ]
    assert all(d.target.kind == "Node" and d.target.namespace is None for d in out)


def test_already_cordoned_node_only_alerts(engine):
    out = engine.evaluate(snap(node_pressure=[NodePressure("n1", ["MemoryPressure"], cordoned=True)]))
    assert rules_of(out) == [("node-memory-pressure-alert", "escalation", None)]


def test_disk_pressure_cordons_alerts_and_cleans(engine):
    out = engine.evaluate(snap(node_pressure=[NodePressure("n1", ["DiskPressure"])]))
    assert rules_of(out) == [
        ("node-disk-pressure", "action", ActionType.CORDON_NODE),
        ("node-disk-pressure-alert", "escalation", None),
        ("node-disk-pressure-cleanup", "action", ActionType.CLEANUP_NODE),
    ]


def test_pid_pressure_alerts_only(engine):
    out = engine.evaluate(snap(node_pressure=[NodePressure("n1", ["PIDPressure"])]))
    assert rules_of(out) == [("node-pid-pressure-alert", "escalation", None)]


# --------------------------------------------------------------- observations
def test_observations(engine):
    out = engine.evaluate(snap(high_restarts=[HighRestarts(REF, 4)], not_ready=[NotReadyPod(NS, "p")]))
    assert sorted(d.observation_type for d in out) == ["HighRestarts", "ReadinessFailing"]
    assert all(d.kind == "observation" for d in out)
