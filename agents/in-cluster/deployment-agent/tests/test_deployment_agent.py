"""End-to-end through the real ActionExecutor + guardrails with a mocked Kubernetes API."""

from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from kubernetes.client.exceptions import ApiException
from rollout_builders import NOW, NS, deployment, replicaset

from agent_shared.actions import ActionExecutor
from agent_shared.guardrails import Guardrails
from agent_shared.loop import deployment_ref
from deployment_agent.agent import BLOCK_RULE, COOLDOWN_RULE, DeploymentAgent
from deployment_agent.config import Config
from deployment_agent.observe import Blocked, Rollout, RolloutView, Snapshot
from deployment_agent.rules import CRASHLOOP_RULE, UNBLOCK_RULE, VERIFIED_RULE, RuleEngine
from shared_contracts.actions import ActionType
from shared_contracts.events import (
    ActionEvent,
    ActionOutcome,
    AgentEventPhase,
    DecisionEvent,
    EscalationEvent,
    ObservationEvent,
    to_agent_event,
)
from shared_contracts.guardrails import CooldownTracker

KEY = f"{NS}/web"


class ListSink:
    def __init__(self):
        self.events = []

    def publish(self, e):
        self.events.append(e)

    def of(self, cls):
        return [e for e in self.events if isinstance(e, cls)]


@pytest.fixture
def k8s():
    m = MagicMock()
    m.get_deployment.return_value = deployment(revision=3, updated=1)
    m.list_replicasets_for_deployment.return_value = [replicaset(2, NOW - 3600), replicaset(3, NOW - 60)]
    return m


@pytest.fixture
def world(k8s, monkeypatch):
    monkeypatch.delenv("AGENT_COOLDOWN_SCALE", raising=False)
    sink = ListSink()
    tick = lambda: NOW  # noqa: E731
    executor = ActionExecutor(
        "deployment-agent", k8s=k8s, guardrails=Guardrails(tracker=CooldownTracker(tick)), sink=sink, dry_run=False
    )
    collector = MagicMock()
    collector.started = []
    cfg = Config()
    agent = DeploymentAgent(cfg, collector, RuleEngine(cfg), executor, sink, clock=tick)
    return agent, collector, sink


def crashing_view(started=NOW - 60):
    r = Rollout(NS, "web", 3, 2, "web-h3", "h3", started, started, images=["repo/web:2"])
    return RolloutView(
        r, NOW, complete=False, stalled_for=20, deadline_exceeded=False, new_pods=2, crashlooping=2, restarts=6
    )


def run(agent, collector, *views, blocked=()):
    collector.collect.return_value = Snapshot(NOW, list(views), list(blocked))
    return agent.run_once()


def patches(k8s):
    return [c.args[2] for c in k8s.patch_deployment.call_args_list]


# --------------------------------------------------------------- rollback
def test_failed_rollout_is_rolled_back_blocked_and_an_unblock_approval_requested(world, k8s):
    agent, collector, sink = world
    ((d, result),) = run(agent, collector, crashing_view())

    assert d.rule == CRASHLOOP_RULE and result.outcome is ActionOutcome.SUCCEEDED
    rollback, rollback_note, block = patches(k8s)
    assert rollback[0]["path"] == "/spec/template"
    assert rollback[0]["value"]["spec"]["containers"][0]["image"] == "repo/web:1"  # revision 2
    assert "agents.io/last-action.rollback_deployment" in rollback_note["metadata"]["annotations"]
    ann = block["metadata"]["annotations"]
    assert ann["kustomize.toolkit.fluxcd.io/reconcile"] == "disabled"
    assert (
        ann["agents.io/deploys-blocked"]
        and "rolled back (new-pods-crashlooping)" in ann["agents.io/deploys-blocked-reason"]
    )
    assert "spec" not in block  # the rollback keeps rolling out: no spec.paused
    collector.finish.assert_any_call(KEY)

    acts = {(a.action_type, a.result) for a in sink.of(ActionEvent)}
    assert ("rollback_deployment", ActionOutcome.SUCCEEDED) in acts
    assert ("block_deployments", ActionOutcome.SUCCEEDED) in acts
    assert ("unblock_deployments", ActionOutcome.PENDING_APPROVAL) in acts  # nothing patched for it
    (esc,) = [e for e in sink.of(EscalationEvent) if e.escalate_to == "human"]
    assert esc.requires_approval and esc.attempted_rules == [f"{UNBLOCK_RULE}-blocked"]
    assert esc.context["proposed_action"]["action_type"] == "unblock_deployments"
    assert "fix Git first" in esc.recommendation
    rules = [e.rule for e in sink.of(DecisionEvent)]
    assert rules == [CRASHLOOP_RULE, BLOCK_RULE, UNBLOCK_RULE]


def test_approved_unblock_hands_the_deployment_back_to_flux(world, k8s):
    agent, collector, sink = world
    run(agent, collector, crashing_view())
    (esc,) = [e for e in sink.of(EscalationEvent) if e.escalate_to == "human"]
    obj = to_agent_event(esc)
    obj["metadata"]["name"] = "escalation-x"
    obj["status"] = {
        "phase": AgentEventPhase.APPROVED.value,
        "approvedBy": "ops@example.com",
        "approvedAt": datetime.fromtimestamp(esc.timestamp.timestamp() + 60, UTC).isoformat(),
    }
    k8s.patch_deployment.reset_mock()

    handling = agent.handle_approval(obj)

    assert handling.phase is AgentEventPhase.RESOLVED and "approved by ops@example.com" in handling.message
    (body,) = patches(k8s)
    assert body["metadata"]["annotations"]["kustomize.toolkit.fluxcd.io/reconcile"] is None
    assert body["metadata"]["annotations"]["agents.io/deploys-blocked"] is None
    (act,) = [
        a
        for a in sink.of(ActionEvent)
        if a.result is ActionOutcome.SUCCEEDED and a.action_type == "unblock_deployments"
    ]
    assert act.rollback_info["action"] == "block_deployments"


def test_second_rollback_within_cooldown_goes_to_a_human(world, k8s):
    agent, collector, sink = world
    run(agent, collector, crashing_view())
    k8s.patch_deployment.reset_mock()
    collector.finish.reset_mock()

    ((_, result),) = run(agent, collector, crashing_view())
    assert result is None
    assert not [p for p in patches(k8s) if isinstance(p, list)]  # no second template replace
    esc = [e for e in sink.of(EscalationEvent) if e.attempted_rules == [COOLDOWN_RULE]]
    assert esc and esc[0].severity.value == "critical" and "roll back by hand" in esc[0].recommendation
    collector.finish.assert_called_with(KEY)


def test_protected_deployment_is_not_rolled_back_but_escalated(world, k8s):
    agent, collector, sink = world
    k8s.get_deployment.return_value = deployment(revision=3, annotations={"agents.io/protected": "true"})
    ((_, result),) = run(agent, collector, crashing_view())
    assert result.outcome is ActionOutcome.BLOCKED
    k8s.patch_deployment.assert_not_called()
    (esc,) = sink.of(EscalationEvent)
    assert esc.requires_approval and esc.attempted_rules == [f"{CRASHLOOP_RULE}-blocked"]
    assert "protected" in esc.recommendation


# ---------------------------------------------------------------- unblock pacing
def test_unblock_requests_are_paced_while_blocked(world, k8s):
    agent, collector, sink = world
    blocked = [Blocked(NS, "web", "2026-12-14T10:00:00+00:00", "revision 3 rolled back")]
    run(agent, collector, blocked=blocked)
    run(agent, collector, blocked=blocked)
    assert len([e for e in sink.of(EscalationEvent) if e.requires_approval]) == 1
    agent.dedupe = CooldownTracker(lambda: NOW + 4 * 3600 + 1)  # interval elapsed
    run(agent, collector, blocked=blocked)
    assert len([e for e in sink.of(EscalationEvent) if e.requires_approval]) == 2
    k8s.patch_deployment.assert_not_called()


# ------------------------------------------------------------- verification
def test_verified_rollout_ends_monitoring(world):
    agent, collector, sink = world
    r = Rollout(NS, "web", 3, 2, "web-h3", "h3", NOW - 400, NOW - 400)
    v = RolloutView(
        r, NOW, complete=True, stalled_for=0, deadline_exceeded=False, new_pods=2, crashlooping=0, restarts=0
    )
    run(agent, collector, v)
    (obs,) = sink.of(ObservationEvent)
    assert obs.observation_type == VERIFIED_RULE
    collector.finish.assert_called_once_with(KEY)


# --------------------------------------------------------------------- watch
def test_watch_event_with_a_new_revision_starts_monitoring(world, k8s):
    agent, collector, sink = world
    collector.seen_revision.return_value = 2
    rollout = Rollout(NS, "web", 3, 2, "web-h3", "h3", NOW, NOW, images=["repo/web:2"])
    collector.track.return_value = rollout
    body = {"metadata": {"namespace": NS, "name": "web", "annotations": {"deployment.kubernetes.io/revision": "3"}}}

    assert agent.on_deployment_event(body) is rollout

    k8s.get_deployment.assert_called_once_with(NS, "web")
    ev = k8s.create_event.call_args
    assert "monitoring rollout of revision 3" in str(ev) and "RolloutMonitoring" in str(ev)


def test_status_only_watch_events_cost_nothing(world, k8s):
    agent, collector, _ = world
    collector.seen_revision.return_value = 3
    body = {"metadata": {"namespace": NS, "name": "web", "annotations": {"deployment.kubernetes.io/revision": "3"}}}
    assert agent.on_deployment_event(body) is None
    k8s.get_deployment.assert_not_called()


def test_watch_event_for_a_deleted_deployment_is_ignored(world, k8s):
    agent, collector, _ = world
    collector.seen_revision.return_value = None
    k8s.get_deployment.side_effect = ApiException(status=404)
    body = {"metadata": {"namespace": NS, "name": "web", "annotations": {"deployment.kubernetes.io/revision": "1"}}}
    assert agent.on_deployment_event(body) is None
    collector.track.assert_not_called()


def test_dispatch_covers_the_deployment_actions(world, k8s):
    agent, _, _ = world
    from agent_shared.loop import Decision

    d = Decision("x", "action", deployment_ref(NS, "web"), "r", action=ActionType.BLOCK_DEPLOYMENTS)
    assert agent.dispatch(d).action_type == "block_deployments"
    with pytest.raises(ValueError):
        agent.dispatch(Decision("x", "action", deployment_ref(NS, "web"), "r", action=ActionType.CORDON_NODE))


def test_no_second_unblock_request_while_one_is_pending(world, k8s):
    agent, collector, sink = world
    run(agent, collector, crashing_view())
    (esc,) = [e for e in sink.of(EscalationEvent) if e.escalate_to == "human"]
    pending = to_agent_event(esc)
    k8s.list_agent_events.return_value = [pending]
    agent.dedupe = CooldownTracker(lambda: NOW)  # e.g. the agent restarted: pacing forgotten

    run(agent, collector, blocked=[Blocked(NS, "web", "t0", "rolled back")])

    assert len([e for e in sink.of(EscalationEvent) if e.escalate_to == "human"]) == 1
    selector = k8s.list_agent_events.call_args.args[1]
    assert "agents.io/source-agent=deployment-agent" in selector and "requires-approval=true" in selector
    pending["status"] = {"phase": "Rejected"}  # decided: ask again (paced)
    agent.dedupe = CooldownTracker(lambda: NOW)
    run(agent, collector, blocked=[Blocked(NS, "web", "t0", "rolled back")])
    assert len([e for e in sink.of(EscalationEvent) if e.escalate_to == "human"]) == 2
