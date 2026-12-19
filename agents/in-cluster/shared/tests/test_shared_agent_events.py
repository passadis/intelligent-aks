"""AgentEvent sink (create side), TTL cleanup and the AgentLoop inbox (watch side)."""

from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from k8s_builders import NS, deployment
from kubernetes.client.exceptions import ApiException

from agent_shared.actions import MultiSink
from agent_shared.agent_events import CrdEventSink, Handling
from agent_shared.loop import AgentLoop, Decision, deployment_ref
from shared_contracts.actions import ActionResult, ActionType
from shared_contracts.events import (
    LABEL_SOURCE_AGENT,
    ActionEvent,
    ActionOutcome,
    AgentEventPhase,
    DecisionEvent,
    EscalationEvent,
    ObservationEvent,
    Severity,
    to_agent_event,
)

AGENT = "test-agent"


def escalation(**kw):
    base = {
        "source_agent": "pod-health-agent",
        "recommendation": "look at it",
        "target_resource": deployment_ref(NS, "web"),
        "escalate_to": AGENT,
        "attempted_rules": ["r1"],
    }
    return EscalationEvent(**{**base, **kw})


def observation():
    return ObservationEvent(source_agent=AGENT, resource_ref=deployment_ref(NS, "web"), observation_type="X")


# ===================================================================== sink
@pytest.fixture
def crd_sink(k8s, clock):
    return CrdEventSink(k8s, AGENT, clock=lambda: clock[0])


def test_sink_creates_configured_kinds_only(crd_sink, k8s):
    esc = escalation(source_agent=AGENT, escalate_to="scaling-agent")
    crd_sink.publish(esc)
    crd_sink.publish(observation())
    (call,) = k8s.create_agent_event.call_args_list
    assert call.args == ("agents", to_agent_event(esc))


def test_sink_never_raises(crd_sink, k8s, caplog):
    k8s.create_agent_event.side_effect = ApiException(status=409)
    crd_sink.publish(escalation())  # already exists: silent
    assert not caplog.records
    k8s.create_agent_event.side_effect = ApiException(status=403, reason="Forbidden")
    crd_sink.publish(escalation())
    k8s.create_agent_event.side_effect = RuntimeError("boom")
    crd_sink.publish(escalation())
    assert len([r for r in caplog.records if "not created" in r.message]) == 2


def test_sink_from_env(k8s, monkeypatch):
    monkeypatch.setenv("AGENT_EVENT_KINDS", "escalation, decision,")
    monkeypatch.setenv("AGENT_EVENT_NAMESPACE", "ops")
    monkeypatch.setenv("AGENT_EVENT_TTL_HOURS", "1.5")
    s = CrdEventSink.from_env(k8s, AGENT)
    assert (s.kinds, s.namespace, s.ttl) == ({"escalation", "decision"}, "ops", 5400)


def _iso(ts):
    return datetime.fromtimestamp(ts, UTC).isoformat().replace("+00:00", "Z")


def test_maintain_deletes_own_events_past_ttl_hourly(crd_sink, k8s, clock):
    now = clock[0]
    k8s.list_agent_events.return_value = [
        {"metadata": {"name": "old", "creationTimestamp": _iso(now - 73 * 3600)}},
        {"metadata": {"name": "new", "creationTimestamp": _iso(now - 3600)}},
        {"metadata": {"name": "odd", "creationTimestamp": "not a time"}},
    ]
    assert crd_sink.maintain() == 1
    k8s.list_agent_events.assert_called_once_with("agents", f"{LABEL_SOURCE_AGENT}={AGENT}")
    k8s.delete_agent_event.assert_called_once_with("agents", "old")

    clock[0] += 600
    assert crd_sink.maintain() == 0  # rate limited
    assert k8s.list_agent_events.call_count == 1
    clock[0] += 3600
    crd_sink.maintain()
    assert k8s.list_agent_events.call_count == 2


def test_maintain_survives_api_errors(crd_sink, k8s):
    k8s.list_agent_events.side_effect = ApiException(status=500)
    assert crd_sink.maintain() == 0


def test_multisink_forwards_maintain():
    a, b, c = MagicMock(), MagicMock(), object()
    a.maintain.side_effect = RuntimeError("x")
    MultiSink(a, b, c).maintain()
    b.maintain.assert_called_once()


def test_handling_status():
    now = datetime(2027, 1, 1, 12, tzinfo=UTC)
    assert Handling(AgentEventPhase.FORWARDED, "m" * 3000, "escalation-1").status("a", now) == {
        "phase": "Forwarded",
        "handledBy": "a",
        "handledAt": "2027-01-01T12:00:00Z",
        "message": "m" * 2048,
        "forwardedTo": "escalation-1",
    }
    assert "forwardedTo" not in Handling(AgentEventPhase.RESOLVED, "ok").status("a")


# ==================================================================== inbox
class Agent(AgentLoop):
    name = AGENT

    def dispatch(self, d: Decision) -> ActionResult:
        if d.action is ActionType.SCALE_DEPLOYMENT:
            return self.executor.scale_deployment(d.target.namespace, d.target.name, d.params["replicas"])
        return super().dispatch(d)


class Cfg:
    loop_interval_seconds = 30
    watched_namespaces = (NS,)
    observation_cooldown_seconds = 600
    escalation_cooldown_seconds = 1800


@pytest.fixture
def agent(executor, sink, clock):
    collector, engine = MagicMock(), MagicMock()
    engine.evaluate.return_value = []
    return Agent(Cfg(), collector, engine, executor, sink, clock=lambda: clock[0])


def request(action="scale_deployment", **params):
    return DecisionEvent(
        source_agent="orchestrator-agent",
        action_type=action,
        target_resource=deployment_ref(NS, "web"),
        reasoning="traffic expected",
        confidence=0.8,
        parameters=params,
        target_agent=AGENT,
    )


def as_obj(event):
    return to_agent_event(event)


def test_requested_action_runs_through_guardrails(agent, k8s, sink):
    k8s.get_deployment.return_value = deployment(replicas=3)
    h = agent.handle_agent_event(as_obj(request(replicas=5)))
    assert h.phase is AgentEventPhase.RESOLVED and h.message == "scale_deployment succeeded"
    assert k8s.patch_deployment.call_args.args[2]["spec"] == {"replicas": 5}
    (dec,) = [e for e in sink.events if isinstance(e, DecisionEvent)]
    assert dec.source_agent == AGENT and dec.rule == "requested-by-orchestrator-agent"
    assert dec.reasoning == "requested by orchestrator-agent: traffic expected"
    assert any(isinstance(e, ActionEvent) for e in sink.events)


def test_requested_action_blocked_is_rejected_and_escalated(agent, k8s, sink):
    k8s.get_deployment.return_value = deployment(annotations={"agents.io/max-replicas": "4"})
    h = agent.handle_agent_event(as_obj(request(replicas=9)))
    assert h.phase is AgentEventPhase.REJECTED and h.message.startswith("scale_deployment blocked: ")
    (esc,) = [e for e in sink.events if isinstance(e, EscalationEvent)]
    assert esc.escalate_to == "human"


def test_requested_action_in_cooldown(agent, k8s):
    k8s.get_deployment.return_value = deployment(replicas=3)
    agent.handle_agent_event(as_obj(request(replicas=5)))
    h = agent.handle_agent_event(as_obj(request(replicas=6)))
    assert h.phase is AgentEventPhase.REJECTED and "cooldown" in h.message


@pytest.mark.parametrize(
    ("action", "expect"),
    [("teleport", "unknown action teleport"), ("cordon_node", "does not perform")],
)
def test_requested_action_this_agent_cannot_do(agent, action, expect):
    h = agent.handle_agent_event(as_obj(request(action)))
    assert h.phase is AgentEventPhase.REJECTED and expect in h.message


def test_dispatch_error_fails(agent, k8s):
    k8s.get_deployment.return_value = deployment(replicas=3)
    h = agent.handle_agent_event(as_obj(request()))  # no "replicas" parameter -> KeyError
    assert h.phase is AgentEventPhase.FAILED and h.message.startswith("KeyError")


def test_invalid_payload_rejected(agent):
    h = agent.handle_agent_event({"metadata": {"name": "x"}, "spec": {"payload": {"kind": "nope"}}})
    assert h.phase is AgentEventPhase.REJECTED and "invalid payload" in h.message


def test_escalation_without_handler_rejected(agent):
    h = agent.handle_agent_event(as_obj(escalation()))
    assert h == Handling(AgentEventPhase.REJECTED, f"{AGENT} has no handler for this escalation")


def test_forward_links_events(agent, sink):
    src = escalation(severity=Severity.MEDIUM, context={"a": 1})
    h = agent.forward(src, to="node-pool-agent", rule="capacity-request", recommendation="add nodes", context={"b": 2})
    (fwd,) = sink.events
    assert h == Handling(
        AgentEventPhase.FORWARDED, "forwarded to node-pool-agent: add nodes", f"escalation-{fwd.event_id}"
    )
    assert fwd.correlation_id == src.event_id
    assert (fwd.source_agent, fwd.escalate_to, fwd.severity) == (AGENT, "node-pool-agent", Severity.MEDIUM)
    assert fwd.attempted_rules == ["r1", "capacity-request"]
    assert fwd.context == {"b": 2, "forwarded_from": "pod-health-agent"}
    assert fwd.requires_approval is False
    assert fwd.target_resource == src.target_resource

    again = agent.forward(src.model_copy(update={"correlation_id": "c-9"}), "x", "r", "y")
    assert sink.events[-1].correlation_id == "c-9" and again.forwarded_to


def test_run_once_maintains_sink(agent):
    agent.sink = MagicMock()
    agent.run_once()
    agent.sink.maintain.assert_called_once()


def test_action_outcomes_are_mapped(agent, k8s, monkeypatch):
    k8s.get_deployment.return_value = deployment(replicas=3)
    k8s.patch_deployment.side_effect = ApiException(status=422, reason="Invalid")
    h = agent.handle_agent_event(as_obj(request(replicas=4)))
    assert h.phase is AgentEventPhase.FAILED
    assert ActionOutcome.FAILED.value in h.message


def test_sink_skips_create_event_bookkeeping(crd_sink, k8s):
    act = ActionEvent(
        source_agent=AGENT,
        action_type="create_event",
        target_resource=deployment_ref(NS, "web"),
        result=ActionOutcome.SUCCEEDED,
    )
    crd_sink.publish(act)
    k8s.create_agent_event.assert_not_called()
    crd_sink.publish(act.model_copy(update={"action_type": "scale_deployment"}))
    k8s.create_agent_event.assert_called_once()


# ================================================================= approvals
def approval_obj(clock_now, age=0, phase=None, proposed=None, approved_at=None, by="ops@example.com"):
    from datetime import timedelta

    ts = datetime.fromtimestamp(clock_now - age, UTC)
    e = escalation(
        source_agent=AGENT,
        escalate_to="human",
        requires_approval=True,
        timestamp=ts,
        context={"proposed_action": proposed} if proposed else {},
    )
    obj = to_agent_event(e)
    obj["metadata"]["resourceVersion"] = "7"
    if phase:
        obj["status"] = {"phase": phase}
        if phase == "Approved":
            when = approved_at if approved_at is not None else ts + timedelta(minutes=5)
            obj["status"].update(approvedBy=by, approvedAt=_iso(when.timestamp()))
    return obj


def test_janitor_rejects_unanswered_requests(k8s, clock):
    from agent_shared.agent_events import ApprovalJanitor

    now = clock[0]
    old, fresh, decided = (
        approval_obj(now, age=3700),
        approval_obj(now, age=600),
        approval_obj(now, age=7200, phase="Approved"),
    )
    k8s.list_agent_events.return_value = [old, fresh, decided]
    notifier = MagicMock()
    notifier.link.return_value = "https://ops/events/x"
    janitor = ApprovalJanitor(k8s, AGENT, notifier=notifier, clock=lambda: clock[0])

    assert janitor.expire() == [old["metadata"]["name"]]
    assert k8s.list_agent_events.call_args.args == (
        "agents",
        f"agents.io/source-agent={AGENT},agents.io/target-agent=human,agents.io/requires-approval=true",
    )
    ns, name, status = k8s.patch_agent_event_status.call_args.args
    assert (status["phase"], status["handledBy"]) == ("Rejected", "auto-reject")
    assert "within 60 min" in status["message"]
    (n,), _ = notifier.notify.call_args
    assert n.action == "AUTO-REJECTED" and n.resource == "deployment/web-apps/web"

    assert janitor.expire() == []  # rate limited (once a minute)
    k8s.list_agent_events.side_effect = ApiException(status=500)
    clock[0] += 120
    assert janitor.expire() == []  # errors are logged, not raised


def test_pending_approval_escalation_carries_the_proposed_action(agent, sink):
    pending = ActionResult(
        success=False,
        details={},
        action_type="scale_deployment",
        target=deployment_ref(NS, "web"),
        outcome=ActionOutcome.PENDING_APPROVAL,
        requires_approval=True,
    )
    agent.dispatch = MagicMock(return_value=pending)
    d = Decision(
        rule="r",
        kind="action",
        target=deployment_ref(NS, "web"),
        reasoning="why",
        action=ActionType.SCALE_DEPLOYMENT,
        params={"replicas": 5},
        confidence=0.7,
    )
    agent.handle(d)
    (esc,) = [e for e in sink.events if isinstance(e, EscalationEvent)]
    assert (esc.escalate_to, esc.requires_approval) == ("human", True)
    assert esc.context["proposed_action"] == {
        "action_type": "scale_deployment",
        "parameters": {"replicas": 5},
        "rule": "r",
        "reasoning": "why",
        "confidence": 0.7,
    }


PROPOSED = {"action_type": "scale_deployment", "parameters": {"replicas": 5}, "rule": "r", "reasoning": "why"}


def test_approved_request_is_executed(agent, k8s, clock):
    k8s.get_deployment.return_value = deployment(replicas=3)
    h = agent.handle_approval(approval_obj(clock[0], age=600, phase="Approved", proposed=PROPOSED))
    assert h.phase is AgentEventPhase.RESOLVED
    assert h.message == "scale_deployment succeeded (approved by ops@example.com)"
    assert k8s.patch_deployment.call_args.args[2]["spec"] == {"replicas": 5}


def test_approval_without_action_or_not_approved_does_nothing(agent, clock):
    assert agent.handle_approval(approval_obj(clock[0], phase="Approved")) is None
    assert agent.handle_approval(approval_obj(clock[0], proposed=PROPOSED)) is None  # still Pending
    assert agent.handle_approval(approval_obj(clock[0], phase="Rejected", proposed=PROPOSED)) is None


def test_late_or_unknown_approvals_are_not_executed(agent, k8s, clock):
    late = approval_obj(
        clock[0], age=7200, phase="Approved", proposed=PROPOSED, approved_at=datetime.fromtimestamp(clock[0], UTC)
    )
    assert agent.handle_approval(late).phase is AgentEventPhase.REJECTED
    bad = approval_obj(clock[0], phase="Approved", proposed={**PROPOSED, "action_type": "teleport"})
    assert agent.handle_approval(bad).message == "unknown action teleport"
    k8s.patch_deployment.assert_not_called()


def test_approved_action_still_respects_guardrails(agent, k8s, clock):
    k8s.get_deployment.return_value = deployment(annotations={"agents.io/protected": "true"})
    h = agent.handle_approval(approval_obj(clock[0], phase="Approved", proposed=PROPOSED))
    assert h.phase is AgentEventPhase.REJECTED and "blocked" in h.message


def test_maintenance_tasks_run_and_are_isolated(executor, sink, clock):
    collector, engine = MagicMock(), MagicMock()
    engine.evaluate.return_value = []
    ok = MagicMock()
    a = Agent(Cfg(), collector, engine, executor, sink, maintenance=[MagicMock(side_effect=RuntimeError), ok])
    a.run_once()
    ok.assert_called_once()
