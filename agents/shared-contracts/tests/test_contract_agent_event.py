import pytest
from pydantic import ValidationError
from test_contract_events import POD, make_all

from shared_contracts.events import (
    AGENT_EVENT_KIND,
    LABEL_EVENT_TYPE,
    LABEL_REQUIRES_APPROVAL,
    LABEL_SEVERITY,
    LABEL_SOURCE_AGENT,
    LABEL_TARGET_AGENT,
    ActionEvent,
    ActionOutcome,
    DecisionEvent,
    EscalationEvent,
    ObservationEvent,
    ResourceRef,
    Severity,
    agent_event_name,
    from_agent_event,
    target_agent,
    to_agent_event,
)


@pytest.mark.parametrize("event", make_all(), ids=lambda e: e.kind)
def test_round_trip(event):
    obj = to_agent_event(event)
    assert obj["apiVersion"] == "agents.io/v1alpha1"
    assert obj["kind"] == AGENT_EVENT_KIND
    assert obj["metadata"]["namespace"] == "agents"
    assert obj["metadata"]["name"] == f"{event.kind}-{event.event_id}"
    assert obj["spec"]["eventType"] == event.kind
    assert obj["spec"]["timestamp"].endswith("Z")
    assert from_agent_event(obj) == event


def test_escalation_is_addressed_by_label():
    esc = EscalationEvent(
        source_agent="pod-health-agent",
        recommendation="pod pending on insufficient resources",
        severity=Severity.MEDIUM,
        target_resource=POD,
        escalate_to="scaling-agent",
        requires_approval=False,
        correlation_id="c-1",
    )
    obj = to_agent_event(esc, namespace="ops")
    labels, spec = obj["metadata"]["labels"], obj["spec"]
    assert labels == {
        LABEL_SOURCE_AGENT: "pod-health-agent",
        LABEL_TARGET_AGENT: "scaling-agent",
        LABEL_EVENT_TYPE: "escalation",
        LABEL_SEVERITY: "medium",
        LABEL_REQUIRES_APPROVAL: "false",
    }
    assert obj["metadata"]["namespace"] == "ops"
    assert spec["targetAgent"] == "scaling-agent"
    assert spec["correlationId"] == "c-1"
    assert spec["summary"] == "pod pending on insufficient resources"
    assert spec["resourceRef"] == {"kind": "Pod", "name": "web-1", "namespace": "web-apps"}


def test_decision_targets_only_when_asked():
    dec = DecisionEvent(
        source_agent="orchestrator-agent",
        action_type="cordon_node",
        target_resource=ResourceRef(kind="Node", name="n1"),
        reasoning="3 agents report issues on n1",
        confidence=0.8,
    )
    assert target_agent(dec) is None
    assert LABEL_TARGET_AGENT not in to_agent_event(dec)["metadata"]["labels"]

    asked = dec.model_copy(update={"target_agent": "pod-health-agent"})
    obj = to_agent_event(asked)
    assert obj["metadata"]["labels"][LABEL_TARGET_AGENT] == "pod-health-agent"
    assert obj["spec"]["actionType"] == "cordon_node"
    assert obj["spec"]["resourceRef"] == {"kind": "Node", "name": "n1"}  # no namespace for nodes
    assert obj["spec"]["summary"].startswith("cordon_node: ")


def test_action_summary_and_result():
    act = ActionEvent(
        source_agent="scaling-agent",
        action_type="scale_deployment",
        target_resource=POD,
        result=ActionOutcome.BLOCKED,
        guardrail_violations=["protected", "cooldown"],
    )
    spec = to_agent_event(act)["spec"]
    assert spec["result"] == "blocked"
    assert spec["summary"] == "scale_deployment blocked: protected; cooldown"
    assert "severity" not in spec and "targetAgent" not in spec


def test_observation_has_no_target_and_long_summaries_are_cut():
    obs = ObservationEvent(source_agent="a", resource_ref=POD, observation_type="X" * 2000)
    obj = to_agent_event(obs)
    assert len(obj["spec"]["summary"]) == 1024
    assert "requiresApproval" not in obj["spec"]
    assert agent_event_name(obs) == obj["metadata"]["name"]


def test_invalid_payload_raises():
    with pytest.raises(ValidationError):
        from_agent_event({"spec": {"payload": {"kind": "escalation"}}})
    with pytest.raises(ValidationError):
        from_agent_event({})


def test_approval_helpers():
    from shared_contracts.events import AgentEventPhase, agent_event_phase, is_approval_request

    esc = EscalationEvent(source_agent="a", recommendation="r", escalate_to="human", requires_approval=True)
    obj = to_agent_event(esc)
    assert is_approval_request(obj)
    assert agent_event_phase(obj) is AgentEventPhase.PENDING
    obj["status"] = {"phase": "Approved"}
    assert agent_event_phase(obj) is AgentEventPhase.APPROVED
    assert not is_approval_request(to_agent_event(esc.model_copy(update={"requires_approval": False})))
    assert not is_approval_request(to_agent_event(esc.model_copy(update={"escalate_to": "orchestrator-agent"})))
