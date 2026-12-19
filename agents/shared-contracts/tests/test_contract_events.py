from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from shared_contracts.events import (
    ActionEvent,
    ActionOutcome,
    DecisionEvent,
    EscalationEvent,
    ObservationEvent,
    ResourceRef,
    Severity,
    parse_event,
)

POD = ResourceRef(kind="Pod", name="web-1", namespace="web-apps")
NODE = ResourceRef(kind="Node", name="aks-workload-0")


def make_all():
    return [
        ObservationEvent(
            source_agent="pod-health-agent",
            resource_ref=POD,
            observation_type="CrashLoopBackOff",
            metrics={"restarts": 7, "reason": "Error"},
            severity=Severity.HIGH,
        ),
        DecisionEvent(
            source_agent="pod-health-agent",
            action_type="restart_pod",
            target_resource=POD,
            reasoning="restarts > 5 with the same error",
            confidence=0.9,
            rule="crashloop-restart",
        ),
        ActionEvent(
            source_agent="pod-health-agent",
            action_type="restart_pod",
            target_resource=POD,
            result=ActionOutcome.SUCCEEDED,
            details={"deleted": True},
            rollback_info={"reversible": False},
        ),
        EscalationEvent(
            source_agent="pod-health-agent",
            context={"restarts": 12},
            attempted_rules=["crashloop-restart"],
            recommendation="Investigate the image; restarts did not help",
            target_resource=POD,
        ),
    ]


# ------------------------------------------------------------------ ResourceRef
def test_resource_ref_key_and_str():
    assert POD.key == "Pod/web-apps/web-1"
    assert str(POD) == "pod/web-apps/web-1"
    assert NODE.key == "Node/_cluster/aks-workload-0"
    assert str(NODE) == "node/aks-workload-0"


def test_resource_ref_is_frozen_and_hashable():
    with pytest.raises(ValidationError):
        POD.name = "other"  # type: ignore[misc]
    assert {POD, ResourceRef(kind="Pod", name="web-1", namespace="web-apps")} == {POD}


@pytest.mark.parametrize("kw", [{"kind": "", "name": "x"}, {"kind": "Pod", "name": ""}])
def test_resource_ref_requires_kind_and_name(kw):
    with pytest.raises(ValidationError):
        ResourceRef(**kw)


# --------------------------------------------------------------------- Severity
def test_severity_ordering():
    order = [Severity.INFO, Severity.LOW, Severity.MEDIUM, Severity.HIGH, Severity.CRITICAL]
    assert sorted(reversed(order)) == order
    assert Severity.CRITICAL > Severity.HIGH >= Severity.HIGH
    assert Severity.LOW < Severity.MEDIUM <= Severity.MEDIUM
    assert Severity("high") is Severity.HIGH


def test_severity_compare_with_other_type_is_not_implemented():
    assert Severity.HIGH.__gt__(3) is NotImplemented


# ----------------------------------------------------------------------- models
def test_event_defaults():
    ev = make_all()[0]
    assert ev.kind == "observation" and ev.event_type == "observation"
    assert len(ev.event_id) == 32
    assert ev.timestamp.tzinfo is not None
    assert ev.correlation_id is None


def test_event_ids_are_unique():
    assert len({e.event_id for e in make_all() + make_all()}) == 8


def test_naive_timestamp_becomes_utc():
    ev = ObservationEvent(source_agent="a", resource_ref=POD, observation_type="x", timestamp=datetime(2026, 1, 1))
    assert ev.timestamp.tzinfo == UTC


def test_aware_timestamp_is_converted_to_utc():
    cet = timezone(timedelta(hours=1))
    ev = ObservationEvent(
        source_agent="a", resource_ref=POD, observation_type="x", timestamp=datetime(2026, 1, 1, 13, tzinfo=cet)
    )
    assert ev.timestamp == datetime(2026, 1, 1, 12, tzinfo=UTC)
    assert ev.timestamp.utcoffset() == timedelta(0)


def test_extra_fields_are_rejected():
    with pytest.raises(ValidationError):
        ObservationEvent(source_agent="a", resource_ref=POD, observation_type="x", unexpected=1)


def test_source_agent_required():
    with pytest.raises(ValidationError):
        ObservationEvent(source_agent="", resource_ref=POD, observation_type="x")


@pytest.mark.parametrize("confidence", [-0.01, 1.01])
def test_decision_confidence_bounds(confidence):
    with pytest.raises(ValidationError):
        DecisionEvent(
            source_agent="a", action_type="restart_pod", target_resource=POD, reasoning="r", confidence=confidence
        )


def test_decision_defaults():
    d = make_all()[1]
    assert d.requires_approval is False and d.parameters == {}


def test_action_event_requires_known_outcome():
    with pytest.raises(ValidationError):
        ActionEvent(source_agent="a", action_type="restart_pod", target_resource=POD, result="exploded")


def test_escalation_defaults():
    e = EscalationEvent(source_agent="a", recommendation="look at it")
    assert e.severity is Severity.HIGH
    assert e.escalate_to == "human"
    assert e.requires_approval is True
    assert e.target_resource is None


def test_escalation_requires_recommendation():
    with pytest.raises(ValidationError):
        EscalationEvent(source_agent="a", recommendation="")


# ------------------------------------------------------------------ parse_event
@pytest.mark.parametrize("event", make_all(), ids=lambda e: e.kind)
def test_parse_event_roundtrip_json(event):
    parsed = parse_event(event.model_dump_json())
    assert type(parsed) is type(event)
    assert parsed == event


@pytest.mark.parametrize("event", make_all(), ids=lambda e: e.kind)
def test_parse_event_roundtrip_dict_and_bytes(event):
    assert parse_event(event.model_dump(mode="json")) == event
    assert parse_event(event.model_dump_json().encode()) == event


def test_parse_event_unknown_kind():
    with pytest.raises(ValidationError):
        parse_event({"kind": "gossip", "source_agent": "a"})
