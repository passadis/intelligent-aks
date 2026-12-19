"""Step 19: events about integration-test workloads (annotation agents.io/e2e=true) are marked e2e."""

import json
from types import SimpleNamespace
from unittest.mock import MagicMock

from kubernetes.client.exceptions import ApiException

from agent_shared.actions import E2EMarker, MultiSink
from agent_shared.notifications import Notification, NotificationSink
from shared_contracts.events import (
    LABEL_E2E,
    ActionEvent,
    ActionOutcome,
    DecisionEvent,
    EscalationEvent,
    ObservationEvent,
    ResourceRef,
    Severity,
    parse_event,
    to_agent_event,
)

DEP = ResourceRef(kind="Deployment", name="e2e-oom", namespace="web-apps")
POD = ResourceRef(kind="Pod", name="e2e-crash-7d9-abc", namespace="web-apps")
NODE = ResourceRef(kind="Node", name="aks-workload-1")


def obj(annotations):
    return SimpleNamespace(metadata=SimpleNamespace(annotations=annotations))


def decision(target=POD):
    return DecisionEvent(
        source_agent="pod-health-agent", action_type="restart_pod", target_resource=target, reasoning="r", confidence=1
    )


def action(target=POD, e2e=False):
    return ActionEvent(
        source_agent="pod-health-agent",
        action_type="restart_pod",
        target_resource=target,
        result=ActionOutcome.SUCCEEDED,
        e2e=e2e,
    )


# ------------------------------------------------------------------ contract
def test_e2e_is_serialized_only_when_set():
    real = action()
    assert "e2e" not in real.model_dump(mode="json") and '"e2e"' not in real.model_dump_json()
    test = action(e2e=True)
    assert test.model_dump(mode="json")["e2e"] is True
    assert parse_event(test.model_dump_json()).e2e is True
    assert parse_event(real.model_dump(mode="json")).e2e is False


def test_agent_event_label_only_for_test_runs():
    assert LABEL_E2E not in to_agent_event(action())["metadata"]["labels"]
    manifest = to_agent_event(action(e2e=True))
    assert manifest["metadata"]["labels"][LABEL_E2E] == "true"
    assert manifest["spec"]["payload"]["e2e"] is True


# -------------------------------------------------------------------- marker
def test_marks_annotated_deployment_and_pod():
    k8s = MagicMock()
    k8s.get_deployment.return_value = obj({"agents.io/e2e": "true"})
    k8s.get_pod.return_value = obj({"agents.io/e2e": "True"})
    m = E2EMarker(k8s)
    assert m(action(DEP)).e2e and m(action(POD)).e2e
    k8s.get_deployment.assert_called_once_with("web-apps", "e2e-oom")


def test_real_workloads_nodes_and_failures_are_not_marked():
    k8s = MagicMock()
    k8s.get_deployment.return_value = obj({"agents.io/e2e": "false"})
    k8s.get_pod.side_effect = ApiException(status=404)
    m = E2EMarker(k8s)
    assert not m(action(DEP)).e2e
    assert not m(action(POD)).e2e
    assert not m(action(NODE)).e2e
    k8s.get_node.assert_not_called()
    event = ObservationEvent(source_agent="a", resource_ref=DEP, observation_type="x")
    assert m(event) is event  # unchanged, not copied


def test_pod_resolved_at_decision_stays_marked_after_deletion():
    clock = [0.0]
    k8s = MagicMock()
    k8s.get_pod.return_value = obj({"agents.io/e2e": "true"})
    m = E2EMarker(k8s, ttl_seconds=900, clock=lambda: clock[0])
    assert m(decision()).e2e
    k8s.get_pod.side_effect = ApiException(status=404)  # restart_pod deleted it
    clock[0] = 30
    assert m(action()).e2e
    assert k8s.get_pod.call_count == 1
    clock[0] = 1000  # past the TTL: looked up again
    assert not m(action()).e2e


def test_cache_is_bounded():
    k8s = MagicMock()
    k8s.get_deployment.return_value = obj({})
    m = E2EMarker(k8s, max_entries=2)
    for i in range(5):
        m.is_e2e(ResourceRef(kind="Deployment", name=f"d{i}", namespace="web-apps"))
    assert len(m._cache) == 2


def test_already_marked_events_are_not_looked_up():
    k8s = MagicMock()
    e = action(e2e=True)
    assert E2EMarker(k8s)(e) is e
    k8s.get_pod.assert_not_called()


# ---------------------------------------------------------------- multisink
class ListSink:
    def __init__(self):
        self.events = []

    def publish(self, event):
        self.events.append(event)


def test_multisink_marks_before_every_sink():
    a, b = ListSink(), ListSink()
    MultiSink(a, b, marker=lambda e: e.model_copy(update={"e2e": True})).publish(action())
    assert a.events[0].e2e and b.events[0].e2e


def test_multisink_publishes_unmarked_when_the_marker_fails():
    a = ListSink()

    def broken(_):
        raise RuntimeError("boom")

    MultiSink(a, marker=broken).publish(action())
    assert len(a.events) == 1 and not a.events[0].e2e


# ------------------------------------------------------------- notification
def test_notification_line_prefix():
    n = Notification(agent="scaling-agent", action="scale_deployment", resource="x", details="d", e2e=True)
    assert n.line.startswith("[E2E] [scaling-agent] scale_deployment on x")
    assert not Notification(agent="a", action="b", resource="c", details="d").line.startswith("[E2E]")


def test_sink_carries_e2e_into_notifications():
    sent = []
    notifier = SimpleNamespace(notify=sent.append, link=lambda name: f"https://ops/events/{name}")
    sink = NotificationSink(notifier)
    sink.publish(action(e2e=True))
    sink.publish(
        EscalationEvent(
            source_agent="pod-health-agent",
            recommendation="OOM at the cap",
            severity=Severity.HIGH,
            target_resource=DEP,
            escalate_to="human",
            requires_approval=True,
            e2e=True,
        )
    )
    assert [n.e2e for n in sent] == [True, True]
    assert all(n.line.startswith("[E2E] ") for n in sent)
    assert json.dumps(sent[1].line)  # plain text
