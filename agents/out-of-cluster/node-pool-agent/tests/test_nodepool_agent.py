"""The agent end to end: real AksExecutor + guardrails, fake ARM adapter, mocked Kubernetes API."""

from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from kubernetes.client.exceptions import ApiException
from nodepool_builders import NOW, FakeAks, config, issue, node, pod, pool, snapshot, versions, view

from agent_shared.guardrails import Guardrails
from agent_shared.loop import deployment_ref, pod_ref
from node_pool_agent.agent import NodePoolAgent
from node_pool_agent.executor import COOLDOWNS, AksExecutor
from node_pool_agent.rules import RuleEngine, pool_ref
from shared_contracts.actions import ActionType
from shared_contracts.events import (
    ActionEvent,
    ActionOutcome,
    AgentEventPhase,
    DecisionEvent,
    EscalationEvent,
    Severity,
    to_agent_event,
)
from shared_contracts.guardrails import CooldownTracker

AGENT_TAINT = [("role", "agent", "NoSchedule")]


class ListSink:
    def __init__(self):
        self.events = []

    def publish(self, e):
        self.events.append(e)

    def of(self, cls):
        return [e for e in self.events if isinstance(e, cls)]


class World:
    def __init__(self, monkeypatch, *pools):
        monkeypatch.delenv("AGENT_COOLDOWN_SCALE", raising=False)
        self.now = [NOW]
        self.aks = FakeAks(*pools)
        self.k8s = MagicMock(name="K8sClient")
        self.k8s.list_agent_events.return_value = []
        self.k8s.list_nodes.return_value = [
            node("aks-workload-1-vmss000000"),
            node("aks-agent-1-vmss000000", pool="agent", taints=AGENT_TAINT),
            node("aks-system-1-vmss000000", pool="system", taints=[("CriticalAddonsOnly", "true", "NoSchedule")]),
        ]
        self.sink = ListSink()
        guardrails = Guardrails(tracker=CooldownTracker(clock=lambda: self.now[0]), cooldowns=COOLDOWNS)
        self.executor = AksExecutor(
            "node-pool-agent", self.aks, k8s=self.k8s, guardrails=guardrails, sink=self.sink, dry_run=False
        )
        self.collector = MagicMock()
        self.cfg = config()
        self.agent = NodePoolAgent(
            self.cfg, self.collector, RuleEngine(self.cfg), self.executor, self.sink, clock=lambda: self.now[0]
        )

    def run(self, snap):
        self.collector.collect.return_value = snap
        return self.agent.run_once()

    def escalation(self, rule, target, source="scaling-agent"):
        e = EscalationEvent(
            source_agent=source,
            context={},
            attempted_rules=[rule],
            recommendation="more node capacity needed",
            severity=Severity.MEDIUM,
            target_resource=target,
            escalate_to="node-pool-agent",
        )
        return to_agent_event(e)


@pytest.fixture
def world(monkeypatch):
    return World(monkeypatch, pool(count=8, max_count=8), pool("agent", count=1, min_count=1, max_count=3))


HOT = {"cpu": 0.9, "memory": 0.6}


# ------------------------------------------------------------------- scale_node_pool
def test_high_utilization_raises_max_with_events_and_rollback_info(world):
    [(d, result)] = world.run(snapshot([view(world.aks.get_pool("workload"), high=HOT)]))
    assert result.outcome is ActionOutcome.SUCCEEDED
    assert world.aks.updates == [("workload", None, 10)]
    assert result.rollback_info == {
        "action": "scale_node_pool",
        "node_pool": "workload",
        "max_count": 8,
        "min_count": 2,
    }
    assert result.details["from_max_count"] == 8 and result.details["to_max_count"] == 10
    [action] = world.sink.of(ActionEvent)
    assert action.action_type == "scale_node_pool" and action.result is ActionOutcome.SUCCEEDED
    ns, ref, message = world.k8s.create_event.call_args.args[:3]
    assert ns == "default" and ref.kind == "AgentPool" and ref.name == "workload"
    assert "scale_node_pool succeeded" in message


def test_second_raise_within_cooldown_is_skipped_quietly(world):
    world.run(snapshot([view(world.aks.get_pool("workload"), high=HOT)]))
    world.aks.pools["workload"] = pool(count=10, max_count=10)  # the autoscaler used the new room
    world.now[0] += 600
    [(d, result)] = world.run(snapshot([view(world.aks.get_pool("workload"), high=HOT)]))
    assert result is None  # cooldown: no blocked action, no escalation
    assert len(world.aks.updates) == 1 and world.sink.of(EscalationEvent) == []
    world.now[0] += 1800
    world.run(snapshot([view(world.aks.get_pool("workload"), high=HOT)]))
    assert world.aks.updates[-1] == ("workload", None, 12)


def test_new_max_above_15_waits_for_approval(world):
    world.aks.pools["workload"] = pool(count=14, max_count=14)
    [(d, result)] = world.run(snapshot([view(world.aks.get_pool("workload"), high=HOT)]))
    assert result.outcome is ActionOutcome.PENDING_APPROVAL
    assert world.aks.updates == []
    [esc] = world.sink.of(EscalationEvent)
    assert esc.escalate_to == "human" and esc.requires_approval
    assert esc.context["proposed_action"]["action_type"] == "scale_node_pool"
    assert esc.context["proposed_action"]["parameters"]["max_count"] == 16


def test_pending_approval_request_is_not_raised_again(world):
    world.aks.pools["workload"] = pool(count=14, max_count=14)
    snap = snapshot([view(world.aks.get_pool("workload"), high=HOT)])
    world.run(snap)
    [esc] = world.sink.of(EscalationEvent)
    world.k8s.list_agent_events.return_value = [to_agent_event(esc)]
    world.now[0] += 7200
    assert world.run(snap) == [(world.agent.engine.evaluate(snap)[0], None)]
    assert len(world.sink.of(EscalationEvent)) == 1
    assert len([a for a in world.sink.of(ActionEvent) if a.action_type == "scale_node_pool"]) == 1


def test_approved_request_is_executed(world):
    world.aks.pools["workload"] = pool(count=14, max_count=14)
    world.run(snapshot([view(world.aks.get_pool("workload"), high=HOT)]))
    [esc] = world.sink.of(EscalationEvent)
    obj = to_agent_event(esc)
    obj["status"] = {
        "phase": "Approved",
        "approvedBy": "ops@example.com",
        "approvedAt": (esc.timestamp + timedelta(minutes=5)).isoformat(),
    }
    handling = world.agent.handle_approval(obj)
    assert handling.phase is AgentEventPhase.RESOLVED
    assert "approved by ops@example.com" in handling.message
    assert world.aks.updates == [("workload", None, 16)]


def test_failed_arm_update_escalates_to_orchestrator(world):
    world.aks.fail = RuntimeError("ARM 409 OperationNotAllowed")
    [(d, result)] = world.run(snapshot([view(world.aks.get_pool("workload"), high=HOT)]))
    assert result.outcome is ActionOutcome.FAILED
    [esc] = world.sink.of(EscalationEvent)
    assert esc.escalate_to == "orchestrator-agent" and "OperationNotAllowed" in esc.recommendation


def test_low_utilization_lowers_max(world):
    world.aks.pools["workload"] = pool(count=3, max_count=12)
    [(d, result)] = world.run(snapshot([view(world.aks.get_pool("workload"), low={"cpu": 0.1, "memory": 0.2})]))
    assert result.outcome is ActionOutcome.SUCCEEDED
    assert world.aks.updates == [("workload", None, 10)]


def test_requested_max_below_min_fails(world):
    result = world.executor.scale_node_pool("workload", 1)
    assert result.outcome is ActionOutcome.FAILED and "min_count" in result.details["error"]
    assert world.aks.updates == []


# ------------------------------------------------------------------ upgrade_cluster
def test_upgrade_needs_approval_then_runs(world):
    snap = snapshot(versions=versions((1, 35), (1, 37), "1.36.4"), checked=True)
    [(d, result)] = world.run(snap)
    assert result.outcome is ActionOutcome.PENDING_APPROVAL and world.aks.upgrades == []
    [esc] = world.sink.of(EscalationEvent)
    assert esc.context["proposed_action"]["parameters"] == {"kubernetes_version": "1.36.4"}
    world.k8s.list_agent_events.return_value = [to_agent_event(esc)]
    world.now[0] += 86400
    world.run(snap)
    assert len(world.sink.of(EscalationEvent)) == 1  # still pending: not asked again
    obj = to_agent_event(esc)
    obj["status"] = {"phase": "Approved", "approvedBy": "ops@example.com", "approvedAt": esc.timestamp.isoformat()}
    handling = world.agent.handle_approval(obj)
    assert handling.phase is AgentEventPhase.RESOLVED
    assert world.aks.upgrades == ["1.36.4"]
    action = world.sink.of(ActionEvent)[-1]
    assert action.rollback_info["reversible"] is False


# ----------------------------------------------------------------------- NotReady
def test_notready_node_is_drained(world):
    bad = node("aks-workload-1-vmss000001", ready=False, ready_since=NOW - 600)
    world.k8s.get_node.return_value = bad
    world.k8s.list_nodes.return_value = [node("aks-workload-1-vmss000000"), node("aks-workload-1-vmss000002"), bad]
    world.k8s.list_pods_on_node.return_value = [pod("web-1", phase="Running", node_name=bad.metadata.name)]
    [(d, result)] = world.run(snapshot(not_ready=[issue("aks-workload-1-vmss000001")]))
    assert result.outcome is ActionOutcome.SUCCEEDED
    world.k8s.patch_node.assert_called_once_with("aks-workload-1-vmss000001", {"spec": {"unschedulable": True}})
    world.k8s.evict_pod.assert_called_once_with("web-apps", "web-1", 30)


# ------------------------------------------------------------- capacity requests
def test_capacity_request_for_pool_at_max_raises_it(world):
    world.k8s.get_deployment.return_value = SimpleNamespace(
        spec=SimpleNamespace(template=SimpleNamespace(spec=pod().spec))
    )
    h = world.agent.handle_agent_event(world.escalation("capacity-request", deployment_ref("web-apps", "web")))
    assert h.phase is AgentEventPhase.RESOLVED, h.message
    assert "max 8 -> 10: succeeded" in h.message
    assert world.aks.updates == [("workload", None, 10)]


def test_capacity_request_with_headroom_is_resolved(world):
    world.aks.pools["workload"] = pool(count=3, max_count=8)
    world.k8s.get_pod.return_value = pod()
    h = world.agent.handle_agent_event(
        world.escalation("pending-no-fit", pod_ref("web-apps", "web-abc-12345"), "pod-health-agent")
    )
    assert h.phase is AgentEventPhase.RESOLVED and "headroom" in h.message and "workload 3/8" in h.message
    assert world.aks.updates == []


def test_capacity_request_for_gone_or_scheduled_pod_is_resolved(world):
    world.k8s.get_pod.side_effect = ApiException(status=404)
    h = world.agent.handle_agent_event(world.escalation("pending-no-fit", pod_ref("web-apps", "x"), "pod-health-agent"))
    assert h.phase is AgentEventPhase.RESOLVED and "gone" in h.message
    world.k8s.get_pod.side_effect = None
    world.k8s.get_pod.return_value = pod(phase="Running", node_name="aks-workload-1-vmss000000")
    h = world.agent.handle_agent_event(world.escalation("pending-no-fit", pod_ref("web-apps", "x"), "pod-health-agent"))
    assert h.phase is AgentEventPhase.RESOLVED and "scheduled" in h.message


def test_pod_larger_than_any_node_goes_to_a_human(world):
    world.k8s.get_pod.return_value = pod(cpu="16")
    h = world.agent.handle_agent_event(
        world.escalation("pending-no-fit", pod_ref("web-apps", "big"), "pod-health-agent")
    )
    assert h.phase is AgentEventPhase.FORWARDED
    [fwd] = world.sink.of(EscalationEvent)
    assert fwd.escalate_to == "human" and "more nodes cannot help" in fwd.recommendation
    assert world.aks.updates == []


def test_pool_at_max_not_managed_goes_to_a_human(world):
    world.aks.pools["agent"] = pool("agent", count=3, min_count=1, max_count=3)
    world.k8s.get_pod.return_value = pod(
        node_selector={"kubernetes.azure.com/agentpool": "agent"}, tolerations=[("role", "Equal", "agent")]
    )
    h = world.agent.handle_agent_event(world.escalation("pending-no-fit", pod_ref("agents", "a"), "pod-health-agent"))
    assert h.phase is AgentEventPhase.FORWARDED
    [fwd] = world.sink.of(EscalationEvent)
    assert "not managed by node-pool-agent" in fwd.recommendation


def test_other_escalations_are_rejected(world):
    h = world.agent.handle_agent_event(world.escalation("something-else", pod_ref("web-apps", "x")))
    assert h.phase is AgentEventPhase.REJECTED


def test_requested_scale_node_pool_decision_runs_through_guardrails(world):
    e = DecisionEvent(
        source_agent="orchestrator-agent",
        action_type=ActionType.SCALE_NODE_POOL.value,
        target_resource=pool_ref("workload"),
        reasoning="correlated capacity incident",
        confidence=0.8,
        parameters={"node_pool": "workload", "max_count": 20},
        target_agent="node-pool-agent",
    )
    h = world.agent.handle_agent_event(to_agent_event(e))
    assert h.phase is AgentEventPhase.REJECTED and "pending_approval" in h.message
    assert world.aks.updates == []
