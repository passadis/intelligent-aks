import asyncio
from unittest.mock import MagicMock

import pytest
from kubernetes import client
from kubernetes.client.exceptions import ApiException

from agent_shared.actions import ActionExecutor
from agent_shared.guardrails import Guardrails
from pod_health_agent.agent import PodHealthAgent
from pod_health_agent.config import Config
from pod_health_agent.observe import ContainerRef, CrashLoop, NodePressure, OOMKill, Snapshot
from pod_health_agent.rules import RuleEngine, RuleState
from shared_contracts.events import ActionEvent, ActionOutcome, DecisionEvent, EscalationEvent, ObservationEvent
from shared_contracts.guardrails import CooldownTracker

NS = "web-apps"


class ListSink:
    def __init__(self):
        self.events = []

    def publish(self, e):
        self.events.append(e)

    def of(self, cls):
        return [e for e in self.events if isinstance(e, cls)]


@pytest.fixture
def clock():
    return [1_800_000_000.0]


@pytest.fixture
def k8s():
    m = MagicMock()
    m.find_hpa_for_deployment.return_value = None
    m.list_nodes.return_value = []
    m.delete_pod.return_value = True
    return m


@pytest.fixture
def world(k8s, clock, monkeypatch):
    monkeypatch.delenv("AGENT_COOLDOWN_SCALE", raising=False)
    sink = ListSink()
    tick = lambda: clock[0]  # noqa: E731
    executor = ActionExecutor(
        "pod-health-agent", k8s=k8s, guardrails=Guardrails(tracker=CooldownTracker(tick)), sink=sink, dry_run=False
    )
    collector = MagicMock()
    collector.collect.return_value = Snapshot(taken_at=clock[0])
    cfg = Config()
    agent = PodHealthAgent(cfg, collector, RuleEngine(cfg, RuleState(tick)), executor, sink, clock=tick)
    return agent, collector, sink


def k8s_objects(k8s, ready=3, protected=False):
    ann = {"agents.io/protected": "true"} if protected else {}
    dep = client.V1Deployment(
        metadata=client.V1ObjectMeta(name="web", namespace=NS, uid="d", annotations=ann),
        spec=client.V1DeploymentSpec(
            replicas=3,
            selector=client.V1LabelSelector(match_labels={"app": "web"}),
            template=client.V1PodTemplateSpec(
                spec=client.V1PodSpec(
                    containers=[
                        client.V1Container(
                            name="app",
                            resources=client.V1ResourceRequirements(
                                requests={"memory": "128Mi"}, limits={"memory": "256Mi"}
                            ),
                        )
                    ]
                )
            ),
        ),
        status=client.V1DeploymentStatus(ready_replicas=ready),
    )
    rs = client.V1ReplicaSet(
        metadata=client.V1ObjectMeta(
            name="web-abc12",
            owner_references=[
                client.V1OwnerReference(api_version="apps/v1", kind="Deployment", name="web", uid="d", controller=True)
            ],
        ),
        spec=client.V1ReplicaSetSpec(selector=client.V1LabelSelector()),
    )
    pod = client.V1Pod(
        metadata=client.V1ObjectMeta(
            name="web-abc12-xyz01",
            namespace=NS,
            uid="p",
            owner_references=[
                client.V1OwnerReference(
                    api_version="apps/v1", kind="ReplicaSet", name="web-abc12", uid="r", controller=True
                )
            ],
        ),
        status=client.V1PodStatus(conditions=[client.V1PodCondition(type="Ready", status="False")]),
    )
    k8s.get_deployment.return_value = dep
    k8s.apps.read_namespaced_replica_set.return_value = rs
    k8s.get_pod.return_value = pod


def crashloop(restarts=6):
    return CrashLoop(ContainerRef(NS, "web-abc12-xyz01", "app"), restarts, "Error", 1, "Deployment", "web")


# ------------------------------------------------------------------- actions
def test_crashloop_restart_end_to_end(world, k8s):
    agent, collector, sink = world
    k8s_objects(k8s)
    collector.collect.return_value = Snapshot(taken_at=0, crashloops=[crashloop()])
    ((decision, result),) = agent.run_once()

    assert result.outcome is ActionOutcome.SUCCEEDED
    k8s.delete_pod.assert_called_once_with(NS, "web-abc12-xyz01")
    (dec,) = sink.of(DecisionEvent)
    assert (dec.rule, dec.action_type, dec.source_agent) == ("crashloop-restart", "restart_pod", "pod-health-agent")
    assert [e.result for e in sink.of(ActionEvent)] == [ActionOutcome.SUCCEEDED]
    assert agent.engine.state.owner_restarts_last_hour("Deployment/web-apps/web") == 1


def test_action_in_cooldown_is_skipped_silently(world, k8s):
    agent, collector, sink = world
    k8s_objects(k8s)
    collector.collect.return_value = Snapshot(taken_at=0, crashloops=[crashloop()])
    agent.run_once()
    n = len(sink.events)
    ((_, result),) = agent.run_once()
    assert result is None and len(sink.events) == n


def test_oom_patches_deployment(world, k8s):
    agent, collector, sink = world
    k8s_objects(k8s)
    collector.collect.return_value = Snapshot(
        taken_at=0,
        ooms=[OOMKill(ContainerRef(NS, "web-abc12-xyz01", "app"), "Deployment", "web", "128Mi", "256Mi", "2Gi")],
    )
    ((_, result),) = agent.run_once()
    assert result.success
    body = k8s.patch_deployment.call_args.args[2]
    assert body["spec"]["template"]["spec"]["containers"] == [
        {"name": "app", "resources": {"requests": {"memory": "160Mi"}, "limits": {"memory": "320Mi"}}}
    ]


def test_guardrail_block_becomes_escalation(world, k8s):
    agent, collector, sink = world
    k8s_objects(k8s, protected=True)
    collector.collect.return_value = Snapshot(taken_at=0, crashloops=[crashloop()])
    ((_, result),) = agent.run_once()
    assert result.outcome is ActionOutcome.BLOCKED
    (esc,) = sink.of(EscalationEvent)
    assert esc.attempted_rules == ["crashloop-restart-blocked"] and esc.requires_approval
    assert "protected" in esc.context["guardrail_violations"][0]


def test_failed_action_escalates_to_orchestrator(world, k8s):
    agent, collector, sink = world
    k8s_objects(k8s)
    k8s.delete_pod.side_effect = ApiException(status=500, reason="boom")
    collector.collect.return_value = Snapshot(taken_at=0, crashloops=[crashloop()])
    agent.run_once()
    (esc,) = sink.of(EscalationEvent)
    assert (esc.attempted_rules, esc.escalate_to) == (["crashloop-restart-failed"], "orchestrator-agent")


def test_disk_pressure_cleanup_uses_watched_namespaces(world, k8s):
    agent, collector, sink = world
    node = client.V1Node(metadata=client.V1ObjectMeta(name="n1"), spec=client.V1NodeSpec(unschedulable=True))
    k8s.get_node.return_value = node
    k8s.list_pods_on_node.return_value = []
    collector.collect.return_value = Snapshot(taken_at=0, node_pressure=[NodePressure("n1", ["DiskPressure"], True)])
    agent.run_once()
    actions = [e.action_type for e in sink.of(ActionEvent) if e.action_type != "create_event"]
    assert actions == ["cleanup_node"]


def test_cordon_blocked_by_blast_radius_escalates(world, k8s):
    agent, collector, sink = world
    n = client.V1Node(
        metadata=client.V1ObjectMeta(name="n1", labels={"kubernetes.azure.com/agentpool": "workload"}),
        spec=client.V1NodeSpec(),
        status=client.V1NodeStatus(
            allocatable={"memory": "16Gi", "cpu": "4"}, conditions=[client.V1NodeCondition(type="Ready", status="True")]
        ),
    )
    k8s.get_node.return_value = n
    k8s.list_nodes.return_value = [n]
    collector.collect.return_value = Snapshot(taken_at=0, node_pressure=[NodePressure("n1", ["MemoryPressure"])])
    agent.run_once()
    rules = sorted(r for e in sink.of(EscalationEvent) for r in e.attempted_rules)
    assert rules == ["node-memory-pressure-alert", "node-memory-pressure-blocked"]
    k8s.patch_node.assert_not_called()


# --------------------------------------------------------------- escalations
def test_escalation_emits_event_and_k8s_warning_once(world, k8s, clock):
    agent, collector, sink = world
    collector.collect.return_value = Snapshot(taken_at=0, crashloops=[crashloop(restarts=11)])
    agent.run_once()
    agent.run_once()
    (esc,) = sink.of(EscalationEvent)
    assert esc.escalate_to == "human" and esc.requires_approval and esc.target_resource.name == "web-abc12-xyz01"
    kw = k8s.create_event.call_args.kwargs
    assert (kw["type_"], kw["reason"]) == ("Warning", "AgentEscalation")
    assert k8s.create_event.call_count == 1
    clock[0] += 1801
    agent.run_once()
    assert len(sink.of(EscalationEvent)) == 2


def test_observations_are_deduplicated(world, clock):
    agent, collector, sink = world
    collector.collect.return_value = Snapshot(taken_at=0, crashloops=[crashloop(restarts=2)])
    agent.run_once()
    agent.run_once()
    (obs,) = sink.of(ObservationEvent)
    assert obs.observation_type == "CrashLoopBackOff" and obs.metrics["restarts"] == 2
    clock[0] += 601
    agent.run_once()
    assert len(sink.of(ObservationEvent)) == 2


# ---------------------------------------------------------------------- loop
def test_last_success_is_tracked(world):
    agent, _, _ = world
    assert agent.last_success is None
    agent.run_once()
    assert agent.last_success is not None


async def test_run_forever_survives_errors(world):
    agent, collector, _ = world
    collector.collect.side_effect = [RuntimeError("prometheus down"), Snapshot(taken_at=0)]
    object.__setattr__(agent.cfg, "loop_interval_seconds", 0)  # frozen dataclass
    task = asyncio.create_task(agent.run_forever())
    for _ in range(50):
        await asyncio.sleep(0.01)
        if collector.collect.call_count >= 2:
            break
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert collector.collect.call_count >= 2 and agent.last_success is not None


def test_unknown_action_is_refused(world):
    from pod_health_agent.rules import Decision, pod_ref
    from shared_contracts.actions import ActionType

    agent, _, _ = world
    with pytest.raises(ValueError):
        agent.dispatch(Decision("x", "action", pod_ref(NS, "p"), "r", action=ActionType.DRAIN_NODE))
