"""End-to-end through the real ActionExecutor + guardrails with a mocked Kubernetes API."""

from unittest.mock import MagicMock

import pytest
from kubernetes import client
from prometheus_client import REGISTRY

from agent_shared.actions import ActionExecutor
from agent_shared.guardrails import Guardrails
from agent_shared.loop import Decision, deployment_ref
from scaling_agent.agent import ScalingAgent
from scaling_agent.config import Config
from scaling_agent.observe import ContainerView, DeploymentView, HpaView, Snapshot
from scaling_agent.rules import RuleEngine
from shared_contracts.actions import ActionType
from shared_contracts.events import ActionEvent, ActionOutcome, DecisionEvent, EscalationEvent
from shared_contracts.guardrails import CooldownTracker

NS = "web-apps"
MI = 1024 * 1024
NOW = 1_800_000_000.0


class ListSink:
    def __init__(self):
        self.events = []

    def publish(self, e):
        self.events.append(e)

    def of(self, cls):
        return [e for e in self.events if isinstance(e, cls)]


def k8s_dep(replicas=4, annotations=None):
    return client.V1Deployment(
        metadata=client.V1ObjectMeta(
            name="web",
            namespace=NS,
            uid="d",
            annotations={"agents.io/min-replicas": "2", "agents.io/max-replicas": "10", **(annotations or {})},
        ),
        spec=client.V1DeploymentSpec(
            replicas=replicas,
            selector=client.V1LabelSelector(match_labels={"app": "web"}),
            template=client.V1PodTemplateSpec(
                spec=client.V1PodSpec(
                    containers=[
                        client.V1Container(
                            name="app",
                            resources=client.V1ResourceRequirements(
                                requests={"memory": "256Mi"}, limits={"memory": "512Mi"}
                            ),
                        )
                    ]
                )
            ),
        ),
        status=client.V1DeploymentStatus(ready_replicas=replicas),
    )


def k8s_hpa(min_=2, max_=10):
    return client.V2HorizontalPodAutoscaler(
        metadata=client.V1ObjectMeta(name="web", namespace=NS),
        spec=client.V2HorizontalPodAutoscalerSpec(
            min_replicas=min_,
            max_replicas=max_,
            scale_target_ref=client.V2CrossVersionObjectReference(api_version="apps/v1", kind="Deployment", name="web"),
        ),
    )


@pytest.fixture
def k8s():
    m = MagicMock()
    m.get_deployment.return_value = k8s_dep()
    m.find_hpa_for_deployment.return_value = None
    m.list_nodes.return_value = []
    return m


@pytest.fixture
def world(k8s, monkeypatch):
    monkeypatch.delenv("AGENT_COOLDOWN_SCALE", raising=False)
    sink = ListSink()
    tick = lambda: NOW  # noqa: E731
    executor = ActionExecutor(
        "scaling-agent", k8s=k8s, guardrails=Guardrails(tracker=CooldownTracker(tick)), sink=sink, dry_run=False
    )
    collector = MagicMock()
    cfg = Config()
    agent = ScalingAgent(cfg, collector, RuleEngine(cfg, clock=tick), executor, sink, clock=tick)
    return agent, collector, sink


def view(replicas=4, hpa=None, **kw):
    base = {
        "namespace": NS,
        "name": "web",
        "replicas": replicas,
        "min_replicas": 2,
        "max_replicas": 10,
        "cpu_now": 0.5,
        "cpu_min_high_window": 0.5,
        "cpu_max_low_window": 0.5,
        "hpa": hpa,
        "containers": [ContainerView("app", mem_request=256 * MI, mem_limit=512 * MI, cpu_request=0.1)],
    }
    base.update(kw)
    return DeploymentView(**base)


def run(agent, collector, *views):
    collector.collect.return_value = Snapshot(list(views))
    return agent.run_once()


def test_scale_up_end_to_end(world, k8s):
    agent, collector, sink = world
    ((decision, result),) = run(agent, collector, view(cpu_min_high_window=0.9))

    assert result.outcome is ActionOutcome.SUCCEEDED
    ((ns, name, body), _) = k8s.patch_deployment.call_args
    assert (ns, name, body["spec"]) == (NS, "web", {"replicas": 6})
    assert "agents.io/last-action.scale_deployment" in body["metadata"]["annotations"]
    (dec,) = sink.of(DecisionEvent)
    assert (dec.rule, dec.action_type, dec.source_agent) == ("cpu-high-scale-up", "scale_deployment", "scaling-agent")
    (act,) = sink.of(ActionEvent)
    assert act.rollback_info["replicas"] == 4
    k8s.create_event.assert_called()  # K8s Event on the deployment


def test_hpa_managed_adjusts_hpa_never_replicas(world, k8s):
    agent, collector, sink = world
    k8s.find_hpa_for_deployment.return_value = k8s_hpa()
    ((_, result),) = run(agent, collector, view(cpu_min_high_window=0.9, hpa=HpaView("web", 2, 10)))

    assert result.outcome is ActionOutcome.SUCCEEDED
    k8s.patch_hpa.assert_called_once_with(NS, "web", {"spec": {"minReplicas": 6, "maxReplicas": 10}})
    for call in k8s.patch_deployment.call_args_list:  # only the last-action annotation
        assert "replicas" not in call.args[2].get("spec", {})
    assert sink.of(ActionEvent)[0].rollback_info == {
        "action": "adjust_hpa",
        "namespace": NS,
        "deployment": "web",
        "min_replicas": 2,
        "max_replicas": 10,
    }


def test_second_scale_inside_cooldown_is_skipped_quietly(world, k8s):
    agent, collector, sink = world
    run(agent, collector, view(cpu_min_high_window=0.9))
    k8s.get_deployment.return_value = k8s_dep(
        replicas=6, annotations={"agents.io/last-action.scale_deployment": "2027-01-15T08:00:00Z"}
    )
    handled = run(agent, collector, view(replicas=6, cpu_min_high_window=0.9))
    assert [(d.rule, result) for d, result in handled] == [("cpu-high-scale-up", None)]
    assert len(sink.of(DecisionEvent)) == 1 and k8s.patch_deployment.call_count == 1


def test_guardrail_block_escalates_to_human(world, k8s):
    """A decision the guardrails refuse (here: HPA appeared between observe and act) escalates."""
    agent, collector, sink = world
    k8s.find_hpa_for_deployment.return_value = k8s_hpa()
    ((_, result),) = run(agent, collector, view(cpu_min_high_window=0.9))  # observed without HPA

    assert result.outcome is ActionOutcome.BLOCKED
    k8s.patch_deployment.assert_not_called()
    (esc,) = sink.of(EscalationEvent)
    assert (esc.attempted_rules, esc.requires_approval) == (["cpu-high-scale-up-blocked"], True)
    assert any("HPA" in v for v in esc.context["guardrail_violations"])


def test_capacity_request_reaches_node_pool_agent(world, k8s):
    agent, collector, sink = world
    handled = run(agent, collector, view(cpu_min_high_window=0.9, pods_that_fit=0))

    assert [d.rule for d, _ in handled] == ["cpu-high-scale-up", "capacity-request"]
    (esc,) = sink.of(EscalationEvent)
    assert (esc.escalate_to, esc.requires_approval) == ("node-pool-agent", False)
    assert esc.context["metrics"]["pods_needed"] == 2
    assert k8s.patch_deployment.called  # the scale-up still happens; the autoscaler adds nodes


def test_capacity_request_deduplicated(world, k8s):
    agent, collector, sink = world
    run(agent, collector, view(cpu_min_high_window=0.9, pods_that_fit=0))
    run(agent, collector, view(cpu_min_high_window=0.9, pods_that_fit=0))
    assert len(sink.of(EscalationEvent)) == 1


def test_memory_patch_end_to_end(world, k8s):
    agent, collector, sink = world
    k8s.list_nodes.return_value = []
    v = view(containers=[ContainerView("app", mem_request=256 * MI, mem_limit=512 * MI, memory_ratio=0.92)])
    ((_, result),) = run(agent, collector, v)

    assert result.outcome is ActionOutcome.SUCCEEDED
    body = k8s.patch_deployment.call_args.args[2]
    assert body["spec"]["template"]["spec"]["containers"] == [
        {"name": "app", "resources": {"requests": {"memory": "295Mi"}}}
    ]


def test_dispatch_rejects_foreign_actions(world):
    agent, _, _ = world
    with pytest.raises(ValueError, match="scaling-agent does not perform"):
        agent.dispatch(Decision("x", "action", deployment_ref(NS, "web"), "r", action=ActionType.CORDON_NODE))


def test_export_gauges(world):
    agent, collector, _ = world
    run(agent, collector, view(replicas=5, cpu_now=0.42, queue_depth=7.0, pods_that_fit=3))
    labels = {"namespace": NS, "deployment": "web"}
    assert REGISTRY.get_sample_value("agents_scaling_replicas", labels) == 5
    assert REGISTRY.get_sample_value("agents_scaling_cpu_utilization", labels) == 0.42
    assert REGISTRY.get_sample_value("agents_scaling_queue_depth", labels) == 7.0
    assert REGISTRY.get_sample_value("agents_scaling_pods_that_fit", labels) == 3
    run(agent, collector)  # deployment gone -> series cleared
    assert REGISTRY.get_sample_value("agents_scaling_replicas", labels) is None


# ------------------------------------------------------------- AgentEvent inbox
def pending_escalation(kind="Pod", rule="pending-insufficient-resources"):
    from shared_contracts.events import ResourceRef, Severity

    return EscalationEvent(
        source_agent="pod-health-agent",
        recommendation="pod Pending 3 min on insufficient resources",
        severity=Severity.MEDIUM,
        target_resource=ResourceRef(kind=kind, name="web-x", namespace=NS),
        escalate_to="scaling-agent",
        requires_approval=False,
        attempted_rules=[rule],
        context={"metrics": {"age_seconds": 180}},
    )


def capacity(fits, eligible=2):
    from scaling_agent.observe import PodCapacity

    return PodCapacity(owner=("Deployment", "web"), cpu=0.5, memory=512 * MI, eligible_nodes=eligible, fits=fits)


def handle(agent, event):
    from shared_contracts.events import to_agent_event

    return agent.handle_agent_event(to_agent_event(event))


def test_pending_pod_without_room_is_forwarded_to_node_pool(world):
    from shared_contracts.events import AgentEventPhase

    agent, collector, sink = world
    collector.pod_capacity.return_value = capacity(0)
    src = pending_escalation()
    h = handle(agent, src)

    assert h.phase is AgentEventPhase.FORWARDED
    (fwd,) = sink.of(EscalationEvent)
    assert h.forwarded_to == f"escalation-{fwd.event_id}"
    assert (fwd.escalate_to, fwd.correlation_id, fwd.requires_approval) == ("node-pool-agent", src.event_id, False)
    assert fwd.attempted_rules == ["pending-insufficient-resources", "capacity-request"]
    assert "requests 0.5 CPU / 512Mi" in fwd.recommendation and "Deployment/web" in fwd.recommendation
    assert fwd.context["pods_that_fit"] == 0 and fwd.context["escalation"] == src.context
    collector.pod_capacity.assert_called_once_with(NS, "web-x")


@pytest.mark.parametrize(
    ("cap", "expect"),
    [(None, "gone or scheduled"), ("no-requests", "not a capacity problem"), (3, "3 pods of this shape fit")],
)
def test_pending_pod_resolved_without_forwarding(world, cap, expect):
    from shared_contracts.events import AgentEventPhase

    agent, collector, sink = world
    collector.pod_capacity.return_value = (
        None if cap is None else capacity(None) if cap == "no-requests" else capacity(cap)
    )
    h = handle(agent, pending_escalation())
    assert h.phase is AgentEventPhase.RESOLVED and expect in h.message
    assert not sink.events


def test_other_escalations_rejected(world):
    from shared_contracts.events import AgentEventPhase

    agent, collector, _ = world
    assert handle(agent, pending_escalation(rule="something-else")).phase is AgentEventPhase.REJECTED
    assert handle(agent, pending_escalation(kind="Deployment")).phase is AgentEventPhase.REJECTED
    collector.pod_capacity.assert_not_called()
