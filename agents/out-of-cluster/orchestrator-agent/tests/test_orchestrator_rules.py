"""Correlation rules end to end: AgentEvent feed -> Correlator -> OrchestratorAgent -> executor / events."""

from orchestrator_builders import (
    NODE,
    NOW,
    POD_A,
    POD_B,
    WEB,
    World,
    action,
    agent_event,
    decision,
    deployment,
    escalation,
    hpa,
    node,
    pod,
    service,
)

from agent_shared.loop import deployment_ref, pod_ref
from orchestrator_agent.incidents import MITIGATED, OPEN, RESOLVED, MemoryStore
from shared_contracts.actions import ActionType
from shared_contracts.events import ActionEvent, ActionOutcome, DecisionEvent, EscalationEvent, Severity

NODE_NAME = NODE.name
API = deployment_ref("web-apps", "api")


def _pods(w: World) -> None:
    w.pods = {p.name: pod(p.name, node_name=NODE_NAME) for p in (POD_A, POD_B)}


# ------------------------------------------------------------------ incidents
def test_escalations_open_incidents_and_actions_join_them(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    w.add(
        escalation("pod-health-agent", "crashloop-varied-errors", POD_A, to="orchestrator-agent"),
        action("pod-health-agent", "restart_pod", POD_B, at=NOW - 30),
        action("scaling-agent", "scale_deployment", API),
    )
    w.run()
    inc = w.incident("web-apps/Deployment/web")
    assert inc.status == OPEN and inc.sources == {"pod-health-agent"}
    assert len(inc.events) == 2  # the escalation + the restart of a pod of the same Deployment
    assert any("restart_pod succeeded" in a for a in inc.actions_taken)
    # a routine action without an open incident opens none
    assert not [i for i in w.book.all() if i.subject == "web-apps/Deployment/api"]
    # persisted
    row = next(iter(w.store.rows.values()))
    assert row["incident_id"] == inc.incident_id and row["source_agent"] == "pod-health-agent"
    assert row["status"] == "open" and row["timestamp"] and "crashloop-varied-errors" in row["actions_taken"]


def test_incident_resolves_after_quiet_period_when_events_are_handled(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    [name] = w.add(escalation("pod-health-agent", "oom-at-max", POD_A, approval=True))
    w.run()
    w.now[0] += w.cfg.quiet_seconds + 1
    w.run()
    assert w.incident("web-apps/Deployment/web").status == OPEN  # approval request still pending
    assert w.events[0]["metadata"]["name"] == name
    w.events[0]["status"] = {"phase": "Rejected", "handledBy": "ops-portal", "message": "rejected"}
    w.run()
    inc = w.incident("web-apps/Deployment/web")
    assert inc.status == RESOLVED and inc.resolved_at == w.now[0]
    assert "1 Rejected" in inc.resolution_notes
    assert w.store.rows[(inc.entity()["PartitionKey"], inc.incident_id)]["status"] == "resolved"


def test_notification_only_escalation_does_not_keep_an_incident_open(monkeypatch):
    w = World(monkeypatch)
    w.add(escalation("security-agent", "runs-as-root", WEB, severity=Severity.LOW))
    w.run()
    w.now[0] += w.cfg.quiet_seconds + 1
    w.run()
    assert w.incident("web-apps/Deployment/web").status == RESOLVED


def test_restart_reloads_incidents_and_does_not_double_count(monkeypatch):
    store = MemoryStore()
    w = World(monkeypatch, store=store)
    _pods(w)
    w.add(escalation("scaling-agent", "cpu-high-at-max", WEB, to="orchestrator-agent"))
    w.add(escalation("pod-health-agent", "pending-insufficient-resources", POD_A, to="scaling-agent"))
    w.run()
    first = w.incident("web-apps/Deployment/web")
    assert "capacity" in first.fired
    delegations = len(w.sink.of(DecisionEvent))

    w2 = World(monkeypatch, store=store)
    _pods(w2)
    w2.events = w.events
    w2.run()
    again = w2.incident("web-apps/Deployment/web")
    assert again.incident_id == first.incident_id and len(again.events) == len(first.events)
    assert len(w2.sink.of(DecisionEvent)) == 0 and delegations == 1


# --------------------------------------------------------------- node hotspot
def test_three_agents_on_one_node_cordon_it(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    w.add(
        escalation("pod-health-agent", "node-pid-pressure-alert", NODE),
        action("node-pool-agent", "drain_node", NODE, result=ActionOutcome.FAILED),
        escalation("scaling-agent", "memory-high-at-max", POD_A, to="orchestrator-agent"),
    )
    w.run()
    w.k8s.patch_node.assert_called_once_with(NODE_NAME, {"spec": {"unschedulable": True}})
    inc = w.incident(f"node/{NODE_NAME}")
    assert inc.kind == "node-hotspot" and inc.status == MITIGATED
    assert any("cordon_node" in a and "succeeded" in a for a in inc.actions_taken)
    [done] = [e for e in w.sink.of(ActionEvent) if e.action_type == "cordon_node"]
    assert done.result is ActionOutcome.SUCCEEDED and done.rollback_info
    w.run()  # fires once
    assert w.k8s.patch_node.call_count == 1


def test_two_agents_on_a_node_are_not_enough(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    w.add(
        escalation("pod-health-agent", "node-pid-pressure-alert", NODE),
        action("node-pool-agent", "cordon_node", NODE),
        action("pod-health-agent", "restart_pod", POD_A),
    )
    w.run()
    w.k8s.patch_node.assert_not_called()


def test_old_signals_and_cordoned_nodes_do_not_cordon(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    old = NOW - w.cfg.correlation_window_seconds - 60
    w.add(
        escalation("pod-health-agent", "node-pid-pressure-alert", NODE, at=old),
        action("node-pool-agent", "drain_node", NODE),
        escalation("scaling-agent", "memory-high-at-max", POD_A, to="orchestrator-agent"),
    )
    w.run()
    w.k8s.patch_node.assert_not_called()

    w2 = World(monkeypatch)
    _pods(w2)
    w2.nodes[1] = node(NODE_NAME, cordoned=True)
    w2.add(
        escalation("pod-health-agent", "node-pid-pressure-alert", NODE),
        action("node-pool-agent", "drain_node", NODE),
        escalation("scaling-agent", "memory-high-at-max", POD_A, to="orchestrator-agent"),
    )
    w2.run()
    w2.k8s.patch_node.assert_not_called()
    assert any("already cordoned" in a for a in w2.incident(f"node/{NODE_NAME}").actions_taken)


def test_cordon_blocked_by_blast_radius_becomes_an_approval_request(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    w.nodes = [node(NODE_NAME), node("aks-workload-1-vmss000002")]
    w.add(
        escalation("pod-health-agent", "node-pid-pressure-alert", NODE),
        action("node-pool-agent", "drain_node", NODE, result=ActionOutcome.FAILED),
        escalation("scaling-agent", "memory-high-at-max", POD_A, to="orchestrator-agent"),
    )
    w.run()
    w.k8s.patch_node.assert_not_called()
    [req] = [e for e in w.sink.of(EscalationEvent) if e.requires_approval]
    assert req.escalate_to == "human" and req.attempted_rules == ["node-hotspot-blocked"]
    assert any("schedulable" in v for v in req.context["guardrail_violations"])
    assert any("blocked" in a for a in w.incident(f"node/{NODE_NAME}").actions_taken)


def test_hotspot_does_not_fire_again_after_its_incident_resolved(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    w.add(
        escalation("pod-health-agent", "node-pid-pressure-alert", NODE),
        action("node-pool-agent", "drain_node", NODE, result=ActionOutcome.FAILED),
        escalation("scaling-agent", "memory-high-at-max", POD_A, to="orchestrator-agent"),
    )
    w.run()
    w.events[2]["status"] = {"phase": "Forwarded", "handledBy": "orchestrator-agent"}  # the inbox poller
    w.nodes[1] = node(NODE_NAME)  # uncordoned by a human
    w.now[0] += w.cfg.quiet_seconds + 1
    w.run()
    assert w.incident(f"node/{NODE_NAME}").status == RESOLVED
    w.run()
    assert w.k8s.patch_node.call_count == 1


# ------------------------------------------------------------ capacity first
def test_scaling_and_pod_health_escalations_make_one_capacity_incident(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    pending, approval, inbox = w.add(
        escalation("pod-health-agent", "crashloop-restart-budget", POD_A, to="human"),
        escalation("pod-health-agent", "oom-at-max", POD_B, to="human", approval=True),
        escalation("scaling-agent", "cpu-high-at-max", WEB, to="orchestrator-agent"),
    )
    w.run()
    inc = w.incident("web-apps/Deployment/web")
    assert inc.kind == "capacity" and inc.sources == {"pod-health-agent", "scaling-agent"}
    [ask] = w.sink.of(DecisionEvent)
    assert ask.target_agent == "scaling-agent" and ask.action_type == ActionType.SCALE_DEPLOYMENT.value
    assert ask.parameters == {"replicas": 4} and ask.correlation_id == inc.incident_id  # 3 + ceil(0.9)
    assert not ask.requires_approval
    patched = w.patched()
    assert patched[pending]["phase"] == "Resolved" and "superseded" in patched[pending]["message"]
    assert patched[pending]["handledBy"] == "orchestrator-agent"
    assert approval not in patched and inbox not in patched  # approval request: the human's; inbox: the poller's
    assert any("left to the human" in a for a in inc.actions_taken)
    # no node-full evidence: no capacity request
    assert not [e for e in w.sink.of(EscalationEvent) if e.escalate_to == "node-pool-agent"]
    w.run()
    assert len(w.sink.of(DecisionEvent)) == 1


def test_capacity_first_adjusts_the_hpa_when_one_exists(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    w.hpas["web"] = hpa(min_replicas=2, max_replicas=10, current=4)
    w.add(
        escalation("pod-health-agent", "crashloop-restart-budget", POD_A),
        escalation("scaling-agent", "cpu-high-at-max", WEB, to="orchestrator-agent"),
    )
    w.run()
    [ask] = w.sink.of(DecisionEvent)
    assert ask.action_type == ActionType.ADJUST_HPA.value and ask.parameters == {"min_replicas": 6}


def test_capacity_first_at_max_tells_a_human(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    w.deployments["web"] = deployment(replicas=4, annotations={"agents.io/max-replicas": "4"})
    w.add(
        escalation("pod-health-agent", "crashloop-restart-budget", POD_A),
        escalation("scaling-agent", "cpu-high-at-max", WEB, to="orchestrator-agent"),
    )
    w.run()
    assert not w.sink.of(DecisionEvent)
    [tell] = [e for e in w.sink.of(EscalationEvent) if e.attempted_rules == ["capacity-at-max"]]
    assert tell.escalate_to == "human" and not tell.requires_approval


def test_capacity_first_asks_the_node_pool_agent_when_nodes_are_full(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    w.add(
        escalation(
            "pod-health-agent",
            "pending-insufficient-resources",
            POD_A,
            to="scaling-agent",
            phase="Resolved",
            handled_by="x",
        ),
        escalation("scaling-agent", "cpu-high-at-max", WEB, to="orchestrator-agent"),
    )
    w.run()
    [req] = [e for e in w.sink.of(EscalationEvent) if e.escalate_to == "node-pool-agent"]
    assert req.attempted_rules == ["capacity-request"] and req.target_resource == WEB
    assert not req.requires_approval


def test_capacity_first_does_not_repeat_a_capacity_request(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    w.add(
        escalation("pod-health-agent", "crashloop-restart-budget", POD_A),
        escalation("scaling-agent", "capacity-request", WEB, to="node-pool-agent", phase="Resolved", handled_by="x"),
    )
    w.run()
    assert len(w.sink.of(DecisionEvent)) == 1
    assert not [e for e in w.sink.of(EscalationEvent) if e.escalate_to == "node-pool-agent"]


def test_one_agent_alone_is_not_capacity_first(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    w.add(
        escalation("scaling-agent", "cpu-high-at-max", WEB, to="orchestrator-agent"),
        escalation("scaling-agent", "memory-high-at-max", WEB, to="orchestrator-agent"),
    )
    w.run()
    assert not w.sink.of(DecisionEvent)


def test_delegation_outcome_is_tracked_into_the_incident(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    w.add(
        escalation("pod-health-agent", "crashloop-restart-budget", POD_A),
        escalation("scaling-agent", "cpu-high-at-max", WEB, to="orchestrator-agent"),
    )
    w.run()
    [ask] = w.sink.of(DecisionEvent)
    w.add(agent_event(ask, phase="Resolved", handled_by="scaling-agent", message="scale_deployment succeeded"))
    w.run()
    inc = w.incident("web-apps/Deployment/web")
    assert inc.status == MITIGATED
    assert any("scaling-agent Resolved: scale_deployment succeeded" in a for a in inc.actions_taken)


# ---------------------------------------------------------------- bad deploy
def _rollback(w: World, current: float, baseline: float) -> None:
    w.prom.query_value.side_effect = lambda q, default=None, at=None: baseline if "avg_over_time" in q else current
    w.deployments["web"] = deployment(annotations={"agents.io/owner-channel": "#team-web"})
    w.add(action("deployment-agent", "rollback_deployment", WEB, at=NOW - 20))


def test_rollback_with_low_traffic_is_a_bad_deploy(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    [pending_cap] = w.add(
        escalation("scaling-agent", "capacity-request", WEB, to="node-pool-agent", at=NOW - 10),
    )
    _rollback(w, current=0.5, baseline=2.0)
    w.run()
    inc = w.incident("web-apps/Deployment/web")
    assert inc.kind == "bad-deploy" and inc.suppressed_until == NOW - 20 + 3600
    [tell] = [e for e in w.sink.of(EscalationEvent) if e.attempted_rules == ["bad-deploy"]]
    assert tell.escalate_to == "human" and not tell.requires_approval
    assert "bad deploy, not a capacity problem" in tell.recommendation and "#team-web" in tell.recommendation
    assert tell.context["metrics"]["owner_channel"] == "#team-web"
    status = w.patched()[pending_cap]
    assert status["phase"] == "Rejected" and "bad deploy, not capacity" in status["message"]
    # the traffic queries: the rate at the rollback and the baseline before the deploy started
    queries = {c.args[0]: c.kwargs["at"] for c in w.prom.query_value.call_args_list}
    assert any("[10m]" in q and at == NOW - 20 for q, at in queries.items())
    assert any("avg_over_time" in q and "[1h:5m]" in q and at == NOW - 320 for q, at in queries.items())
    # capacity-first is suppressed while it lasts
    w.add(
        escalation("pod-health-agent", "crashloop-restart-budget", POD_A),
        escalation("scaling-agent", "cpu-high-at-max", WEB, to="orchestrator-agent", phase="Resolved", handled_by="x"),
    )
    w.run()
    assert not w.sink.of(DecisionEvent)


def test_rollback_with_traffic_above_baseline_is_not_classified(monkeypatch):
    w = World(monkeypatch)
    _rollback(w, current=5.0, baseline=2.0)
    w.run()
    inc = w.incident("web-apps/Deployment/web")
    assert inc.kind != "bad-deploy" and inc.suppressed_until is None
    assert any("above its baseline" in a for a in inc.actions_taken)
    assert not [e for e in w.sink.of(EscalationEvent) if e.attempted_rules == ["bad-deploy"]]


def test_rollback_without_a_service_counts_as_low_traffic(monkeypatch):
    w = World(monkeypatch)
    w.k8s.list_services.return_value = [service("other", {"app": "other"})]
    w.add(action("deployment-agent", "rollback_deployment", WEB))
    w.run()
    assert w.incident("web-apps/Deployment/web").kind == "bad-deploy"
    w.prom.query_value.assert_not_called()


def test_rollback_with_unknown_traffic_is_only_noted(monkeypatch):
    from agent_shared.metrics import PrometheusError

    w = World(monkeypatch)
    w.prom.query_value.side_effect = PrometheusError("down")
    w.add(action("deployment-agent", "rollback_deployment", WEB))
    w.run()
    inc = w.incident("web-apps/Deployment/web")
    assert inc.suppressed_until is None and any("traffic unknown" in a for a in inc.actions_taken)


def test_failed_rollback_is_not_classified(monkeypatch):
    w = World(monkeypatch)
    w.add(action("deployment-agent", "rollback_deployment", WEB, result=ActionOutcome.FAILED))
    w.run()
    assert not list(w.book.all())


def test_bad_deploy_incident_stays_open_while_suppressed(monkeypatch):
    w = World(monkeypatch)
    _rollback(w, current=0.0, baseline=0.0)
    w.run()
    w.now[0] += w.cfg.quiet_seconds + 1
    w.run()
    assert w.incident("web-apps/Deployment/web").status == OPEN
    w.now[0] = NOW + 3600
    w.run()
    assert w.incident("web-apps/Deployment/web").status == RESOLVED


# --------------------------------------------------------------------- inbox
def _inbox(w: World, obj):
    return w.agent.handle_agent_event(obj)


def test_inbox_rejects_capacity_escalations_of_a_bad_deploy(monkeypatch):
    w = World(monkeypatch)
    _rollback(w, current=0.0, baseline=1.0)
    w.run()
    h = _inbox(w, escalation("scaling-agent", "cpu-high-at-max", WEB, to="orchestrator-agent"))
    assert h.phase.value == "Rejected" and "bad deploy" in h.message


def test_inbox_supersedes_pod_health_escalations_of_a_capacity_incident(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    w.add(
        escalation("pod-health-agent", "crashloop-restart-budget", POD_A),
        escalation("scaling-agent", "cpu-high-at-max", WEB, to="orchestrator-agent"),
    )
    w.run()
    h = _inbox(w, escalation("pod-health-agent", "crashloop-varied-errors", POD_B, to="orchestrator-agent"))
    assert h.phase.value == "Resolved" and "superseded by capacity incident" in h.message


def test_inbox_forwards_unmatched_escalations_to_a_human(monkeypatch):
    w = World(monkeypatch)
    _pods(w)
    obj = escalation("pod-health-agent", "crashloop-varied-errors", POD_A, to="orchestrator-agent")
    w.add(obj)
    w.run()
    h = _inbox(w, obj)
    assert h.phase.value == "Forwarded" and h.forwarded_to
    [fwd] = [e for e in w.sink.of(EscalationEvent) if e.attempted_rules[-1] == "no-rule-matched"]
    assert fwd.escalate_to == "human" and not fwd.requires_approval
    assert fwd.context["incident_id"] == w.incident("web-apps/Deployment/web").incident_id
    assert fwd.context["forwarded_from"] == "pod-health-agent"


def test_inbox_rejects_other_event_kinds(monkeypatch):
    w = World(monkeypatch)
    h = _inbox(w, decision("scaling-agent", "restart_pod", pod_ref("web-apps", "p"), to="orchestrator-agent"))
    assert h.phase.value == "Rejected"


def test_own_events_are_not_correlated(monkeypatch):
    w = World(monkeypatch)
    w.add(escalation("orchestrator-agent", "no-rule-matched", pod_ref("web-apps", "x")))
    w.run()
    assert not list(w.book.all())
