"""Incident metrics for the remediation-log dashboard: MTTD, MTTR and the incident table series."""

from orchestrator_builders import NOW, POD_A, WEB, World, action, escalation, pod, ts
from prometheus_client import REGISTRY

from orchestrator_agent.signals import onset_of
from shared_contracts.events import EscalationEvent, Severity, to_agent_event


def _sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels)


def _escalation_with_age(at, age):
    e = EscalationEvent(
        source_agent="pod-health-agent",
        timestamp=ts(at),
        context={"metrics": {"age_seconds": age, "scheduler_message": "0/4 nodes"}},
        attempted_rules=["pending-no-fit"],
        recommendation="pending",
        severity=Severity.HIGH,
        target_resource=POD_A,
        escalate_to="node-pool-agent",
        requires_approval=False,
    )
    obj = to_agent_event(e)
    obj["metadata"]["resourceVersion"] = "1"
    obj["status"] = {"phase": "Resolved", "handledBy": "node-pool-agent"}
    return obj


def test_onset_from_reported_age():
    assert onset_of(1000.0, {"metrics": {"age_seconds": 300}}) == 700.0
    assert onset_of(1000.0, {"metrics": {"not_ready_seconds": 400.0}}) == 600.0
    assert onset_of(1000.0, {"metrics": {"restarts": 7}}) is None
    assert onset_of(1000.0, {"metrics": {"age_seconds": True}}) is None
    assert onset_of(1000.0, {}) is None


def test_mttd_uses_the_reported_age(monkeypatch):
    w = World(monkeypatch)
    w.pods = {POD_A.name: pod(POD_A.name)}
    before = _sample("agents_orchestrator_incident_detection_seconds_sum", source_agent="pod-health-agent") or 0.0
    w.add(_escalation_with_age(NOW - 30, 330))
    w.run()
    inc = w.incident("web-apps/Deployment/web")
    assert inc.detection_seconds == 330
    after = _sample("agents_orchestrator_incident_detection_seconds_sum", source_agent="pod-health-agent")
    assert after - before == 330
    assert inc.entity()["detection_seconds"] == "330"


def test_mttd_falls_back_to_the_first_earlier_agent_signal(monkeypatch):
    w = World(monkeypatch)
    w.add(
        action("scaling-agent", "scale_deployment", WEB, at=NOW - 600),
        escalation("scaling-agent", "cpu-high-at-max", WEB, to="orchestrator-agent", at=NOW - 60),
    )
    w.run()
    assert w.incident("web-apps/Deployment/web").detection_seconds == 540


def test_mttr_and_incident_series(monkeypatch):
    w = World(monkeypatch)
    w.add(escalation("security-agent", "runs-as-root", WEB, severity=Severity.LOW))
    w.run()
    inc = w.incident("web-apps/Deployment/web")
    labels = {
        "incident_id": inc.incident_id,
        "kind": "escalation",
        "subject": "web-apps/Deployment/web",
        "status": "open",
        "severity": "low",
        "source_agents": "security-agent",
    }
    assert _sample("agents_orchestrator_incident_opened_timestamp_seconds", **labels) == NOW
    before = _sample("agents_orchestrator_incident_resolution_seconds_count", kind="escalation") or 0.0
    w.now[0] += w.cfg.quiet_seconds + 1
    w.run()
    assert inc.status == "resolved" and inc.resolution_seconds == 0.0  # no activity after it opened
    assert _sample("agents_orchestrator_incident_resolution_seconds_count", kind="escalation") == before + 1
    resolved = {**labels, "status": "resolved"}
    assert _sample("agents_orchestrator_incident_duration_seconds", **resolved) == 0.0
    assert _sample("agents_orchestrator_incident_opened_timestamp_seconds", **labels) is None
    # resolved incidents stay listed for the retention period, then leave memory (and /metrics)
    w.now[0] += w.cfg.retention_seconds + 1
    w.run()
    assert inc.incident_id not in w.book.incidents


def test_pending_approvals_gauge(monkeypatch):
    w = World(monkeypatch)
    w.add(
        escalation("security-agent", "critical-cve", WEB, approval=True),
        escalation("security-agent", "critical-cve", WEB, approval=True, phase="Rejected", handled_by="ops-portal"),
        escalation("pod-health-agent", "oom-at-max", POD_A, approval=True, at=NOW - 9000),  # old: still counted
        escalation("security-agent", "runs-as-root", WEB),  # notification, no approval
    )
    w.run()
    assert _sample("agents_orchestrator_pending_approvals", source_agent="security-agent") == 1
    assert _sample("agents_orchestrator_pending_approvals", source_agent="pod-health-agent") == 1
    assert _sample("agents_orchestrator_agentevents", kind="escalation", phase="Rejected") == 1
