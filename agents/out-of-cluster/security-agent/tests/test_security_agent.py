"""Collector + rules + agent end to end: real ActionExecutor and guardrails, mocked Kubernetes / Azure."""

import time
from types import SimpleNamespace
from unittest.mock import MagicMock

from fastapi import Response
from kubernetes.client.exceptions import ApiException
from security_builders import DAY, DIGEST, NOW, certificate, config, container, endpoint, ingress, kustomization, pod

from agent_shared.guardrails import Guardrails
from security_agent import main
from security_agent.agent import SecurityAgent
from security_agent.findings import Check, Finding, Snapshot
from security_agent.images import ScanError
from security_agent.observe import Collector
from security_agent.rules import RuleEngine
from shared_contracts.actions import ActionType
from shared_contracts.events import (
    ActionEvent,
    ActionOutcome,
    EscalationEvent,
    ObservationEvent,
    ResourceRef,
    Severity,
    to_agent_event,
)
from shared_contracts.guardrails import CooldownTracker


class ListSink:
    def __init__(self):
        self.events = []

    def publish(self, e):
        self.events.append(e)

    def of(self, cls):
        return [e for e in self.events if isinstance(e, cls)]


# --------------------------------------------------------------------- collector
class FakeTrivy:
    def __init__(self, results=None, fail_prepare=False):
        self.results, self.fail_prepare, self.scanned = results or {}, fail_prepare, []

    def prepare(self):
        if self.fail_prepare:
            raise ScanError("db download failed")

    def scan(self, ref, registry):
        self.scanned.append(ref)
        result = self.results.get(ref, [])
        if isinstance(result, Exception):
            raise result
        return result


def make_collector(pods, defender=None, trivy=None, certs=(), kustomizations=None, keyvault=None, **cfg):
    k8s = MagicMock(name="K8sClient")
    k8s.list_pods.return_value = pods
    k8s.list_certificates.return_value = list(certs)
    k8s.custom.list_cluster_custom_object.side_effect = lambda group, version, plural: {
        "virtualservers": {"items": []},
        "kustomizations": {"items": kustomizations if kustomizations is not None else [kustomization()]},
    }[plural]
    net = MagicMock()
    net.list_ingress_for_all_namespaces.return_value = SimpleNamespace(items=[ingress()])
    rbac = MagicMock()
    rbac.api_client.sanitize_for_serialization = lambda o: o
    for m in ("list_cluster_role", "list_cluster_role_binding", "list_role_for_all_namespaces"):
        getattr(rbac, m).return_value = SimpleNamespace(items=[])
    rbac.list_role_binding_for_all_namespaces.return_value = SimpleNamespace(items=[])
    d = None
    if defender is not None:
        d = MagicMock()
        d.fetch.return_value = defender
    return Collector(
        config(**cfg), k8s, rbac, net, d, trivy, keyvault, prober=lambda host: NOW + 60 * DAY, clock=lambda: NOW
    )


IMG_ACR = ("acr.azurecr.io/app:1", f"acr.azurecr.io/app@{DIGEST}")
IMG_HUB = ("nginx:1.27", "docker.io/library/nginx@sha256:" + "b" * 64)


def test_defender_results_win_and_trivy_scans_the_rest():
    trivy = FakeTrivy({f"docker.io/library/nginx@sha256:{'b' * 64}": ["CVE-2"]})
    c = make_collector([pod(images=[IMG_ACR, IMG_HUB])], defender={DIGEST: ["CVE-1"]}, trivy=trivy)
    snap = c.collect()
    assert {(i.image.split("@")[0], i.scanner, tuple(i.vulnerabilities)) for i in snap.images} == {
        ("acr.azurecr.io/app", "defender", ("CVE-1",)),
        ("docker.io/library/nginx", "trivy", ("CVE-2",)),
    }
    cves = [f for f in snap.findings if f.check is Check.CVE]
    assert len(cves) == 2 and all(f.severity is Severity.CRITICAL for f in cves)
    assert cves[0].target == ResourceRef(kind="Deployment", name="web", namespace="web-apps", api_version="apps/v1")
    assert len(trivy.scanned) == 1


def test_one_failing_check_does_not_stop_the_others():
    trivy = FakeTrivy({f"acr.azurecr.io/app@{DIGEST}": ScanError("unauthorized")})
    c = make_collector([pod(images=[IMG_ACR], containers=[container(privileged=True)])], trivy=trivy, kustomizations=[])
    c.defender = MagicMock()
    c.defender.fetch.side_effect = RuntimeError("ARG 403")
    snap = c.collect()
    assert snap.images[0].error and "unauthorized" in snap.images[0].error
    assert "ARG 403" in snap.errors["defender"]
    assert "no RBAC objects" in snap.errors["rbac"]  # no Flux inventory: never flag everything
    assert {f.check for f in snap.findings} == {Check.PRIVILEGED, Check.ROOT}


def test_trivy_database_failure_leaves_images_unscanned():
    snap = make_collector([pod(images=[IMG_HUB])], trivy=FakeTrivy(fail_prepare=True)).collect()
    assert snap.images[0].scanner == "none" and "db download failed" in snap.errors["trivy"]


def test_pod_listing_failure_skips_image_and_workload_checks():
    c = make_collector([])
    c.k8s.list_pods.side_effect = ApiException(status=403)
    snap = c.collect()
    assert "pods" in snap.errors and snap.images == [] and len(snap.tls) == 1


def test_image_limit():
    pods = [pod(images=[IMG_ACR, IMG_HUB])]
    snap = make_collector(pods, trivy=FakeTrivy(), max_images=1).collect()
    assert len(snap.images) == 1 and "images-limit" in snap.errors


# ------------------------------------------------------------------------- agent
class World:
    def __init__(self, monkeypatch):
        monkeypatch.delenv("AGENT_COOLDOWN_SCALE", raising=False)
        self.now = [NOW]
        self.k8s = MagicMock(name="K8sClient")
        self.k8s.list_agent_events.return_value = []
        self.k8s.get_certificate.return_value = certificate(not_after=NOW + 3 * DAY)
        self.sink = ListSink()
        self.guardrails = Guardrails(tracker=CooldownTracker(clock=lambda: self.now[0]), cooldowns=main.COOLDOWNS)
        from agent_shared.actions import ActionExecutor

        self.executor = ActionExecutor(
            "security-agent", k8s=self.k8s, guardrails=self.guardrails, sink=self.sink, dry_run=False
        )
        self.collector = MagicMock()
        self.cfg = config()
        self.agent = SecurityAgent(
            self.cfg, self.collector, RuleEngine(self.cfg), self.executor, self.sink, clock=lambda: self.now[0]
        )

    def run(self, snap):
        self.collector.collect.return_value = snap
        return self.agent.run_once()


def finding(check=Check.CVE, state="CVE-1", severity=Severity.CRITICAL):
    return Finding(
        check=check,
        target=ResourceRef(kind="Deployment", name="web", namespace="web-apps", api_version="apps/v1"),
        severity=severity,
        summary=f"{check.value} finding",
        details={"cves": [state]},
        identity="img",
        state=state,
    )


def test_findings_become_escalations_with_the_right_approval_flag(monkeypatch):
    w = World(monkeypatch)
    w.run(Snapshot(started=NOW, findings=[finding(c) for c in Check]))
    esc = {e.attempted_rules[0]: e for e in w.sink.of(EscalationEvent)}
    assert set(esc) == {
        "critical-cve",
        "privileged-container",
        "rbac-drift",
        "tls-expiring",
        "runs-as-root",
        "secret-not-rotated",
    }
    assert {r for r, e in esc.items() if e.requires_approval} == {"critical-cve", "privileged-container", "rbac-drift"}
    assert all(e.escalate_to == "human" for e in esc.values())
    cve = esc["critical-cve"]
    assert cve.context["metrics"]["fingerprint"] == finding().fingerprint
    assert "proposed_action" not in cve.context  # approval = acknowledgement: nothing to execute
    assert cve.context["parameters"] == {"cves": ["CVE-1"]}


def test_a_finding_is_raised_once_until_it_changes(monkeypatch):
    w = World(monkeypatch)
    w.run(Snapshot(started=NOW, findings=[finding()]))
    w.run(Snapshot(started=NOW, findings=[finding()]))
    assert len(w.sink.of(EscalationEvent)) == 1
    w.run(Snapshot(started=NOW, findings=[finding(state="CVE-1,CVE-2")]))
    assert len(w.sink.of(EscalationEvent)) == 2
    # unfixed: raised again after the cooldown (7 days)
    w.now[0] += 8 * DAY
    w.run(Snapshot(started=NOW, findings=[finding()]))
    assert len(w.sink.of(EscalationEvent)) == 3


def test_open_agent_events_keep_findings_quiet_across_restarts(monkeypatch):
    w = World(monkeypatch)
    existing = EscalationEvent(
        source_agent="security-agent",
        context={"metrics": {"fingerprint": finding().fingerprint}},
        recommendation="x",
        escalate_to="human",
    )
    obj = to_agent_event(existing)
    obj["status"] = {"phase": "Approved", "approvedBy": "alice"}  # acknowledged
    w.k8s.list_agent_events.return_value = [obj]
    w.run(Snapshot(started=NOW, findings=[finding()]))
    assert w.sink.of(EscalationEvent) == []
    obj["status"] = {"phase": "Rejected"}
    w.run(Snapshot(started=NOW, findings=[finding()]))
    assert len(w.sink.of(EscalationEvent)) == 1


def test_certificate_below_seven_days_is_renewed_without_approval(monkeypatch):
    w = World(monkeypatch)
    ep = endpoint(days=3)
    w.run(Snapshot(started=NOW, tls=[ep]))
    [action] = [e for e in w.sink.of(ActionEvent) if e.action_type == ActionType.RENEW_CERTIFICATE.value]
    assert action.result is ActionOutcome.SUCCEEDED
    ns, name, status, rv = w.k8s.patch_certificate_status.call_args.args
    assert (ns, name, rv) == ("web-apps", "store-tls", "42")
    issuing = [c for c in status["conditions"] if c["type"] == "Issuing"]
    assert issuing[0]["status"] == "True" and issuing[0]["reason"] == "ManuallyTriggered"
    assert {c["type"] for c in status["conditions"]} == {"Ready", "Issuing"}  # existing conditions kept
    assert action.rollback_info["reversible"] is False
    # cooldown (12 h): not again on the next scan
    w.run(Snapshot(started=NOW, tls=[ep]))
    assert w.k8s.patch_certificate_status.call_count == 1
    # a certificate far from expiry is left to cert-manager
    w.run(Snapshot(started=NOW, tls=[endpoint(days=40)]))
    assert w.k8s.patch_certificate_status.call_count == 1


def test_renewal_in_progress_fails_and_escalates_to_the_orchestrator(monkeypatch):
    w = World(monkeypatch)
    w.k8s.get_certificate.return_value = certificate(
        not_after=NOW + 3 * DAY, conditions=[{"type": "Issuing", "status": "True"}]
    )
    w.run(Snapshot(started=NOW, tls=[endpoint(days=3)]))
    w.k8s.patch_certificate_status.assert_not_called()
    [esc] = w.sink.of(EscalationEvent)
    assert esc.escalate_to == "orchestrator-agent" and "already being issued" in esc.recommendation


def test_protected_certificate_is_not_renewed(monkeypatch):
    w = World(monkeypatch)
    cert = certificate(not_after=NOW + 3 * DAY)
    cert["metadata"]["annotations"] = {"agents.io/protected": "true"}
    w.k8s.get_certificate.return_value = cert
    w.run(Snapshot(started=NOW, tls=[endpoint(days=3)]))
    w.k8s.patch_certificate_status.assert_not_called()
    [esc] = w.sink.of(EscalationEvent)
    assert esc.requires_approval and "protected" in esc.recommendation


def test_check_failures_become_observations(monkeypatch):
    w = World(monkeypatch)
    w.run(Snapshot(started=NOW, errors={"defender": "ARG 403"}))
    [obs] = w.sink.of(ObservationEvent)
    assert obs.observation_type == "security-check-failed" and obs.resource_ref.name == "defender"


def test_renewal_requested_by_another_agent(monkeypatch):
    from shared_contracts.events import DecisionEvent

    w = World(monkeypatch)
    req = DecisionEvent(
        source_agent="orchestrator-agent",
        action_type="renew_certificate",
        target_resource=ResourceRef(kind="Certificate", name="store-tls", namespace="web-apps"),
        reasoning="handshake errors",
        confidence=0.9,
        parameters={"namespace": "web-apps", "certificate": "store-tls"},
    )
    handling = w.agent.handle_agent_event(to_agent_event(req))
    assert handling.phase.value == "Resolved"
    w.k8s.patch_certificate_status.assert_called_once()


# ------------------------------------------------------------------------- main
def test_status_and_health(monkeypatch):
    monkeypatch.setattr(main.runtime, "agent", None)
    monkeypatch.setattr(main.runtime, "error", "boom")
    assert main.status() == {"ready": False, "error": "boom"}
    snap = Snapshot(started=NOW, findings=[finding()], tls=[endpoint()], errors={"trivy": "x"})
    monkeypatch.setattr(main.runtime, "agent", SimpleNamespace(last_snapshot=snap, last_success=time.time()))
    monkeypatch.setattr(main.runtime, "poller", None)
    out = main.status()
    assert out["ready"] and out["findings"][0]["check"] == "cve" and out["tls"][0]["secret"] == "store-tls"
    r = Response()
    assert main.healthz(r)["ok"] and r.status_code == 200
    monkeypatch.setattr(main.runtime, "agent", SimpleNamespace(last_success=time.time() - 3 * 6 * 3600 - 1))
    r = Response()
    assert not main.healthz(r)["ok"] and r.status_code == 503


def test_metrics_expose_security_gauges(monkeypatch):
    w = World(monkeypatch)
    w.run(Snapshot(started=NOW, findings=[finding()], tls=[endpoint(days=40)], errors={"trivy": "x"}))
    body = main.metrics().body.decode()
    assert 'agents_security_findings{check="cve",severity="critical"} 1.0' in body
    assert 'agents_security_tls_days_left{namespace="web-apps",secret="store-tls"} 40.0' in body
    assert 'agents_security_check_failed{check="trivy"} 1.0' in body
