"""Security Agent loop: the shared observe -> decide -> act loop (``agent_shared.loop``) with

* the one action it takes on its own: ``renew_certificate`` (cert-manager re-issue, no approval);
* finding de-duplication that survives restarts: a finding whose fingerprint is on one of the agent's
  AgentEvents (Pending, Approved / acknowledged, Resolved ...) is not raised again; a rejected or
  expired one comes back after the cooldown (7 days) while it is not fixed. AgentEvents are deleted after
  ``AGENT_EVENT_TTL_HOURS``, after which an unfixed finding is raised again as a reminder.
"""

from __future__ import annotations

import logging
from typing import Any

from prometheus_client import Gauge

from agent_shared.loop import AgentLoop, Decision
from shared_contracts.actions import ActionResult, ActionType
from shared_contracts.events import LABEL_SOURCE_AGENT, AgentEventPhase, agent_event_phase

from . import AGENT_NAME
from .findings import Check, Snapshot

log = logging.getLogger(__name__)

FINDINGS = Gauge("agents_security_findings", "Findings of the last scan", ["check", "severity"])
IMAGES = Gauge("agents_security_images", "Running images in the last scan", ["scanner", "result"])
TLS_DAYS = Gauge("agents_security_tls_days_left", "Days until the TLS certificate expires", ["namespace", "secret"])
CHECK_FAILED = Gauge("agents_security_check_failed", "1 when a check could not run in the last scan", ["check"])
SCAN_SECONDS = Gauge("agents_security_scan_duration_seconds", "Duration of the last scan")

OPEN_PHASES = {
    AgentEventPhase.PENDING,
    AgentEventPhase.APPROVED,
    AgentEventPhase.RESOLVED,
    AgentEventPhase.FORWARDED,
}


class SecurityAgent(AgentLoop):
    name = AGENT_NAME
    last_snapshot: Snapshot | None = None
    raised: frozenset[str] = frozenset()

    # ------------------------------------------------------------ hooks
    def export(self, snap: Snapshot) -> None:
        self.last_snapshot = snap  # /status
        for g in (FINDINGS, IMAGES, TLS_DAYS, CHECK_FAILED):
            g.clear()
        counts: dict[tuple[str, str], int] = {}
        for f in snap.findings:
            counts[(f.check.value, f.severity.value)] = counts.get((f.check.value, f.severity.value), 0) + 1
        for check in Check:
            FINDINGS.labels(check.value, "any").set(snap.count(check))
        for (check, sev), n in counts.items():
            FINDINGS.labels(check, sev).set(n)
        for img in snap.images:
            result = "error" if img.error else "vulnerable" if img.vulnerabilities else "clean"
            IMAGES.labels(img.scanner, result).inc()
        for ep in snap.tls:
            expires = ep.expires()
            if expires is not None:
                TLS_DAYS.labels(ep.namespace, ep.secret).set(round((expires - snap.started) / 86400, 1))
        for check in snap.errors:
            CHECK_FAILED.labels(check).set(1)
        SCAN_SECONDS.set(snap.duration)
        self.raised = self._raised_fingerprints()

    def _raised_fingerprints(self) -> frozenset[str]:
        try:
            items = self.executor.k8s.list_agent_events("agents", f"{LABEL_SOURCE_AGENT}={self.name}")
        except Exception as exc:
            log.warning("could not list own AgentEvents (de-duplication falls back to memory): %s", exc)
            return self.raised
        out = set()
        for obj in items:
            if agent_event_phase(obj) not in OPEN_PHASES:
                continue
            context: dict[str, Any] = ((obj.get("spec") or {}).get("payload") or {}).get("context") or {}
            fp = (context.get("metrics") or {}).get("fingerprint")
            if fp:
                out.add(str(fp))
        return frozenset(out)

    def handle(self, d: Decision) -> ActionResult | None:
        fp = getattr(d, "fingerprint", "")
        if d.kind == "escalation" and fp and fp in self.raised:
            log.debug("finding %s (%s) already raised", fp, d.rule)
            return None
        return super().handle(d)

    def dispatch(self, d: Decision) -> ActionResult:
        if d.action is ActionType.RENEW_CERTIFICATE:
            ns = str(d.params.get("namespace") or d.target.namespace)
            return self.executor.renew_certificate(
                ns, str(d.params.get("certificate") or d.target.name), reason=d.reasoning, severity=d.severity
            )
        return super().dispatch(d)
