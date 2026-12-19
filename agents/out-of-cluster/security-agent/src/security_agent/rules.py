"""Findings -> decisions (CLAUDE.md Step 14).

| finding                          | decision                                                      |
|----------------------------------|---------------------------------------------------------------|
| critical CVE                     | escalation to a human, notified at once, approval required    |
| privileged container             | escalation (alert only), approval required                    |
| RBAC drift                       | escalation with the diff, approval required                   |
| TLS certificate < 14 days        | escalation (alert)                                            |
| TLS certificate < 7 days         | + renew_certificate (cert-manager), no approval                |
| container running as root        | escalation (alert)                                            |
| Key Vault secret > 90 days old   | escalation (alert)                                            |
| a check could not run            | observation                                                   |

"Approval" here is an acknowledgement: the request carries no action, the agent never changes the
workload, the image or RBAC. A finding is identified by its fingerprint (what it is about + its state).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from agent_shared.loop import Decision
from shared_contracts.actions import ActionType
from shared_contracts.events import ResourceRef, Severity

from .config import Config
from .findings import Check, Snapshot

RULES: dict[Check, tuple[str, bool]] = {
    Check.CVE: ("critical-cve", True),
    Check.PRIVILEGED: ("privileged-container", True),
    Check.RBAC: ("rbac-drift", True),
    Check.TLS: ("tls-expiring", False),
    Check.ROOT: ("runs-as-root", False),
    Check.SECRET: ("secret-not-rotated", False),
}


@dataclass
class FindingDecision(Decision):
    fingerprint: str = ""

    @property
    def dedupe_key(self) -> str:
        return f"{self.rule}:{self.fingerprint}" if self.fingerprint else super().dedupe_key


class RuleEngine:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg

    def evaluate(self, snap: Snapshot) -> Sequence[Decision]:
        out: list[Decision] = []
        for f in snap.findings:
            rule, approval = RULES[f.check]
            out.append(
                FindingDecision(
                    rule=rule,
                    kind="escalation",
                    target=f.target,
                    reasoning=f.summary,
                    severity=f.severity,
                    requires_approval=approval,
                    params=f.details,
                    metrics={"fingerprint": f.fingerprint, "check": f.check.value},
                    fingerprint=f.fingerprint,
                )
            )
        for ep in snap.tls:
            if ep.certificate is None or ep.not_after is None:
                continue
            days = (ep.not_after - snap.started) / 86400
            if days >= self.cfg.tls_renew_days:
                continue
            out.append(
                Decision(
                    rule="tls-renew",
                    kind="action",
                    target=ResourceRef(
                        kind="Certificate",
                        name=ep.certificate,
                        namespace=ep.namespace,
                        api_version="cert-manager.io/v1",
                    ),
                    action=ActionType.RENEW_CERTIFICATE,
                    params={"namespace": ep.namespace, "certificate": ep.certificate},
                    reasoning=f"certificate {ep.namespace}/{ep.certificate} ({', '.join(ep.hosts)}) expires in "
                    f"{days:.1f} days (< {self.cfg.tls_renew_days}): asking cert-manager to re-issue it",
                    severity=Severity.HIGH,
                    metrics={"days_left": round(days, 1)},
                )
            )
        for check, error in sorted(snap.errors.items()):
            out.append(
                Decision(
                    rule="check-failed",
                    kind="observation",
                    target=ResourceRef(kind="SecurityCheck", name=check),
                    reasoning=error,
                    severity=Severity.MEDIUM,
                    observation_type="security-check-failed",
                    metrics={"check": check, "error": error},
                )
            )
        return out
