"""What a scan produces: findings (one per thing a human should look at) and the scan's own facts."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from shared_contracts.events import ResourceRef, Severity


class Check(StrEnum):
    CVE = "cve"
    TLS = "tls"
    PRIVILEGED = "privileged"
    ROOT = "root"
    RBAC = "rbac"
    SECRET = "secret"


@dataclass
class Finding:
    check: Check
    target: ResourceRef
    severity: Severity
    summary: str  # one line for humans: the escalation's recommendation
    details: dict[str, Any] = field(default_factory=dict)  # JSON-serialisable, goes into the AgentEvent
    identity: str = ""  # what the finding is about (image digest, object key ...); default: the target
    state: str = ""  # what makes it "the same" finding: a change raises it again

    @property
    def fingerprint(self) -> str:
        raw = f"{self.check.value}|{self.identity or self.target.key}|{self.state}"
        return hashlib.sha256(raw.encode()).hexdigest()[:16]


def workload_ref(namespace: str, kind: str, name: str) -> ResourceRef:
    api = {"Deployment": "apps/v1", "StatefulSet": "apps/v1", "DaemonSet": "apps/v1", "ReplicaSet": "apps/v1"}
    api |= {"Job": "batch/v1", "CronJob": "batch/v1"}
    return ResourceRef(kind=kind, name=name, namespace=namespace, api_version=api.get(kind, "v1"))


@dataclass
class ImageScan:
    image: str  # as pulled: registry/repository@sha256:... (or the tag when no digest is known)
    registry: str
    workloads: list[str]  # "namespace/Kind/name"
    scanner: str  # defender | trivy | none
    vulnerabilities: list[str] = field(default_factory=list)  # CVE ids at CVE_SEVERITIES
    error: str | None = None


@dataclass
class TlsEndpoint:
    namespace: str
    secret: str
    hosts: list[str]
    sources: list[str]  # "Ingress/name", "VirtualServer/name"
    certificate: str | None = None  # cert-manager Certificate writing that Secret
    not_after: float | None = None  # epoch seconds (cert-manager status)
    probed: dict[str, float] = field(default_factory=dict)  # host -> notAfter seen on the wire
    probe_errors: dict[str, str] = field(default_factory=dict)  # host -> verification failure
    unreachable: dict[str, str] = field(default_factory=dict)  # host -> connection error (not a finding)

    def expires(self) -> float | None:
        known = [t for t in (self.not_after, *self.probed.values()) if t is not None]
        return min(known) if known else None


@dataclass
class Snapshot:
    started: float
    duration: float = 0.0
    findings: list[Finding] = field(default_factory=list)
    images: list[ImageScan] = field(default_factory=list)
    tls: list[TlsEndpoint] = field(default_factory=list)
    rbac_checked: int = 0
    secrets_checked: int = 0
    errors: dict[str, str] = field(default_factory=dict)  # check -> why it could not run

    def count(self, check: Check) -> int:
        return sum(1 for f in self.findings if f.check is check)
