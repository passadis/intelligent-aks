"""Running images and their critical CVEs.

* ``running_images``: distinct images of the pods outside the platform namespaces, by digest
  (``status.containerStatuses[].imageID``: the exact image the node runs, not the tag).
* ``DefenderResults``: Microsoft Defender for Containers findings (MDVM) from Azure Resource Graph,
  matched by digest. Defender scans ACR images (and, with the sensor, running containers); an image it
  reported on is not scanned again.
* ``TrivyScanner``: every other image, scanned remotely by the Trivy CLI in this container (vulnerability
  database refreshed once per run). ACR images authenticate with the agent's managed identity (AcrPull,
  token exchange); public registries anonymously.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

import httpx

log = logging.getLogger(__name__)

ARG_URL = "https://management.azure.com/providers/Microsoft.ResourceGraph/resources?api-version=2022-10-01"
ARM_SCOPE = "https://management.azure.com/.default"
ACR_SCOPE = "https://containerregistry.azure.net/.default"
ACR_TOKEN_USER = "00000000-0000-0000-0000-000000000000"

# every container vulnerability sub-assessment that names an image digest (registry or runtime, grouped or
# individual recommendations): field names differ between the generations, hence the coalesce()
DEFENDER_QUERY = """securityresources
| where type == 'microsoft.security/assessments/subassessments'
| extend a = properties.additionalData
| extend digest = tostring(a.artifactDetails.digest)
| where isnotempty(digest)
| extend cve = coalesce(tostring(a.vulnerabilityDetails.cveId), tostring(properties.id))
| extend sev = coalesce(tostring(a.vulnerabilityDetails.severity), tostring(properties.status.severity))
| extend unhealthy = tostring(properties.status.code) =~ 'Unhealthy'
| summarize findings = count(), vulns = make_set_if(strcat(toupper(sev), '|', cve), unhealthy, 500) by digest"""


@dataclass
class RunningImage:
    ref: str  # pullable reference: registry/repository@sha256:... (or image:tag without a digest)
    registry: str
    digest: str | None
    workloads: list[str] = field(default_factory=list)  # "namespace/Kind/name"


def split_registry(image: str) -> tuple[str, str]:
    """``nginx`` -> (docker.io, library/nginx); ``ghcr.io/a/b`` -> (ghcr.io, a/b)."""
    first, _, rest = image.partition("/")
    if rest and ("." in first or ":" in first or first == "localhost"):
        return first, rest
    repo = image if rest else f"library/{image}"
    return "docker.io", repo


def strip_tag(name: str) -> str:
    """``ghcr.io:443/a/b:1.2`` -> ``ghcr.io:443/a/b``"""
    head, _, last = name.rpartition("/")
    return f"{head}/{last.split(':', 1)[0]}" if head else last.split(":", 1)[0]


def image_ref(spec_image: str, image_id: str | None) -> tuple[str, str, str | None]:
    """(pullable ref, registry, digest) from a container's spec image and its status imageID."""
    iid = (image_id or "").removeprefix("docker-pullable://")
    if "@sha256:" in iid:
        name, digest = iid.split("@", 1)
    elif "@sha256:" in spec_image:
        name, digest = spec_image.split("@", 1)
    else:
        registry, repo = split_registry(spec_image)
        return f"{registry}/{repo}", registry, iid if iid.startswith("sha256:") else None
    registry, repo = split_registry(strip_tag(name))
    return f"{registry}/{repo}@{digest}", registry, digest


def owner(pod: Any) -> tuple[str, str]:
    """(Kind, name) of the workload controlling a pod, without API calls (ReplicaSet -> Deployment by name)."""
    ctrl = next((o for o in pod.metadata.owner_references or [] if o.controller), None)
    if ctrl is None:
        return "Pod", pod.metadata.name
    if ctrl.kind == "ReplicaSet":
        h = (pod.metadata.labels or {}).get("pod-template-hash")
        if h and ctrl.name.endswith(f"-{h}"):
            return "Deployment", ctrl.name[: -len(h) - 1]
    return ctrl.kind, ctrl.name


def running_images(pods: Iterable[Any], excluded_namespaces: Sequence[str]) -> list[RunningImage]:
    images: dict[str, RunningImage] = {}
    for pod in pods:
        ns = pod.metadata.namespace
        if ns in excluded_namespaces or not pod.status:
            continue
        kind, name = owner(pod)
        statuses = [*(pod.status.container_statuses or []), *(pod.status.init_container_statuses or [])]
        for st in statuses:
            ref, registry, digest = image_ref(st.image or "", st.image_id)
            if not ref.strip("/"):
                continue
            img = images.setdefault(digest or ref, RunningImage(ref, registry, digest))
            w = f"{ns}/{kind}/{name}"
            if w not in img.workloads:
                img.workloads.append(w)
    return sorted(images.values(), key=lambda i: i.ref)


# ---------------------------------------------------------------------------- Defender
class DefenderResults:
    """digest -> critical CVE ids, for the images Defender has results for."""

    def __init__(self, http: httpx.Client, subscription_id: str, severities: Sequence[str] = ("CRITICAL",)) -> None:
        self.http, self.subscription_id = http, subscription_id
        self.severities = {s.upper() for s in severities}

    def fetch(self) -> dict[str, list[str]]:
        out: dict[str, list[str]] = {}
        body: dict[str, Any] = {
            "subscriptions": [self.subscription_id],
            "query": DEFENDER_QUERY,
            "options": {"resultFormat": "objectArray", "$top": 1000},
        }
        while True:
            r = self.http.post(ARG_URL, json=body)
            r.raise_for_status()
            doc = r.json()
            for row in doc.get("data") or []:
                vulns = row.get("vulns") or []
                if isinstance(vulns, str):
                    vulns = json.loads(vulns)
                cves = sorted({v.split("|", 1)[1] for v in vulns if v.split("|", 1)[0] in self.severities})
                out[str(row["digest"])] = cves
            token = doc.get("$skipToken")
            if not token:
                return out
            body["options"]["$skipToken"] = token


# ------------------------------------------------------------------------------- Trivy
class ScanError(RuntimeError):
    pass


class AcrCredentials:
    """Registry credentials for Trivy: an ACR refresh token exchanged for the managed identity's Entra token."""

    def __init__(self, credential: Any, http: httpx.Client) -> None:
        self.credential, self.http = credential, http
        self._cache: dict[str, str] = {}

    def reset(self) -> None:
        self._cache.clear()  # once per scan run: refresh tokens live ~3 hours

    def __call__(self, registry: str) -> tuple[str, str] | None:
        if not registry.endswith(".azurecr.io"):
            return None  # public registry: anonymous pulls
        if registry not in self._cache:
            aad = self.credential.get_token(ACR_SCOPE).token
            r = self.http.post(
                f"https://{registry}/oauth2/exchange",
                data={"grant_type": "access_token", "service": registry, "access_token": aad},
            )
            r.raise_for_status()
            self._cache[registry] = r.json()["refresh_token"]
        return ACR_TOKEN_USER, self._cache[registry]


Runner = Callable[..., subprocess.CompletedProcess[str]]


class TrivyScanner:
    def __init__(
        self,
        path: str = "trivy",
        cache_dir: str = "/tmp/trivy",
        timeout: int = 600,
        severities: Sequence[str] = ("CRITICAL",),
        credentials: Callable[[str], tuple[str, str] | None] | None = None,
        run: Runner = subprocess.run,
    ) -> None:
        self.path, self.cache_dir, self.timeout = path, cache_dir, timeout
        self.severities = [s.upper() for s in severities]
        self.credentials, self.run = credentials, run

    def _exec(self, args: list[str], env: dict[str, str] | None = None) -> str:
        try:
            proc = self.run(
                [self.path, *args],
                capture_output=True,
                text=True,
                timeout=self.timeout + 60,
                env={**os.environ, **(env or {})},
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise ScanError(f"trivy timed out after {exc.timeout}s") from exc
        except OSError as exc:
            raise ScanError(f"trivy not runnable: {exc}") from exc
        if proc.returncode != 0:
            tail = (proc.stderr or "").strip().splitlines()[-3:]
            raise ScanError(f"trivy exit {proc.returncode}: {' | '.join(tail)[:500]}")
        return proc.stdout

    def prepare(self) -> None:
        """Download the vulnerability database once per run (scans then skip the update)."""
        reset = getattr(self.credentials, "reset", None)
        if reset is not None:
            reset()
        self._exec(["image", "--download-db-only", "--quiet", "--cache-dir", self.cache_dir])

    def scan(self, ref: str, registry: str) -> list[str]:
        env: dict[str, str] = {}
        creds = self.credentials(registry) if self.credentials else None
        if creds:  # passed in the child's environment only, never on the command line or in logs
            env["TRIVY_USERNAME"], env["TRIVY_PASSWORD"] = creds
        out = self._exec(
            [
                "image",
                "--quiet",
                "--format",
                "json",
                "--scanners",
                "vuln",
                "--severity",
                ",".join(self.severities),
                "--skip-db-update",
                "--image-src",
                "remote",
                "--cache-dir",
                self.cache_dir,
                "--timeout",
                f"{self.timeout}s",
                ref,
            ],
            env,
        )
        return parse_trivy(out, self.severities)


def parse_trivy(output: str, severities: Sequence[str]) -> list[str]:
    try:
        doc = json.loads(output or "{}")
    except json.JSONDecodeError as exc:
        raise ScanError(f"unreadable trivy output: {exc}") from exc
    wanted = {s.upper() for s in severities}
    found = {
        v["VulnerabilityID"]
        for r in doc.get("Results") or []
        for v in r.get("Vulnerabilities") or []
        if str(v.get("Severity", "")).upper() in wanted and v.get("VulnerabilityID")
    }
    return sorted(found)
