"""One security scan: images, TLS, pod security, RBAC drift, Key Vault secrets.

Each check runs on its own: a check that cannot run (missing permission, Defender API down ...) is
recorded in ``Snapshot.errors`` and the others still produce their findings.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

from agent_shared.k8s_client import K8sClient
from shared_contracts.events import ResourceRef, Severity

from .config import Config
from .findings import Check, Finding, ImageScan, Snapshot, TlsEndpoint, workload_ref
from .images import DefenderResults, ScanError, TrivyScanner, running_images
from .keyvault import KeyVaultSecrets, check_secrets, vault_name
from .rbac import KUSTOMIZATION, check_rbac, git_inventory
from .tls import attach_certificates, endpoints, list_virtual_servers, probe, probe_all
from .workloads import check_pods

log = logging.getLogger(__name__)
DAY = 86400


def endpoint_ref(ep: TlsEndpoint) -> ResourceRef:
    if ep.certificate:
        return ResourceRef(
            kind="Certificate", name=ep.certificate, namespace=ep.namespace, api_version="cert-manager.io/v1"
        )
    kind, _, name = ep.sources[0].partition("/")
    api = "networking.k8s.io/v1" if kind == "Ingress" else "k8s.nginx.org/v1"
    return ResourceRef(kind=kind, name=name, namespace=ep.namespace, api_version=api)


def tls_findings(eps: list[TlsEndpoint], cfg: Config, now: float) -> list[Finding]:
    out = []
    for ep in eps:
        target = endpoint_ref(ep)
        for host, err in sorted(ep.probe_errors.items()):
            out.append(
                Finding(
                    check=Check.TLS,
                    target=target,
                    severity=Severity.HIGH,
                    summary=f"TLS certificate served on {host} does not verify: {err}",
                    details={"host": host, "error": err, "secret": ep.secret, "sources": ep.sources},
                    identity=f"{ep.namespace}/{ep.secret}/{host}/verify",
                    state=err,
                )
            )
        expires = ep.expires()
        if expires is None:
            continue
        days = (expires - now) / DAY
        if days >= cfg.tls_alert_days:
            continue
        renew = (
            ep.certificate is not None and ep.not_after is not None and (ep.not_after - now) / DAY < cfg.tls_renew_days
        )
        what = f"TLS certificate {ep.namespace}/{ep.secret} ({', '.join(ep.hosts) or 'no hosts'})"
        when = f"expired {-days:.1f} days ago" if days < 0 else f"expires in {days:.1f} days"
        if renew:
            todo = f"cert-manager Certificate {ep.certificate}: renewal triggered"
        elif ep.certificate and ep.not_after and ep.not_after - expires > DAY:
            todo = "cert-manager already holds a newer certificate: the ingress controller still serves the old one"
        elif ep.certificate:
            todo = f"cert-manager renews it automatically; renewal is forced below {cfg.tls_renew_days} days"
        else:
            todo = "not managed by cert-manager: renew it by hand"
        out.append(
            Finding(
                check=Check.TLS,
                target=target,
                severity=Severity.CRITICAL
                if days < 0
                else Severity.HIGH
                if days < cfg.tls_renew_days
                else Severity.MEDIUM,
                summary=f"{what} {when} ({todo})",
                details={
                    "days_left": round(days, 1),
                    "hosts": ep.hosts,
                    "sources": ep.sources,
                    "certificate": ep.certificate,
                    "renew": renew,
                },
                identity=f"{ep.namespace}/{ep.secret}",
                state=f"{int(expires)}|{'renew' if renew else 'alert'}",
            )
        )
    return out


class Collector:
    def __init__(
        self,
        cfg: Config,
        k8s: K8sClient,
        rbac_api: Any,
        networking_api: Any,
        defender: DefenderResults | None = None,
        trivy: TrivyScanner | None = None,
        keyvault: KeyVaultSecrets | None = None,
        prober: Callable[[str], float] | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.cfg, self.k8s, self.rbac, self.net = cfg, k8s, rbac_api, networking_api
        self.defender, self.trivy, self.keyvault = defender, trivy, keyvault
        self.prober = prober or (lambda host: probe(host, cfg.tls_probe_timeout))
        self.clock = clock

    def collect(self) -> Snapshot:
        snap = Snapshot(started=self.clock())
        pods: list[Any] | None = None
        try:
            pods = self.k8s.list_pods()
        except Exception as exc:
            snap.errors["pods"] = f"{type(exc).__name__}: {exc}"[:500]
        for name, step in (
            ("images", self._images),
            ("tls", self._tls),
            ("workloads", self._workloads),
            ("rbac", self._rbac),
            ("secrets", self._secrets),
        ):
            if name in ("images", "workloads") and pods is None:
                continue
            try:
                step(snap, pods or [])
            except Exception as exc:
                log.exception("%s check failed", name)
                snap.errors[name] = f"{type(exc).__name__}: {exc}"[:500]
        snap.duration = self.clock() - snap.started
        log.info(
            "scan: %d findings, %d images, %d TLS endpoints, %d RBAC objects, %d secrets in %.0fs (errors: %s)",
            len(snap.findings),
            len(snap.images),
            len(snap.tls),
            snap.rbac_checked,
            snap.secrets_checked,
            snap.duration,
            ", ".join(snap.errors) or "none",
        )
        return snap

    # ----------------------------------------------------------------- images
    def _images(self, snap: Snapshot, pods: list[Any]) -> None:
        cfg = self.cfg
        images = running_images(pods, cfg.excluded_namespaces)
        if len(images) > cfg.max_images:
            snap.errors["images-limit"] = f"{len(images)} images, scanning the first {cfg.max_images}"
            images = images[: cfg.max_images]
        defender: dict[str, list[str]] = {}
        if self.defender is not None:
            try:
                defender = self.defender.fetch()
            except Exception as exc:
                snap.errors["defender"] = f"{type(exc).__name__}: {exc}"[:500]
        trivy_ready = False
        if self.trivy is not None:
            try:
                self.trivy.prepare()
                trivy_ready = True
            except ScanError as exc:
                snap.errors["trivy"] = str(exc)
        for img in images:
            scan = ImageScan(image=img.ref, registry=img.registry, workloads=img.workloads, scanner="none")
            if img.digest and img.digest in defender:
                scan.scanner, scan.vulnerabilities = "defender", defender[img.digest]
            elif trivy_ready and self.trivy is not None:
                scan.scanner = "trivy"
                try:
                    scan.vulnerabilities = self.trivy.scan(img.ref, img.registry)
                except Exception as exc:
                    scan.error = f"{type(exc).__name__}: {exc}"[:500]
            snap.images.append(scan)
            if scan.vulnerabilities:
                snap.findings.append(self._cve_finding(scan, img.digest))

    def _cve_finding(self, scan: ImageScan, digest: str | None) -> Finding:
        ns, kind, name = scan.workloads[0].split("/", 2)
        cves = scan.vulnerabilities
        listed = ", ".join(cves[:15]) + (f" and {len(cves) - 15} more" if len(cves) > 15 else "")
        return Finding(
            check=Check.CVE,
            target=workload_ref(ns, kind, name),
            severity=Severity.CRITICAL,
            summary=f"{len(cves)} {'/'.join(self.cfg.cve_severities).lower()} CVE(s) in image {scan.image} "
            f"(found by {scan.scanner}), running in {', '.join(scan.workloads)}: {listed}. "
            "Update or rebuild the image; approve to acknowledge the risk meanwhile",
            details={"image": scan.image, "scanner": scan.scanner, "cves": cves, "workloads": scan.workloads},
            identity=digest or scan.image,
            state=",".join(cves),
        )

    # -------------------------------------------------------------------- TLS
    def _tls(self, snap: Snapshot, _: list[Any]) -> None:
        ingresses = self.net.list_ingress_for_all_namespaces().items
        eps = endpoints(ingresses, list_virtual_servers(self.k8s.custom))
        attach_certificates(eps, self.k8s.list_certificates())
        if self.cfg.tls_probe:
            probe_all(eps, self.prober)
        snap.tls = eps
        snap.findings.extend(tls_findings(eps, self.cfg, self.clock()))

    # -------------------------------------------------------------- workloads
    def _workloads(self, snap: Snapshot, pods: list[Any]) -> None:
        snap.findings.extend(check_pods(pods, self.cfg.excluded_namespaces, self.cfg.workload_allow))

    # ------------------------------------------------------------------- RBAC
    def _rbac(self, snap: Snapshot, _: list[Any]) -> None:
        inv = git_inventory(self.k8s.custom.list_cluster_custom_object(*KUSTOMIZATION)["items"])
        if not inv.objects:
            raise RuntimeError("Flux inventories list no RBAC objects: cannot tell what Git applied")
        to_dict = self.rbac.api_client.sanitize_for_serialization
        objects = [
            *(("ClusterRole", to_dict(o)) for o in self.rbac.list_cluster_role().items),
            *(("ClusterRoleBinding", to_dict(o)) for o in self.rbac.list_cluster_role_binding().items),
            *(("Role", to_dict(o)) for o in self.rbac.list_role_for_all_namespaces().items),
            *(("RoleBinding", to_dict(o)) for o in self.rbac.list_role_binding_for_all_namespaces().items),
        ]
        snap.rbac_checked = len(objects)
        cfg = self.cfg
        snap.findings.extend(check_rbac(objects, inv, cfg.excluded_namespaces, cfg.rbac_ignore, cfg.rbac_managers))

    # ---------------------------------------------------------------- secrets
    def _secrets(self, snap: Snapshot, _: list[Any]) -> None:
        if self.keyvault is None:
            return
        secrets = self.keyvault.list()
        snap.secrets_checked = len(secrets)
        vault = vault_name(self.keyvault.vault_uri)
        snap.findings.extend(check_secrets(secrets, self.cfg.secret_max_age_days, self.clock(), vault))
