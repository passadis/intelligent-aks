"""Settings, read from environment variables (set on the Azure Container App by Terraform).

Checks (CLAUDE.md Step 14) -> outcome (settings):

* critical CVE in a running image -> notify now, approval = acknowledge (CVE_SEVERITIES, DEFENDER, TRIVY)
* Ingress TLS certificate < 14 days -> alert (TLS_ALERT_DAYS)
* Ingress TLS certificate < 7 days -> cert-manager renewal, no approval (TLS_RENEW_DAYS)
* privileged container -> alert, approval = acknowledge (WORKLOAD_ALLOW)
* container running as root -> alert (WORKLOAD_ALLOW)
* RBAC drift vs Git (Flux inventory) -> alert with diff, approval = acknowledge (RBAC_IGNORE, RBAC_MANAGERS)
* Key Vault secret not rotated > 90 days -> alert (SECRET_MAX_AGE_DAYS)

A finding is raised once; it comes back when it changes (new CVEs, other rules ...) or, still unfixed,
after ``FINDING_COOLDOWN_SECONDS`` (7 days).
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

# platform namespaces: AKS / Flux / Gatekeeper own their workloads and RBAC
SYSTEM_NAMESPACES = (
    "kube-system",
    "kube-public",
    "kube-node-lease",
    "gatekeeper-system",
    "aks-command",
    "flux-system",
    "calico-system",
    "tigera-operator",
    "app-routing-system",
)

# RBAC objects AKS creates without a recognisable label (``Kind/name`` or ``Kind/namespace/name``, regex)
DEFAULT_RBAC_IGNORE = (
    r"ClusterRole(Binding)?/acn-multitenancy-editor(-binding)?",  # Azure CNI (azure-cns)
    r"ClusterRole(Binding)?/pod-reader-all-namespaces(-binding)?",  # Azure CNI
    r"ClusterRoleBinding/flux-applier-binding",  # AKS Flux extension
    r"ClusterRole(Binding)?/crb?-[0-9a-f]{32}",  # az aks command invoke: impersonation of the caller
)

# field managers that apply Git (or keep aggregated roles filled)
DEFAULT_RBAC_MANAGERS = ("kustomize-controller", "helm-controller", "clusterrole-aggregation-controller")


def _int(env: Mapping[str, str], key: str, default: int) -> int:
    raw = env.get(key)
    return int(raw) if raw not in (None, "") else default


def _bool(env: Mapping[str, str], key: str, default: bool) -> bool:
    raw = env.get(key)
    return default if raw in (None, "") else raw.strip().lower() in {"1", "true", "yes", "on"}


def _csv(raw: str | None, default: tuple[str, ...]) -> tuple[str, ...]:
    if raw is None:
        return default
    return tuple(p.strip() for p in raw.split(",") if p.strip())


@dataclass(frozen=True)
class Config:
    subscription_id: str = ""
    resource_group: str = ""
    cluster_name: str = ""
    key_vault_uri: str = ""  # https://<vault>.vault.azure.net/ (secret metadata only)
    loop_interval_seconds: int = 6 * 3600
    agent_event_poll_seconds: int = 30
    excluded_namespaces: tuple[str, ...] = SYSTEM_NAMESPACES
    # images
    defender: bool = True  # Defender for Containers results (Azure Resource Graph) where they exist
    trivy: bool = True  # Trivy in this container for every other image
    trivy_path: str = "trivy"
    trivy_cache_dir: str = "/tmp/trivy"
    trivy_timeout_seconds: int = 600
    cve_severities: tuple[str, ...] = ("CRITICAL",)
    max_images: int = 100
    # TLS
    tls_alert_days: int = 14
    tls_renew_days: int = 7
    tls_probe: bool = True  # also connect to each host: what clients really get
    tls_probe_timeout: float = 10.0
    # workloads: "namespace/Kind/name" regexes exempt from the privileged / root checks
    workload_allow: tuple[str, ...] = ()
    # RBAC
    rbac_ignore: tuple[str, ...] = DEFAULT_RBAC_IGNORE
    rbac_managers: tuple[str, ...] = DEFAULT_RBAC_MANAGERS
    # Key Vault
    secret_max_age_days: int = 90
    # de-duplication
    observation_cooldown_seconds: int = 6 * 3600
    escalation_cooldown_seconds: int = 7 * 86400  # FINDING_COOLDOWN_SECONDS
    watched_namespaces: tuple[str, ...] = ("*",)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Config:
        e = os.environ if env is None else env
        d = cls()
        return cls(
            subscription_id=e.get("AZURE_SUBSCRIPTION_ID", ""),
            resource_group=e.get("AKS_RESOURCE_GROUP", ""),
            cluster_name=e.get("AKS_CLUSTER_NAME", ""),
            key_vault_uri=e.get("KEY_VAULT_URI", ""),
            loop_interval_seconds=_int(e, "LOOP_INTERVAL_SECONDS", d.loop_interval_seconds),
            agent_event_poll_seconds=_int(e, "AGENT_EVENT_POLL_SECONDS", d.agent_event_poll_seconds),
            excluded_namespaces=_csv(e.get("EXCLUDED_NAMESPACES"), d.excluded_namespaces),
            defender=_bool(e, "DEFENDER", d.defender),
            trivy=_bool(e, "TRIVY", d.trivy),
            trivy_path=e.get("TRIVY_PATH", d.trivy_path),
            trivy_cache_dir=e.get("TRIVY_CACHE_DIR", d.trivy_cache_dir),
            trivy_timeout_seconds=_int(e, "TRIVY_TIMEOUT_SECONDS", d.trivy_timeout_seconds),
            cve_severities=tuple(s.upper() for s in _csv(e.get("CVE_SEVERITIES"), d.cve_severities)),
            max_images=_int(e, "MAX_IMAGES", d.max_images),
            tls_alert_days=_int(e, "TLS_ALERT_DAYS", d.tls_alert_days),
            tls_renew_days=_int(e, "TLS_RENEW_DAYS", d.tls_renew_days),
            tls_probe=_bool(e, "TLS_PROBE", d.tls_probe),
            workload_allow=_csv(e.get("WORKLOAD_ALLOW"), d.workload_allow),
            rbac_ignore=d.rbac_ignore + _csv(e.get("RBAC_IGNORE"), ()),
            rbac_managers=_csv(e.get("RBAC_MANAGERS"), d.rbac_managers),
            secret_max_age_days=_int(e, "SECRET_MAX_AGE_DAYS", d.secret_max_age_days),
            escalation_cooldown_seconds=_int(e, "FINDING_COOLDOWN_SECONDS", d.escalation_cooldown_seconds),
        )
