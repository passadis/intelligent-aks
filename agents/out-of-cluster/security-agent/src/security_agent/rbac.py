"""RBAC drift: the cluster's Roles / ClusterRoles / (Cluster)RoleBindings against Git.

Git's RBAC is what Flux applied: the inventories of the Kustomizations (``status.inventory``), plus what
the HelmReleases among them installed (labels ``helm.toolkit.fluxcd.io/name|namespace``). Two kinds of
drift:

* **not from Git**: an RBAC object Flux did not apply and that is not Kubernetes / AKS platform RBAC
  (``system:*`` / ``aks:*`` names, the AKS add-on and bootstrap labels, platform namespaces,
  ``RBAC_IGNORE``) - e.g. a ``kubectl create clusterrolebinding``;
* **changed outside Git**: a Git-managed object whose rules / subjects / roleRef were last written by a
  field manager other than Flux (``kubectl edit``, ``kubectl patch`` ...): Flux puts its fields back at
  the next reconcile only if they still differ, so the change may also be live in between.

The diff lists the extra object's rules or binding, or the fields the other manager owns. The agent
never writes RBAC: a human approves (acknowledges) or fixes it in Git / removes the object.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from shared_contracts.events import ResourceRef, Severity

from .findings import Check, Finding

RBAC_API = "rbac.authorization.k8s.io"
KINDS = ("ClusterRole", "ClusterRoleBinding", "Role", "RoleBinding")
WATCHED_FIELDS = ("f:rules", "f:subjects", "f:roleRef", "f:aggregationRule")
KUSTOMIZATION = ("kustomize.toolkit.fluxcd.io", "v1", "kustomizations")

PLATFORM_PREFIXES = ("system:", "aks:", "kubeadm:")
PLATFORM_LABELS = (
    ("kubernetes.io/bootstrapping", "rbac-defaults"),
    ("kubernetes.azure.com/managedby", "aks"),
    ("app.kubernetes.io/actually-managed-by", "Eno"),  # AKS-managed Cilium
)
PLATFORM_LABEL_KEYS = ("addonmanager.kubernetes.io/mode", "clusterconfig.azure.com/extension-version")
FLUX_LABEL = "kustomize.toolkit.fluxcd.io/name"
HELM_NAME, HELM_NAMESPACE = "helm.toolkit.fluxcd.io/name", "helm.toolkit.fluxcd.io/namespace"
DANGEROUS_VERBS = {"*", "escalate", "bind", "impersonate"}
ADMIN_ROLES = {"cluster-admin", "admin"}


@dataclass(frozen=True)
class GitInventory:
    objects: frozenset[tuple[str, str, str]]  # (kind, namespace, name) of RBAC objects Flux applied
    helm_releases: frozenset[tuple[str, str]]  # (namespace, name) of HelmReleases Flux applied


def parse_inventory_id(entry: str) -> tuple[str, str, str, str] | None:
    """Flux inventory id ``<namespace>_<name>_<group>_<kind>`` -> (namespace, name, group, kind)."""
    parts = entry.split("_")
    if len(parts) < 4:
        return None
    return parts[0], "_".join(parts[1:-2]), parts[-2], parts[-1]


def git_inventory(kustomizations: Iterable[Mapping[str, Any]]) -> GitInventory:
    objects, helm = set(), set()
    for k in kustomizations:
        for e in ((k.get("status") or {}).get("inventory") or {}).get("entries") or []:
            parsed = parse_inventory_id(str(e.get("id", "")))
            if parsed is None:
                continue
            ns, name, group, kind = parsed
            if group == RBAC_API and kind in KINDS:
                objects.add((kind, ns, name))
            elif group == "helm.toolkit.fluxcd.io" and kind == "HelmRelease":
                helm.add((ns, name))
    return GitInventory(frozenset(objects), frozenset(helm))


def _key(kind: str, ns: str, name: str) -> str:
    return f"{kind}/{ns}/{name}" if ns else f"{kind}/{name}"


def is_platform(kind: str, obj: Mapping[str, Any], excluded_namespaces: Sequence[str]) -> bool:
    md = obj.get("metadata") or {}
    labels, ann = md.get("labels") or {}, md.get("annotations") or {}
    name, ns = md.get("name", ""), md.get("namespace") or ""
    if ns in excluded_namespaces or name.startswith(PLATFORM_PREFIXES):
        return True
    if any(labels.get(k) == v for k, v in PLATFORM_LABELS) or any(k in labels for k in PLATFORM_LABEL_KEYS):
        return True
    # Helm charts AKS add-ons install in kube-system (ama-logs, image cleaner ...); Git's own Helm objects
    # were matched by from_git() before this check
    return (
        labels.get("app.kubernetes.io/managed-by") == "Helm"
        and ann.get("meta.helm.sh/release-namespace") in excluded_namespaces
    )


def from_git(kind: str, obj: Mapping[str, Any], inv: GitInventory) -> bool:
    md = obj.get("metadata") or {}
    labels = md.get("labels") or {}
    if (kind, md.get("namespace") or "", md.get("name", "")) in inv.objects or FLUX_LABEL in labels:
        return True
    return (labels.get(HELM_NAMESPACE), labels.get(HELM_NAME)) in inv.helm_releases


def foreign_writes(obj: Mapping[str, Any], managers: Sequence[str]) -> list[dict[str, Any]]:
    """managedFields entries of other managers that own rules / subjects / roleRef."""
    out = []
    for mf in (obj.get("metadata") or {}).get("managedFields") or []:
        if mf.get("manager") in managers:
            continue
        owned = [f.removeprefix("f:") for f in WATCHED_FIELDS if f in (mf.get("fieldsV1") or {})]
        if owned:
            out.append(
                {
                    "manager": mf.get("manager"),
                    "operation": mf.get("operation"),
                    "time": mf.get("time"),
                    "fields": owned,
                }
            )
    return out


def _rule_line(r: Mapping[str, Any]) -> str:
    parts = []
    for k in ("apiGroups", "resources", "resourceNames", "nonResourceURLs", "verbs"):
        if r.get(k):
            parts.append(f"{k}={','.join(str(x) for x in r[k])}")
    return " ".join(parts)


def describe(kind: str, obj: Mapping[str, Any]) -> list[str]:
    if kind.endswith("Binding"):
        ref = obj.get("roleRef") or {}
        lines = [f"roleRef: {ref.get('kind')}/{ref.get('name')}"]
        for s in obj.get("subjects") or []:
            ns = f"{s.get('namespace')}/" if s.get("namespace") else ""
            lines.append(f"subject: {s.get('kind')} {ns}{s.get('name')}")
        return lines
    agg = obj.get("aggregationRule")
    lines = [f"aggregationRule: {json.dumps(agg, sort_keys=True)}"] if agg else []
    return lines + [f"rule: {_rule_line(r)}" for r in obj.get("rules") or []]


def severity_of(kind: str, obj: Mapping[str, Any]) -> Severity:
    if kind.endswith("Binding"):
        return Severity.HIGH if (obj.get("roleRef") or {}).get("name") in ADMIN_ROLES else Severity.MEDIUM
    for r in obj.get("rules") or []:
        verbs, resources = set(r.get("verbs") or []), set(r.get("resources") or [])
        if verbs & DANGEROUS_VERBS or "*" in resources or ("secrets" in resources and verbs & {"get", "list", "watch"}):
            return Severity.HIGH
    return Severity.MEDIUM


def _state(kind: str, obj: Mapping[str, Any], extra: Any = None) -> str:
    body = {k: obj.get(k) for k in ("rules", "aggregationRule", "roleRef", "subjects")} | {"extra": extra}
    return hashlib.sha256(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()[:16]


def ref(kind: str, obj: Mapping[str, Any]) -> ResourceRef:
    md = obj.get("metadata") or {}
    return ResourceRef(
        kind=kind,
        name=md["name"],
        namespace=md.get("namespace") or None,
        api_version=f"{RBAC_API}/v1",
        uid=md.get("uid"),
    )


def check_rbac(
    objects: Iterable[tuple[str, Mapping[str, Any]]],
    inv: GitInventory,
    excluded_namespaces: Sequence[str],
    ignore: Sequence[str],
    managers: Sequence[str],
) -> list[Finding]:
    ignored = [re.compile(p) for p in ignore]
    findings = []
    for kind, obj in objects:
        md = obj.get("metadata") or {}
        key = _key(kind, md.get("namespace") or "", md.get("name", ""))
        if any(p.fullmatch(key) for p in ignored):
            continue
        if from_git(kind, obj, inv):
            writes = foreign_writes(obj, managers)
            if not writes:
                continue
            who = "; ".join(f"{w['manager']} ({w['operation']} {w['time']}): {', '.join(w['fields'])}" for w in writes)
            diff = [f"~ {key} (from Git) changed outside Git by {who}", *(f"  {x}" for x in describe(kind, obj))]
            findings.append(
                Finding(
                    check=Check.RBAC,
                    target=ref(kind, obj),
                    severity=severity_of(kind, obj),
                    summary=f"RBAC drift: {key} was changed outside Git by {who}. Live state:\n" + "\n".join(diff[1:]),
                    details={"drift": "changed", "diff": "\n".join(diff), "writers": writes},
                    state=_state(kind, obj, writes),
                )
            )
        elif not is_platform(kind, obj, excluded_namespaces):
            diff = [f"+ {key} (not in Git)", *(f"  {x}" for x in describe(kind, obj))]
            findings.append(
                Finding(
                    check=Check.RBAC,
                    target=ref(kind, obj),
                    severity=severity_of(kind, obj),
                    summary=f"RBAC drift: {key} is not in Git:\n" + "\n".join(diff[1:]),
                    details={"drift": "not-in-git", "diff": "\n".join(diff)},
                    state=_state(kind, obj),
                )
            )
    return findings
