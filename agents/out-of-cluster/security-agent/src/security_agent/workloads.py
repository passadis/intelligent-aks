"""Pod security: privileged containers and containers running as root.

* privileged: ``securityContext.privileged: true``, or the ``SYS_ADMIN`` / ``ALL`` capability (same power).
  One finding per workload; approval required (a human acknowledges or fixes it; nothing is changed).
* root: an explicit ``runAsUser: 0``, or no ``runAsUser`` and no ``runAsNonRoot: true`` anywhere (the image
  decides: often root). One finding per namespace listing the workloads; alert only.

Platform namespaces are skipped; ``WORKLOAD_ALLOW`` exempts known exceptions ("namespace/Kind/name" regex).
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterable, Sequence
from typing import Any

from shared_contracts.events import ResourceRef, Severity

from .findings import Check, Finding, workload_ref
from .images import owner

POWERFUL_CAPS = {"SYS_ADMIN", "ALL"}


def _containers(pod: Any) -> list[Any]:
    spec = pod.spec
    return [*(spec.init_containers or []), *(spec.containers or []), *(spec.ephemeral_containers or [])]


def privileged_reasons(c: Any) -> list[str]:
    sc = c.security_context
    if sc is None:
        return []
    reasons = ["privileged: true"] if sc.privileged else []
    added = {str(x).upper() for x in ((sc.capabilities.add or []) if sc.capabilities else [])}
    reasons += [f"capability {cap}" for cap in sorted(added & POWERFUL_CAPS)]
    return reasons


def root_status(pod: Any, c: Any) -> str | None:
    """ "uid 0" (explicit), "unset" (image default: may be root) or None (runs as non-root)."""
    psc, sc = pod.spec.security_context, c.security_context
    uid = sc.run_as_user if sc and sc.run_as_user is not None else (psc.run_as_user if psc else None)
    non_root = sc.run_as_non_root if sc and sc.run_as_non_root is not None else (psc.run_as_non_root if psc else None)
    if uid == 0:
        return "uid 0"
    if uid is None and not non_root:
        return "unset"
    return None


def check_pods(pods: Iterable[Any], excluded: Sequence[str], allow: Sequence[str]) -> list[Finding]:
    allowed = [re.compile(a) for a in allow]
    priv: dict[tuple[str, str, str], dict[str, list[str]]] = defaultdict(dict)
    root: dict[str, dict[str, dict[str, str]]] = defaultdict(lambda: defaultdict(dict))
    for pod in pods:
        ns = pod.metadata.namespace
        if ns in excluded or (pod.status and pod.status.phase in ("Succeeded", "Failed")):
            continue
        kind, name = owner(pod)
        if any(a.fullmatch(f"{ns}/{kind}/{name}") for a in allowed):
            continue
        for c in _containers(pod):
            if reasons := privileged_reasons(c):
                priv[(ns, kind, name)][c.name] = reasons
            if (r := root_status(pod, c)) is not None:
                root[ns][f"{kind}/{name}"][c.name] = r

    findings: list[Finding] = []
    for (ns, kind, name), containers in sorted(priv.items()):
        desc = "; ".join(f"{c}: {', '.join(r)}" for c, r in sorted(containers.items()))
        findings.append(
            Finding(
                check=Check.PRIVILEGED,
                target=workload_ref(ns, kind, name),
                severity=Severity.HIGH,
                summary=f"privileged container in {kind.lower()} {ns}/{name} ({desc}): it can take over its node. "
                "Approve to acknowledge it as required, or remove the privilege",
                details={"containers": containers},
                state=desc,
            )
        )
    for ns, workloads in sorted(root.items()):
        explicit = any(r == "uid 0" for cs in workloads.values() for r in cs.values())
        listing = sorted(
            f"{w} ({', '.join(f'{c}: {r}' for c, r in sorted(cs.items()))})" for w, cs in workloads.items()
        )
        findings.append(
            Finding(
                check=Check.ROOT,
                target=ResourceRef(kind="Namespace", name=ns, api_version="v1"),
                severity=Severity.MEDIUM if explicit else Severity.LOW,
                summary=f"{len(workloads)} workload(s) in {ns} run as root or leave the user to the image "
                f"(set runAsNonRoot: true and a non-zero runAsUser): {'; '.join(listing)}"[:1400],
                details={"workloads": {w: cs for w, cs in sorted(workloads.items())}},
                state="|".join(listing),
            )
        )
    return findings
