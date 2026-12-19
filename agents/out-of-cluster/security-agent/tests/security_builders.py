"""Builders for Security Agent tests: kubernetes-client pods / ingresses, RBAC and Flux dicts."""

from __future__ import annotations

from typing import Any

from kubernetes import client

from security_agent.config import Config
from security_agent.findings import TlsEndpoint

NOW = 1_800_000_000.0  # 2027-01-15
DAY = 86400.0
DIGEST = "sha256:" + "a" * 64


def config(**kw: Any) -> Config:
    return Config(subscription_id="sub", resource_group="rg", cluster_name="aks-test", **kw)


def container(
    name: str = "app",
    privileged: bool | None = None,
    caps: list[str] | None = None,
    run_as_user: int | None = None,
    run_as_non_root: bool | None = None,
) -> client.V1Container:
    sc = None
    if any(v is not None for v in (privileged, caps, run_as_user, run_as_non_root)):
        sc = client.V1SecurityContext(
            privileged=privileged,
            capabilities=client.V1Capabilities(add=caps) if caps else None,
            run_as_user=run_as_user,
            run_as_non_root=run_as_non_root,
        )
    return client.V1Container(name=name, image="x", security_context=sc)


def pod(
    name: str = "web-7d4b9c-x2x9z",
    ns: str = "web-apps",
    owner: tuple[str, str] | None = ("ReplicaSet", "web-7d4b9c"),
    template_hash: str | None = "7d4b9c",
    containers: list[client.V1Container] | None = None,
    pod_user: int | None = None,
    pod_non_root: bool | None = None,
    images: list[tuple[str, str | None]] | None = None,  # (spec image, status imageID)
    phase: str = "Running",
) -> client.V1Pod:
    owners = (
        [client.V1OwnerReference(api_version="apps/v1", kind=owner[0], name=owner[1], uid="u", controller=True)]
        if owner
        else None
    )
    labels = {"pod-template-hash": template_hash} if template_hash else {}
    statuses = [
        client.V1ContainerStatus(name=f"c{i}", image=img, image_id=iid or "", ready=True, restart_count=0, started=True)
        for i, (img, iid) in enumerate(images or [])
    ]
    psc = (
        client.V1PodSecurityContext(run_as_user=pod_user, run_as_non_root=pod_non_root)
        if pod_user is not None or pod_non_root is not None
        else None
    )
    return client.V1Pod(
        metadata=client.V1ObjectMeta(
            name=name, namespace=ns, labels=labels, owner_references=owners if owner else None
        ),
        spec=client.V1PodSpec(containers=containers or [container(run_as_non_root=True)], security_context=psc),
        status=client.V1PodStatus(phase=phase, container_statuses=statuses),
    )


def ingress(name: str = "store", ns: str = "web-apps", secret: str = "store-tls", hosts=("store.example.com",)):
    return client.V1Ingress(
        metadata=client.V1ObjectMeta(name=name, namespace=ns),
        spec=client.V1IngressSpec(
            tls=[client.V1IngressTLS(hosts=list(hosts), secret_name=secret)],
            rules=[client.V1IngressRule(host=h) for h in hosts],
        ),
    )


def virtual_server(name="store-admin", ns="web-apps", host="admin.example.com", secret="admin-tls") -> dict:
    return {"metadata": {"name": name, "namespace": ns}, "spec": {"host": host, "tls": {"secret": secret}}}


def certificate(name="store-tls", ns="web-apps", secret="store-tls", not_after: float | None = NOW + 60 * DAY, **st):
    iso = None
    if not_after is not None:
        from datetime import UTC, datetime

        iso = datetime.fromtimestamp(not_after, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    status = {"notAfter": iso, "conditions": [{"type": "Ready", "status": "True"}], **st}
    return {
        "metadata": {"name": name, "namespace": ns, "uid": f"uid-{name}", "resourceVersion": "42", "generation": 1},
        "spec": {"secretName": secret},
        "status": status,
    }


def endpoint(days: float | None = 60, certificate: str | None = "store-tls", probed: float | None = None, **kw):
    ep = TlsEndpoint(
        namespace="web-apps",
        secret="store-tls",
        hosts=["store.example.com"],
        sources=["Ingress/store"],
        certificate=certificate,
        not_after=None if days is None else NOW + days * DAY,
        **kw,
    )
    if probed is not None:
        ep.probed["store.example.com"] = NOW + probed * DAY
    return ep


def rbac_obj(
    name: str,
    ns: str | None = None,
    labels: dict[str, str] | None = None,
    annotations: dict[str, str] | None = None,
    rules: list[dict] | None = None,
    role_ref: str | None = None,
    subjects: list[dict] | None = None,
    managed: list[dict] | None = None,
) -> dict:
    md: dict[str, Any] = {"name": name, "labels": labels or {}, "annotations": annotations or {}, "uid": f"uid-{name}"}
    if ns:
        md["namespace"] = ns
    if managed is not None:
        md["managedFields"] = managed
    obj: dict[str, Any] = {"metadata": md}
    if role_ref:
        obj["roleRef"] = {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": role_ref}
        obj["subjects"] = subjects or [{"kind": "User", "name": "alice"}]
    else:
        obj["rules"] = rules if rules is not None else [{"apiGroups": [""], "resources": ["pods"], "verbs": ["get"]}]
    return obj


def mf(manager: str, *fields: str, operation: str = "Update", time: str = "2026-12-01T10:00:00Z") -> dict:
    return {"manager": manager, "operation": operation, "time": time, "fieldsV1": {f"f:{f}": {} for f in fields}}


def kustomization(*ids: str) -> dict:
    return {"status": {"inventory": {"entries": [{"id": i, "v": "v1"} for i in ids]}}}
