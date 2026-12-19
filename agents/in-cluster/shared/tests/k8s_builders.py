"""Builders for kubernetes-client model objects used across the shared-framework tests."""

from __future__ import annotations

from datetime import UTC, datetime

from kubernetes import client

NS = "web-apps"


def container(name="app", image="img:1", req=None, lim=None):
    return client.V1Container(
        name=name,
        image=image,
        resources=client.V1ResourceRequirements(
            requests=req if req is not None else {"cpu": "100m", "memory": "128Mi"},
            limits=lim if lim is not None else {"cpu": "500m", "memory": "256Mi"},
        ),
    )


def deployment(name="web", ns=NS, replicas=3, ready=3, annotations=None, containers=None, uid="dep-uid", revision=3):
    ann = {"deployment.kubernetes.io/revision": str(revision)} if revision else {}
    ann.update(annotations or {})
    return client.V1Deployment(
        kind="Deployment",
        metadata=client.V1ObjectMeta(name=name, namespace=ns, uid=uid, annotations=ann),
        spec=client.V1DeploymentSpec(
            replicas=replicas,
            selector=client.V1LabelSelector(match_labels={"app": name}),
            template=client.V1PodTemplateSpec(
                metadata=client.V1ObjectMeta(labels={"app": name}),
                spec=client.V1PodSpec(containers=containers or [container()]),
            ),
        ),
        status=client.V1DeploymentStatus(ready_replicas=ready, replicas=replicas),
    )


def owner(kind, name, controller=True, uid="owner-uid"):
    return client.V1OwnerReference(api_version="apps/v1", kind=kind, name=name, uid=uid, controller=controller)


def pod(
    name="web-abc12-xyz01",
    ns=NS,
    ready=True,
    owners=None,
    phase="Running",
    annotations=None,
    deleting=False,
    node="aks-workload-0",
):
    return client.V1Pod(
        metadata=client.V1ObjectMeta(
            name=name,
            namespace=ns,
            uid=f"{name}-uid",
            annotations=annotations,
            owner_references=[owner("ReplicaSet", "web-abc12")] if owners is None else owners,
            deletion_timestamp=datetime(2026, 1, 1, tzinfo=UTC) if deleting else None,
        ),
        spec=client.V1PodSpec(node_name=node, containers=[container()]),
        status=client.V1PodStatus(
            phase=phase,
            conditions=[client.V1PodCondition(type="Ready", status="True" if ready else "False")],
        ),
    )


def replicaset(name="web-abc12", ns=NS, revision=3, dep_uid="dep-uid", image="img:1", app="web", hash_="abc12"):
    return client.V1ReplicaSet(
        metadata=client.V1ObjectMeta(
            name=name,
            namespace=ns,
            annotations={"deployment.kubernetes.io/revision": str(revision)},
            owner_references=[owner("Deployment", app, uid=dep_uid)],
        ),
        spec=client.V1ReplicaSetSpec(
            selector=client.V1LabelSelector(match_labels={"app": app}),
            template=client.V1PodTemplateSpec(
                metadata=client.V1ObjectMeta(labels={"app": app, "pod-template-hash": hash_}),
                spec=client.V1PodSpec(containers=[client.V1Container(name="app", image=image)]),
            ),
        ),
    )


def node(name="aks-workload-0", pool="workload", ready=True, unschedulable=False, mem="16Gi", cpu="3860m"):
    return client.V1Node(
        metadata=client.V1ObjectMeta(name=name, uid=f"{name}-uid", labels={"kubernetes.azure.com/agentpool": pool}),
        spec=client.V1NodeSpec(unschedulable=unschedulable or None),
        status=client.V1NodeStatus(
            allocatable={"memory": mem, "cpu": cpu},
            conditions=[client.V1NodeCondition(type="Ready", status="True" if ready else "False")],
        ),
    )


def hpa(name="web", target="web", ns=NS, min_=2, max_=10):
    return client.V2HorizontalPodAutoscaler(
        metadata=client.V1ObjectMeta(name=name, namespace=ns),
        spec=client.V2HorizontalPodAutoscalerSpec(
            min_replicas=min_,
            max_replicas=max_,
            scale_target_ref=client.V2CrossVersionObjectReference(
                kind="Deployment", name=target, api_version="apps/v1"
            ),
        ),
    )
