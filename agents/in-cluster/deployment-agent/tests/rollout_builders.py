"""Kubernetes objects for the Deployment Agent tests."""

from datetime import UTC, datetime

from kubernetes import client

NS = "web-apps"
NOW = 1_800_000_000.0


def ts(t: float) -> datetime:
    return datetime.fromtimestamp(t, UTC)


def deployment(
    name="web",
    revision=3,
    replicas=2,
    updated=2,
    ready=2,
    available=2,
    total=None,
    generation=5,
    observed=5,
    annotations=None,
    auto_rollback=True,
    conditions=None,
    paused=False,
    image="repo/web:2",
    namespace=NS,
):
    ann = {"deployment.kubernetes.io/revision": str(revision)}
    if auto_rollback:
        ann["agents.io/auto-rollback"] = "true"
    ann.update(annotations or {})
    return client.V1Deployment(
        metadata=client.V1ObjectMeta(name=name, namespace=namespace, uid="d", generation=generation, annotations=ann),
        spec=client.V1DeploymentSpec(
            replicas=replicas,
            paused=paused,
            selector=client.V1LabelSelector(match_labels={"app": name}),
            template=client.V1PodTemplateSpec(
                metadata=client.V1ObjectMeta(labels={"app": name}),
                spec=client.V1PodSpec(containers=[client.V1Container(name="app", image=image)]),
            ),
        ),
        status=client.V1DeploymentStatus(
            observed_generation=observed,
            replicas=replicas if total is None else total,
            updated_replicas=updated,
            ready_replicas=ready,
            available_replicas=available,
            conditions=conditions,
        ),
    )


def replicaset(revision, created, name=None, hash_=None, image="repo/web:1", dep="web"):
    h = hash_ or f"h{revision}"
    return client.V1ReplicaSet(
        metadata=client.V1ObjectMeta(
            name=name or f"{dep}-{h}",
            namespace=NS,
            creation_timestamp=ts(created),
            labels={"app": dep, "pod-template-hash": h},
            annotations={"deployment.kubernetes.io/revision": str(revision)},
        ),
        spec=client.V1ReplicaSetSpec(
            selector=client.V1LabelSelector(match_labels={"app": dep}),
            template=client.V1PodTemplateSpec(
                metadata=client.V1ObjectMeta(labels={"app": dep, "pod-template-hash": h}),
                spec=client.V1PodSpec(containers=[client.V1Container(name="app", image=image)]),
            ),
        ),
    )


def pod(name, crashloop=False, restarts=0, terminated=False):
    if crashloop:
        state = client.V1ContainerState(waiting=client.V1ContainerStateWaiting(reason="CrashLoopBackOff"))
    elif terminated:  # between back-offs: kubectl shows "Error"
        state = client.V1ContainerState(terminated=client.V1ContainerStateTerminated(exit_code=1, reason="Error"))
    else:
        state = client.V1ContainerState(running=client.V1ContainerStateRunning())
    return client.V1Pod(
        metadata=client.V1ObjectMeta(name=name, namespace=NS),
        status=client.V1PodStatus(
            container_statuses=[
                client.V1ContainerStatus(
                    name="app",
                    image="x",
                    image_id="",
                    ready=not (crashloop or terminated),
                    restart_count=restarts,
                    state=state,
                )
            ]
        ),
    )


def service(name="web", selector=None):
    return client.V1Service(
        metadata=client.V1ObjectMeta(name=name, namespace=NS),
        spec=client.V1ServiceSpec(selector=selector or {"app": name}),
    )
