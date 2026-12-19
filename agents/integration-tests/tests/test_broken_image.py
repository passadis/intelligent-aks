"""Deploy a broken image: the Deployment Agent rolls the release back and blocks further deploys.

* an image tag that does not exist -> rollout-stuck (no progress for 3 min) -> rollback_deployment
* a release that crash-loops       -> new-pods-crashlooping                  -> rollback_deployment
Then: block_deployments (Flux reconcile disabled on the object) and an approval request to unblock.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from kubernetes import client

from e2e.cluster import WEB_APPS, Cluster, is_e2e, log, wait_for

ANNOTATIONS = {
    "agents.io/auto-rollback": "true",
    "agents.io/min-replicas": "1",
    "agents.io/max-replicas": "3",
    "agents.io/scaling-strategy": "off",
}


def healthy_release(cluster: Cluster, workloads: list[str], scenario: str) -> str:
    name = cluster.name(scenario)
    workloads.append(name)
    cluster.create(
        cluster.deployment(name, ["serve", "--burn-ms", "1"], replicas=2, http=True, annotations=ANNOTATIONS)
    )
    wait_for(lambda: cluster.available(name), 300, f"{name} revision 1 available")
    return name


def release(cluster: Cluster, name: str, change: Callable[[client.V1Container], None]) -> None:
    d = cluster.get(name)
    change(d.spec.template.spec.containers[0])
    cluster.apps.replace_namespaced_deployment(name, WEB_APPS, d)
    log(f"released revision 2 of {name}")


def assert_rolled_back(cluster: Cluster, name: str, good: Callable[[client.V1Container], bool]) -> None:
    rollback = wait_for(
        lambda: cluster.agent_events(
            resource=name,
            source="deployment-agent",
            event_type="action",
            action="rollback_deployment",
            result="succeeded",
        ),
        10 * 60,
        "Deployment Agent rollback_deployment",
        interval=15,
    )
    assert is_e2e(rollback[0])
    wait_for(
        lambda: good(cluster.get(name).spec.template.spec.containers[0]) and cluster.available(name),
        5 * 60,
        f"{name} back on revision 1's template, all replicas available",
    )
    assert cluster.k8s_events(name, "AgentRollbackDeploymentSucceeded")

    wait_for(
        lambda: cluster.agent_events(
            resource=name,
            source="deployment-agent",
            event_type="action",
            action="block_deployments",
            result="succeeded",
        ),
        120,
        "deploys blocked after the rollback",
    )
    ann = cluster.get(name).metadata.annotations or {}
    assert ann.get("agents.io/deploys-blocked"), ann
    assert ann.get("kustomize.toolkit.fluxcd.io/reconcile") == "disabled", ann

    def unblock_request() -> list[dict[str, Any]]:
        return [
            e
            for e in cluster.agent_events(resource=name, source="deployment-agent", event_type="escalation")
            if ((e["spec"]["payload"].get("context") or {}).get("proposed_action") or {}).get("action_type")
            == "unblock_deployments"
        ]

    requests = wait_for(unblock_request, 180, "approval request to unblock deploys")
    assert requests[0]["spec"]["requiresApproval"] is True and is_e2e(requests[0])


def test_unpullable_image_is_rolled_back(cluster: Cluster, workloads: list[str]) -> None:
    name = healthy_release(cluster, workloads, "badimage")
    good_image = cluster.get(name).spec.template.spec.containers[0].image
    broken = f"{good_image.rsplit(':', 1)[0]}:does-not-exist-{cluster.run_id}"

    def to_broken(c: client.V1Container) -> None:
        c.image = broken

    release(cluster, name, to_broken)
    assert_rolled_back(cluster, name, lambda c: c.image == good_image)


def test_crashing_release_is_rolled_back(cluster: Cluster, workloads: list[str]) -> None:
    name = healthy_release(cluster, workloads, "badrelease")

    def to_crashing(c: client.V1Container) -> None:
        c.command = ["python", "-m", "e2e.workload", "crash", "--after", "2", "--code", "1"]

    release(cluster, name, to_crashing)
    assert_rolled_back(cluster, name, lambda c: "serve" in (c.command or []))
