"""Kill pods: the platform and the agents restore the workload.

* pods deleted outright        -> the Deployment controller replaces them; the agents stay quiet
* pods lost below the floor    -> Scaling Agent: enforce-min-replicas (scale_deployment)
* a pod that keeps dying       -> Pod Health Agent: crashloop-restart (restart_pod) after > 5 restarts
"""

from __future__ import annotations

import time

from e2e.cluster import WEB_APPS, Cluster, is_e2e, log, wait_for

QUIET = {"agents.io/min-replicas": "1", "agents.io/scaling-strategy": "off"}


def test_deleted_pods_are_replaced_without_escalation(cluster: Cluster, workloads: list[str]) -> None:
    name = cluster.name("kill")
    workloads.append(name)
    cluster.create(
        cluster.deployment(
            name,
            ["serve", "--burn-ms", "1"],
            replicas=2,
            http=True,
            annotations={
                "agents.io/min-replicas": "2",
                "agents.io/max-replicas": "3",
                "agents.io/scaling-strategy": "off",
            },
        )
    )
    wait_for(lambda: cluster.available(name), 300, f"{name} available")

    killed = {p.metadata.uid for p in cluster.pods(name)}
    for p in cluster.pods(name):
        cluster.core.delete_namespaced_pod(p.metadata.name, WEB_APPS, grace_period_seconds=0)
    log(f"killed {len(killed)} pods of {name}")
    wait_for(
        lambda: cluster.available(name) and not killed & {p.metadata.uid for p in cluster.pods(name)},
        240,
        f"{name} back to 2 ready replacement pods",
    )
    time.sleep(90)  # three Pod Health loops: a self-healed workload must not be escalated
    assert not cluster.agent_events(resource=name, prefix=True, event_type="escalation")


def test_replicas_below_the_floor_are_restored(cluster: Cluster, workloads: list[str]) -> None:
    name = cluster.name("floor")
    workloads.append(name)
    cluster.create(
        cluster.deployment(
            name,
            ["serve", "--burn-ms", "1"],
            replicas=1,  # lost a pod: below agents.io/min-replicas
            http=True,
            annotations={
                "agents.io/min-replicas": "2",
                "agents.io/max-replicas": "3",
                "agents.io/scaling-strategy": "conservative",
            },
        )
    )
    events = wait_for(
        lambda: cluster.agent_events(
            resource=name, source="scaling-agent", event_type="action", action="scale_deployment", result="succeeded"
        ),
        10 * 60,
        "Scaling Agent scale_deployment (enforce-min-replicas)",
        interval=15,
    )
    assert is_e2e(events[0]), "AgentEvent about a test workload must carry agents.io/e2e"
    wait_for(lambda: cluster.available(name, 2), 300, f"{name} at 2 replicas")
    assert cluster.k8s_events(name, "AgentScaleDeploymentSucceeded")


def test_crashlooping_pod_is_restarted(cluster: Cluster, workloads: list[str]) -> None:
    name = cluster.name("crash")
    workloads.append(name)
    cluster.create(cluster.deployment(name, ["crash", "--after", "1", "--code", "3"], annotations=QUIET))
    wait_for(lambda: cluster.pods(name), 120, f"{name} pod created")

    # kubelet backoff 10s, 20s, 40s ... -> the 6th restart (> CRASHLOOP_RESTART_THRESHOLD=5) after ~10 min
    events = wait_for(
        lambda: cluster.agent_events(
            resource=name,
            prefix=True,
            source="pod-health-agent",
            event_type="action",
            action="restart_pod",
            result="succeeded",
        ),
        25 * 60,
        "Pod Health Agent restart_pod (crashloop-restart)",
        interval=20,
    )
    assert is_e2e(events[0])
    restarted = events[0]["spec"]["resourceRef"]["name"]
    assert restarted.startswith(name)
    wait_for(
        lambda: restarted not in {p.metadata.name for p in cluster.pods(name)},
        120,
        f"{restarted} replaced by a fresh pod",
    )
    assert cluster.k8s_events(restarted, "AgentRestartPodSucceeded")
