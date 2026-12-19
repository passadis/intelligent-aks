"""Inject OOM: a container that needs more memory than its limit.

Pod Health Agent: oom-increase-memory raises the memory 25% (capped at agents.io/max-memory); when the
container is OOMKilled again at the cap, oom-at-max asks a human (approval request).
"""

from __future__ import annotations

from typing import Any

from e2e.cluster import Cluster, is_e2e, wait_for


def oomkilled(cluster: Cluster, name: str) -> bool:
    for p in cluster.pods(name):
        for cs in (p.status.container_statuses or []) if p.status else []:
            term = cs.last_state.terminated if cs.last_state else None
            if term is not None and term.reason == "OOMKilled":
                return True
    return False


def test_oom_raises_memory_then_escalates_at_the_cap(cluster: Cluster, workloads: list[str]) -> None:
    name = cluster.name("oom")
    workloads.append(name)
    cluster.create(
        cluster.deployment(
            name,
            ["oom", "--mib", "256"],
            memory=("48Mi", "64Mi"),
            annotations={
                "agents.io/max-memory": "80Mi",  # one +25% step (64Mi -> 80Mi), then at the cap
                "agents.io/min-replicas": "1",
                "agents.io/scaling-strategy": "off",
            },
        )
    )
    wait_for(lambda: oomkilled(cluster, name), 180, f"{name} OOMKilled by the kernel")

    patched = wait_for(
        lambda: cluster.agent_events(
            resource=name, source="pod-health-agent", event_type="action", action="patch_resources", result="succeeded"
        ),
        10 * 60,
        "Pod Health Agent patch_resources (oom-increase-memory)",
        interval=15,
    )
    assert is_e2e(patched[0])
    resources = cluster.get(name).spec.template.spec.containers[0].resources
    assert resources.limits["memory"] == "80Mi", resources.limits
    assert resources.requests["memory"] == "60Mi", resources.requests
    assert cluster.k8s_events(name, "AgentPatchResourcesSucceeded")

    def at_max() -> list[dict[str, Any]]:
        return [
            e
            for e in cluster.agent_events(resource=name, source="pod-health-agent", event_type="escalation")
            if "oom-at-max" in e["spec"]["payload"].get("attempted_rules", [])
        ]

    escalations = wait_for(at_max, 10 * 60, "Pod Health Agent oom-at-max approval request", interval=15)
    spec = escalations[0]["spec"]
    assert spec["targetAgent"] == "human" and spec["requiresApproval"] is True
    assert is_e2e(escalations[0])
    assert cluster.get(name).spec.template.spec.containers[0].resources.limits["memory"] == "80Mi"  # not raised again
