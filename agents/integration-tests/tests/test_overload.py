"""Overload with traffic: a CPU-bound service under a load generator.

Scaling Agent: cpu-high-scale-up (aggressive profile: CPU > 65% for 5 min) scales 2 -> 3 replicas, the
max. Still hot at the max, cpu-high-at-max escalates to the Orchestrator Agent (out of cluster), which
handles it: a correlation rule or, when none matches, the LLM advisor (plan -> guardrails -> act or human).
"""

from __future__ import annotations

from typing import Any

from e2e.cluster import WEB_APPS, Cluster, is_e2e, log, wait_for


def test_overload_scales_up_then_escalates_at_max(cluster: Cluster, workloads: list[str]) -> None:
    name, gen = cluster.name("load"), cluster.name("loadgen")
    workloads += [name, gen]
    cluster.create(
        cluster.deployment(
            name,
            ["serve", "--burn-ms", "25"],
            replicas=2,
            http=True,
            cpu=("100m", "200m"),  # saturated pods run at the limit: 200% of the request
            annotations={
                "agents.io/min-replicas": "2",
                "agents.io/max-replicas": "3",
                "agents.io/scaling-strategy": "aggressive",
            },
        ),
        cluster.service(name),
    )
    wait_for(lambda: cluster.available(name), 300, f"{name} available")
    cluster.create(
        cluster.deployment(
            gen,
            ["load", "--url", f"http://{name}.{WEB_APPS}.svc/", "--workers", "24", "--seconds", "3000"],
            cpu=("100m", "500m"),
            annotations={"agents.io/min-replicas": "1", "agents.io/scaling-strategy": "off"},
        )
    )

    scaled = wait_for(
        lambda: cluster.agent_events(
            resource=name, source="scaling-agent", event_type="action", action="scale_deployment", result="succeeded"
        ),
        15 * 60,
        "Scaling Agent scale_deployment (cpu-high-scale-up)",
        interval=20,
    )
    assert is_e2e(scaled[0])
    log(f"scale-up: {scaled[0]['spec'].get('summary')}")
    wait_for(lambda: cluster.available(name, 3), 300, f"{name} at 3 replicas (max)")
    assert cluster.k8s_events(name, "AgentScaleDeploymentSucceeded")

    def at_max() -> list[dict[str, Any]]:
        return [
            e
            for e in cluster.agent_events(resource=name, source="scaling-agent", event_type="escalation")
            if "cpu-high-at-max" in e["spec"]["payload"].get("attempted_rules", [])
        ]

    escalation = wait_for(at_max, 15 * 60, "Scaling Agent cpu-high-at-max escalation", interval=20)[0]
    assert escalation["spec"]["targetAgent"] == "orchestrator-agent" and is_e2e(escalation)

    def handled() -> dict[str, Any] | None:
        s = cluster.agent_event_status(escalation["metadata"]["name"])
        return s if s.get("handledBy") == "orchestrator-agent" else None

    status = wait_for(handled, 5 * 60, "Orchestrator Agent handled the escalation")
    assert status.get("phase") in ("Forwarded", "Resolved", "Rejected"), status
    log(f"orchestrator: {status.get('phase')}: {status.get('message')}")
    assert cluster.get(name).spec.replicas <= 3  # the max-replicas guardrail held
