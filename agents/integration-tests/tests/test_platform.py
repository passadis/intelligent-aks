"""Preflight: every agent is up before the scenarios count on it."""

from __future__ import annotations

import os

import pytest

from e2e.cluster import AGENT_EVENTS, AGENTS, Cluster, http_get

IN_CLUSTER = ["pod-health-agent", "scaling-agent", "deployment-agent", "ops-portal"]
OUT_OF_CLUSTER = {
    "node-pool-agent": "NODE_POOL_URL",
    "security-agent": "SECURITY_URL",
    "orchestrator": "ORCHESTRATOR_URL",
}


@pytest.mark.parametrize("deployment", IN_CLUSTER)
def test_in_cluster_agent_available(cluster: Cluster, deployment: str) -> None:
    d = cluster.apps.read_namespaced_deployment(deployment, AGENTS)
    assert (d.status.available_replicas or 0) >= 1, d.status
    assert d.status.updated_replicas == d.spec.replicas, d.status


@pytest.mark.parametrize("agent", sorted(OUT_OF_CLUSTER))
def test_out_of_cluster_agent_healthy(agent: str) -> None:
    url = os.environ.get(OUT_OF_CLUSTER[agent])
    if not url:
        pytest.skip(f"{OUT_OF_CLUSTER[agent]} not set")
    r = http_get(f"{url}/healthz")
    assert r.status_code == 200, r.text
    assert r.json().get("ok") is True, r.text


def test_orchestrator_llm_advisor_enabled() -> None:
    url = os.environ.get("ORCHESTRATOR_URL")
    if not url:
        pytest.skip("ORCHESTRATOR_URL not set")
    llm = http_get(f"{url}/llm").json()
    assert llm.get("enabled") is True, llm


def test_agent_events_readable(cluster: Cluster) -> None:
    cluster.custom.list_namespaced_custom_object(*AGENT_EVENTS[:2], AGENTS, AGENT_EVENTS[2], limit=1)
