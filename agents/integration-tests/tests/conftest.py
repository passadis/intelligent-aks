"""Integration tests against the live cluster (Step 19). Run by run.sh as Jobs in the agents namespace.

Environment (the e2e-runner ConfigMap, kept by Flux, plus run.sh):
    E2E_RUN_ID      short id in every object name (e2e-<scenario>-<run id>)
    E2E_IMAGE       the test image; the test workloads run it too
    E2E_KEEP=1      keep the workloads after the run (debugging)
    ORCHESTRATOR_URL / NODE_POOL_URL / SECURITY_URL   the Container Apps agents (internal)
"""

from __future__ import annotations

import os
import re
import time

import pytest

from e2e.cluster import Cluster, log


@pytest.fixture(scope="session")
def cluster() -> Cluster:
    run_id = os.environ.get("E2E_RUN_ID") or time.strftime("%H%M%S")
    if not re.fullmatch(r"[a-z0-9]{1,12}", run_id):
        raise pytest.UsageError("E2E_RUN_ID: 1-12 lowercase letters/digits")
    image = os.environ.get("E2E_IMAGE")
    if not image:
        raise pytest.UsageError("E2E_IMAGE is required (the integration-tests image in ACR)")
    c = Cluster(run_id, image)
    log(f"run {run_id}, image {image}")
    yield c
    if os.environ.get("E2E_KEEP") == "1":
        log(f"E2E_KEEP=1: leaving the workloads of run {run_id} in place")
    else:
        c.delete_run()


@pytest.fixture
def workloads(cluster: Cluster):
    """Names created by one test; deleted when it ends (frees capacity for the tests still running)."""
    names: list[str] = []
    yield names
    if os.environ.get("E2E_KEEP") != "1" and names:
        cluster.delete_run(names)
