"""FastAPI entrypoint (Azure Container Apps): ``uvicorn node_pool_agent.main:app --port 8080``.

The process runs two background tasks next to the HTTP server:

* the 5-minute observation loop (``NodePoolAgent.run_forever``);
* the AgentEvent poller (every 30 s): capacity requests addressed to this agent, approved requests it
  raised, and the auto-reject of approval requests nobody answered within an hour.

Endpoints: ``/healthz`` (liveness: 503 when the loop has not succeeded for 3 intervals), ``/status``
(last snapshot, JSON) and ``/metrics`` (Prometheus text format).

Identity: the container app's user-assigned managed identity (``AZURE_CLIENT_ID``) for ARM, the AKS API
server (Entra ID, Kubernetes RBAC ``agent-infra``) and the Azure Monitor workspace (PromQL).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
from collections.abc import AsyncIterator
from dataclasses import asdict
from typing import Any

import httpx
from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from agent_shared.actions import E2EMarker, LogEventSink, MultiSink
from agent_shared.agent_events import ApprovalJanitor, CrdEventSink
from agent_shared.metrics import PrometheusClient
from agent_shared.notifications import NotificationSink
from agent_shared.remote import (
    AZURE_MONITOR_PROMETHEUS_SCOPE,
    AgentEventPoller,
    BearerAuth,
    aks_api_client,
    aks_k8s_client,
    kubeconfig_endpoint,
)

from . import AGENT_NAME
from .agent import NodePoolAgent
from .aks import AksClient
from .config import Config
from .executor import AksExecutor, node_pool_guardrails
from .observe import Collector
from .rules import RuleEngine

log = logging.getLogger(__name__)
STARTED = time.time()


def credential() -> Any:
    from azure.identity import DefaultAzureCredential, ManagedIdentityCredential

    client_id = os.environ.get("AZURE_CLIENT_ID")
    if client_id and (os.environ.get("IDENTITY_ENDPOINT") or os.environ.get("MSI_ENDPOINT")):
        return ManagedIdentityCredential(client_id=client_id)
    return DefaultAzureCredential()  # local runs: az login


def build(cfg: Config) -> tuple[NodePoolAgent, AgentEventPoller]:
    cred = credential()
    aks = AksClient(cred, cfg.subscription_id, cfg.resource_group, cfg.cluster_name)
    server, ca = kubeconfig_endpoint(aks.user_kubeconfig())
    k8s = aks_k8s_client(aks_api_client(server, ca, cred))
    prom = PrometheusClient(
        cfg.prometheus_url, http=httpx.Client(timeout=30.0, auth=BearerAuth(cred, AZURE_MONITOR_PROMETHEUS_SCOPE))
    )
    crd = CrdEventSink.from_env(k8s, AGENT_NAME)
    notify = NotificationSink.from_env(AGENT_NAME)  # Slack / Teams webhooks: Key Vault secret volume
    sink = MultiSink(LogEventSink(), crd, notify, marker=E2EMarker(k8s))  # [E2E] test runs (Step 19)
    approvals = ApprovalJanitor(k8s, AGENT_NAME, crd.namespace, notifier=notify.notifier)
    executor = AksExecutor(AGENT_NAME, aks, k8s=k8s, guardrails=node_pool_guardrails(), sink=sink)
    agent = NodePoolAgent(cfg, Collector(cfg, aks, k8s, prom), RuleEngine(cfg), executor, sink)
    poller = AgentEventPoller(agent, k8s, crd.namespace, cfg.agent_event_poll_seconds, maintenance=(approvals.expire,))
    log.info("%s connected to %s (%s) and %s", AGENT_NAME, cfg.cluster_name, server, cfg.prometheus_url)
    return agent, poller


class Runtime:
    def __init__(self) -> None:
        self.cfg = Config.from_env()
        self.agent: NodePoolAgent | None = None
        self.poller: AgentEventPoller | None = None
        self.error: str | None = None

    async def start(self) -> None:
        """Build (retrying: ARM / RBAC can lag behind a fresh deployment), then run loop + poller."""
        while self.agent is None:
            try:
                self.agent, self.poller = await asyncio.to_thread(build, self.cfg)
                self.error = None
            except Exception as exc:
                self.error = f"{type(exc).__name__}: {exc}"
                log.exception("startup failed; retrying in 60s")
                await asyncio.sleep(60)
        assert self.poller is not None
        await asyncio.gather(self.agent.run_forever(), self.poller.run_forever())

    def healthy(self) -> bool:
        grace = 3 * self.cfg.loop_interval_seconds
        last = self.agent.last_success if self.agent else None
        return time.time() - (last or STARTED) < grace


runtime = Runtime()


@contextlib.asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    for noisy in ("httpx", "azure.core.pipeline.policies.http_logging_policy", "azure.identity", "uvicorn.access"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    task = asyncio.create_task(runtime.start())
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


app = FastAPI(title=AGENT_NAME, lifespan=lifespan)


@app.get("/healthz")
def healthz(response: Response) -> dict[str, Any]:
    ok = runtime.healthy()
    response.status_code = 200 if ok else 503
    return {
        "ok": ok,
        "last_loop": runtime.agent.last_success if runtime.agent else None,
        "last_poll": runtime.poller.last_success if runtime.poller else None,
        "error": runtime.error,
    }


@app.get("/status")
def status() -> dict[str, Any]:
    snap = getattr(runtime.agent, "last_snapshot", None)
    if snap is None:
        return {"ready": False, "error": runtime.error}
    return {
        "ready": True,
        "cluster": asdict(snap.cluster),
        "pools": [
            {
                **asdict(p.info),
                "managed": p.managed,
                "ready_nodes": p.ready_nodes,
                "high": p.high,
                "low": p.low,
                "low_coverage": p.low_coverage,
            }
            for p in snap.pools
        ],
        "not_ready": [asdict(n) for n in snap.not_ready],
        "unschedulable": [
            {"pod": f"{x.namespace}/{x.name}", "age_seconds": round(x.age_seconds), "pools": x.candidate_pools}
            for x in snap.pending
        ],
        "versions": asdict(snap.versions) if snap.versions else None,
    }


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
