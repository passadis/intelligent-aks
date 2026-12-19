"""FastAPI entrypoint (Azure Container Apps): ``uvicorn security_agent.main:app --port 8080``.

Background tasks next to the HTTP server:

* the scan, every 6 hours (``SecurityAgent.run_forever``; the first one at start-up);
* the AgentEvent poller (every 30 s): renewal requests from other agents, approvals (acknowledgements)
  of its requests, and the auto-reject of approval requests nobody answered within an hour.

Endpoints: ``/healthz`` (503 when no scan succeeded for 3 intervals), ``/status`` (last scan, JSON) and
``/metrics`` (Prometheus text format).

Identity: the container app's user-assigned managed identity (``AZURE_CLIENT_ID``) for ARM (cluster
credentials, Resource Graph / Defender), the AKS API server (Kubernetes RBAC ``agent-infra``), ACR (AcrPull,
for Trivy) and Key Vault (secret metadata).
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
from kubernetes import client
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from agent_shared.actions import ActionExecutor, E2EMarker, LogEventSink, MultiSink
from agent_shared.agent_events import ApprovalJanitor, CrdEventSink
from agent_shared.guardrails import Guardrails
from agent_shared.notifications import NotificationSink
from agent_shared.remote import AgentEventPoller, BearerAuth, aks_api_client, aks_k8s_client, kubeconfig_endpoint
from shared_contracts.actions import ActionType

from . import AGENT_NAME
from .agent import SecurityAgent
from .config import Config
from .images import ARM_SCOPE, AcrCredentials, DefenderResults, TrivyScanner
from .keyvault import KEYVAULT_SCOPE, KeyVaultSecrets
from .observe import Collector
from .rules import RuleEngine

log = logging.getLogger(__name__)
STARTED = time.time()
COOLDOWNS = {ActionType.RENEW_CERTIFICATE: 12 * 3600}


def credential() -> Any:
    from azure.identity import DefaultAzureCredential, ManagedIdentityCredential

    client_id = os.environ.get("AZURE_CLIENT_ID")
    if client_id and (os.environ.get("IDENTITY_ENDPOINT") or os.environ.get("MSI_ENDPOINT")):
        return ManagedIdentityCredential(client_id=client_id)
    return DefaultAzureCredential()  # local runs: az login


def user_kubeconfig(cred: Any, cfg: Config) -> bytes:
    from azure.mgmt.containerservice import ContainerServiceClient

    mc = ContainerServiceClient(cred, cfg.subscription_id)
    return mc.managed_clusters.list_cluster_user_credentials(cfg.resource_group, cfg.cluster_name).kubeconfigs[0].value


def build(cfg: Config) -> tuple[SecurityAgent, AgentEventPoller]:
    cred = credential()
    server, ca = kubeconfig_endpoint(user_kubeconfig(cred, cfg))
    api = aks_api_client(server, ca, cred)
    k8s = aks_k8s_client(api)
    defender = (
        DefenderResults(
            httpx.Client(timeout=60.0, auth=BearerAuth(cred, ARM_SCOPE)), cfg.subscription_id, cfg.cve_severities
        )
        if cfg.defender
        else None
    )
    trivy = (
        TrivyScanner(
            cfg.trivy_path,
            cfg.trivy_cache_dir,
            cfg.trivy_timeout_seconds,
            cfg.cve_severities,
            credentials=AcrCredentials(cred, httpx.Client(timeout=30.0)),
        )
        if cfg.trivy
        else None
    )
    keyvault = (
        KeyVaultSecrets(cfg.key_vault_uri, httpx.Client(timeout=30.0, auth=BearerAuth(cred, KEYVAULT_SCOPE)))
        if cfg.key_vault_uri
        else None
    )
    collector = Collector(
        cfg, k8s, client.RbacAuthorizationV1Api(api), client.NetworkingV1Api(api), defender, trivy, keyvault
    )
    crd = CrdEventSink.from_env(k8s, AGENT_NAME)
    notify = NotificationSink.from_env(AGENT_NAME)  # Slack / Teams webhooks: Key Vault secret volume
    sink = MultiSink(LogEventSink(), crd, notify, marker=E2EMarker(k8s))  # [E2E] test runs (Step 19)
    approvals = ApprovalJanitor(k8s, AGENT_NAME, crd.namespace, notifier=notify.notifier)
    executor = ActionExecutor(AGENT_NAME, k8s=k8s, guardrails=Guardrails(cooldowns=COOLDOWNS), sink=sink)
    agent = SecurityAgent(cfg, collector, RuleEngine(cfg), executor, sink)
    poller = AgentEventPoller(agent, k8s, crd.namespace, cfg.agent_event_poll_seconds, maintenance=(approvals.expire,))
    log.info("%s connected to %s (%s)", AGENT_NAME, cfg.cluster_name, server)
    return agent, poller


class Runtime:
    def __init__(self) -> None:
        self.cfg = Config.from_env()
        self.agent: SecurityAgent | None = None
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
        "last_scan": runtime.agent.last_success if runtime.agent else None,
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
        "started": snap.started,
        "duration_seconds": round(snap.duration),
        "errors": snap.errors,
        "findings": [
            {
                "check": f.check.value,
                "severity": f.severity.value,
                "target": str(f.target),
                "fingerprint": f.fingerprint,
                "summary": f.summary,
            }
            for f in snap.findings
        ],
        "images": [asdict(i) for i in snap.images],
        "tls": [asdict(e) for e in snap.tls],
        "rbac_objects_checked": snap.rbac_checked,
        "secrets_checked": snap.secrets_checked,
    }


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
