"""FastAPI entrypoint (Azure Container Apps): ``uvicorn orchestrator_agent.main:app --port 8080``.

Background tasks next to the HTTP server:

* the correlation loop (every 30 s): AgentEvent feed -> incidents -> correlation rules -> Table Storage;
* the AgentEvent poller (every 30 s): escalations addressed to the orchestrator, approvals of its own
  requests (a cordon a guardrail blocked), and the auto-reject of approval requests nobody answered.

* the LLM advisor's worker thread (``reasoning.Reasoner``, when FOUNDRY_BASE_URL is set): escalations no
  rule matched, correlated incidents, post-incident reviews and the 4-hourly anomaly scan.

Endpoints: ``/healthz`` (503 when no loop succeeded for 3 intervals), ``/status`` (last loop, JSON),
``/incidents`` (the incident book; ``?status=open``), ``/llm`` (LLM layer: limits, spend, recent calls,
last anomaly report) and ``/metrics`` (Prometheus text format).

Identity: the container app's user-assigned managed identity (``AZURE_CLIENT_ID``) for ARM (cluster
credentials), the AKS API server (Kubernetes RBAC ``agent-infra``, ``agent-writer`` in web-apps), the
Azure Monitor workspace (PromQL), Table and Blob Storage (incidents, LLM audit) and Microsoft Foundry
("Cognitive Services User": Claude, no API key).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
from collections.abc import AsyncIterator
from typing import Any

import httpx
from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from agent_shared.actions import ActionExecutor, E2EMarker, LogEventSink, MultiSink
from agent_shared.agent_events import ApprovalJanitor, CrdEventSink
from agent_shared.guardrails import Guardrails
from agent_shared.metrics import PrometheusClient
from agent_shared.notifications import Notification, NotificationSink
from agent_shared.remote import (
    AZURE_MONITOR_PROMETHEUS_SCOPE,
    AgentEventPoller,
    BearerAuth,
    aks_api_client,
    aks_k8s_client,
    kubeconfig_endpoint,
)
from shared_contracts.actions import ActionType
from shared_contracts.events import Severity

from . import AGENT_NAME
from .agent import OrchestratorAgent
from .audit import AuditLog, BlobStore, blob_endpoint
from .config import Config
from .incidents import STORAGE_SCOPE, Incident, IncidentBook, MemoryStore, TableStore, iso
from .llm import ClaudeAdvisor, LlmSettings
from .reasoning import ContextBuilder, Reasoner
from .rules import Cluster, Correlator
from .signals import Collector, Resolver

log = logging.getLogger(__name__)
STARTED = time.time()
COOLDOWNS = {ActionType.CORDON_NODE: 3600}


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


def build(cfg: Config) -> tuple[OrchestratorAgent, AgentEventPoller]:
    cred = credential()
    server, ca = kubeconfig_endpoint(user_kubeconfig(cred, cfg))
    k8s = aks_k8s_client(aks_api_client(server, ca, cred))
    prom = PrometheusClient(
        cfg.prometheus_url, http=httpx.Client(timeout=30.0, auth=BearerAuth(cred, AZURE_MONITOR_PROMETHEUS_SCOPE))
    )
    store = (
        TableStore(cfg.table_endpoint, cfg.table_name, httpx.Client(timeout=30.0, auth=BearerAuth(cred, STORAGE_SCOPE)))
        if cfg.table_endpoint
        else MemoryStore()
    )
    book = IncidentBook(store)
    book.load(max(cfg.lookback_seconds, cfg.retention_seconds))
    crd = CrdEventSink.from_env(k8s, AGENT_NAME)  # AGENT_EVENT_KINDS=escalation,action,decision
    notify = NotificationSink.from_env(AGENT_NAME)  # Slack / Teams webhooks: Key Vault secret volume
    sink = MultiSink(LogEventSink(), crd, notify, marker=E2EMarker(k8s))  # [E2E] test runs (Step 19)
    approvals = ApprovalJanitor(k8s, AGENT_NAME, crd.namespace, notifier=notify.notifier)
    executor = ActionExecutor(AGENT_NAME, k8s=k8s, guardrails=Guardrails(cooldowns=COOLDOWNS), sink=sink)
    resolver = Resolver(k8s)
    correlator = Correlator(cfg, book, Cluster(cfg, k8s, prom), resolver)
    collector = Collector(k8s, cfg.event_namespace, cfg.lookback_seconds, resolver)
    agent = OrchestratorAgent(cfg, collector, correlator, executor, sink)
    agent.reasoner = reasoner(cfg, cred, k8s, prom, notify)
    if agent.reasoner is not None:
        agent.reasoner.agent = agent
    poller = AgentEventPoller(agent, k8s, crd.namespace, cfg.agent_event_poll_seconds, maintenance=(approvals.expire,))
    log.info(
        "%s connected to %s (%s); incident log %s",
        AGENT_NAME,
        cfg.cluster_name,
        server,
        f"{cfg.table_endpoint}/{cfg.table_name}" if cfg.table_endpoint else "in memory",
    )
    return agent, poller


def reasoner(cfg: Config, cred: Any, k8s: Any, prom: PrometheusClient, notify: NotificationSink) -> Reasoner | None:
    settings = LlmSettings.from_env()
    if not settings.enabled:
        log.info("LLM advisor off (FOUNDRY_BASE_URL not set): unmatched escalations go to a human")
        return None

    def spend_alert(total: float) -> None:
        notify.notifier.notify(
            Notification(
                agent=AGENT_NAME,
                action="LLM SPEND ALERT",
                resource="cluster",
                details=(
                    f"Claude spend today ${total:.2f} passed the ${settings.daily_spend_alert_usd:.2f} daily alert "
                    f"threshold (calls continue, at most {settings.max_calls_per_hour} per hour)"
                ),
                severity=Severity.HIGH,
            )
        )

    if cfg.table_endpoint:
        http = httpx.Client(timeout=30.0, auth=BearerAuth(cred, STORAGE_SCOPE))
        audit = AuditLog(
            BlobStore(blob_endpoint(cfg.table_endpoint), settings.audit_container, http),
            TableStore(cfg.table_endpoint, settings.audit_table, http),
        )
    else:
        audit = AuditLog()
    audit.ensure()
    advisor = ClaudeAdvisor(settings, credential=cred, on_spend_alert=spend_alert)
    context = ContextBuilder(k8s, prom, cfg.cluster_name, settings.min_confidence)
    r = Reasoner(settings, advisor, audit, context)
    r.seed()
    r.start()
    log.info(
        "LLM advisor: %s at %s (max %d calls/h, %.0fs timeout, alert at $%.2f/day)",
        settings.deployment,
        settings.base_url,
        settings.max_calls_per_hour,
        settings.timeout_seconds,
        settings.daily_spend_alert_usd,
    )
    return r


class Runtime:
    def __init__(self) -> None:
        self.cfg = Config.from_env()
        self.agent: OrchestratorAgent | None = None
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
        grace = max(3 * self.cfg.loop_interval_seconds, 300)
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


def _incident(i: Incident) -> dict[str, Any]:
    return {
        "incident_id": i.incident_id,
        "kind": i.kind,
        "subject": i.subject,
        "status": i.status,
        "severity": i.severity.value,
        "opened": iso(i.opened),
        "updated": iso(i.updated),
        "source_agents": sorted(i.sources),
        "description": i.description,
        "actions_taken": i.actions_taken,
        "resolution_notes": i.resolution_notes,
        "suppressed_until": iso(i.suppressed_until) or None,
        "events": len(i.events),
    }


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
    agent = runtime.agent
    snap = agent.last_snapshot if agent else None
    if agent is None or snap is None:
        return {"ready": False, "error": runtime.error}
    incidents = agent.incidents()
    return {
        "ready": True,
        "taken": iso(snap.taken),
        "listed": snap.listed,
        "signals": len(snap.signals),
        "incidents_open": sum(1 for i in incidents if i.open),
        "incidents_in_memory": len(incidents),
        "table_write_errors": agent.book.write_errors,
    }


@app.get("/incidents")
def incidents(status: str | None = None) -> list[dict[str, Any]]:
    agent = runtime.agent
    if agent is None:
        return []
    items = sorted(agent.incidents(), key=lambda i: i.updated, reverse=True)
    return [_incident(i) for i in items if status is None or i.status == status]


@app.get("/llm")
def llm() -> dict[str, Any]:
    agent = runtime.agent
    if agent is None or agent.reasoner is None:
        return {"enabled": False}
    return agent.reasoner.status()


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
