"""kopf entrypoint: ``kopf run --standalone --namespace=agents --namespace=web-apps -m deployment_agent.main``.

kopf hosts the process (startup/cleanup lifecycle, liveness endpoint) and the Deployment watch that
detects rollouts (event-driven); the 15s evaluation loop runs as a background task. AgentEvents
addressed to this agent, and approvals of its requests, arrive through the handlers registered below
(agent_shared.agent_events). The Deployment handler is ``on.event``: it keeps no state on the
watched Deployments (no kopf annotations on application objects).
"""

from __future__ import annotations

import asyncio
import logging
import os
from typing import Any

import kopf
from prometheus_client import start_http_server

from agent_shared.actions import ActionExecutor, E2EMarker, LogEventSink, MultiSink
from agent_shared.agent_events import (
    ApprovalJanitor,
    CrdEventSink,
    configure_kopf,
    register_approvals,
    register_inbox,
)
from agent_shared.guardrails import Guardrails
from agent_shared.k8s_client import K8sClient
from agent_shared.metrics import PrometheusClient
from agent_shared.notifications import NotificationSink

from . import AGENT_NAME
from .agent import DeploymentAgent
from .appinsights import AppInsightsClient
from .config import Config
from .observe import AUTO_ROLLBACK_ANNOTATION, Collector
from .rules import RuleEngine

log = logging.getLogger(__name__)


def build(cfg: Config) -> DeploymentAgent:
    k8s = K8sClient()
    crd = CrdEventSink.from_env(k8s, AGENT_NAME)
    notify = NotificationSink.from_env(AGENT_NAME)  # Slack / Teams (webhooks mounted from Key Vault)
    sink = MultiSink(LogEventSink(), crd, notify, marker=E2EMarker(k8s))  # [E2E] test runs (Step 19)
    approvals = ApprovalJanitor(k8s, AGENT_NAME, crd.namespace, notifier=notify.notifier)
    executor = ActionExecutor(AGENT_NAME, k8s=k8s, guardrails=Guardrails(), sink=sink)
    appinsights = AppInsightsClient.from_env()
    log.info("App Insights request telemetry: %s", "enabled" if appinsights else "not configured")
    collector = Collector(cfg, PrometheusClient(cfg.prometheus_url), k8s, appinsights)
    return DeploymentAgent(cfg, collector, RuleEngine(cfg), executor, sink, maintenance=[approvals.expire])


register_inbox(AGENT_NAME)
register_approvals(AGENT_NAME)


@kopf.on.event("apps", "v1", "deployments", annotations={AUTO_ROLLBACK_ANNOTATION: "true"})
def deployment_event(body: kopf.Body, namespace: str | None, memo: kopf.Memo, type: str | None, **_: Any) -> None:
    agent: DeploymentAgent | None = getattr(memo, "agent", None)
    if agent is None or type == "DELETED" or namespace not in agent.cfg.watched_namespaces:
        return
    try:
        agent.on_deployment_event(body)
    except Exception:  # the loop's polling picks it up; never break the watch
        log.exception("handling deployment event %s/%s failed", namespace, body.get("metadata", {}).get("name"))


@kopf.on.startup()
async def startup(settings: kopf.OperatorSettings, memo: kopf.Memo, **_: object) -> None:
    logging.getLogger().setLevel(os.environ.get("LOG_LEVEL", "INFO"))
    logging.getLogger("httpx").setLevel(logging.WARNING)  # one line per Prometheus query otherwise
    # one line per liveness/readiness probe, and one per Deployment status update (the watch)
    for noisy in ("aiohttp.access", "kopf.activities.probe", "kopf.objects"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    settings.peering.standalone = True
    settings.posting.level = logging.WARNING
    configure_kopf(settings)
    cfg = Config.from_env()
    start_http_server(cfg.metrics_port)
    memo.agent = build(cfg)
    memo.task = asyncio.create_task(memo.agent.run_forever())


@kopf.on.cleanup()
async def cleanup(memo: kopf.Memo, **_: object) -> None:
    task = getattr(memo, "task", None)
    if task:
        task.cancel()


@kopf.on.probe(id="last_loop_success")
def last_loop(memo: kopf.Memo, **_: object) -> float | None:
    agent = getattr(memo, "agent", None)
    return agent.last_success if agent else None
