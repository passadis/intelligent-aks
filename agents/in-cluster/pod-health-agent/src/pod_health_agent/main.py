"""kopf entrypoint: ``kopf run --standalone --namespace=agents -m pod_health_agent.main``.

kopf hosts the process (startup/cleanup lifecycle, liveness endpoint); the 30s observation loop runs as a
background task. AgentEvents addressed to
this agent (agents namespace) are handled by the inbox registered below (agent_shared.agent_events).
"""

from __future__ import annotations

import asyncio
import logging
import os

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
from .agent import PodHealthAgent
from .config import Config
from .observe import Collector
from .rules import RuleEngine


def build(cfg: Config) -> PodHealthAgent:
    k8s = K8sClient()
    crd = CrdEventSink.from_env(k8s, AGENT_NAME)
    notify = NotificationSink.from_env(AGENT_NAME)  # Slack / Teams (webhooks mounted from Key Vault)
    sink = MultiSink(LogEventSink(), crd, notify, marker=E2EMarker(k8s))  # [E2E] test runs (Step 19)
    approvals = ApprovalJanitor(k8s, AGENT_NAME, crd.namespace, notifier=notify.notifier)
    executor = ActionExecutor(AGENT_NAME, k8s=k8s, guardrails=Guardrails(), sink=sink)
    collector = Collector(cfg, PrometheusClient(cfg.prometheus_url), k8s)
    return PodHealthAgent(cfg, collector, RuleEngine(cfg), executor, sink, maintenance=[approvals.expire])


register_inbox(AGENT_NAME)
register_approvals(AGENT_NAME)


@kopf.on.startup()
async def startup(settings: kopf.OperatorSettings, memo: kopf.Memo, **_: object) -> None:
    logging.getLogger().setLevel(os.environ.get("LOG_LEVEL", "INFO"))
    logging.getLogger("httpx").setLevel(logging.WARNING)  # one line per Prometheus query otherwise
    for noisy in ("aiohttp.access", "kopf.activities.probe"):  # one line per liveness/readiness probe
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
