"""Deployment Agent: the shared observe -> decide -> act loop (``agent_shared.loop``) driven by rollouts.

* A Deployment watch (kopf, ``on_deployment_event``) starts monitoring a new rollout as soon as its
  ReplicaSet appears; the loop (every 15s) evaluates the monitored rollouts and polls as a fallback.
* A failed rollout is rolled back (no approval). Right after a successful rollback the agent blocks
  GitOps deploys of that Deployment (Flux would otherwise re-apply the bad version from Git) and asks
  a human to approve unblocking (``unblock_deployments`` - executed by this agent when approved in the
  ops portal; re-requested every UNBLOCK_REQUEST_INTERVAL_SECONDS while it stays blocked).
* A rollback the guardrail cooldown refuses (a second bad rollout within 10 minutes) is escalated to
  a human instead of being dropped.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from kubernetes.client.exceptions import ApiException
from prometheus_client import Gauge

from agent_shared.k8s_client import REVISION_ANNOTATION
from agent_shared.loop import AgentLoop, Decision, deployment_ref
from shared_contracts.actions import ActionResult, ActionType
from shared_contracts.events import (
    AGENT_EVENT_NAMESPACE,
    HUMAN,
    LABEL_REQUIRES_APPROVAL,
    LABEL_SOURCE_AGENT,
    LABEL_TARGET_AGENT,
    ActionOutcome,
    AgentEventPhase,
    ResourceRef,
    Severity,
    agent_event_phase,
)

from . import AGENT_NAME
from .config import Config
from .observe import Blocked, Collector, Rollout, Snapshot
from .rules import TIMEOUT_RULE, UNBLOCK_RULE, VERIFIED_RULE, RuleEngine

log = logging.getLogger(__name__)

LABELS = ["namespace", "deployment"]
MONITORED = Gauge("agents_deployment_rollouts_monitored", "Rollouts the deployment agent is monitoring")
TRACKED = Gauge("agents_deployment_tracked", "Deployments with agents.io/auto-rollback=true")
BLOCKED = Gauge("agents_deployment_blocked", "1 while GitOps deploys of a Deployment are blocked", LABELS)
ERROR_RATE = Gauge("agents_deployment_error_rate", "Error rate of a monitored rollout", [*LABELS, "window"])
P99 = Gauge("agents_deployment_p99_ms", "p99 latency (ms) of a monitored rollout", [*LABELS, "window"])
CRASHLOOP = Gauge("agents_deployment_crashloop_fraction", "New pods in CrashLoopBackOff / new pods", LABELS)

BLOCK_RULE = "block-after-rollback"
COOLDOWN_RULE = "rollback-in-cooldown"


def _key(t: ResourceRef) -> str:
    return f"{t.namespace}/{t.name}"


class DeploymentAgent(AgentLoop):
    name = AGENT_NAME
    cfg: Config
    collector: Collector
    engine: RuleEngine

    # ------------------------------------------------------------- watch
    def on_deployment_event(self, body: Mapping[str, Any]) -> Rollout | None:
        """kopf watch event for a Deployment: start monitoring if it carries a new revision."""
        md = body.get("metadata") or {}
        ns, name = md.get("namespace"), md.get("name")
        try:
            rev = int((md.get("annotations") or {}).get(REVISION_ANNOTATION, 0))
        except (TypeError, ValueError):
            return None
        if not ns or not name or rev == 0 or self.collector.seen_revision(f"{ns}/{name}") == rev:
            return None  # status-only update (the common case): nothing to do, no API call
        with self._lock:
            try:
                dep = self.executor.k8s.get_deployment(ns, name)
            except ApiException as exc:
                if exc.status == 404:
                    return None
                raise
            rollout = self.collector.track(dep)
            if rollout:
                self.announce(rollout)
            return rollout

    def announce(self, r: Rollout) -> None:
        log.info(
            "monitoring %s revision %s (%s) for %ss", r.key, r.revision, ", ".join(r.images), self.cfg.monitor_seconds
        )
        self.executor.create_event(
            r.namespace,
            deployment_ref(r.namespace, r.name),
            f"[{self.name}] monitoring rollout of revision {r.revision} ({', '.join(r.images)}) for "
            f"{self.cfg.monitor_seconds}s; auto-rollback to revision {r.previous_revision} on failure",
            type="Normal",
            reason="RolloutMonitoring",
        )

    # -------------------------------------------------------------- loop
    def export(self, snap: Snapshot) -> None:
        for r in self.collector.started:  # found by polling, not by the watch
            self.announce(r)
        for g in (BLOCKED, ERROR_RATE, P99, CRASHLOOP):
            g.clear()
        MONITORED.set(len(snap.rollouts))
        TRACKED.set(snap.tracked)
        for b in snap.blocked:
            BLOCKED.labels(b.namespace, b.name).set(1)
        for v in snap.rollouts:
            labels = (v.rollout.namespace, v.rollout.name)
            CRASHLOOP.labels(*labels).set(v.crashloop_fraction)
            for window, s in (("current", v.current), ("baseline", v.rollout.baseline)):
                if s is not None and s.error_rate is not None:
                    ERROR_RATE.labels(*labels, window).set(s.error_rate)
                if s is not None and s.p99_ms is not None:
                    P99.labels(*labels, window).set(s.p99_ms)

    def handle(self, d: Decision) -> ActionResult | None:
        key = _key(d.target)
        if d.rule == UNBLOCK_RULE:
            # pace the approval requests: once now, then every UNBLOCK_REQUEST_INTERVAL_SECONDS
            if not self._first_time(f"unblock-request:{key}", self.cfg.unblock_request_interval_seconds):
                return None
            if self._unblock_request_pending(d.target):  # e.g. raised before an agent restart
                return None
            self.dedupe.forget(f"{UNBLOCK_RULE}-blocked:{d.target.key}", "emit")
        elif d.action is ActionType.ROLLBACK_DEPLOYMENT and self.executor.guardrails.in_cooldown(d.action, d.target):
            self.collector.finish(key)
            self._escalate(
                Decision(
                    rule=COOLDOWN_RULE,
                    kind="escalation",
                    target=d.target,
                    severity=Severity.CRITICAL,
                    escalate_to="human",
                    reasoning=f"rollback needed but this Deployment was rolled back less than "
                    f"{self.executor.guardrails.cooldowns.get(d.action, 0)}s ago - roll back by hand: {d.reasoning}",
                    metrics=d.metrics,
                )
            )
            return None
        result = super().handle(d)
        if d.rule in (VERIFIED_RULE, TIMEOUT_RULE):
            self.collector.finish(key)
        return result

    def _unblock_request_pending(self, t: ResourceRef) -> bool:
        """An approval request to unblock ``t`` is still waiting for a human (AgentEvent, Pending)."""
        selector = f"{LABEL_SOURCE_AGENT}={self.name},{LABEL_TARGET_AGENT}={HUMAN},{LABEL_REQUIRES_APPROVAL}=true"
        try:
            objs = self.executor.k8s.list_agent_events(AGENT_EVENT_NAMESPACE, selector)
        except Exception:
            log.warning("listing approval requests failed; asking again", exc_info=True)
            return False
        for obj in objs:
            spec = obj.get("spec") or {}
            ref = spec.get("resourceRef") or {}
            proposed = ((spec.get("payload") or {}).get("context") or {}).get("proposed_action") or {}
            if (
                agent_event_phase(obj) is AgentEventPhase.PENDING
                and (ref.get("namespace"), ref.get("name")) == (t.namespace, t.name)
                and proposed.get("action_type") == ActionType.UNBLOCK_DEPLOYMENTS.value
            ):
                return True
        return False

    def dispatch(self, d: Decision) -> ActionResult:
        t, p, ex = d.target, d.params, self.executor
        common: dict[str, Any] = {"reason": d.reasoning, "severity": d.severity}
        match d.action:
            case ActionType.ROLLBACK_DEPLOYMENT:
                return ex.rollback_deployment(t.namespace, t.name, p.get("revision"), **common)
            case ActionType.BLOCK_DEPLOYMENTS:
                return ex.block_deployments(t.namespace, t.name, **common)
            case ActionType.UNBLOCK_DEPLOYMENTS:
                return ex.unblock_deployments(t.namespace, t.name, **common)
        return super().dispatch(d)

    def on_result(self, d: Decision, result: ActionResult) -> None:
        t, key = d.target, _key(d.target)
        ok = result.outcome is ActionOutcome.SUCCEEDED
        if d.action is ActionType.ROLLBACK_DEPLOYMENT:
            self.collector.finish(key)  # this revision is done with, whatever the outcome
            if ok:
                rev = d.metrics.get("revision") or "?"
                self._act(
                    Decision(
                        rule=BLOCK_RULE,
                        kind="action",
                        target=t,
                        action=ActionType.BLOCK_DEPLOYMENTS,
                        severity=Severity.HIGH,
                        confidence=1.0,
                        reasoning=f"revision {rev} rolled back ({d.rule}); deploys blocked until a human approves",
                        metrics=d.metrics,
                    )
                )
        elif d.action is ActionType.BLOCK_DEPLOYMENTS and ok:
            self.dedupe.forget(f"unblock-request:{key}", "emit")  # ask now, whatever was asked before
            since = datetime.now(UTC).isoformat(timespec="seconds")
            self.handle(self.engine.unblock(Blocked(t.namespace or "", t.name, since, d.reasoning)))
        elif d.action is ActionType.UNBLOCK_DEPLOYMENTS and ok:
            self.dedupe.forget(f"unblock-request:{key}", "emit")
