"""The observe -> decide -> act loop shared by the in-cluster agents.

An agent supplies a collector (``collect() -> snapshot``), a rule engine (``evaluate(snapshot) ->
[Decision]``) and ``dispatch()`` (Decision -> ActionExecutor call). This module does the rest:

* every action goes through ``agent_shared.actions.ActionExecutor`` (guardrails, ActionEvent,
  K8s Event, rollback info) after a DecisionEvent is published;
* decisions whose action is still in cooldown are skipped quietly;
* actions blocked by a guardrail other than a cooldown, or needing approval, become escalations to a
  human; failed actions escalate to the orchestrator;
* observations and escalations are de-duplicated so a persistent problem does not produce an event
  every loop;
* AgentEvents addressed to the agent (``agent_shared.agent_events.register_inbox``) arrive in
  ``handle_agent_event``: a DecisionEvent asking for an action runs through the same guardrails as the
  agent's own decisions; anything else goes to the ``on_agent_event`` hook. The loop and the inbox
  never run at the same time.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

from prometheus_client import Counter, Gauge, Histogram
from pydantic import ValidationError

from agent_shared.actions import ActionExecutor, EventSink
from agent_shared.agent_events import HANDLED, Handling, parse_time
from shared_contracts.actions import ActionResult, ActionType
from shared_contracts.events import (
    APPROVAL_TIMEOUT_SECONDS,
    ActionOutcome,
    AgentEventPhase,
    AnyEvent,
    DecisionEvent,
    EscalationEvent,
    ObservationEvent,
    ResourceRef,
    Severity,
    agent_event_name,
    agent_event_phase,
    from_agent_event,
)
from shared_contracts.guardrails import CooldownTracker

log = logging.getLogger(__name__)

DECISIONS = Counter("agents_decisions_total", "Decisions taken", ["agent", "rule", "kind"])
ESCALATIONS = Counter("agents_escalations_total", "Escalations emitted", ["agent", "rule", "escalate_to"])
LOOP_DURATION = Histogram("agents_loop_duration_seconds", "Observation loop duration", ["agent"])
LOOP_ERRORS = Counter("agents_loop_errors_total", "Failed observation loops", ["agent"])
LAST_LOOP = Gauge("agents_loop_last_success_timestamp_seconds", "Last successful loop", ["agent"])

Kind = Literal["action", "escalation", "observation"]


@dataclass
class Decision:
    rule: str
    kind: Kind
    target: ResourceRef
    reasoning: str
    severity: Severity = Severity.MEDIUM
    action: ActionType | None = None
    params: dict[str, Any] = field(default_factory=dict)
    confidence: float = 0.9
    escalate_to: str = "human"
    requires_approval: bool = False
    observation_type: str | None = None
    metrics: dict[str, Any] = field(default_factory=dict)

    @property
    def dedupe_key(self) -> str:
        return f"{self.rule}:{self.target.key}"


def pod_ref(namespace: str, pod: str) -> ResourceRef:
    return ResourceRef(kind="Pod", name=pod, namespace=namespace, api_version="v1")


def deployment_ref(namespace: str, name: str) -> ResourceRef:
    return ResourceRef(kind="Deployment", name=name, namespace=namespace, api_version="apps/v1")


def node_ref(name: str) -> ResourceRef:
    return ResourceRef(kind="Node", name=name, api_version="v1")


class LoopConfig(Protocol):
    loop_interval_seconds: int
    watched_namespaces: tuple[str, ...]
    observation_cooldown_seconds: int
    escalation_cooldown_seconds: int


class Collector(Protocol):
    def collect(self) -> Any: ...


class Engine(Protocol):
    def evaluate(self, snapshot: Any) -> Sequence[Decision]: ...


class AgentLoop:
    """Subclasses implement ``dispatch``; may override ``export`` and ``on_result``."""

    name: str = "agent"

    def __init__(
        self,
        cfg: LoopConfig,
        collector: Collector,
        engine: Engine,
        executor: ActionExecutor,
        sink: EventSink,
        clock: Callable[[], float] = time.time,
        maintenance: Sequence[Callable[[], Any]] = (),
    ) -> None:
        self.cfg, self.collector, self.engine, self.executor, self.sink = cfg, collector, engine, executor, sink
        self.maintenance = list(maintenance)  # run after every loop (e.g. approval expiry)
        self.dedupe = CooldownTracker(clock=clock)
        self.last_success: float | None = None
        self._lock = threading.Lock()  # the loop and the AgentEvent inbox run in worker threads

    # ------------------------------------------------------------ hooks
    def dispatch(self, d: Decision) -> ActionResult:
        raise ValueError(f"{self.name} does not perform {d.action}")

    def export(self, snapshot: Any) -> None:
        """Publish snapshot gauges (optional)."""

    def on_result(self, d: Decision, result: ActionResult) -> None:
        """Called after every executed action (optional)."""

    def on_agent_event(self, event: AnyEvent) -> Handling:
        """An AgentEvent addressed to this agent that is not an action request (override)."""
        return Handling(AgentEventPhase.REJECTED, f"{self.name} has no handler for this {event.kind}")

    # ------------------------------------------------------------- loop
    def run_once(self) -> list[tuple[Decision, ActionResult | None]]:
        with LOOP_DURATION.labels(self.name).time():
            # read-only (and slow for some agents, e.g. image scans): the inbox keeps working meanwhile
            snap = self.collector.collect()
            with self._lock:
                self.export(snap)
                handled = [(d, self.handle(d)) for d in self.engine.evaluate(snap)]
                for task in [getattr(self.sink, "maintain", None), *self.maintenance]:
                    if task is None:
                        continue
                    try:
                        task()
                    except Exception:
                        log.exception("maintenance task failed")
        self.last_success = time.time()
        LAST_LOOP.labels(self.name).set(self.last_success)
        return handled

    async def run_forever(self) -> None:
        log.info("%s started: every %ss on %s", self.name, self.cfg.loop_interval_seconds, self.cfg.watched_namespaces)
        while True:
            try:
                await asyncio.to_thread(self.run_once)
            except asyncio.CancelledError:
                raise
            except Exception:
                LOOP_ERRORS.labels(self.name).inc()
                log.exception("observation loop failed")
            await asyncio.sleep(self.cfg.loop_interval_seconds)

    # -------------------------------------------------------- decisions
    def handle(self, d: Decision) -> ActionResult | None:
        if d.kind == "observation":
            self._observe(d)
            return None
        if d.kind == "escalation":
            self._escalate(d)
            return None
        return self._act(d)

    def _first_time(self, key: str, cooldown: int) -> bool:
        """True (and remember) if ``key`` was not emitted within ``cooldown`` seconds."""
        last = self.dedupe.last(key, "emit")
        if last is not None and self.dedupe.now() - last < cooldown:
            return False
        self.dedupe.record(key, "emit")
        return True

    def _observe(self, d: Decision) -> None:
        if not self._first_time(d.dedupe_key, self.cfg.observation_cooldown_seconds):
            return
        DECISIONS.labels(self.name, d.rule, d.kind).inc()
        self.sink.publish(
            ObservationEvent(
                source_agent=self.name,
                resource_ref=d.target,
                observation_type=d.observation_type or d.rule,
                metrics={k: v for k, v in d.metrics.items() if isinstance(v, int | float | str | bool) or v is None},
                severity=d.severity,
            )
        )

    def _escalate(self, d: Decision, extra: dict[str, Any] | None = None) -> None:
        if not self._first_time(d.dedupe_key, self.cfg.escalation_cooldown_seconds):
            return
        DECISIONS.labels(self.name, d.rule, d.kind).inc()
        ESCALATIONS.labels(self.name, d.rule, d.escalate_to).inc()
        context = {"metrics": d.metrics, "target": d.target.model_dump(), "parameters": d.params, **(extra or {})}
        self.sink.publish(
            EscalationEvent(
                source_agent=self.name,
                context=context,
                attempted_rules=[d.rule],
                recommendation=d.reasoning,
                severity=d.severity,
                target_resource=d.target,
                escalate_to=d.escalate_to,
                requires_approval=d.requires_approval,
            )
        )
        self.executor.create_event(
            d.target.namespace or "default",
            d.target,
            f"[{self.name}] escalated to {d.escalate_to}: {d.reasoning}",
            type="Warning",
            reason="AgentEscalation",
        )

    def _act(self, d: Decision) -> ActionResult | None:
        assert d.action is not None
        if self.executor.guardrails.in_cooldown(d.action, d.target):
            log.debug("skip %s on %s: cooldown", d.action, d.target)
            return None
        DECISIONS.labels(self.name, d.rule, d.kind).inc()
        self.sink.publish(
            DecisionEvent(
                source_agent=self.name,
                action_type=d.action.value,
                target_resource=d.target,
                reasoning=d.reasoning,
                confidence=d.confidence,
                requires_approval=d.requires_approval,
                parameters=d.params,
                rule=d.rule,
            )
        )
        result = self.dispatch(d)
        self.on_result(d, result)
        if result.outcome in (ActionOutcome.BLOCKED, ActionOutcome.PENDING_APPROVAL):
            hard = [v for v in result.guardrail_violations if "cooldown" not in v]
            extra: dict[str, Any] = {"guardrail_violations": result.guardrail_violations}
            if result.outcome is ActionOutcome.PENDING_APPROVAL:
                # executed by this agent if a human approves it (handle_approval)
                extra["proposed_action"] = {
                    "action_type": d.action.value,
                    "parameters": d.params,
                    "rule": d.rule,
                    "reasoning": d.reasoning,
                    "confidence": d.confidence,
                }
            if hard or result.outcome is ActionOutcome.PENDING_APPROVAL:
                self._escalate(
                    Decision(
                        rule=f"{d.rule}-blocked",
                        kind="escalation",
                        target=d.target,
                        severity=Severity.HIGH,
                        requires_approval=True,
                        reasoning=(
                            f"{d.action.value} not executed ({result.outcome.value}): {'; '.join(hard)}. "
                            f"Original reason: {d.reasoning}"
                            if hard
                            else f"{d.action.value} needs a human's approval: {d.reasoning}"
                        ),
                        metrics=d.metrics,
                    ),
                    extra=extra,
                )
        elif result.outcome is ActionOutcome.FAILED:
            self._escalate(
                Decision(
                    rule=f"{d.rule}-failed",
                    kind="escalation",
                    target=d.target,
                    severity=Severity.HIGH,
                    escalate_to="orchestrator-agent",
                    reasoning=f"{d.action.value} failed: {result.details}. Original reason: {d.reasoning}",
                    metrics=d.metrics,
                )
            )
        return result

    # ------------------------------------------------------- AgentEvents
    def handle_agent_event(self, obj: dict[str, Any]) -> Handling:
        """Handle one AgentEvent addressed to this agent. Never raises: the outcome becomes its status."""
        try:
            event = from_agent_event(obj)
        except ValidationError as exc:
            handling = Handling(AgentEventPhase.REJECTED, f"invalid payload ({exc.error_count()} errors)")
        else:
            with self._lock:
                try:
                    if isinstance(event, DecisionEvent):
                        handling = self._requested(event)
                    else:
                        handling = self.on_agent_event(event)
                except Exception as exc:
                    log.exception("handling AgentEvent %s failed", (obj.get("metadata") or {}).get("name"))
                    handling = Handling(AgentEventPhase.FAILED, f"{type(exc).__name__}: {exc}")
        HANDLED.labels(self.name, handling.phase.value).inc()
        return handling

    def _requested(self, event: DecisionEvent) -> Handling:
        """Another agent asks this one to act: same path as an own decision (guardrails, events)."""
        try:
            action = ActionType(event.action_type)
        except ValueError:
            return Handling(AgentEventPhase.REJECTED, f"unknown action {event.action_type}")
        d = Decision(
            rule=f"requested-by-{event.source_agent}",
            kind="action",
            target=event.target_resource,
            reasoning=f"requested by {event.source_agent}: {event.reasoning}",
            action=action,
            params=event.parameters,
            confidence=event.confidence,
            requires_approval=event.requires_approval,
        )
        try:
            result = self._act(d)
        except ValueError as exc:  # dispatch(): not an action this agent performs
            return Handling(AgentEventPhase.REJECTED, str(exc))
        if result is None:
            return Handling(AgentEventPhase.REJECTED, f"{action.value} on {d.target} is in cooldown")
        message = f"{action.value} {result.outcome.value}"
        if result.guardrail_violations:
            message += f": {'; '.join(result.guardrail_violations)}"
        phase = {
            ActionOutcome.SUCCEEDED: AgentEventPhase.RESOLVED,
            ActionOutcome.DRY_RUN: AgentEventPhase.RESOLVED,
            ActionOutcome.FAILED: AgentEventPhase.FAILED,
        }.get(result.outcome, AgentEventPhase.REJECTED)  # blocked / pending approval: escalated by _act
        return Handling(phase, message)

    def forward(
        self,
        event: EscalationEvent,
        to: str,
        rule: str,
        recommendation: str,
        context: dict[str, Any] | None = None,
        severity: Severity | None = None,
        requires_approval: bool = False,
    ) -> Handling:
        """Hand an escalation on to another agent as a new, correlated escalation."""
        forwarded = EscalationEvent(
            source_agent=self.name,
            correlation_id=event.correlation_id or event.event_id,
            context={**(context or {}), "forwarded_from": event.source_agent},
            attempted_rules=[*event.attempted_rules, rule],
            recommendation=recommendation,
            severity=severity or event.severity,
            target_resource=event.target_resource,
            escalate_to=to,
            requires_approval=requires_approval,
        )
        ESCALATIONS.labels(self.name, rule, to).inc()
        self.sink.publish(forwarded)
        return Handling(AgentEventPhase.FORWARDED, f"forwarded to {to}: {recommendation}", agent_event_name(forwarded))

    # --------------------------------------------------------- approvals
    def handle_approval(self, obj: dict[str, Any]) -> Handling | None:
        """An approval request this agent raised was approved: run its proposed action, if any.

        None = nothing to do (not approved, or an approval without an attached action: the human's
        decision is the outcome). The approval only lifts the approval requirement; every other
        guardrail still applies.
        """
        if agent_event_phase(obj) is not AgentEventPhase.APPROVED:
            return None
        try:
            event = from_agent_event(obj)
        except ValidationError as exc:
            return Handling(AgentEventPhase.FAILED, f"invalid payload ({exc.error_count()} errors)")
        if not isinstance(event, EscalationEvent) or event.target_resource is None:
            return None
        proposed = event.context.get("proposed_action")
        if not isinstance(proposed, dict):
            return None
        status = obj.get("status") or {}
        by = str(status.get("approvedBy") or "unknown")
        approved_at = parse_time(status.get("approvedAt"))
        if approved_at is None or approved_at - event.timestamp.timestamp() > APPROVAL_TIMEOUT_SECONDS:
            return Handling(AgentEventPhase.REJECTED, "approved outside the approval window: not executed")
        try:
            action = ActionType(proposed.get("action_type"))
        except ValueError:
            return Handling(AgentEventPhase.REJECTED, f"unknown action {proposed.get('action_type')}")
        d = Decision(
            rule=str(proposed.get("rule") or "approved"),
            kind="action",
            target=event.target_resource,
            reasoning=f"approved by {by}: {proposed.get('reasoning', '')}",
            action=action,
            params=dict(proposed.get("parameters") or {}),
            confidence=float(proposed.get("confidence", 1.0)),
            requires_approval=True,
        )
        with self._lock:
            try:
                with self.executor.approved(by):
                    result = self.dispatch(d)
                self.on_result(d, result)
            except Exception as exc:
                log.exception("approved %s on %s failed", action.value, d.target)
                return Handling(AgentEventPhase.FAILED, f"{type(exc).__name__}: {exc}")
        message = f"{action.value} {result.outcome.value} (approved by {by})"
        if result.guardrail_violations:
            message += f": {'; '.join(result.guardrail_violations)}"
        phase = {
            ActionOutcome.SUCCEEDED: AgentEventPhase.RESOLVED,
            ActionOutcome.DRY_RUN: AgentEventPhase.RESOLVED,
            ActionOutcome.FAILED: AgentEventPhase.FAILED,
        }.get(result.outcome, AgentEventPhase.REJECTED)
        HANDLED.labels(self.name, phase.value).inc()
        return Handling(phase, message)
