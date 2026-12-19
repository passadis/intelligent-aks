"""Orchestrator Agent loop: the shared observe -> decide -> act loop (``agent_shared.loop``) over the
AgentEvent feed, with

* its own action: ``cordon_node`` (node-hotspot), through the shared ActionExecutor (guardrails,
  ActionEvent, Kubernetes Event, rollback info; blocked -> approval request, executed on approval);
* delegations: a DecisionEvent addressed to the scaling agent (capacity-first), which runs it through its
  own guardrails and writes the outcome to the AgentEvent's status (tracked into the incident);
* status patches: pending escalations superseded (capacity-first) or rejected (bad deploy) - only while
  still pending, never approval requests;
* its inbox (escalations addressed to the orchestrator): suppressed / superseded, else analysed by the
  LLM advisor (``reasoning.Reasoner``: Claude proposes a plan, guardrails decide whether it runs or goes
  to a human), or handed to a human as "no-rule-matched" when the LLM layer is off;
* LLM plan steps (rule ``llm-plan``) and approved LLM plans, executed through the same ActionExecutor;
* the incident log, flushed to Azure Table Storage after every loop.
"""

from __future__ import annotations

import logging
from typing import Any

from kubernetes.client.exceptions import ApiException

from agent_shared.agent_events import Handling
from agent_shared.loop import DECISIONS, AgentLoop, Decision
from shared_contracts.actions import ActionResult, ActionType
from shared_contracts.events import (
    HUMAN,
    ActionOutcome,
    AgentEventPhase,
    AnyEvent,
    DecisionEvent,
    EscalationEvent,
    agent_event_name,
    agent_event_phase,
    from_agent_event,
)

from . import AGENT_NAME
from .incidents import MITIGATED, IncidentBook
from .reasoning import LLM_RULE, Reasoner
from .rules import CAPACITY_RULES, POD_HEALTH, Correlator, Delegation, StatusPatch
from .signals import Snapshot
from .telemetry import (
    AGENT_EVENTS,
    CORRELATIONS,
    INCIDENT_DURATION,
    INCIDENT_OPENED,
    INCIDENTS,
    PENDING_APPROVALS,
    SIGNALS,
    TABLE_ERRORS,
)

log = logging.getLogger(__name__)
PORTAL = "ops-portal"  # admin chat proposals (Step 18)


class OrchestratorAgent(AgentLoop):
    name = AGENT_NAME
    engine: Correlator
    last_snapshot: Snapshot | None = None
    reasoner: Reasoner | None = None

    @property
    def book(self) -> IncidentBook:
        return self.engine.book

    def incidents(self) -> list[Any]:
        """A consistent copy of the incident book (for the HTTP endpoints)."""
        with self._lock:
            return list(self.book.all())

    # ------------------------------------------------------------ hooks
    def export(self, snap: Snapshot) -> None:
        self.last_snapshot = snap
        SIGNALS.clear()
        counts: dict[str, int] = {}
        for s in snap.signals:
            counts[s.kind] = counts.get(s.kind, 0) + 1
        for kind, n in counts.items():
            SIGNALS.labels(kind).set(n)
        if not snap.listed:
            return
        for g in (PENDING_APPROVALS, AGENT_EVENTS):
            g.clear()
        pending: dict[str, int] = {}
        events: dict[tuple[str, str], int] = {}
        for s in snap.by_name.values():
            events[(s.kind, s.phase.value)] = events.get((s.kind, s.phase.value), 0) + 1
            if s.kind == "escalation" and s.target_agent == HUMAN and s.requires_approval and s.pending:
                pending[s.source] = pending.get(s.source, 0) + 1
        for source, n in pending.items():
            PENDING_APPROVALS.labels(source).set(n)
        for (kind, phase), n in events.items():
            AGENT_EVENTS.labels(kind, phase).set(n)

    def run_once(self) -> list[tuple[Decision, ActionResult | None]]:
        handled = super().run_once()
        with self._lock:
            if self.reasoner is not None:
                try:
                    self.reasoner.scan(self)
                except Exception:
                    log.exception("LLM scan failed")
            self.book.flush()
            self._gauges()
        return handled

    def _gauges(self) -> None:
        for g in (INCIDENTS, INCIDENT_OPENED, INCIDENT_DURATION):
            g.clear()
        counts: dict[tuple[str, str], int] = {}
        now = self.dedupe.now()
        for inc in self.book.all():
            counts[(inc.kind, inc.status)] = counts.get((inc.kind, inc.status), 0) + 1
            labels = (
                inc.incident_id,
                inc.kind,
                inc.subject,
                inc.status,
                inc.severity.value,
                ",".join(sorted(inc.sources)),
            )
            INCIDENT_OPENED.labels(*labels).set(inc.opened)
            end = inc.opened + inc.resolution_seconds if inc.resolution_seconds is not None else inc.resolved_at or now
            duration = end - inc.opened
            INCIDENT_DURATION.labels(*labels).set(max(0.0, duration))
        for (kind, status), n in counts.items():
            INCIDENTS.labels(kind, status).set(n)
        TABLE_ERRORS.set(self.book.write_errors)

    def handle(self, d: Decision) -> ActionResult | None:
        CORRELATIONS.labels(d.rule).inc()
        if isinstance(d, StatusPatch):
            self._patch(d)
            return None
        if isinstance(d, Delegation):
            self._delegate(d)
            return None
        inc_id = str(d.metrics.get("incident_id") or "")
        inc = self.book.incidents.get(inc_id)
        if inc is not None and d.kind == "escalation":
            inc.note(f"{self.name} escalated to {d.escalate_to} ({d.rule})", self.dedupe.now())
        return super().handle(d)

    def on_result(self, d: Decision, result: ActionResult) -> None:
        inc = self.book.incidents.get(str(d.metrics.get("incident_id") or ""))
        if inc is None or d.action is None:
            return
        text = f"{self.name} {d.action.value} {d.target.name}: {result.outcome.value}"
        if result.guardrail_violations:
            text += f" ({'; '.join(result.guardrail_violations)})"
        inc.note(text, self.dedupe.now())
        if result.outcome is ActionOutcome.SUCCEEDED:
            inc.status = MITIGATED

    def dispatch(self, d: Decision) -> ActionResult:
        if d.rule.startswith(LLM_RULE):
            return self._plan_step(d)
        if d.action is ActionType.CORDON_NODE:
            return self.executor.cordon_node(d.target.name, reason=d.reasoning, severity=d.severity)
        return super().dispatch(d)

    def _plan_step(self, d: Decision) -> ActionResult:
        """One step of an LLM plan (validated by ``reasoning.validate``): the shared executor's methods,
        so every guardrail applies. Other agents cannot request these (rule names are the orchestrator's)."""
        x, t, p = self.executor, d.target, d.params
        kw: dict[str, Any] = {"reason": d.reasoning, "severity": d.severity}
        ns = t.namespace or ""

        def num(key: str) -> int | None:
            return int(p[key]) if p.get(key) is not None else None

        match d.action:
            case ActionType.RESTART_POD:
                return x.restart_pod(ns, t.name, **kw)
            case ActionType.SCALE_DEPLOYMENT:
                return x.scale_deployment(ns, t.name, int(p["replicas"]), **kw)
            case ActionType.ADJUST_HPA:
                return x.adjust_hpa(
                    ns, t.name, min_replicas=num("min_replicas"), max_replicas=num("max_replicas"), **kw
                )
            case ActionType.PATCH_RESOURCES:
                return x.patch_resources(
                    ns,
                    t.name,
                    str(p["container"]),
                    cpu_request=p.get("cpu_request"),
                    mem_request=p.get("mem_request"),
                    cpu_limit=p.get("cpu_limit"),
                    mem_limit=p.get("mem_limit"),
                    **kw,
                )
            case ActionType.ROLLBACK_DEPLOYMENT:
                return x.rollback_deployment(ns, t.name, revision=num("revision"), **kw)
            case ActionType.BLOCK_DEPLOYMENTS:
                return x.block_deployments(ns, t.name, **kw)
            case ActionType.UNBLOCK_DEPLOYMENTS:
                return x.unblock_deployments(ns, t.name, **kw)
            case ActionType.CORDON_NODE:
                return x.cordon_node(t.name, **kw)
            case ActionType.UNCORDON_NODE:
                return x.uncordon_node(t.name, **kw)
            case ActionType.DRAIN_NODE:
                return x.drain_node(t.name, grace_period=num("grace_period") or 30, **kw)
            case ActionType.CLEANUP_NODE:
                return x.cleanup_node(t.name, **kw)
            case ActionType.RENEW_CERTIFICATE:
                return x.renew_certificate(ns, t.name, **kw)
        raise ValueError(f"{self.name} does not execute {d.action} from a plan")

    # -------------------------------------------------------- approvals
    def handle_approval(self, obj: dict[str, Any]) -> Handling | None:
        """Approved LLM plans (``context.proposed_plan``) run through the reasoner; single proposed actions
        (a blocked cordon) through the shared loop."""
        if self.reasoner is not None and agent_event_phase(obj) is AgentEventPhase.APPROVED:
            try:
                event = from_agent_event(obj)
            except Exception:
                event = None
            if isinstance(event, EscalationEvent) and isinstance(event.context.get("proposed_plan"), dict):
                try:
                    return self.reasoner.run_approved(event, obj)
                except Exception as exc:
                    log.exception("approved LLM plan failed")
                    return Handling(AgentEventPhase.FAILED, f"{type(exc).__name__}: {exc}")
        return super().handle_approval(obj)

    # ----------------------------------------------------- delegations
    def _delegate(self, d: Delegation) -> None:
        assert d.action is not None
        DECISIONS.labels(self.name, d.rule, "delegation").inc()
        event = DecisionEvent(
            source_agent=self.name,
            action_type=d.action.value,
            target_resource=d.target,
            reasoning=d.reasoning,
            confidence=d.confidence,
            requires_approval=False,
            parameters=d.params,
            rule=d.rule,
            target_agent=d.to,
            correlation_id=d.incident_id or None,
        )
        self.sink.publish(event)
        inc = self.book.incidents.get(d.incident_id)
        if inc is not None:
            name = agent_event_name(event)
            inc.events.append(name)  # its status (the target agent's outcome) is tracked
            inc.note(f"asked {d.to}: {d.action.value} {d.params}", self.dedupe.now())

    def _patch(self, d: StatusPatch) -> None:
        handling = Handling(d.phase, d.reasoning)
        try:
            self.executor.k8s.patch_agent_event_status(
                self.engine.cfg.event_namespace,
                d.event_name,
                handling.status(self.name),
                resource_version=d.resource_version,
            )
        except ApiException as exc:
            if exc.status in (404, 409):  # gone, or handled meanwhile by its target agent / a human
                log.info("AgentEvent %s changed before it could be closed (%s)", d.event_name, exc.status)
                return
            raise
        inc = self.book.incidents.get(d.incident_id)
        if inc is not None:
            inc.note(f"{d.event_name} {d.phase.value}: {d.reasoning}", self.dedupe.now())

    # ------------------------------------------------------------ inbox
    def on_agent_event(self, event: AnyEvent) -> Handling:
        if not isinstance(event, EscalationEvent):
            return super().on_agent_event(event)
        now = self.dedupe.now()
        name = agent_event_name(event)
        if (
            self.reasoner is not None
            and event.source_agent == PORTAL
            and isinstance(event.context.get("proposed_plan"), dict)
        ):
            return self.reasoner.proposal(event, name)
        workload, _ = self.engine.resolver.locate(event.target_resource)
        if workload and any(r in CAPACITY_RULES for r in event.attempted_rules):
            sup = self.book.suppressed(workload, now)
            if sup is not None:
                sup.note(f"{name} rejected: bad deploy, not capacity", now)
                return Handling(AgentEventPhase.REJECTED, f"bad deploy, not capacity (incident {sup.incident_id})")
        if workload and event.source_agent == POD_HEALTH and not event.requires_approval:
            inc = self.book.open_for(workload)
            if inc is not None and "capacity" in inc.fired:
                inc.note(f"{name} superseded by the capacity incident", now)
                return Handling(
                    AgentEventPhase.RESOLVED, f"superseded by capacity incident {inc.incident_id}: scaling first"
                )
        inc = self.book.of_event(name)
        if self.reasoner is not None and self.reasoner.escalate(event, inc.incident_id if inc else None, name):
            if inc is not None:
                inc.note(f"{name}: no correlation rule matched; sent to the LLM advisor", now)
            CORRELATIONS.labels("no-rule-matched").inc()
            return Handling(
                AgentEventPhase.FORWARDED,
                "no correlation rule matched: analysed by the LLM advisor (plan -> guardrails -> act or human)",
            )
        context: dict[str, Any] = {"escalation": event.context, "incident_id": inc.incident_id if inc else None}
        handling = self.forward(
            event,
            to=HUMAN,
            rule="no-rule-matched",
            recommendation=f"[{event.source_agent}] {event.recommendation} (no correlation rule matched: review)",
            context=context,
            requires_approval=False,
        )
        if inc is not None:
            inc.note(f"{name} forwarded to a human: no correlation rule matched", now)
        CORRELATIONS.labels("no-rule-matched").inc()
        return handling
