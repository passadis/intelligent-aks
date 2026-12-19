"""AgentEvents as the portal sees them, and the approval decision rules.

A decision is accepted only for an approval request (escalation to "human" with requiresApproval)
that is still Pending and younger than the approval timeout. The status patch carries the
resourceVersion read just before, so two approvers clicking at once cannot both win.
"""

from __future__ import annotations

import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from kubernetes.client.exceptions import ApiException

from agent_shared.agent_events import parse_time, utc_iso
from shared_contracts.events import (
    AGENT_EVENT_NAMESPACE,
    APPROVAL_TIMEOUT_SECONDS,
    LABEL_E2E,
    AgentEventPhase,
    agent_event_phase,
    is_approval_request,
)


class Decision(StrEnum):
    APPROVE = "approve"
    REJECT = "reject"


class DecisionError(Exception):
    """The decision cannot be recorded; the message is shown to the approver."""

    def __init__(self, message: str, status_code: int = 409) -> None:
        super().__init__(message)
        self.status_code = status_code


@dataclass
class EventView:
    """Template-friendly view of an AgentEvent."""

    obj: dict[str, Any]
    now: float

    @property
    def name(self) -> str:
        return self.obj["metadata"]["name"]

    @property
    def spec(self) -> dict[str, Any]:
        return self.obj.get("spec") or {}

    @property
    def status(self) -> dict[str, Any]:
        return self.obj.get("status") or {}

    @property
    def phase(self) -> str:
        return agent_event_phase(self.obj).value

    @property
    def timestamp(self) -> float:
        return parse_time(self.spec.get("timestamp")) or parse_time(self.obj["metadata"].get("creationTimestamp")) or 0

    @property
    def when(self) -> str:
        return utc_iso(self.timestamp) if self.timestamp else ""

    @property
    def age(self) -> str:
        minutes = int(max(self.now - self.timestamp, 0) // 60)
        return f"{minutes} min" if minutes < 120 else f"{minutes // 60} h"

    @property
    def resource(self) -> str:
        ref = self.spec.get("resourceRef") or {}
        return "/".join(p for p in (ref.get("kind", "").lower(), ref.get("namespace"), ref.get("name")) if p)

    @property
    def e2e(self) -> bool:
        """About an integration-test workload (Step 19): label set by the publishing agent."""
        labels = self.obj["metadata"].get("labels") or {}
        return labels.get(LABEL_E2E) == "true" or bool((self.spec.get("payload") or {}).get("e2e"))

    @property
    def is_approval(self) -> bool:
        return is_approval_request(self.obj)

    @property
    def awaiting_decision(self) -> bool:
        return self.is_approval and self.phase == AgentEventPhase.PENDING.value and not self.expired

    @property
    def expired(self) -> bool:
        return self.now - self.timestamp > APPROVAL_TIMEOUT_SECONDS

    @property
    def expires_in(self) -> str:
        return f"{max(int((self.timestamp + APPROVAL_TIMEOUT_SECONDS - self.now) // 60), 0)} min"

    @property
    def is_info(self) -> bool:
        """An escalation that only informs a human: nothing to approve or reject."""
        return self.spec.get("targetAgent") == "human" and not self.is_approval

    @property
    def status_label(self) -> tuple[str, str]:
        """(label, css class) for the phase badge, in the words an approver needs."""
        phase = self.phase
        if phase != AgentEventPhase.PENDING.value:
            return phase, phase
        if self.is_approval:
            return ("Expired", "Expired") if self.expired else ("Awaiting approval", "Pending")
        if self.is_info:
            return "For info", "Info"
        return "Pending", "Pending"  # addressed to an agent that has not handled it yet

    @property
    def proposed_action(self) -> dict[str, Any] | None:
        context = (self.spec.get("payload") or {}).get("context") or {}
        proposed = context.get("proposed_action")
        return proposed if isinstance(proposed, dict) else None

    @property
    def proposed_plan(self) -> list[dict[str, Any]]:
        """Steps of an LLM / admin-chat plan the orchestrator runs on approval (Step 18)."""
        context = (self.spec.get("payload") or {}).get("context") or {}
        plan = context.get("proposed_plan")
        steps = plan.get("steps") if isinstance(plan, dict) else None
        return [s for s in steps if isinstance(s, dict)] if isinstance(steps, list) else []


@dataclass
class Overview:
    """Everything the overview page shows, from one AgentEvent list call.

    ``events`` is the filtered, newest-first timeline; every count is over all events kept (72 h).
    """

    now: float
    pending: list[EventView]
    events: list[EventView]
    total: int = 0
    by_type: dict[str, int] = field(default_factory=dict)
    actions_succeeded: int = 0
    actions_failed: int = 0
    actions_blocked: int = 0
    escalations_to_human: int = 0
    e2e: int = 0
    by_agent: list[tuple[str, int]] = field(default_factory=list)
    hourly: list[tuple[str, int]] = field(default_factory=list)  # (HH:00 UTC, events), oldest first, 24 h

    @property
    def agents(self) -> list[str]:
        return sorted(a for a, _ in self.by_agent)

    @property
    def success_rate(self) -> int | None:
        """Succeeded / (succeeded + failed) actions, in percent; None without any."""
        done = self.actions_succeeded + self.actions_failed
        return round(100 * self.actions_succeeded / done) if done else None

    @property
    def hourly_max(self) -> int:
        return max((n for _, n in self.hourly), default=0)

    @property
    def updated(self) -> str:
        return utc_iso(self.now)


def _filtered(views: list[EventView], agent: str | None, type_: str | None, phase: str | None) -> list[EventView]:
    if agent:
        views = [v for v in views if agent in (v.spec.get("sourceAgent"), v.spec.get("targetAgent"))]
    if type_:
        views = [v for v in views if v.spec.get("eventType") == type_]
    if phase:
        views = [v for v in views if v.phase == phase]
    return views


class Store:
    def __init__(
        self, k8s: Any, namespace: str = AGENT_EVENT_NAMESPACE, clock: Callable[[], float] = time.time
    ) -> None:
        self.k8s, self.namespace, self.clock = k8s, namespace, clock

    def events(
        self, limit: int = 300, agent: str | None = None, type_: str | None = None, phase: str | None = None
    ) -> list[EventView]:
        now = self.clock()
        views = [EventView(o, now) for o in self.k8s.list_agent_events(self.namespace)]
        return sorted(_filtered(views, agent, type_, phase), key=lambda v: v.timestamp, reverse=True)[:limit]

    def overview(
        self, limit: int = 300, agent: str | None = None, type_: str | None = None, phase: str | None = None
    ) -> Overview:
        now = self.clock()
        views = sorted(
            (EventView(o, now) for o in self.k8s.list_agent_events(self.namespace)),
            key=lambda v: v.timestamp,
            reverse=True,
        )
        ov = Overview(
            now=now,
            pending=[v for v in views if v.awaiting_decision],
            events=_filtered(views, agent, type_, phase)[:limit],
            total=len(views),
        )
        by_type: Counter[str] = Counter()
        by_agent: Counter[str] = Counter()
        hour0 = int(now // 3600) * 3600 - 23 * 3600  # start of the oldest of 24 hourly buckets
        hourly = [0] * 24
        for v in views:
            kind = v.spec.get("eventType") or "other"
            by_type[kind] += 1
            by_agent[v.spec.get("sourceAgent") or "unknown"] += 1
            ov.e2e += v.e2e
            if kind == "action":
                result = v.spec.get("result")
                ov.actions_succeeded += result == "succeeded"
                ov.actions_failed += result == "failed"
                ov.actions_blocked += result == "blocked"
            elif kind == "escalation" and v.spec.get("targetAgent") == "human":
                ov.escalations_to_human += 1
            bucket = int((v.timestamp - hour0) // 3600)
            if 0 <= bucket < 24:
                hourly[bucket] += 1
        ov.by_type = dict(by_type)
        ov.by_agent = by_agent.most_common()
        ov.hourly = [(utc_iso(hour0 + i * 3600)[11:16], n) for i, n in enumerate(hourly)]
        return ov

    def pending_approvals(self) -> list[EventView]:
        return [v for v in self.events(limit=10_000) if v.awaiting_decision]

    def get(self, name: str) -> EventView | None:
        obj = self.k8s.get_agent_event(self.namespace, name)
        return EventView(obj, self.clock()) if obj else None

    def decide(self, name: str, decision: Decision, user: str, comment: str = "") -> EventView:
        view = self.get(name)
        if view is None:
            raise DecisionError("no such event", 404)
        if not view.is_approval:
            raise DecisionError("this event is not an approval request", 400)
        if view.phase != AgentEventPhase.PENDING.value:
            raise DecisionError(f"already decided: {view.phase} by {view.status.get('handledBy', 'unknown')}")
        if view.expired:
            raise DecisionError("the approval window (1 hour) has passed; the request is auto-rejected")
        now = utc_iso(self.clock())
        comment = comment.strip()[:500]
        if decision is Decision.APPROVE:
            status = {
                "phase": AgentEventPhase.APPROVED.value,
                "approvedBy": user,
                "approvedAt": now,
                "handledBy": user,
                "handledAt": now,
                "message": f"approved by {user}" + (f": {comment}" if comment else ""),
            }
        else:
            status = {
                "phase": AgentEventPhase.REJECTED.value,
                "handledBy": user,
                "handledAt": now,
                "message": f"rejected by {user}" + (f": {comment}" if comment else ""),
            }
        try:
            obj = self.k8s.patch_agent_event_status(
                self.namespace, name, status, resource_version=view.obj["metadata"].get("resourceVersion")
            )
        except ApiException as exc:
            if exc.status == 409:
                raise DecisionError("someone else changed this request just now; reload the page") from exc
            raise
        return EventView(obj, self.clock())
