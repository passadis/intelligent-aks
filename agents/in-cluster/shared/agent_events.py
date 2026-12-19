"""AgentEvent custom resources: the inter-agent channel (agents.io/v1alpha1, CRD in k8s-base/crds).

Create side  - ``CrdEventSink`` is an ``EventSink``: every published event of a configured type
               (default: escalations and actions, except create_event) becomes an AgentEvent
               in the ``agents`` namespace.
               Escalations carry ``agents.io/target-agent`` = ``escalate_to``; that label is what
               the receiving agent watches. Failures are logged, never raised: the logs
               (Container Insights) stay the record of last resort.
               ``maintain()`` deletes this agent's own AgentEvents after the TTL (hourly).

Watch side   - ``register_inbox(agent_name)`` registers a kopf handler for new AgentEvents labelled
               ``agents.io/target-agent=<agent_name>``; it calls ``agent.handle_agent_event(body)``
               (``agent_shared.loop.AgentLoop``) and writes the outcome to the AgentEvent's status.
               kopf records handled events in an annotation, so a restart does not handle them again,
               and events created while the agent was down are handled when it starts.

Approvals    - escalations to "human" with ``requires_approval`` are approval requests; the ops portal
               writes the decision (phase Approved / Rejected, status.approvedBy).
               ``ApprovalJanitor.expire()`` rejects this agent's requests nobody answered within an
               hour; ``register_approvals(agent_name)`` hands approved ones back to
               ``agent.handle_approval(body)``, which executes an attached ``proposed_action``.

Environment: AGENT_EVENT_NAMESPACE (agents), AGENT_EVENT_KINDS (escalation,action),
AGENT_EVENT_TTL_HOURS (72).
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from kubernetes.client.exceptions import ApiException
from prometheus_client import Counter

from shared_contracts.events import (
    AGENT_EVENT_GROUP,
    AGENT_EVENT_NAMESPACE,
    AGENT_EVENT_PLURAL,
    AGENT_EVENT_VERSION,
    APPROVAL_TIMEOUT_SECONDS,
    HUMAN,
    LABEL_REQUIRES_APPROVAL,
    LABEL_SOURCE_AGENT,
    LABEL_TARGET_AGENT,
    AgentEventPhase,
    agent_event_phase,
    to_agent_event,
)

if TYPE_CHECKING:  # kopf is only installed in the agent images (not in the ops portal)
    import kopf

log = logging.getLogger(__name__)

DEFAULT_KINDS = ("escalation", "action")
# K8s Events the agents emit about their own escalations: bookkeeping, kept in the logs only
SKIP_ACTIONS = frozenset({"create_event"})
CREATED = Counter("agents_agentevents_created_total", "AgentEvents created", ["agent", "type"])
CREATE_ERRORS = Counter("agents_agentevents_create_errors_total", "AgentEvents that could not be created", ["agent"])
HANDLED = Counter("agents_agentevents_handled_total", "AgentEvents handled by this agent", ["agent", "phase"])
DELETED = Counter("agents_agentevents_deleted_total", "Own AgentEvents deleted after the TTL", ["agent"])
EXPIRED = Counter("agents_approvals_expired_total", "Approval requests auto-rejected after the timeout", ["agent"])


@dataclass(frozen=True)
class Handling:
    """Outcome of handling one AgentEvent; becomes its ``status``."""

    phase: AgentEventPhase
    message: str
    forwarded_to: str | None = None

    def status(self, handled_by: str, now: datetime | None = None) -> dict[str, Any]:
        out: dict[str, Any] = {
            "phase": self.phase.value,
            "handledBy": handled_by,
            "handledAt": (now or datetime.now(UTC)).isoformat(timespec="seconds").replace("+00:00", "Z"),
            "message": self.message[:2048],
        }
        if self.forwarded_to:
            out["forwardedTo"] = self.forwarded_to
        return out


def utc_iso(ts: float | None = None) -> str:
    when = datetime.now(UTC) if ts is None else datetime.fromtimestamp(ts, UTC)
    return when.isoformat(timespec="seconds").replace("+00:00", "Z")


def parse_time(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


class CrdEventSink:
    def __init__(
        self,
        k8s: Any,
        agent_name: str,
        namespace: str = AGENT_EVENT_NAMESPACE,
        kinds: Iterable[str] = DEFAULT_KINDS,
        ttl_seconds: int = 72 * 3600,
        gc_interval_seconds: int = 3600,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.k8s, self.agent, self.namespace = k8s, agent_name, namespace
        self.kinds = frozenset(kinds)
        self.ttl, self.gc_interval, self.clock = ttl_seconds, gc_interval_seconds, clock
        self._last_gc: float | None = None

    @classmethod
    def from_env(cls, k8s: Any, agent_name: str) -> CrdEventSink:
        kinds = [k.strip() for k in os.environ.get("AGENT_EVENT_KINDS", ",".join(DEFAULT_KINDS)).split(",")]
        return cls(
            k8s,
            agent_name,
            namespace=os.environ.get("AGENT_EVENT_NAMESPACE", AGENT_EVENT_NAMESPACE),
            kinds=[k for k in kinds if k],
            ttl_seconds=int(float(os.environ.get("AGENT_EVENT_TTL_HOURS", "72")) * 3600),
        )

    def publish(self, event: Any) -> None:
        if event.kind not in self.kinds or getattr(event, "action_type", None) in SKIP_ACTIONS:
            return
        try:
            self.k8s.create_agent_event(self.namespace, to_agent_event(event, self.namespace))
            CREATED.labels(self.agent, event.kind).inc()
        except ApiException as exc:
            if exc.status == 409:  # same event_id published twice: already there
                return
            CREATE_ERRORS.labels(self.agent).inc()
            log.warning("AgentEvent for %s %s not created: %s %s", event.kind, event.event_id, exc.status, exc.reason)
        except Exception as exc:
            CREATE_ERRORS.labels(self.agent).inc()
            log.warning("AgentEvent for %s %s not created: %s", event.kind, event.event_id, exc)

    def maintain(self) -> int:
        """Delete this agent's AgentEvents older than the TTL; at most once per ``gc_interval``."""
        now = self.clock()
        if self._last_gc is not None and now - self._last_gc < self.gc_interval:
            return 0
        self._last_gc = now
        deleted = 0
        try:
            for obj in self.k8s.list_agent_events(self.namespace, f"{LABEL_SOURCE_AGENT}={self.agent}"):
                meta = obj.get("metadata") or {}
                created = parse_time(meta.get("creationTimestamp"))
                if (
                    created is not None
                    and now - created > self.ttl
                    and self.k8s.delete_agent_event(self.namespace, meta["name"])
                ):
                    deleted += 1
        except Exception as exc:
            log.warning("AgentEvent cleanup failed: %s", exc)
        if deleted:
            DELETED.labels(self.agent).inc(deleted)
            log.info("deleted %d AgentEvents older than %dh", deleted, self.ttl // 3600)
        return deleted


class ApprovalJanitor:
    """Auto-reject this agent's approval requests that got no answer within the timeout."""

    def __init__(
        self,
        k8s: Any,
        agent_name: str,
        namespace: str = AGENT_EVENT_NAMESPACE,
        timeout_seconds: int = APPROVAL_TIMEOUT_SECONDS,
        notifier: Any = None,
        interval_seconds: int = 60,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.k8s, self.agent, self.namespace, self.timeout = k8s, agent_name, namespace, timeout_seconds
        self.notifier, self.interval, self.clock = notifier, interval_seconds, clock
        self._last: float | None = None

    def expire(self) -> list[str]:
        now = self.clock()
        if self._last is not None and now - self._last < self.interval:
            return []
        self._last = now
        selector = f"{LABEL_SOURCE_AGENT}={self.agent},{LABEL_TARGET_AGENT}={HUMAN},{LABEL_REQUIRES_APPROVAL}=true"
        expired: list[str] = []
        try:
            for obj in self.k8s.list_agent_events(self.namespace, selector):
                if agent_event_phase(obj) is not AgentEventPhase.PENDING:
                    continue
                meta, spec = obj.get("metadata") or {}, obj.get("spec") or {}
                created = parse_time(spec.get("timestamp")) or parse_time(meta.get("creationTimestamp"))
                if created is None or now - created < self.timeout:
                    continue
                minutes = self.timeout // 60
                self.k8s.patch_agent_event_status(
                    self.namespace,
                    meta["name"],
                    {
                        "phase": AgentEventPhase.REJECTED.value,
                        "handledBy": "auto-reject",
                        "handledAt": utc_iso(now),
                        "message": f"auto-rejected: no approval decision within {minutes} min",
                    },
                )
                expired.append(meta["name"])
                EXPIRED.labels(self.agent).inc()
                log.info("approval request %s auto-rejected after %d min", meta["name"], minutes)
                if self.notifier is not None:
                    from agent_shared.notifications import Notification

                    ref = spec.get("resourceRef") or {}
                    resource = "/".join(
                        p for p in (ref.get("kind", "").lower(), ref.get("namespace"), ref.get("name")) if p
                    )
                    self.notifier.notify(
                        Notification(
                            agent=self.agent,
                            action="AUTO-REJECTED",
                            resource=resource or "cluster",
                            details=f"no decision within {minutes} min: {spec.get('summary', '')}"[:1500],
                            link=self.notifier.link(meta["name"]),
                        )
                    )
        except Exception as exc:
            log.warning("approval expiry failed: %s", exc)
        return expired


# ----------------------------------------------------------------------------------- kopf
def configure_kopf(settings: kopf.OperatorSettings) -> None:
    """Keep kopf's bookkeeping in annotations: the CRD's status schema has no room for ``status.kopf``."""
    import kopf

    settings.persistence.progress_storage = kopf.AnnotationsProgressStorage(prefix="agents.io")
    settings.persistence.diffbase_storage = kopf.AnnotationsDiffBaseStorage(prefix="agents.io")


def register_inbox(agent_name: str) -> None:
    """Handle new AgentEvents addressed to ``agent_name`` with ``memo.agent.handle_agent_event``."""
    import kopf

    @kopf.on.create(
        AGENT_EVENT_GROUP,
        AGENT_EVENT_VERSION,
        AGENT_EVENT_PLURAL,
        labels={LABEL_TARGET_AGENT: agent_name},
        id="agent-event-inbox",
    )
    async def inbox(body: kopf.Body, patch: kopf.Patch, memo: kopf.Memo, **_: Any) -> None:
        phase = (body.get("status") or {}).get("phase")
        if phase not in (None, "", AgentEventPhase.PENDING.value):
            return  # handled by someone else (e.g. a human in the ops portal)
        agent = getattr(memo, "agent", None)
        if agent is None:
            raise kopf.TemporaryError("agent not started yet", delay=10)
        handling: Handling = await asyncio.to_thread(agent.handle_agent_event, dict(body))
        patch.status.update(handling.status(agent_name))
        log.info(
            "AgentEvent %s from %s: %s (%s)",
            body["metadata"]["name"],
            (body.get("spec") or {}).get("sourceAgent"),
            handling.phase.value,
            handling.message,
        )


def register_approvals(agent_name: str, namespace: str = AGENT_EVENT_NAMESPACE) -> None:
    """Execute approved requests this agent raised: ``memo.agent.handle_approval(body)``.

    A raw watch handler (status changes are not in kopf's diff base); idempotent because handling
    moves the phase on from Approved (Resolved / Failed / Rejected), and an approval without a
    proposed action is left as it is.
    """
    import kopf

    @kopf.on.event(
        AGENT_EVENT_GROUP,
        AGENT_EVENT_VERSION,
        AGENT_EVENT_PLURAL,
        labels={LABEL_SOURCE_AGENT: agent_name, LABEL_TARGET_AGENT: HUMAN, LABEL_REQUIRES_APPROVAL: "true"},
        id="approved-requests",
    )
    async def approved(event: dict[str, Any], body: kopf.Body, memo: kopf.Memo, **_: Any) -> None:
        if event.get("type") == "DELETED" or agent_event_phase(dict(body)) is not AgentEventPhase.APPROVED:
            return
        agent = getattr(memo, "agent", None)
        if agent is None:
            return  # the next watch event (or the restart's initial listing) brings it back
        handling: Handling | None = await asyncio.to_thread(agent.handle_approval, dict(body))
        if handling is None:
            return
        name = body["metadata"]["name"]
        await asyncio.to_thread(
            agent.executor.k8s.patch_agent_event_status, namespace, name, handling.status(agent_name)
        )
        log.info("approved request %s: %s (%s)", name, handling.phase.value, handling.message)
