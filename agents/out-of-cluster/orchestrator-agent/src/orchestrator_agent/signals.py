"""The orchestrator's feed: every AgentEvent in the ``agents`` namespace, parsed into ``Signal``s.

All agents publish their escalations and actions as AgentEvents (``agent_shared.agent_events``), so the
orchestrator receives every EscalationEvent - those addressed to it (its inbox, handled by the poller) and
those addressed to other agents or to humans (correlated only). A signal is placed on a workload
(``ns/Kind/name``) and, for pods and nodes, on a node: pods are resolved through the API (owner
ReplicaSet -> Deployment) and cached, so a pod that is gone by now keeps its last known place.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from kubernetes.client.exceptions import ApiException
from pydantic import ValidationError

from shared_contracts.events import (
    HUMAN,
    ActionEvent,
    AgentEventPhase,
    DecisionEvent,
    EscalationEvent,
    ObservationEvent,
    ResourceRef,
    Severity,
    agent_event_phase,
    from_agent_event,
)

from . import AGENT_NAME

log = logging.getLogger(__name__)

WORKLOAD_KINDS = ("Deployment", "StatefulSet", "DaemonSet")
# <deployment>-<pod-template-hash>-<suffix>: a Deployment's pod name, when the pod is gone
_POD_OF_DEPLOYMENT = re.compile(r"^(?P<deployment>.+)-[a-z0-9]{6,10}-[a-z0-9]{5}$")
_RS_OF_DEPLOYMENT = re.compile(r"^(?P<deployment>.+)-[a-z0-9]{6,10}$")
# how long the problem already lasted when an agent escalated it (escalation context metrics)
ONSET_KEYS = ("age_seconds", "not_ready_seconds", "stalled_seconds", "seconds")


def onset_of(at: float, context: dict[str, Any]) -> float | None:
    metrics = context.get("metrics") if isinstance(context.get("metrics"), dict) else {}
    for key in ONSET_KEYS:
        value = metrics.get(key)
        if isinstance(value, int | float) and not isinstance(value, bool) and value > 0:
            return at - float(value)
    return None


def workload_key(namespace: str, kind: str, name: str) -> str:
    return f"{namespace}/{kind}/{name}"


def split_workload(key: str) -> tuple[str, str, str]:
    ns, kind, name = key.split("/", 2)
    return ns, kind, name


@dataclass(frozen=True)
class Signal:
    """One AgentEvent, as the correlation rules see it."""

    name: str  # AgentEvent name
    resource_version: str | None
    at: float
    source: str
    kind: str  # escalation | action | decision | observation
    rules: tuple[str, ...] = ()  # escalation: attempted_rules; decision: (rule,)
    action_type: str | None = None
    outcome: str | None = None  # ActionEvent result
    target: ResourceRef | None = None
    target_agent: str | None = None
    requires_approval: bool = False
    severity: Severity = Severity.INFO
    phase: AgentEventPhase = AgentEventPhase.PENDING
    handled: bool = False  # status written by an agent or a human
    summary: str = ""
    status_message: str = ""
    correlation_id: str | None = None
    workload: str | None = None
    node: str | None = None
    onset: float | None = None  # when the problem began, if the agent reported its age

    @property
    def began(self) -> float:
        return self.onset if self.onset is not None else self.at

    @property
    def pending(self) -> bool:
        return not self.handled and self.phase is AgentEventPhase.PENDING

    @property
    def terminal(self) -> bool:
        return self.phase not in (AgentEventPhase.PENDING, AgentEventPhase.APPROVED)

    @property
    def awaiting(self) -> bool:
        """Still waiting for an agent or a human. Escalations to a human without an approval are
        notifications (nobody marks them handled); actions are done when they are published."""
        if self.kind not in ("escalation", "decision") or self.terminal:
            return False
        return self.target_agent not in (None, HUMAN) or self.requires_approval

    @property
    def is_issue(self) -> bool:
        """An agent reporting a problem: an escalation, or an action it took (a dry run counts too)."""
        return self.kind in ("escalation", "action")

    def has_rule(self, *rules: str) -> bool:
        return any(r in self.rules for r in rules)


class Resolver:
    """Where a resource lives: (workload key, node). Pod lookups are cached for ``ttl`` seconds."""

    def __init__(self, k8s: Any, ttl: float = 600.0, clock: Callable[[], float] = time.time) -> None:
        self.k8s, self.ttl, self.clock = k8s, ttl, clock
        self._pods: dict[str, tuple[float, str | None, str | None]] = {}

    def locate(self, ref: ResourceRef | None) -> tuple[str | None, str | None]:
        if ref is None:
            return None, None
        if ref.kind == "Node":
            return None, ref.name
        if not ref.namespace:
            return None, None
        if ref.kind in WORKLOAD_KINDS:
            return workload_key(ref.namespace, ref.kind, ref.name), None
        if ref.kind == "ReplicaSet":
            m = _RS_OF_DEPLOYMENT.match(ref.name)
            return (workload_key(ref.namespace, "Deployment", m["deployment"]) if m else None), None
        if ref.kind == "Pod":
            return self._pod(ref.namespace, ref.name)
        return None, None

    def _pod(self, namespace: str, name: str) -> tuple[str | None, str | None]:
        key = f"{namespace}/{name}"
        hit = self._pods.get(key)
        if hit is not None and (self.clock() - hit[0] < self.ttl or (hit[1] is not None and hit[2] is not None)):
            return hit[1], hit[2]
        workload, node = self._guess(namespace, name), None
        try:
            pod = self.k8s.get_pod(namespace, name)
            node = pod.spec.node_name if pod.spec else None
            owner = self.k8s.owner_workload(pod)
            if owner is not None:
                kind, owner_name = owner
                if kind == "ReplicaSet":
                    m = _RS_OF_DEPLOYMENT.match(owner_name)
                    kind, owner_name = ("Deployment", m["deployment"]) if m else (kind, owner_name)
                workload = workload_key(namespace, kind, owner_name)
        except ApiException as exc:
            if exc.status != 404:
                log.warning("could not read pod %s: %s", key, exc.reason)
                return (hit[1], hit[2]) if hit else (workload, None)
            if hit is not None:  # gone now: keep what we knew
                return hit[1], hit[2]
        self._pods[key] = (self.clock(), workload, node)
        if len(self._pods) > 5000:
            for k in sorted(self._pods, key=lambda k: self._pods[k][0])[:1000]:
                del self._pods[k]
        return workload, node

    @staticmethod
    def _guess(namespace: str, name: str) -> str | None:
        m = _POD_OF_DEPLOYMENT.match(name)
        return workload_key(namespace, "Deployment", m["deployment"]) if m else None


def parse(obj: dict[str, Any], resolver: Resolver) -> Signal | None:
    """The signal of one AgentEvent; None for an invalid payload."""
    md = obj.get("metadata") or {}
    try:
        event = from_agent_event(obj)
    except ValidationError:
        return None
    status = obj.get("status") or {}
    try:
        phase = agent_event_phase(obj)
    except ValueError:
        phase = AgentEventPhase.PENDING
    common: dict[str, Any] = {
        "name": md.get("name", ""),
        "resource_version": md.get("resourceVersion"),
        "at": event.timestamp.timestamp(),
        "source": event.source_agent,
        "kind": event.kind,
        "phase": phase,
        "handled": bool(status.get("handledBy")) or phase is not AgentEventPhase.PENDING,
        "summary": str((obj.get("spec") or {}).get("summary") or "")[:500],
        "status_message": str(status.get("message") or "")[:500],
        "correlation_id": event.correlation_id,
    }
    match event:
        case EscalationEvent():
            target = event.target_resource
            extra: dict[str, Any] = {
                "rules": tuple(event.attempted_rules),
                "target_agent": event.escalate_to,
                "requires_approval": event.requires_approval,
                "severity": event.severity,
                "onset": onset_of(event.timestamp.timestamp(), event.context),
            }
        case ActionEvent():
            target = event.target_resource
            extra = {
                "action_type": event.action_type,
                "outcome": event.result.value,
                "severity": Severity.HIGH if event.result.value == "failed" else Severity.INFO,
            }
        case DecisionEvent():
            target = event.target_resource
            extra = {
                "rules": (event.rule,) if event.rule else (),
                "action_type": event.action_type,
                "target_agent": event.target_agent,
                "requires_approval": event.requires_approval,
            }
        case ObservationEvent():
            target = event.resource_ref
            extra = {"rules": (event.observation_type,), "severity": event.severity}
    workload, node = resolver.locate(target)
    return Signal(**common, **extra, target=target, workload=workload, node=node)


@dataclass
class Snapshot:
    taken: float
    signals: list[Signal] = field(default_factory=list)
    by_name: dict[str, Signal] = field(default_factory=dict)
    listed: bool = True  # False: listing AgentEvents failed (nothing is resolved on an empty feed)


class Collector:
    """Lists the AgentEvents of the last ``lookback_seconds`` (all of them, any source or target)."""

    def __init__(
        self,
        k8s: Any,
        namespace: str,
        lookback_seconds: int,
        resolver: Resolver | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.k8s, self.namespace, self.lookback, self.clock = k8s, namespace, lookback_seconds, clock
        self.resolver = resolver or Resolver(k8s, clock=clock)

    def collect(self) -> Snapshot:
        now = self.clock()
        snap = Snapshot(taken=now)
        try:
            items = self.k8s.list_agent_events(self.namespace)
        except Exception as exc:
            log.warning("listing AgentEvents failed: %s", exc)
            snap.listed = False
            return snap
        for obj in items:
            sig = parse(obj, self.resolver)
            if sig is None:
                continue
            snap.by_name[sig.name] = sig
            if sig.source != AGENT_NAME and now - sig.at <= self.lookback:
                snap.signals.append(sig)
        snap.signals.sort(key=lambda s: s.at)
        return snap
