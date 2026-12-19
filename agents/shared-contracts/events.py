"""Event models exchanged between agents.

Lifecycle of a remediation:
    ObservationEvent  -> something was seen (metric, condition, K8s event)
    DecisionEvent     -> a rule (or, from Phase 4, the LLM) chose an action
    ActionEvent       -> the action was executed / blocked / sent for approval
    EscalationEvent   -> no rule could handle it, or it needs another agent or a human

All events share ``event_id``, ``source_agent``, ``timestamp`` and an optional
``correlation_id`` that links the events of one remediation together.

Between agents, events travel as ``AgentEvent`` custom resources (agents.io/v1alpha1, CRD in
``k8s-base/crds``): ``to_agent_event`` / ``from_agent_event`` convert in both directions. The agent
that should handle an event is ``EscalationEvent.escalate_to`` or ``DecisionEvent.target_agent``.
"""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from typing import Annotated, Any, ClassVar, Literal
from uuid import uuid4

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    TypeAdapter,
    field_validator,
    model_serializer,
)


def utcnow() -> datetime:
    return datetime.now(UTC)


class Severity(StrEnum):
    INFO = "info"
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"

    @property
    def rank(self) -> int:
        return _SEVERITY_RANK[self]

    def __ge__(self, other: object) -> bool:  # type: ignore[override]
        if isinstance(other, Severity):
            return self.rank >= other.rank
        return NotImplemented

    def __gt__(self, other: object) -> bool:  # type: ignore[override]
        if isinstance(other, Severity):
            return self.rank > other.rank
        return NotImplemented

    def __le__(self, other: object) -> bool:  # type: ignore[override]
        if isinstance(other, Severity):
            return self.rank <= other.rank
        return NotImplemented

    def __lt__(self, other: object) -> bool:  # type: ignore[override]
        if isinstance(other, Severity):
            return self.rank < other.rank
        return NotImplemented


_SEVERITY_RANK = {
    Severity.INFO: 0,
    Severity.LOW: 1,
    Severity.MEDIUM: 2,
    Severity.HIGH: 3,
    Severity.CRITICAL: 4,
}


class ActionOutcome(StrEnum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    BLOCKED = "blocked"  # a guardrail refused it
    PENDING_APPROVAL = "pending_approval"  # needs a human (Slack/Teams)
    DRY_RUN = "dry_run"  # evaluated but not executed (AGENT_DRY_RUN=true)


class ResourceRef(BaseModel):
    """Pointer to a Kubernetes (or Azure) resource."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: str = Field(min_length=1)
    name: str = Field(min_length=1)
    namespace: str | None = None
    api_version: str | None = None
    uid: str | None = None

    @property
    def key(self) -> str:
        """Stable identity used for cooldown tracking and correlation."""
        return f"{self.kind}/{self.namespace or '_cluster'}/{self.name}"

    def __str__(self) -> str:
        if self.namespace:
            return f"{self.kind.lower()}/{self.namespace}/{self.name}"
        return f"{self.kind.lower()}/{self.name}"


class _BaseEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_type: ClassVar[str]

    event_id: str = Field(default_factory=lambda: uuid4().hex)
    source_agent: str = Field(min_length=1)
    timestamp: datetime = Field(default_factory=utcnow)
    correlation_id: str | None = None
    e2e: bool = Field(
        default=False,
        description="About an integration-test workload (annotation agents.io/e2e=true): a test run, not an incident",
    )

    @field_validator("timestamp")
    @classmethod
    def _tz_aware(cls, value: datetime) -> datetime:
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)

    @model_serializer(mode="wrap")
    def _omit_e2e_default(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        # serialized only when set: real events keep their exact shape (and agents of the previous release,
        # whose models forbid unknown fields, still parse them during a rollout)
        data = handler(self)
        if not self.e2e:
            data.pop("e2e", None)
        return data


class ObservationEvent(_BaseEvent):
    event_type: ClassVar[str] = "observation"
    kind: Literal["observation"] = "observation"

    resource_ref: ResourceRef
    observation_type: str = Field(min_length=1, description="e.g. CrashLoopBackOff, OOMKilled, HighCPU")
    metrics: dict[str, float | int | str | bool | None] = Field(default_factory=dict)
    severity: Severity = Severity.INFO


class DecisionEvent(_BaseEvent):
    event_type: ClassVar[str] = "decision"
    kind: Literal["decision"] = "decision"

    action_type: str = Field(min_length=1)
    target_resource: ResourceRef
    reasoning: str = Field(min_length=1)
    confidence: float = Field(ge=0.0, le=1.0)
    requires_approval: bool = False
    parameters: dict[str, Any] = Field(default_factory=dict)
    rule: str | None = Field(default=None, description="Rule id that produced the decision (None = LLM)")
    target_agent: str | None = Field(
        default=None, description="Set when another agent should execute the action (e.g. the orchestrator asks)"
    )


class ActionEvent(_BaseEvent):
    event_type: ClassVar[str] = "action"
    kind: Literal["action"] = "action"

    action_type: str = Field(min_length=1)
    target_resource: ResourceRef
    result: ActionOutcome
    details: dict[str, Any] | str = Field(default_factory=dict)
    rollback_info: dict[str, Any] | None = None
    guardrail_violations: list[str] = Field(default_factory=list)


class EscalationEvent(_BaseEvent):
    event_type: ClassVar[str] = "escalation"
    kind: Literal["escalation"] = "escalation"

    context: dict[str, Any] = Field(default_factory=dict)
    attempted_rules: list[str] = Field(default_factory=list)
    recommendation: str = Field(min_length=1)
    severity: Severity = Severity.HIGH
    target_resource: ResourceRef | None = None
    escalate_to: str = Field(
        default="human",
        description="'human', 'orchestrator-agent', or another agent such as 'scaling-agent'",
    )
    requires_approval: bool = True


AgentEventModel = Annotated[
    ObservationEvent | DecisionEvent | ActionEvent | EscalationEvent,
    Field(discriminator="kind"),
]

_EVENT_ADAPTER: TypeAdapter[Any] = TypeAdapter(AgentEventModel)


def parse_event(data: dict[str, Any] | str | bytes) -> ObservationEvent | DecisionEvent | ActionEvent | EscalationEvent:
    """Parse any serialized event (dict or JSON) into the right model using its ``kind``."""
    if isinstance(data, str | bytes):
        return _EVENT_ADAPTER.validate_json(data)
    return _EVENT_ADAPTER.validate_python(data)


# --------------------------------------------------------------------------------------------
# AgentEvent custom resource (agents.io/v1alpha1)
# --------------------------------------------------------------------------------------------
AGENT_EVENT_GROUP = "agents.io"
AGENT_EVENT_VERSION = "v1alpha1"
AGENT_EVENT_PLURAL = "agentevents"
AGENT_EVENT_KIND = "AgentEvent"
AGENT_EVENT_NAMESPACE = "agents"

LABEL_SOURCE_AGENT = "agents.io/source-agent"
LABEL_TARGET_AGENT = "agents.io/target-agent"
LABEL_EVENT_TYPE = "agents.io/event-type"
LABEL_SEVERITY = "agents.io/severity"
LABEL_REQUIRES_APPROVAL = "agents.io/requires-approval"
# annotation on integration-test workloads (Step 19) and label on the AgentEvents about them
E2E_ANNOTATION = LABEL_E2E = "agents.io/e2e"

AnyEvent = ObservationEvent | DecisionEvent | ActionEvent | EscalationEvent


APPROVAL_TIMEOUT_SECONDS = 3600  # approval requests are auto-rejected after 1 hour (CLAUDE.md Step 11)
HUMAN = "human"  # escalate_to / target agent of approval requests and human escalations


class AgentEventPhase(StrEnum):
    PENDING = "Pending"  # not handled yet (no status at all means the same)
    APPROVED = "Approved"  # a human approved it (ops portal); status.approvedBy
    RESOLVED = "Resolved"  # the target agent handled it (or executed the approved action)
    FORWARDED = "Forwarded"  # handed on as a new AgentEvent (status.forwardedTo)
    REJECTED = "Rejected"  # not acted on: unsupported, blocked, not applicable, rejected / timed out
    FAILED = "Failed"  # handling raised an error


def target_agent(event: AnyEvent) -> str | None:
    if isinstance(event, EscalationEvent):
        return event.escalate_to
    if isinstance(event, DecisionEvent):
        return event.target_agent
    return None


def agent_event_name(event: AnyEvent) -> str:
    return f"{event.kind}-{event.event_id}".lower()[:253]


def _summary(event: AnyEvent) -> str:
    match event:
        case EscalationEvent():
            text = event.recommendation
        case DecisionEvent():
            text = f"{event.action_type}: {event.reasoning}"
        case ActionEvent():
            text = f"{event.action_type} {event.result.value}"
            if isinstance(event.details, str):
                text += f": {event.details}"
            elif event.guardrail_violations:
                text += f": {'; '.join(event.guardrail_violations)}"
        case _:
            text = event.observation_type
    return text[:1024]


def event_resource(event: AnyEvent) -> ResourceRef | None:
    """The resource an event is about (observed, acted on or escalated)."""
    if isinstance(event, ObservationEvent):
        return event.resource_ref
    return event.target_resource


def to_agent_event(event: AnyEvent, namespace: str = AGENT_EVENT_NAMESPACE) -> dict[str, Any]:
    """The AgentEvent manifest for ``event``; its name is derived from ``event_id`` (creates are idempotent)."""
    severity = getattr(event, "severity", None)
    approval = getattr(event, "requires_approval", None)
    target = target_agent(event)
    labels = {LABEL_SOURCE_AGENT: event.source_agent, LABEL_EVENT_TYPE: event.kind}
    spec: dict[str, Any] = {
        "eventType": event.kind,
        "eventId": event.event_id,
        "sourceAgent": event.source_agent,
        "timestamp": event.timestamp.isoformat().replace("+00:00", "Z"),
        "summary": _summary(event),
        "payload": event.model_dump(mode="json"),
    }
    if target:
        spec["targetAgent"] = labels[LABEL_TARGET_AGENT] = target
    if severity is not None:
        spec["severity"] = labels[LABEL_SEVERITY] = severity.value
    if approval is not None:
        spec["requiresApproval"] = approval
        labels[LABEL_REQUIRES_APPROVAL] = str(approval).lower()
    if event.correlation_id:
        spec["correlationId"] = event.correlation_id
    if event.e2e:
        labels[LABEL_E2E] = "true"
    if isinstance(event, DecisionEvent | ActionEvent):
        spec["actionType"] = event.action_type
    if isinstance(event, ActionEvent):
        spec["result"] = event.result.value
    ref = event_resource(event)
    if ref is not None:
        spec["resourceRef"] = {
            k: v
            for k, v in {
                "kind": ref.kind,
                "name": ref.name,
                "namespace": ref.namespace,
                "apiVersion": ref.api_version,
                "uid": ref.uid,
            }.items()
            if v
        }
    return {
        "apiVersion": f"{AGENT_EVENT_GROUP}/{AGENT_EVENT_VERSION}",
        "kind": AGENT_EVENT_KIND,
        "metadata": {"name": agent_event_name(event), "namespace": namespace, "labels": labels},
        "spec": spec,
    }


def from_agent_event(obj: dict[str, Any]) -> AnyEvent:
    """Parse the event carried by an AgentEvent (``spec.payload``). Raises pydantic.ValidationError."""
    return parse_event(dict((obj.get("spec") or {}).get("payload") or {}))


def is_approval_request(obj: dict[str, Any]) -> bool:
    """An AgentEvent waiting for (or decided by) a human: escalation to "human" that requires approval."""
    spec = obj.get("spec") or {}
    return spec.get("targetAgent") == HUMAN and bool(spec.get("requiresApproval"))


def agent_event_phase(obj: dict[str, Any]) -> AgentEventPhase:
    return AgentEventPhase((obj.get("status") or {}).get("phase") or AgentEventPhase.PENDING.value)
