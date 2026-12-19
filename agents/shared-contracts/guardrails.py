"""Safety checks every action must pass before it is executed.

Pure functions over plain data. They accept Kubernetes objects in any common shape
(kubernetes-client models, raw API dicts, or anything with ``.metadata.annotations``),
so in-cluster agents, out-of-cluster agents and the LLM validator share one rule set.

Team-facing configuration (deployment annotations):
    agents.io/min-replicas   minimum replicas agents enforce        (default 2)
    agents.io/max-replicas   maximum replicas agents may scale to   (default 20)
    agents.io/protected      "true" => no destructive agent actions
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from .actions import ALWAYS_APPROVED_ACTIONS, DISRUPTIVE_ACTIONS, MAJOR_ACTIONS, ActionType, to_action_type
from .events import ResourceRef, Severity

ANNOTATION_PREFIX = "agents.io/"
MIN_REPLICAS_ANNOTATION = "agents.io/min-replicas"
MAX_REPLICAS_ANNOTATION = "agents.io/max-replicas"
PROTECTED_ANNOTATION = "agents.io/protected"
MAX_MEMORY_ANNOTATION = "agents.io/max-memory"  # cap for agent memory increases (e.g. "2Gi")
SCALING_STRATEGY_ANNOTATION = "agents.io/scaling-strategy"  # aggressive | conservative | off
QUEUE_METRIC_ANNOTATION = "agents.io/queue-metric"  # PromQL returning the queue depth
SCALING_STRATEGIES = ("aggressive", "conservative", "off")
LAST_ACTION_ANNOTATION_PREFIX = "agents.io/last-action."  # + action_type -> ISO-8601 timestamp

DEFAULT_MIN_REPLICAS = 2
DEFAULT_MAX_REPLICAS = 20
MIN_SCHEDULABLE_NODES = 2  # never cordon/drain below this many schedulable nodes
MAX_CORDONED_FRACTION = 0.5  # never have more than half the nodes cordoned
MAX_RESOURCE_INCREASE_FACTOR = 2.0  # one action may at most double a request
NODE_POOL_APPROVAL_THRESHOLD = 15  # scaling a pool beyond this many nodes needs a human


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def _metadata(obj: Any) -> Any:
    if obj is None:
        return None
    if isinstance(obj, Mapping):
        return obj.get("metadata")
    return getattr(obj, "metadata", None)


def get_annotations(obj: Any) -> dict[str, str]:
    """Annotations of a K8s object (client model, dict, or object with .metadata)."""
    md = _metadata(obj)
    if md is None:
        return {}
    ann = md.get("annotations") if isinstance(md, Mapping) else getattr(md, "annotations", None)
    return dict(ann or {})


def _int_annotation(obj: Any, key: str, default: int) -> int:
    raw = get_annotations(obj).get(key)
    if raw is None:
        return default
    try:
        value = int(str(raw).strip())
    except ValueError:
        return default
    return value if value >= 0 else default


def resource_key(resource: Any) -> str:
    """Stable key for a ResourceRef, K8s object or plain string."""
    if isinstance(resource, ResourceRef):
        return resource.key
    if isinstance(resource, str):
        return resource
    md = _metadata(resource)
    if md is not None:
        get = md.get if isinstance(md, Mapping) else lambda k: getattr(md, k, None)
        kind = resource.get("kind") if isinstance(resource, Mapping) else getattr(resource, "kind", None)
        return f"{kind or 'Unknown'}/{get('namespace') or '_cluster'}/{get('name')}"
    raise TypeError(f"cannot derive a resource key from {type(resource).__name__}")


# ---------------------------------------------------------------------------
# replica bounds / protection
# ---------------------------------------------------------------------------
def min_replicas(deployment: Any) -> int:
    """``agents.io/min-replicas`` (default 2). Never above max_replicas."""
    lo = _int_annotation(deployment, MIN_REPLICAS_ANNOTATION, DEFAULT_MIN_REPLICAS)
    hi = _int_annotation(deployment, MAX_REPLICAS_ANNOTATION, DEFAULT_MAX_REPLICAS)
    return min(lo, hi)


def max_replicas(deployment: Any) -> int:
    """``agents.io/max-replicas`` (default 20). Never below min_replicas annotation."""
    lo = _int_annotation(deployment, MIN_REPLICAS_ANNOTATION, DEFAULT_MIN_REPLICAS)
    hi = _int_annotation(deployment, MAX_REPLICAS_ANNOTATION, DEFAULT_MAX_REPLICAS)
    return max(lo, hi)


def is_protected(resource: Any) -> bool:
    """True when ``agents.io/protected`` is "true" (case-insensitive)."""
    return str(get_annotations(resource).get(PROTECTED_ANNOTATION, "")).strip().lower() == "true"


def max_memory(resource: Any, default: str = "2Gi") -> str:
    """``agents.io/max-memory`` or ``default``: the ceiling for agent memory increases."""
    return str(get_annotations(resource).get(MAX_MEMORY_ANNOTATION) or default).strip()


def scaling_strategy(resource: Any) -> str:
    """``agents.io/scaling-strategy``: aggressive | conservative | off. Missing/unknown -> conservative."""
    value = str(get_annotations(resource).get(SCALING_STRATEGY_ANNOTATION, "")).strip().lower()
    return value if value in SCALING_STRATEGIES else "conservative"


# ---------------------------------------------------------------------------
# cooldowns
# ---------------------------------------------------------------------------
class CooldownTracker:
    """Remembers when an action last ran per (resource, action). Thread-safe."""

    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self._clock = clock
        self._last: dict[tuple[str, str], float] = {}
        self._lock = threading.Lock()

    def record(self, resource: Any, action_type: ActionType | str, at: float | None = None) -> None:
        with self._lock:
            self._last[(resource_key(resource), str(action_type))] = self._clock() if at is None else at

    def last(self, resource: Any, action_type: ActionType | str) -> float | None:
        with self._lock:
            return self._last.get((resource_key(resource), str(action_type)))

    def now(self) -> float:
        return self._clock()

    def forget(self, resource: Any, action_type: ActionType | str) -> None:
        with self._lock:
            self._last.pop((resource_key(resource), str(action_type)), None)

    def clear(self) -> None:
        with self._lock:
            self._last.clear()


DEFAULT_COOLDOWN_TRACKER = CooldownTracker()


def last_action_at(resource: Any, action_type: ActionType | str) -> float | None:
    """Epoch seconds from the ``agents.io/last-action.<action>`` annotation, or None."""
    at = str(to_action_type(action_type) or action_type)
    raw = get_annotations(resource).get(f"{LAST_ACTION_ANNOTATION_PREFIX}{at}")
    if not raw:
        return None
    try:
        return datetime.fromisoformat(str(raw).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def cooldown_check(
    resource: Any,
    action_type: ActionType | str,
    cooldown_seconds: float,
    tracker: CooldownTracker | None = None,
    source: Any = None,
) -> bool:
    """True if the action may run now (no identical action within ``cooldown_seconds``).

    Considers the in-memory tracker and the ``agents.io/last-action.<action>`` annotation
    (survives agent restarts) of ``resource`` - or of ``source`` when ``resource`` is a key/ref.
    """
    tracker = tracker or DEFAULT_COOLDOWN_TRACKER
    at = str(to_action_type(action_type) or action_type)
    candidates = [tracker.last(resource, at)]
    obj = source if source is not None else resource
    if not isinstance(obj, ResourceRef | str):
        candidates.append(last_action_at(obj, at))
    last = max((c for c in candidates if c is not None), default=None)
    return last is None or (tracker.now() - last) >= cooldown_seconds


def record_action(resource: Any, action_type: ActionType | str, tracker: CooldownTracker | None = None) -> None:
    (tracker or DEFAULT_COOLDOWN_TRACKER).record(resource, str(to_action_type(action_type) or action_type))


# ---------------------------------------------------------------------------
# approval policy
# ---------------------------------------------------------------------------
def requires_approval(
    action_type: ActionType | str,
    severity: Severity | str = Severity.INFO,
    context: Mapping[str, Any] | None = None,
) -> bool:
    """True for major alterations (human-in-the-loop), unknown actions and escalations.

    context keys understood:
        target_node_count  - for scale_node_pool: approval above NODE_POOL_APPROVAL_THRESHOLD
        novel              - True when a disruptive action was proposed outside a known rule (e.g. LLM)

    ``severity`` is validated and part of the contract; the policy itself depends on the action
    type and context (the CLAUDE.md approval list), not on how bad the incident is.
    """
    Severity(severity)  # raises ValueError on an unknown severity
    at = to_action_type(action_type)
    if at is None:
        return True  # unsupported action: never autonomous
    if at in MAJOR_ACTIONS or at in ALWAYS_APPROVED_ACTIONS or at is ActionType.ESCALATE:
        return True
    ctx = context or {}
    if ctx.get("novel") and at in DISRUPTIVE_ACTIONS:
        return True
    if at is ActionType.SCALE_NODE_POOL:
        target = ctx.get("target_node_count")
        return target is None or int(target) > NODE_POOL_APPROVAL_THRESHOLD
    return False


# ---------------------------------------------------------------------------
# blast radius
# ---------------------------------------------------------------------------
class CurrentState(BaseModel):
    """Snapshot of the facts a blast-radius check needs. Unknown facts stay None (not checked)."""

    model_config = ConfigDict(extra="allow")

    # nodes
    total_nodes: int | None = None
    schedulable_nodes: int | None = Field(default=None, description="Ready & schedulable, incl. target")
    cordoned_nodes: int | None = None
    target_node_schedulable: bool | None = None
    # workloads
    desired_replicas: int | None = None
    ready_replicas: int | None = None
    target_replicas: int | None = None
    min_replicas: int | None = None
    max_replicas: int | None = None
    hpa_managed: bool | None = None
    hpa_min_replicas: int | None = None
    hpa_max_replicas: int | None = None
    pod_has_controller: bool | None = None
    target_pod_ready: bool | None = None
    # resources (bytes / millicores)
    current_memory_request: float | None = None
    new_memory_request: float | None = None
    current_cpu_request: float | None = None
    new_cpu_request: float | None = None
    max_node_allocatable_memory: float | None = None
    max_node_allocatable_cpu: float | None = None
    # azure
    target_node_count: int | None = None


class GuardrailResult(BaseModel):
    allowed: bool
    violations: list[str] = Field(default_factory=list)

    def __bool__(self) -> bool:
        return self.allowed


def blast_radius_check(action: ActionType | str, current_state: CurrentState | Mapping[str, Any]) -> GuardrailResult:
    """Refuse actions whose impact on availability/capacity is too large."""
    s = current_state if isinstance(current_state, CurrentState) else CurrentState(**dict(current_state))
    at = to_action_type(action)
    v: list[str] = []
    if at is None:
        return GuardrailResult(allowed=False, violations=[f"unsupported action '{action}'"])

    if at in (ActionType.CORDON_NODE, ActionType.DRAIN_NODE):
        if s.schedulable_nodes is not None:
            remaining = s.schedulable_nodes - (1 if s.target_node_schedulable is not False else 0)
            if remaining < MIN_SCHEDULABLE_NODES:
                v.append(f"only {remaining} schedulable node(s) would remain (< {MIN_SCHEDULABLE_NODES})")
        if (
            s.total_nodes
            and s.cordoned_nodes is not None
            and s.target_node_schedulable is not False
            and (s.cordoned_nodes + 1) / s.total_nodes > MAX_CORDONED_FRACTION
        ):
            v.append(f"{s.cordoned_nodes + 1}/{s.total_nodes} nodes would be cordoned (> {MAX_CORDONED_FRACTION:.0%})")

    elif at is ActionType.RESTART_POD:
        if s.pod_has_controller is False:
            v.append("pod has no controller; deleting it would not recreate it")
        if s.target_pod_ready and s.ready_replicas is not None and s.ready_replicas - 1 < 1:
            v.append("restarting the only ready replica would cause an outage")

    elif at is ActionType.SCALE_DEPLOYMENT:
        if s.hpa_managed:
            v.append("deployment is managed by an HPA; adjust the HPA min/max instead")
        if s.target_replicas is not None:
            if s.min_replicas is not None and s.target_replicas < s.min_replicas:
                v.append(f"target replicas {s.target_replicas} < min-replicas {s.min_replicas}")
            if s.max_replicas is not None and s.target_replicas > s.max_replicas:
                v.append(f"target replicas {s.target_replicas} > max-replicas {s.max_replicas}")

    elif at is ActionType.ADJUST_HPA:
        if s.hpa_min_replicas is not None and s.min_replicas is not None and s.hpa_min_replicas < s.min_replicas:
            v.append(f"HPA minReplicas {s.hpa_min_replicas} < min-replicas {s.min_replicas}")
        if s.hpa_max_replicas is not None and s.max_replicas is not None and s.hpa_max_replicas > s.max_replicas:
            v.append(f"HPA maxReplicas {s.hpa_max_replicas} > max-replicas {s.max_replicas}")
        if (
            s.hpa_min_replicas is not None
            and s.hpa_max_replicas is not None
            and s.hpa_min_replicas > s.hpa_max_replicas
        ):
            v.append("HPA minReplicas > maxReplicas")

    elif at is ActionType.PATCH_RESOURCES:
        for label, cur, new, cap in (
            ("memory", s.current_memory_request, s.new_memory_request, s.max_node_allocatable_memory),
            ("cpu", s.current_cpu_request, s.new_cpu_request, s.max_node_allocatable_cpu),
        ):
            if cur and new and new > cur * MAX_RESOURCE_INCREASE_FACTOR:
                v.append(f"{label} request would grow {new / cur:.2f}x (> {MAX_RESOURCE_INCREASE_FACTOR}x)")
            if cap and new and new > cap:
                v.append(f"{label} request {new:g} exceeds the largest node's allocatable {cap:g}")

    elif at is ActionType.SCALE_NODE_POOL:
        if s.target_node_count is not None and s.target_node_count < 1:
            v.append("node pool cannot be scaled below 1 node")

    elif at is ActionType.DELETE_PVC:
        v.append("PVC deletion destroys stateful data; never automatic")

    return GuardrailResult(allowed=not v, violations=v)
