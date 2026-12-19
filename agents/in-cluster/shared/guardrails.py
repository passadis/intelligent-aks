"""In-cluster guardrail evaluation: combines the shared-contract checks into one verdict.

Order of checks for an action on a target:
    1. supported action type
    2. protected resource (``agents.io/protected=true``) for anything disruptive/mutating
    3. cooldown per (resource, action)
    4. blast radius against a live ``CurrentState`` snapshot
    5. approval policy -> ``requires_approval`` (not a block; the caller escalates instead)
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from kubernetes.utils import parse_quantity

from shared_contracts.actions import ActionCategory, ActionType, category_of, to_action_type
from shared_contracts.events import ResourceRef, Severity
from shared_contracts.guardrails import (  # re-exported for agents
    DEFAULT_COOLDOWN_TRACKER,
    CooldownTracker,
    CurrentState,
    GuardrailResult,
    blast_radius_check,
    cooldown_check,
    get_annotations,
    is_protected,
    last_action_at,
    max_replicas,
    min_replicas,
    record_action,
    requires_approval,
)

__all__ = [
    "DEFAULT_COOLDOWNS",
    "CooldownTracker",
    "CurrentState",
    "GuardrailResult",
    "GuardrailVerdict",
    "Guardrails",
    "blast_radius_check",
    "cooldown_check",
    "deployment_state",
    "get_annotations",
    "is_protected",
    "last_action_at",
    "max_replicas",
    "min_replicas",
    "node_state",
    "record_action",
    "requires_approval",
]

# seconds between two identical actions on the same resource
DEFAULT_COOLDOWNS: dict[ActionType, int] = {
    ActionType.RESTART_POD: 300,
    ActionType.SCALE_DEPLOYMENT: 180,
    ActionType.ADJUST_HPA: 300,
    ActionType.PATCH_RESOURCES: 900,
    ActionType.ROLLBACK_DEPLOYMENT: 600,
    ActionType.CORDON_NODE: 600,
    ActionType.UNCORDON_NODE: 600,
    ActionType.DRAIN_NODE: 900,
    ActionType.CLEANUP_NODE: 1800,
    ActionType.BLOCK_DEPLOYMENTS: 60,
}


@dataclass
class GuardrailVerdict:
    allowed: bool
    requires_approval: bool = False
    violations: list[str] = field(default_factory=list)

    def __bool__(self) -> bool:
        return self.allowed and not self.requires_approval


class Guardrails:
    def __init__(
        self,
        tracker: CooldownTracker | None = None,
        cooldowns: Mapping[ActionType, int] | None = None,
    ) -> None:
        self.tracker = tracker or DEFAULT_COOLDOWN_TRACKER
        self.cooldowns = dict(DEFAULT_COOLDOWNS)
        if cooldowns:
            self.cooldowns.update(cooldowns)
        scale = float(os.environ.get("AGENT_COOLDOWN_SCALE", "1"))  # e.g. 0.1 for integration tests
        self.cooldowns = {k: int(v * scale) for k, v in self.cooldowns.items()}

    def evaluate(
        self,
        action: ActionType | str,
        target: ResourceRef,
        obj: Any = None,
        state: CurrentState | Mapping[str, Any] | None = None,
        severity: Severity | str = Severity.INFO,
        context: Mapping[str, Any] | None = None,
        protect_objects: tuple[Any, ...] = (),
    ) -> GuardrailVerdict:
        """``obj`` is the live target; ``protect_objects`` are owners (e.g. the Deployment of a pod)
        whose ``agents.io/protected`` annotation also applies."""
        at = to_action_type(action)
        if at is None:
            return GuardrailVerdict(False, True, [f"unsupported action '{action}'"])
        violations: list[str] = []

        if category_of(at) is not ActionCategory.OBSERVE:
            for o in (obj, *protect_objects):
                if o is not None and is_protected(o):
                    violations.append(f"{target} is protected (agents.io/protected=true)")
                    break

        cd = self.cooldowns.get(at, 0)
        if cd and obj is not None:
            # hydrate the tracker from the annotation (survives agent restarts) so the quiet
            # in_cooldown() pre-check, which has no live object, sees it too
            seen = last_action_at(obj, at)
            if seen is not None and seen > (self.tracker.last(target, at) or 0):
                self.tracker.record(target, at, at=seen)
        if cd and not cooldown_check(target, at, cd, tracker=self.tracker, source=obj):
            violations.append(f"{at} on {target} is in cooldown ({cd}s)")

        if state is not None:
            violations.extend(blast_radius_check(at, state).violations)

        return GuardrailVerdict(
            allowed=not violations,
            requires_approval=requires_approval(at, severity, context),
            violations=violations,
        )

    def in_cooldown(self, action: ActionType | str, target: ResourceRef, obj: Any = None) -> bool:
        """Quiet pre-check so agents can skip a decision instead of producing a blocked action."""
        at = to_action_type(action)
        cd = self.cooldowns.get(at, 0) if at else 0
        return bool(cd) and not cooldown_check(target, at, cd, tracker=self.tracker, source=obj)

    def record(self, action: ActionType | str, target: ResourceRef) -> None:
        record_action(target, action, tracker=self.tracker)


# ---------------------------------------------------------------------------
# state builders (from kubernetes-client models)
# ---------------------------------------------------------------------------
def _node_schedulable(node: Any) -> bool:
    if node.spec and node.spec.unschedulable:
        return False
    return any(c.type == "Ready" and c.status == "True" for c in (node.status.conditions or []))


def node_state(nodes: list[Any], target_node: str | None = None, pool_label: str | None = None) -> CurrentState:
    """Blast-radius facts for cordon/drain. With ``pool_label``, counts only the target's pool."""
    target = next((n for n in nodes if n.metadata.name == target_node), None)
    if pool_label and target is not None:
        pool = (target.metadata.labels or {}).get(pool_label)
        nodes = [n for n in nodes if (n.metadata.labels or {}).get(pool_label) == pool]
    max_mem = max((float(parse_quantity(n.status.allocatable.get("memory", "0"))) for n in nodes), default=0)
    max_cpu = max((float(parse_quantity(n.status.allocatable.get("cpu", "0"))) for n in nodes), default=0)
    return CurrentState(
        total_nodes=len(nodes),
        schedulable_nodes=sum(_node_schedulable(n) for n in nodes),
        cordoned_nodes=sum(bool(n.spec and n.spec.unschedulable) for n in nodes),
        target_node_schedulable=_node_schedulable(target) if target is not None else None,
        max_node_allocatable_memory=max_mem or None,
        max_node_allocatable_cpu=(max_cpu * 1000) or None,
    )


def deployment_state(deployment: Any, hpa: Any = None, **extra: Any) -> CurrentState:
    st = deployment.status
    return CurrentState(
        desired_replicas=deployment.spec.replicas,
        ready_replicas=(st.ready_replicas or 0) if st else 0,
        min_replicas=min_replicas(deployment),
        max_replicas=max_replicas(deployment),
        hpa_managed=hpa is not None,
        **extra,
    )
