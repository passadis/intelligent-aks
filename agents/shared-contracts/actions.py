"""The action vocabulary every agent (and, from Phase 4, the LLM) must use.

Anything not in ``ACTION_CATALOG`` is not supported and must be rejected.
Each action has a category that drives approval policy (CLAUDE.md core principles):

* OBSERVE          - no change to workloads (events, notifications)
* NON_DESTRUCTIVE  - autonomous: scaling, resource adjustments, rollbacks
* DISRUPTIVE       - autonomous but blast-radius checked: pod restarts, cordon/drain
* MAJOR            - always requires human approval
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from .events import ActionOutcome, ResourceRef


class ActionType(StrEnum):
    # in-cluster
    RESTART_POD = "restart_pod"
    SCALE_DEPLOYMENT = "scale_deployment"
    ADJUST_HPA = "adjust_hpa"
    PATCH_RESOURCES = "patch_resources"
    ROLLBACK_DEPLOYMENT = "rollback_deployment"
    CORDON_NODE = "cordon_node"
    UNCORDON_NODE = "uncordon_node"
    DRAIN_NODE = "drain_node"
    CLEANUP_NODE = "cleanup_node"
    CREATE_EVENT = "create_event"
    RENEW_CERTIFICATE = "renew_certificate"
    BLOCK_DEPLOYMENTS = "block_deployments"
    UNBLOCK_DEPLOYMENTS = "unblock_deployments"
    # Azure / out-of-cluster
    SCALE_NODE_POOL = "scale_node_pool"
    UPGRADE_CLUSTER = "upgrade_cluster"
    # always human-approved
    CHANGE_NETWORK_POLICY = "change_network_policy"
    DELETE_PVC = "delete_pvc"
    # communication
    NOTIFY = "notify"
    ESCALATE = "escalate"


class ActionCategory(StrEnum):
    OBSERVE = "observe"
    NON_DESTRUCTIVE = "non_destructive"
    DISRUPTIVE = "disruptive"
    MAJOR = "major"


@dataclass(frozen=True, slots=True)
class ActionSpec:
    action_type: ActionType
    category: ActionCategory
    reversible: bool
    scope: str  # "kubernetes" | "azure" | "notification"
    description: str
    parameters: tuple[str, ...] = ()


_C = ActionCategory
ACTION_CATALOG: dict[ActionType, ActionSpec] = {
    spec.action_type: spec
    for spec in (
        ActionSpec(
            ActionType.RESTART_POD,
            _C.DISRUPTIVE,
            True,
            "kubernetes",
            "Delete a controller-owned pod so it is recreated.",
            ("namespace", "pod_name"),
        ),
        ActionSpec(
            ActionType.SCALE_DEPLOYMENT,
            _C.NON_DESTRUCTIVE,
            True,
            "kubernetes",
            "Set replicas of a Deployment that has no HPA.",
            ("namespace", "deployment", "replicas"),
        ),
        ActionSpec(
            ActionType.ADJUST_HPA,
            _C.NON_DESTRUCTIVE,
            True,
            "kubernetes",
            "Change minReplicas/maxReplicas of the HPA that targets a Deployment.",
            ("namespace", "deployment", "min_replicas", "max_replicas"),
        ),
        ActionSpec(
            ActionType.PATCH_RESOURCES,
            _C.NON_DESTRUCTIVE,
            True,
            "kubernetes",
            "Change container CPU/memory requests and limits (triggers a rollout).",
            ("namespace", "deployment", "container", "cpu_request", "mem_request", "cpu_limit", "mem_limit"),
        ),
        ActionSpec(
            ActionType.ROLLBACK_DEPLOYMENT,
            _C.NON_DESTRUCTIVE,
            True,
            "kubernetes",
            "Roll a Deployment back to a previous ReplicaSet revision.",
            ("namespace", "deployment", "revision"),
        ),
        ActionSpec(
            ActionType.CORDON_NODE, _C.DISRUPTIVE, True, "kubernetes", "Mark a node unschedulable.", ("node_name",)
        ),
        ActionSpec(
            ActionType.UNCORDON_NODE,
            _C.NON_DESTRUCTIVE,
            True,
            "kubernetes",
            "Mark a node schedulable again.",
            ("node_name",),
        ),
        ActionSpec(
            ActionType.DRAIN_NODE,
            _C.DISRUPTIVE,
            False,
            "kubernetes",
            "Cordon a node and evict its pods (PDB-aware).",
            ("node_name", "grace_period"),
        ),
        ActionSpec(
            ActionType.CLEANUP_NODE,
            _C.NON_DESTRUCTIVE,
            False,
            "kubernetes",
            "Delete finished (Succeeded/Failed) pods on a node to reclaim disk (DiskPressure).",
            ("node_name",),
        ),
        ActionSpec(
            ActionType.CREATE_EVENT,
            _C.OBSERVE,
            True,
            "kubernetes",
            "Record a Kubernetes Event on a resource.",
            ("namespace", "regarding", "message", "type", "reason"),
        ),
        ActionSpec(
            ActionType.RENEW_CERTIFICATE,
            _C.NON_DESTRUCTIVE,
            True,
            "kubernetes",
            "Ask cert-manager to re-issue a Certificate.",
            ("namespace", "certificate"),
        ),
        ActionSpec(
            ActionType.BLOCK_DEPLOYMENTS,
            _C.NON_DESTRUCTIVE,
            True,
            "kubernetes",
            "Block further rollouts of a Deployment until a human approves.",
            ("namespace", "deployment"),
        ),
        ActionSpec(
            ActionType.UNBLOCK_DEPLOYMENTS,
            _C.NON_DESTRUCTIVE,
            True,
            "kubernetes",
            "Allow rollouts of a blocked Deployment again (always human-approved).",
            ("namespace", "deployment"),
        ),
        ActionSpec(
            ActionType.SCALE_NODE_POOL,
            _C.NON_DESTRUCTIVE,
            True,
            "azure",
            "Change a node pool's autoscaler min/max (approval above the node threshold).",
            ("node_pool", "min_count", "max_count"),
        ),
        ActionSpec(
            ActionType.UPGRADE_CLUSTER,
            _C.MAJOR,
            False,
            "azure",
            "Upgrade the AKS control plane / node pools.",
            ("kubernetes_version",),
        ),
        ActionSpec(
            ActionType.CHANGE_NETWORK_POLICY,
            _C.MAJOR,
            True,
            "kubernetes",
            "Create/modify/delete a NetworkPolicy.",
            ("namespace", "network_policy"),
        ),
        ActionSpec(
            ActionType.DELETE_PVC,
            _C.MAJOR,
            False,
            "kubernetes",
            "Delete a PersistentVolumeClaim (stateful data!).",
            ("namespace", "pvc"),
        ),
        ActionSpec(
            ActionType.NOTIFY, _C.OBSERVE, True, "notification", "Send a Slack/Teams notification.", ("message",)
        ),
        ActionSpec(
            ActionType.ESCALATE,
            _C.OBSERVE,
            True,
            "notification",
            "Hand the problem to another agent or a human.",
            ("escalate_to", "recommendation"),
        ),
    )
}

MAJOR_ACTIONS: frozenset[ActionType] = frozenset(
    a for a, s in ACTION_CATALOG.items() if s.category is ActionCategory.MAJOR
)
DISRUPTIVE_ACTIONS: frozenset[ActionType] = frozenset(
    a for a, s in ACTION_CATALOG.items() if s.category is ActionCategory.DISRUPTIVE
)
# Not major alterations, but only a human may take them (e.g. lifting a block an agent set).
ALWAYS_APPROVED_ACTIONS: frozenset[ActionType] = frozenset({ActionType.UNBLOCK_DEPLOYMENTS})


def to_action_type(action: ActionType | str) -> ActionType | None:
    """Normalize to ActionType; None if the action is not supported."""
    if isinstance(action, ActionType):
        return action
    try:
        return ActionType(str(action).strip().lower())
    except ValueError:
        return None


def is_supported(action: ActionType | str) -> bool:
    return to_action_type(action) is not None


def category_of(action: ActionType | str) -> ActionCategory | None:
    at = to_action_type(action)
    return ACTION_CATALOG[at].category if at else None


def supported_actions(scope: str | None = None) -> list[dict[str, Any]]:
    """Machine-readable catalog (used e.g. in the Phase 4 LLM prompt)."""
    return [
        {
            "action_type": s.action_type.value,
            "category": s.category.value,
            "reversible": s.reversible,
            "scope": s.scope,
            "description": s.description,
            "parameters": list(s.parameters),
        }
        for s in ACTION_CATALOG.values()
        if scope is None or s.scope == scope
    ]


class ActionResult(BaseModel):
    """Return value of every action: ``{success, details, rollback_info}`` plus audit fields."""

    model_config = ConfigDict(extra="forbid")

    success: bool
    details: dict[str, Any] | str = Field(default_factory=dict)
    rollback_info: dict[str, Any] | None = None
    action_type: str
    target: ResourceRef | None = None
    outcome: ActionOutcome
    requires_approval: bool = False
    guardrail_violations: list[str] = Field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return self.model_dump(mode="json")
