"""Azure actions on top of the shared ``ActionExecutor`` pipeline (guardrails -> ActionEvent -> K8s Event ->
result with rollback info). Kubernetes actions (cordon / drain) are inherited unchanged.

* ``scale_node_pool``: change a pool's cluster autoscaler range. Guardrails: a new max above
  ``NODE_POOL_APPROVAL_THRESHOLD`` (15) needs approval; never below 1 node; 30 min cooldown per pool.
* ``upgrade_cluster``: start an AKS upgrade (control plane + node pools). MAJOR: always approved by a human.

The K8s Event for an Azure resource goes to the ``default`` namespace, ``involvedObject`` naming the pool or
cluster (``kubectl get events -n default --field-selector involvedObject.kind=AgentPool``).
"""

from __future__ import annotations

from typing import Any

from agent_shared.actions import ActionError, ActionExecutor
from agent_shared.guardrails import Guardrails
from shared_contracts.actions import ActionResult, ActionType
from shared_contracts.events import Severity
from shared_contracts.guardrails import CurrentState

from .aks import AksClient
from .rules import cluster_ref, pool_ref

COOLDOWNS = {ActionType.SCALE_NODE_POOL: 1800, ActionType.UPGRADE_CLUSTER: 86400}


def node_pool_guardrails() -> Guardrails:
    return Guardrails(cooldowns=COOLDOWNS)


class AksExecutor(ActionExecutor):
    def __init__(self, agent_name: str, aks: AksClient, **kwargs: Any) -> None:
        super().__init__(agent_name, **kwargs)
        self.aks = aks

    def scale_node_pool(
        self,
        node_pool: str,
        max_count: int,
        min_count: int | None = None,
        reason: str = "",
        severity: Severity = Severity.INFO,
    ) -> ActionResult:
        pool = self.aks.get_pool(node_pool)
        target = pool_ref(node_pool)

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            lo = pool.min_count if min_count is None else min_count
            if lo is not None and max_count < lo:
                raise ActionError(f"max_count {max_count} < min_count {lo}")
            result = self.aks.set_autoscaler_range(node_pool, min_count, max_count)
            before = result["before"]
            return (
                {
                    "node_pool": node_pool,
                    "from_max_count": before["max_count"],
                    "to_max_count": max_count,
                    "min_count": result["min_count"],
                    "nodes": before["count"],
                    "provisioning_state": result["provisioning_state"],
                },
                {
                    "action": ActionType.SCALE_NODE_POOL.value,
                    "node_pool": node_pool,
                    "max_count": before["max_count"],
                    "min_count": before["min_count"],
                },
            )

        return self._run(
            ActionType.SCALE_NODE_POOL,
            target,
            execute,
            state=CurrentState(target_node_count=max_count, total_nodes=pool.count),
            context={"target_node_count": max_count},
            severity=severity,
            reason=reason,
        )

    def upgrade_cluster(
        self, kubernetes_version: str, reason: str = "", severity: Severity = Severity.HIGH
    ) -> ActionResult:
        target = cluster_ref(self.aks.cluster)

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            details = self.aks.start_upgrade(kubernetes_version)
            return details, {
                "reversible": False,
                "note": "AKS cannot downgrade Kubernetes; recover by redeploying from Terraform if needed",
                "from_version": details["from_version"],
            }

        return self._run(ActionType.UPGRADE_CLUSTER, target, execute, severity=severity, reason=reason)
