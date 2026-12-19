"""Decision rules (CLAUDE.md Step 13). Pure functions of a Snapshot; no I/O.

* unschedulable-at-max - pods unschedulable > 2 min for lack of resources and a managed pool that could
  take them is at its autoscaler max -> max + 2 (the succeeded action is notified)
* high-utilization     - pool requests > 80% of allocatable (CPU or memory) for 10 min and the pool at
  (or one node from) its max -> max + 2
* low-utilization      - CPU and memory < 30% for 30 min, nodes > min, max above the baseline
  -> max - 2, never below the baseline (Terraform's max) or the current node count
* node-notready        - node NotReady > 5 min, any pool -> cordon + drain (the autoscaler replaces it)
* kubernetes-n-minus-2 - cluster minor <= N-2 (N: newest officially supported minor) -> upgrade to the
  next minor, approval required

A new max above 15 nodes needs approval: the guardrail (``target_node_count``) turns the action into an
approval request, executed by this agent once a human approves it in the ops portal.
Pools in the middle of an ARM operation (provisioning state other than Succeeded) are left alone.
"""

from __future__ import annotations

from agent_shared.loop import Decision, node_ref
from shared_contracts.actions import ActionType
from shared_contracts.events import ResourceRef, Severity

from .config import Config
from .observe import PoolView, Snapshot


def pool_ref(pool: str) -> ResourceRef:
    return ResourceRef(kind="AgentPool", name=pool, api_version="containerservice.azure.com/v1")


def cluster_ref(cluster: str) -> ResourceRef:
    return ResourceRef(kind="ManagedCluster", name=cluster, api_version="containerservice.azure.com/v1")


def _pct(v: float | None) -> str:
    return "n/a" if v is None else f"{v:.0%}"


class RuleEngine:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg

    def evaluate(self, snap: Snapshot) -> list[Decision]:
        out: list[Decision] = []
        for p in snap.pools:
            if p.managed and p.info.autoscaling and p.info.provisioning_state in (None, "Succeeded"):
                d = self._unschedulable(p, snap) or self._high(p) or self._low(p)
                if d:
                    out.append(d)
        out.extend(self._not_ready(snap))
        v = self._version(snap)
        if v:
            out.append(v)
        return out

    # ------------------------------------------------------------ helpers
    def _metrics(self, p: PoolView) -> dict[str, object]:
        i = p.info
        return {
            "pool": i.name,
            "nodes": i.count,
            "ready_nodes": p.ready_nodes,
            "min_count": i.min_count,
            "max_count": i.max_count,
            "vm_size": i.vm_size,
            **{f"{r}_min_{self.cfg.high_window}": v for r, v in p.high.items()},
            **{f"{r}_max_{self.cfg.low_window}": v for r, v in p.low.items()},
        }

    def _scale(self, p: PoolView, rule: str, new_max: int, why: str, metrics: dict[str, object]) -> Decision:
        return Decision(
            rule=rule,
            kind="action",
            target=pool_ref(p.name),
            action=ActionType.SCALE_NODE_POOL,
            params={"node_pool": p.name, "max_count": new_max, "min_count": None},
            reasoning=why,
            severity=Severity.MEDIUM,
            confidence=0.9,
            metrics={**metrics, "new_max_count": new_max},
        )

    # -------------------------------------------------------------- rules
    def _unschedulable(self, p: PoolView, snap: Snapshot) -> Decision | None:
        if not p.info.at_max:
            return None  # the autoscaler can still add nodes on its own
        stuck = [
            x for x in snap.pending if x.age_seconds >= self.cfg.unschedulable_seconds and p.name in x.candidate_pools
        ]
        if not stuck:
            return None
        # another candidate pool with headroom: the autoscaler can place them there
        others = [snap.pool(n) for x in stuck for n in x.candidate_pools if n != p.name]
        if any(o is not None and o.info.autoscaling and not o.info.at_max for o in others):
            return None
        new_max = (p.info.max_count or p.info.count) + self.cfg.max_step
        names = ", ".join(f"{x.namespace}/{x.name}" for x in stuck[:5]) + (" ..." if len(stuck) > 5 else "")
        return self._scale(
            p,
            "unschedulable-at-max",
            new_max,
            f"{len(stuck)} pod(s) unschedulable for lack of resources ({names}) and pool {p.name} is at its "
            f"autoscaler max ({p.info.count}/{p.info.max_count}): raising max to {new_max}",
            {**self._metrics(p), "unschedulable_pods": len(stuck)},
        )

    def _high(self, p: PoolView) -> Decision | None:
        th = self.cfg.high_utilization
        hot = {r: v for r, v in p.high.items() if v >= th}
        max_count = p.info.max_count or p.info.count
        if not hot or p.info.count < max_count - self.cfg.near_max_nodes:
            return None
        new_max = max_count + self.cfg.max_step
        detail = ", ".join(f"{r} {_pct(v)}" for r, v in hot.items())
        return self._scale(
            p,
            "high-utilization",
            new_max,
            f"pool {p.name} requests above {th:.0%} of allocatable for {self.cfg.high_window} ({detail}) with "
            f"{p.info.count}/{max_count} nodes: raising autoscaler max to {new_max}",
            self._metrics(p),
        )

    def _low(self, p: PoolView) -> Decision | None:
        th, i = self.cfg.low_utilization, p.info
        if set(p.low) != {"cpu", "memory"} or any(v >= th for v in p.low.values()) or p.low_coverage < 0.9:
            return None
        if i.min_count is None or i.max_count is None or i.count <= i.min_count:
            return None
        baseline = self.cfg.pool_baseline_max.get(p.name, i.max_count)
        new_max = max(baseline, i.count, i.max_count - self.cfg.max_step, i.min_count)
        if new_max >= i.max_count:
            return None
        return self._scale(
            p,
            "low-utilization",
            new_max,
            f"pool {p.name} requests below {th:.0%} of allocatable for {self.cfg.low_window} "
            f"(cpu {_pct(p.low.get('cpu'))}, memory {_pct(p.low.get('memory'))}) with {i.count} nodes "
            f"(min {i.min_count}): lowering autoscaler max {i.max_count} -> {new_max}",
            self._metrics(p),
        )

    def _not_ready(self, snap: Snapshot) -> list[Decision]:
        out = []
        for n in snap.not_ready:
            if n.not_ready_seconds < self.cfg.notready_seconds:
                continue
            if n.cordoned and n.evictable_pods == 0:
                continue  # drained already: the autoscaler / AKS auto-repair replaces it
            out.append(
                Decision(
                    rule="node-notready",
                    kind="action",
                    target=node_ref(n.name),
                    action=ActionType.DRAIN_NODE,
                    params={"grace_period": self.cfg.drain_grace_seconds},
                    severity=Severity.HIGH,
                    reasoning=f"node {n.name} (pool {n.pool}) NotReady for {n.not_ready_seconds / 60:.0f} min: "
                    f"cordon and drain {n.evictable_pods} pod(s) so they reschedule; the autoscaler replaces the node",
                    metrics={"pool": n.pool, "not_ready_seconds": round(n.not_ready_seconds), "pods": n.evictable_pods},
                )
            )
        return out

    def _version(self, snap: Snapshot) -> Decision | None:
        v = snap.versions
        if not snap.versions_checked or v is None or v.behind < 2:
            return None
        cur = f"{v.cluster_minor[0]}.{v.cluster_minor[1]}"
        latest = f"{v.latest_minor[0]}.{v.latest_minor[1]}"
        metrics = {"current": snap.cluster.kubernetes_version, "latest_minor": latest, "minors_behind": v.behind}
        target = cluster_ref(snap.cluster.name)
        if v.next_version is None:
            return Decision(
                rule="kubernetes-n-minus-2",
                kind="escalation",
                target=target,
                severity=Severity.HIGH,
                reasoning=f"cluster runs Kubernetes {cur}, {v.behind} minors behind {latest}, and AKS offers no "
                "upgrade to the next minor: plan the upgrade by hand",
                metrics=metrics,
            )
        return Decision(
            rule="kubernetes-n-minus-2",
            kind="action",
            target=target,
            action=ActionType.UPGRADE_CLUSTER,
            params={"kubernetes_version": v.next_version},
            severity=Severity.HIGH,
            requires_approval=True,
            reasoning=f"cluster runs Kubernetes {snap.cluster.kubernetes_version}, {v.behind} minors behind the "
            f"newest supported {latest} (N-2 or older): upgrade control plane and node pools to {v.next_version}",
            metrics=metrics,
        )
