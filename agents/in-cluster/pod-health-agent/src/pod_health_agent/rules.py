"""Decision rules (CLAUDE.md Step 8). Pure: Snapshot + remembered state -> Decisions.

| rule id                        | when                                           | decision                         |
|--------------------------------|------------------------------------------------|--------------------------------|
| crashloop-escalate             | CrashLoopBackOff, restarts > 10                | escalate human (approval)        |
| crashloop-restart              | CrashLoopBackOff, restarts > 5, same error     | restart_pod                      |
| crashloop-restart-budget       | ...but the workload was restarted N times/hour | escalate human (approval)        |
| crashloop-varied-errors        | CrashLoopBackOff, restarts > 5, errors differ  | escalate orchestrator            |
| observe-crashloop-oom          | CrashLoopBackOff, restarts > 5, OOMKilled      | observation (oom-* rules act)    |
| oom-increase-memory            | OOMKilled, below max memory                    | patch_resources (+25% memory)    |
| oom-at-max                     | OOMKilled, already at agents.io/max-memory     | escalate human (approval)        |
| oom-unmanaged-owner            | OOMKilled, owner is not a Deployment           | escalate human (approval)        |
| pending-insufficient-resources | Pending > 2 min, scheduler says Insufficient ... | scaling request -> scaling agent |
| pending-no-fit                 | Pending > 5 min, unschedulable                 | escalate -> node pool agent      |
| node-memory-pressure           | MemoryPressure                                 | cordon_node + alert              |
| node-disk-pressure             | DiskPressure                                   | cordon_node + cleanup_node       |
| node-pid-pressure              | PIDPressure                                    | alert                            |
| (observations)                 | restarts > 3 in 15m, readiness failing, ...    | ObservationEvent only            |
"""

from __future__ import annotations

import math
import time
from collections import defaultdict, deque
from collections.abc import Callable
from typing import Any

from kubernetes.utils import parse_quantity

from agent_shared.loop import Decision, deployment_ref, node_ref, pod_ref
from shared_contracts.actions import ActionType
from shared_contracts.events import Severity

from .config import Config
from .observe import CrashLoop, NodePressure, OOMKill, PendingPod, Snapshot

MI = 1024 * 1024


def _bytes(q: str | None) -> float | None:
    return float(parse_quantity(q)) if q else None


def _mi(value: float) -> str:
    return f"{math.ceil(value / MI)}Mi"


class RuleState:
    """What the rules remember between loops (in memory; a restart only resets budgets)."""

    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self.clock = clock
        self.error_signatures: dict[str, set[tuple[str | None, int | None]]] = defaultdict(set)
        self.owner_restarts: dict[str, deque[float]] = defaultdict(deque)

    def record_owner_restart(self, owner_key: str) -> None:
        self.owner_restarts[owner_key].append(self.clock())

    def owner_restarts_last_hour(self, owner_key: str) -> int:
        q, cutoff = self.owner_restarts[owner_key], self.clock() - 3600
        while q and q[0] < cutoff:
            q.popleft()
        return len(q)

    def forget_missing(self, live_container_keys: set[str]) -> None:
        for k in list(self.error_signatures):
            if k not in live_container_keys:
                del self.error_signatures[k]


def owner_key(namespace: str, kind: str | None, name: str | None) -> str:
    return f"{kind or 'Pod'}/{namespace}/{name}"


class RuleEngine:
    def __init__(self, cfg: Config, state: RuleState | None = None) -> None:
        self.cfg = cfg
        self.state = state or RuleState()

    def evaluate(self, snap: Snapshot) -> list[Decision]:
        self.state.forget_missing({c.ref.key for c in snap.crashloops})
        out: list[Decision] = []
        for c in snap.crashloops:
            out.append(self._crashloop(c))
        for o in snap.ooms:
            out.append(self._oom(o))
        for p in snap.pending:
            d = self._pending(p)
            if d:
                out.append(d)
        for n in snap.node_pressure:
            out.extend(self._node(n))
        for h in snap.high_restarts:
            out.append(
                Decision(
                    rule="observe-high-restarts",
                    kind="observation",
                    target=pod_ref(h.ref.namespace, h.ref.pod),
                    reasoning=f"{h.ref.container} restarted {h.restarts_in_window:.0f}x in {self.cfg.restart_window}",
                    observation_type="HighRestarts",
                    metrics={"container": h.ref.container, "restarts_in_window": h.restarts_in_window},
                )
            )
        for nr in snap.not_ready:
            out.append(
                Decision(
                    rule="observe-readiness",
                    kind="observation",
                    target=pod_ref(nr.namespace, nr.pod),
                    reasoning="running pod is failing its readiness probe",
                    severity=Severity.LOW,
                    observation_type="ReadinessFailing",
                )
            )
        return out

    # ------------------------------------------------------------- crashloop
    def _crashloop(self, c: CrashLoop) -> Decision:
        target = pod_ref(c.ref.namespace, c.ref.pod)
        sigs = self.state.error_signatures[c.ref.key]
        if c.last_reason is not None or c.exit_code is not None:
            sigs.add((c.last_reason, c.exit_code))
        metrics = {
            "container": c.ref.container,
            "restarts": c.restarts,
            "last_reason": c.last_reason,
            "exit_code": c.exit_code,
            "owner": f"{c.owner_kind}/{c.owner_name}" if c.owner_kind else None,
        }
        okey = owner_key(c.ref.namespace, c.owner_kind, c.owner_name or c.ref.pod)

        if c.restarts > self.cfg.crashloop_escalate_threshold:
            return Decision(
                rule="crashloop-escalate",
                kind="escalation",
                target=target,
                severity=Severity.HIGH,
                reasoning=f"{c.ref.container} in CrashLoopBackOff with {c.restarts} restarts "
                f"(> {self.cfg.crashloop_escalate_threshold}); restarting will not fix it",
                requires_approval=True,
                metrics=metrics,
            )
        if c.restarts > self.cfg.crashloop_restart_threshold and c.last_reason == "OOMKilled":
            # A restart does not help an OOM loop; the oom-* rules resize the workload (or escalate).
            return Decision(
                rule="observe-crashloop-oom",
                kind="observation",
                target=target,
                reasoning=f"{c.ref.container} crash-loops on OOMKilled ({c.restarts} restarts); left to the oom rules",
                observation_type="CrashLoopBackOff",
                metrics=metrics,
            )
        if c.restarts > self.cfg.crashloop_restart_threshold:
            if len(sigs) > 1:
                return Decision(
                    rule="crashloop-varied-errors",
                    kind="escalation",
                    target=target,
                    severity=Severity.MEDIUM,
                    escalate_to="orchestrator-agent",
                    reasoning=f"{c.ref.container} crash-loops with differing errors {sorted(map(str, sigs))}; "
                    "no rule applies",
                    metrics=metrics,
                )
            if self.state.owner_restarts_last_hour(okey) >= self.cfg.max_restarts_per_owner_per_hour:
                return Decision(
                    rule="crashloop-restart-budget",
                    kind="escalation",
                    target=target,
                    severity=Severity.HIGH,
                    requires_approval=True,
                    reasoning=f"{okey} already restarted {self.cfg.max_restarts_per_owner_per_hour}x in the last "
                    "hour and keeps crash-looping",
                    metrics=metrics,
                )
            return Decision(
                rule="crashloop-restart",
                kind="action",
                action=ActionType.RESTART_POD,
                target=target,
                severity=Severity.MEDIUM,
                reasoning=f"{c.ref.container} in CrashLoopBackOff, {c.restarts} restarts with the same error "
                f"({c.last_reason}, exit {c.exit_code})",
                params={"owner_key": okey},
                metrics=metrics,
            )
        return Decision(
            rule="observe-crashloop",
            kind="observation",
            target=target,
            reasoning=f"{c.ref.container} in CrashLoopBackOff ({c.restarts} restarts)",
            observation_type="CrashLoopBackOff",
            metrics=metrics,
        )

    # ------------------------------------------------------------------- OOM
    def _oom(self, o: OOMKill) -> Decision:
        metrics = {
            "container": o.ref.container,
            "mem_request": o.mem_request,
            "mem_limit": o.mem_limit,
            "max_memory": o.max_memory,
            "owner": f"{o.owner_kind}/{o.owner_name}" if o.owner_kind else None,
        }
        if o.owner_kind != "Deployment" or not o.owner_name:
            return Decision(
                rule="oom-unmanaged-owner",
                kind="escalation",
                target=pod_ref(o.ref.namespace, o.ref.pod),
                severity=Severity.HIGH,
                requires_approval=True,
                reasoning=f"{o.ref.container} OOMKilled but its owner ({o.owner_kind}) is not a Deployment the agent "
                "may patch",
                metrics=metrics,
            )
        target = deployment_ref(o.ref.namespace, o.owner_name)
        req, lim, cap = _bytes(o.mem_request), _bytes(o.mem_limit), _bytes(o.max_memory)
        effective = lim or req  # the limit is what the kernel enforces
        if effective is None or cap is None:
            return Decision(
                rule="oom-no-memory-settings",
                kind="escalation",
                target=target,
                severity=Severity.HIGH,
                requires_approval=True,
                reasoning=f"{o.ref.container} OOMKilled without memory request/limit; needs sizing by a human",
                metrics=metrics,
            )
        if effective >= cap:
            return Decision(
                rule="oom-at-max",
                kind="escalation",
                target=target,
                severity=Severity.HIGH,
                requires_approval=True,
                reasoning=f"{o.ref.container} OOMKilled at {_mi(effective)}, already at the max "
                f"({o.max_memory}, annotation agents.io/max-memory)",
                metrics=metrics,
            )
        factor = 1 + self.cfg.oom_memory_increase_pct / 100
        new_req = min(req * factor, cap) if req else None
        new_lim = min(lim * factor, cap) if lim else None
        if new_req and new_lim and new_req > new_lim:
            new_req = new_lim
        params: dict[str, Any] = {"container": o.ref.container}
        if new_req:
            params["mem_request"] = _mi(new_req)
        if new_lim:
            params["mem_limit"] = _mi(new_lim)
        return Decision(
            rule="oom-increase-memory",
            kind="action",
            action=ActionType.PATCH_RESOURCES,
            target=target,
            severity=Severity.MEDIUM,
            reasoning=f"{o.ref.container} OOMKilled; memory +{self.cfg.oom_memory_increase_pct:.0f}% "
            f"(request {o.mem_request}->{params.get('mem_request')}, limit {o.mem_limit}->{params.get('mem_limit')})",
            params=params,
            metrics=metrics,
        )

    # --------------------------------------------------------------- pending
    def _pending(self, p: PendingPod) -> Decision | None:
        target = pod_ref(p.namespace, p.pod)
        metrics = {"age_seconds": round(p.age_seconds), "scheduler_message": p.message[:300]}
        if p.age_seconds >= self.cfg.pending_escalate_seconds and p.unschedulable:
            return Decision(
                rule="pending-no-fit",
                kind="escalation",
                target=target,
                severity=Severity.HIGH,
                escalate_to="node-pool-agent",
                reasoning=f"pod Pending {p.age_seconds / 60:.0f} min and no node fits: {p.message[:200]}",
                metrics=metrics,
            )
        if p.age_seconds >= self.cfg.pending_scale_seconds and p.insufficient_resources:
            return Decision(
                rule="pending-insufficient-resources",
                kind="escalation",
                target=target,
                severity=Severity.MEDIUM,
                escalate_to="scaling-agent",
                reasoning=f"pod Pending {p.age_seconds / 60:.0f} min on insufficient resources: {p.message[:200]}",
                metrics=metrics,
            )
        if p.age_seconds >= self.cfg.pending_scale_seconds:
            return Decision(
                rule="observe-pending",
                kind="observation",
                target=target,
                reasoning=f"pod Pending {p.age_seconds / 60:.0f} min",
                observation_type="PodPending",
                metrics=metrics,
            )
        return None

    # ----------------------------------------------------------------- nodes
    def _node(self, n: NodePressure) -> list[Decision]:
        target = node_ref(n.node)
        metrics = {"conditions": ",".join(n.conditions), "cordoned": n.cordoned}
        out: list[Decision] = []
        if "MemoryPressure" in n.conditions or "DiskPressure" in n.conditions:
            rule = "node-memory-pressure" if "MemoryPressure" in n.conditions else "node-disk-pressure"
            if not n.cordoned:
                out.append(
                    Decision(
                        rule=rule,
                        kind="action",
                        action=ActionType.CORDON_NODE,
                        target=target,
                        severity=Severity.HIGH,
                        reasoning=f"node reports {', '.join(n.conditions)}; stop scheduling new pods onto it",
                        metrics=metrics,
                    )
                )
            out.append(
                Decision(
                    rule=f"{rule}-alert",
                    kind="escalation",
                    target=target,
                    severity=Severity.HIGH,
                    reasoning=f"node {n.node} under {', '.join(n.conditions)}",
                    metrics=metrics,
                )
            )
        if "DiskPressure" in n.conditions:
            out.append(
                Decision(
                    rule="node-disk-pressure-cleanup",
                    kind="action",
                    action=ActionType.CLEANUP_NODE,
                    target=target,
                    severity=Severity.HIGH,
                    reasoning="DiskPressure: delete finished pods to reclaim disk (images are reclaimed by kubelet GC "
                    "and the AKS Image Cleaner)",
                    metrics=metrics,
                )
            )
        if "PIDPressure" in n.conditions:
            out.append(
                Decision(
                    rule="node-pid-pressure-alert",
                    kind="escalation",
                    target=target,
                    severity=Severity.HIGH,
                    reasoning=f"node {n.node} under PIDPressure",
                    metrics=metrics,
                )
            )
        return out
