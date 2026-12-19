"""Decision rules (CLAUDE.md Step 9). Pure: Snapshot -> Decisions.

With an HPA the agent never sets replicas: it moves the HPA's minReplicas/maxReplicas
(``adjust_hpa``) and lets the HPA scale. Without one it scales the Deployment. Floors and ceilings
are the ``agents.io/min-replicas`` / ``agents.io/max-replicas`` annotations; the guardrails enforce
them again before anything runs.

| rule id                      | when                                             | decision                     |
|------------------------------|--------------------------------------------------|------------------------------|
| enforce-min-replicas         | replicas or HPA min below agents.io/min-replicas | scale / HPA min to the floor |
| hpa-flapping-stabilize       | HPA, > 4 replica changes in 10 min               | HPA min = current replicas   |
| cpu-high-scale-up            | CPU > 75% for 5 min, below max                   | +ceil(current*0.3)           |
| cpu-high-at-max              | CPU > 75% for 5 min, at max                      | escalate orchestrator        |
| request-spike-preemptive     | request rate > 3x baseline, below max            | +ceil(current*0.3)           |
| cpu-low-scale-down           | CPU < 25% for 15 min, above min                  | -1 (HPA: min -1, to floor)   |
| hpa-relax                    | agent-raised HPA min, 30 min old, CPU ok         | HPA min -1, to the floor     |
| capacity-request             | scale-up needs more pods than nodes fit          | request -> node pool agent   |
| memory-high-increase-request | working set > 85% of memory request              | request +15% (<= max)        |
| memory-high-at-max           | ... request already at agents.io/max-memory      | escalate human (approval)    |

Thresholds per ``agents.io/scaling-strategy`` (conservative/aggressive): see config.py.
"""

from __future__ import annotations

import math
import time
from collections.abc import Callable

from kubernetes.utils import parse_quantity

from agent_shared.loop import Decision, deployment_ref
from shared_contracts.actions import ActionType
from shared_contracts.events import Severity

from .config import Config, Strategy
from .observe import DeploymentView, Snapshot

MI = 1024 * 1024


def _mi(value: float) -> str:
    return f"{math.ceil(value / MI)}Mi"


def step(current: int, factor: float) -> int:
    return max(1, math.ceil(current * factor))


def _pct(x: float | None) -> str:
    return "n/a" if x is None else f"{x:.0%}"


class RuleEngine:
    def __init__(self, cfg: Config, clock: Callable[[], float] = time.time) -> None:
        self.cfg, self.clock = cfg, clock

    def evaluate(self, snap: Snapshot) -> list[Decision]:
        out: list[Decision] = []
        for v in snap.deployments:
            if v.managed and v.measured:
                out.extend(self._scaling(v))
                out.extend(self._memory(v))
        return out

    # ------------------------------------------------------------ scaling
    def _metrics(self, v: DeploymentView) -> dict[str, object]:
        return {
            "replicas": v.replicas,
            "min_replicas": v.min_replicas,
            "max_replicas": v.max_replicas,
            "strategy": v.strategy,
            "cpu_now": v.cpu_now,
            "cpu_min_high_window": v.cpu_min_high_window,
            "cpu_max_low_window": v.cpu_max_low_window,
            "replica_changes": v.replica_changes,
            "request_rate": v.request_rate,
            "request_baseline": v.request_baseline,
            "queue_depth": v.queue_depth,
            "hpa": v.hpa.name if v.hpa else None,
            "hpa_min": v.hpa.min_replicas if v.hpa else None,
            "hpa_max": v.hpa.max_replicas if v.hpa else None,
        }

    def _scaling(self, v: DeploymentView) -> list[Decision]:
        s = self.cfg.strategy(v.strategy)
        n, m = v.replicas, self._metrics(v)

        if v.hpa is None and n < v.min_replicas:
            return self._to(
                v, v.min_replicas, "enforce-min-replicas", f"replicas {n} < min-replicas {v.min_replicas}", m
            )
        if v.hpa is not None and v.hpa.min_replicas < v.min_replicas:
            return self._hpa(
                v,
                v.min_replicas,
                "enforce-min-replicas",
                f"HPA min {v.hpa.min_replicas} < min-replicas {v.min_replicas}",
                m,
            )

        if v.hpa is not None and (v.replica_changes or 0) > self.cfg.flapping_changes:
            pin = min(n, v.hpa.max_replicas, v.max_replicas)
            if pin > v.hpa.min_replicas:
                return self._hpa(
                    v,
                    pin,
                    "hpa-flapping-stabilize",
                    f"HPA flapping: {v.replica_changes:.0f} replica changes in {self.cfg.flapping_window}; "
                    f"pinning minReplicas at the current {pin}",
                    m,
                )
            return [self._observation(v, "hpa-flapping", "HPA flapping; minReplicas already at the current count", m)]

        high = v.cpu_min_high_window is not None and v.cpu_min_high_window > s.cpu_high
        if high:
            why = f"CPU above {s.cpu_high:.0%} for {s.cpu_high_window} (min {_pct(v.cpu_min_high_window)})"
            if n >= v.max_replicas:
                return [
                    Decision(
                        rule="cpu-high-at-max",
                        kind="escalation",
                        target=deployment_ref(v.namespace, v.name),
                        severity=Severity.HIGH,
                        escalate_to="orchestrator-agent",
                        reasoning=f"{why} but already at max-replicas {v.max_replicas}",
                        metrics=m,
                    )
                ]
            return self._up(v, s, "cpu-high-scale-up", why, m)

        if self._spike(v, s) and n < v.max_replicas:
            why = (
                f"request rate {v.request_rate:.1f}/s > {s.spike_factor:g}x baseline "
                f"{v.request_baseline or 0:.1f}/s; scaling ahead of CPU"
            )
            return self._up(v, s, "request-spike-preemptive", why, m, confidence=0.7)

        low = v.cpu_max_low_window is not None and v.cpu_max_low_window < s.cpu_low
        if low:
            why = f"CPU below {s.cpu_low:.0%} for {s.cpu_low_window} (max {_pct(v.cpu_max_low_window)})"
            if v.hpa is None and n > v.min_replicas:
                return self._to(v, n - 1, "cpu-low-scale-down", why, m, severity=Severity.LOW)
            if v.hpa is not None and v.hpa.min_replicas > v.min_replicas:
                return self._hpa(v, v.hpa.min_replicas - 1, "cpu-low-scale-down", why, m, severity=Severity.LOW)

        if (
            v.hpa is not None
            and v.hpa.min_replicas > v.min_replicas
            and v.last_hpa_adjust is not None
            and self.clock() - v.last_hpa_adjust >= self.cfg.hpa_relax_seconds
        ):
            return self._hpa(
                v,
                v.hpa.min_replicas - 1,
                "hpa-relax",
                f"HPA minReplicas {v.hpa.min_replicas} was raised by an agent over "
                f"{self.cfg.hpa_relax_seconds // 60} min ago and CPU is not high; stepping back toward "
                f"min-replicas {v.min_replicas}",
                m,
                severity=Severity.LOW,
                confidence=0.8,
            )
        return []

    def _spike(self, v: DeploymentView, s: Strategy) -> bool:
        if v.request_rate is None or v.request_baseline is None or v.request_rate < self.cfg.spike_min_rps:
            return False
        return v.request_rate > s.spike_factor * max(v.request_baseline, self.cfg.spike_min_rps)

    def _up(
        self, v: DeploymentView, s: Strategy, rule: str, why: str, m: dict[str, object], confidence: float = 0.9
    ) -> list[Decision]:
        target = min(v.max_replicas, v.replicas + step(v.replicas, s.scale_up_factor))
        why = f"{why}: {v.replicas} -> {target} ({s.name})"
        if v.hpa is not None:
            return self._hpa(v, target, rule, why, m, confidence=confidence)
        return self._to(v, target, rule, why, m, confidence=confidence)

    def _to(
        self,
        v: DeploymentView,
        target: int,
        rule: str,
        why: str,
        m: dict[str, object],
        severity: Severity = Severity.MEDIUM,
        confidence: float = 0.9,
    ) -> list[Decision]:
        d = Decision(
            rule=rule,
            kind="action",
            action=ActionType.SCALE_DEPLOYMENT,
            target=deployment_ref(v.namespace, v.name),
            severity=severity,
            confidence=confidence,
            reasoning=why,
            params={"replicas": target},
            metrics=m,
        )
        return [d, *self._capacity(v, target - v.replicas, m)]

    def _hpa(
        self,
        v: DeploymentView,
        new_min: int,
        rule: str,
        why: str,
        m: dict[str, object],
        severity: Severity = Severity.MEDIUM,
        confidence: float = 0.9,
    ) -> list[Decision]:
        assert v.hpa is not None
        new_max = max(v.hpa.max_replicas, new_min)
        d = Decision(
            rule=rule,
            kind="action",
            action=ActionType.ADJUST_HPA,
            target=deployment_ref(v.namespace, v.name),
            severity=severity,
            confidence=confidence,
            reasoning=why,
            params={"min_replicas": new_min, "max_replicas": new_max},
            metrics=m,
        )
        return [d, *self._capacity(v, new_min - v.replicas, m)]

    def _capacity(self, v: DeploymentView, added: int, m: dict[str, object]) -> list[Decision]:
        if added <= 0 or v.pods_that_fit is None or v.pods_that_fit >= added:
            return []
        return [
            Decision(
                rule="capacity-request",
                kind="escalation",
                target=deployment_ref(v.namespace, v.name),
                severity=Severity.MEDIUM,
                escalate_to="node-pool-agent",
                reasoning=f"scaling {v.name} by {added} pod(s) but the eligible nodes fit only {v.pods_that_fit} "
                f"more (pod requests {v.pod_cpu_request:g} CPU / {_mi(v.pod_mem_request)}); more node capacity needed",
                metrics={
                    **m,
                    "pods_needed": added,
                    "pods_that_fit": v.pods_that_fit,
                    "pod_cpu_request": v.pod_cpu_request,
                    "pod_memory_request_bytes": v.pod_mem_request,
                },
            )
        ]

    def _observation(self, v: DeploymentView, rule: str, why: str, m: dict[str, object]) -> Decision:
        return Decision(
            rule=rule,
            kind="observation",
            target=deployment_ref(v.namespace, v.name),
            reasoning=why,
            observation_type=rule,
            metrics=m,
        )

    # ------------------------------------------------------------- memory
    def _memory(self, v: DeploymentView) -> list[Decision]:
        out: list[Decision] = []
        cap = float(parse_quantity(v.max_memory))
        for c in v.containers:
            if c.memory_ratio is None or not c.mem_request or c.memory_ratio <= self.cfg.memory_high:
                continue
            m = {
                "container": c.name,
                "memory_ratio": c.memory_ratio,
                "mem_request": _mi(c.mem_request),
                "mem_limit": _mi(c.mem_limit) if c.mem_limit else None,
                "max_memory": v.max_memory,
            }
            why = f"{c.name} working set at {c.memory_ratio:.0%} of its memory request (> {self.cfg.memory_high:.0%})"
            if c.mem_request >= cap:
                out.append(
                    Decision(
                        rule="memory-high-at-max",
                        kind="escalation",
                        target=deployment_ref(v.namespace, v.name),
                        severity=Severity.HIGH,
                        requires_approval=True,
                        reasoning=f"{why}; request already at the max ({v.max_memory}, agents.io/max-memory)",
                        metrics=m,
                    )
                )
                continue
            new_req = _mi(min(cap, c.mem_request * (1 + self.cfg.memory_increase_pct / 100)))
            params = {"container": c.name, "mem_request": new_req}
            if c.mem_limit and float(parse_quantity(new_req)) > c.mem_limit:
                params["mem_limit"] = new_req  # keep limit >= request
            out.append(
                Decision(
                    rule="memory-high-increase-request",
                    kind="action",
                    action=ActionType.PATCH_RESOURCES,
                    target=deployment_ref(v.namespace, v.name),
                    severity=Severity.MEDIUM,
                    reasoning=f"{why}; memory request +{self.cfg.memory_increase_pct:g}% "
                    f"({_mi(c.mem_request)} -> {new_req})",
                    params=params,
                    metrics=m,
                )
            )
        return out
