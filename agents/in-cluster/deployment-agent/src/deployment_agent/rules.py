"""Deployment Agent decision rules (CLAUDE.md Step 12). Pure functions of a Snapshot.

Per monitored rollout, the first matching rule wins and rolls back (no approval):

1. new-pods-crashlooping   > CRASHLOOP_FRACTION of the new ReplicaSet's pods in CrashLoopBackOff
2. rollout-stuck           no progress for STUCK_SECONDS, or ProgressDeadlineExceeded
3. error-rate-regression   error rate >= baseline * (1 + ERROR_RATE_INCREASE), >= ERROR_RATE_FLOOR
4. latency-regression      p99 >= baseline * (1 + LATENCY_INCREASE), + LATENCY_MIN_INCREASE_MS at least

Otherwise the rollout is verified once it is complete and MONITOR_SECONDS have passed (or monitoring
gives up after MAX_MONITOR_SECONDS). Deployments whose deploys are blocked after a rollback get an
``unblock_deployments`` decision, which always needs a human's approval (the agent paces the requests).
"""

from __future__ import annotations

from agent_shared.loop import Decision, deployment_ref
from shared_contracts.actions import ActionType
from shared_contracts.events import Severity

from .config import Config
from .observe import Blocked, RolloutView, Signals, Snapshot

CRASHLOOP_RULE = "new-pods-crashlooping"
STUCK_RULE = "rollout-stuck"
ERROR_RULE = "error-rate-regression"
LATENCY_RULE = "latency-regression"
ROLLBACK_RULES = (CRASHLOOP_RULE, STUCK_RULE, ERROR_RULE, LATENCY_RULE)
VERIFIED_RULE = "rollout-verified"
TIMEOUT_RULE = "rollout-monitoring-timeout"
UNBLOCK_RULE = "unblock-after-rollback"


def _pct(x: float | None) -> str:
    return "n/a" if x is None else f"{x * 100:.1f}%"


def _enough(s: Signals | None, minimum: int) -> bool:
    return s is not None and s.requests >= minimum


class RuleEngine:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg

    def evaluate(self, snap: Snapshot) -> list[Decision]:
        out: list[Decision] = []
        for v in snap.rollouts:
            d = self.rollback(v)
            if d is not None:
                out.append(d)
            elif v.complete and v.elapsed >= self.cfg.monitor_seconds:
                out.append(self._done(v, VERIFIED_RULE, "healthy", Severity.INFO))
            elif v.elapsed >= self.cfg.max_monitor_seconds:
                out.append(self._done(v, TIMEOUT_RULE, "still not complete - monitoring ends", Severity.MEDIUM))
        out.extend(self.unblock(b) for b in snap.blocked)
        return out

    # ---------------------------------------------------------------- rollback
    def rollback(self, v: RolloutView) -> Decision | None:
        cfg, r = self.cfg, v.rollout
        found: tuple[str, str, float] | None = None
        if v.new_pods and v.crashloop_fraction > cfg.crashloop_fraction:
            found = (
                CRASHLOOP_RULE,
                f"{v.crashlooping}/{v.new_pods} new pods in CrashLoopBackOff (> {cfg.crashloop_fraction:.0%})",
                0.95,
            )
        elif not v.complete and not v.paused and (v.deadline_exceeded or v.stalled_for >= cfg.stuck_seconds):
            why = "ProgressDeadlineExceeded" if v.deadline_exceeded else f"no progress for {v.stalled_for:.0f}s"
            found = (STUCK_RULE, f"rollout stuck: {why}", 0.9)
        else:
            cur, base = v.current, r.baseline
            if _enough(cur, cfg.min_requests) and _enough(base, cfg.min_requests):
                assert cur is not None and base is not None
                if (
                    cur.error_rate is not None
                    and base.error_rate is not None
                    and cur.error_rate >= cfg.error_rate_floor
                    and cur.error_rate >= base.error_rate * (1 + cfg.error_rate_increase)
                ):
                    found = (
                        ERROR_RULE,
                        f"error rate {_pct(cur.error_rate)} vs {_pct(base.error_rate)} before the deploy "
                        f"(+{cfg.error_rate_increase:.0%} threshold, {cur.source})",
                        0.85,
                    )
                elif (
                    cur.p99_ms is not None
                    and base.p99_ms
                    and cur.p99_ms >= base.p99_ms * (1 + cfg.latency_increase)
                    and cur.p99_ms - base.p99_ms >= cfg.latency_min_increase_ms
                ):
                    found = (
                        LATENCY_RULE,
                        f"p99 latency {cur.p99_ms:.0f}ms vs {base.p99_ms:.0f}ms before the deploy "
                        f"(+{cfg.latency_increase:.0%} threshold, {cur.source})",
                        0.8,
                    )
        if found is None:
            return None
        rule, why, confidence = found
        to = f"revision {r.previous_revision}" if r.previous_revision else "the previous revision"
        return Decision(
            rule=rule,
            kind="action",
            target=deployment_ref(r.namespace, r.name),
            action=ActionType.ROLLBACK_DEPLOYMENT,
            params={"revision": r.previous_revision},
            reasoning=f"revision {r.revision} ({', '.join(r.images) or 'new template'}) {v.elapsed:.0f}s after "
            f"the rollout started: {why}; rolling back to {to}",
            severity=Severity.HIGH,
            confidence=confidence,
            metrics=v.metrics(),
        )

    def _done(self, v: RolloutView, rule: str, outcome: str, severity: Severity) -> Decision:
        r = v.rollout
        return Decision(
            rule=rule,
            kind="observation",
            target=deployment_ref(r.namespace, r.name),
            reasoning=f"revision {r.revision} {outcome} after {v.elapsed:.0f}s",
            severity=severity,
            observation_type=rule,
            metrics=v.metrics(),
        )

    # ----------------------------------------------------------------- unblock
    def unblock(self, b: Blocked) -> Decision:
        return Decision(
            rule=UNBLOCK_RULE,
            kind="action",
            target=deployment_ref(b.namespace, b.name),
            action=ActionType.UNBLOCK_DEPLOYMENTS,
            requires_approval=True,
            severity=Severity.HIGH,
            confidence=1.0,
            reasoning=(
                f"GitOps deploys of {b.key} are blocked since {b.since or 'unknown'} after an automatic rollback "
                f"({b.reason or 'no reason recorded'}). Approve to hand it back to Flux: the version in Git is "
                "applied at the next reconcile and monitored again - fix Git first, or it will be rolled back "
                "again. Reject to keep it blocked."
            ),
            metrics={"blocked_since": b.since},
        )
