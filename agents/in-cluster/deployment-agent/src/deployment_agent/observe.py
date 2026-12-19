"""Rollout detection and the per-rollout health view the rules evaluate.

A *new rollout* is a new ``deployment.kubernetes.io/revision`` whose ReplicaSet is the newest one the
Deployment owns. A rollback (``kubectl rollout undo`` or this agent's own) re-activates an older
ReplicaSet with a bumped revision; that is not monitored, so the agent never "rolls back a rollback".

Only Deployments with ``agents.io/auto-rollback: "true"`` in the watched namespaces are tracked.
Detection is event-driven (kopf watch, ``track``) with ``collect`` as a polling fallback.

Health signals while a rollout is monitored:

* Kubernetes: progress (updated/ready/available replicas), ProgressDeadlineExceeded, CrashLoopBackOff
  and restart counts of the new ReplicaSet's pods.
* Error rate / p99: App Insights ``requests`` when the Deployment names its ``cloud_RoleName`` in
  ``agents.io/appinsights-role``, otherwise the NGINX ingress metrics of its Service (Prometheus).
  The baseline is the same signal over ``BASELINE_WINDOW`` ending when the rollout started.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

from agent_shared.actions import BLOCKED_ANNOTATION, BLOCKED_REASON_ANNOTATION
from agent_shared.k8s_client import REVISION_ANNOTATION, K8sClient, label_selector
from agent_shared.metrics import PrometheusClient, duration_seconds

from .config import Config

log = logging.getLogger(__name__)

AUTO_ROLLBACK_ANNOTATION = "agents.io/auto-rollback"
APPINSIGHTS_ROLE_ANNOTATION = "agents.io/appinsights-role"  # cloud_RoleName in App Insights
TEMPLATE_HASH_LABEL = "pod-template-hash"


@dataclass(frozen=True)
class Signals:
    source: str  # "prometheus" | "appinsights"
    requests: float  # requests in the window
    error_rate: float | None  # 0..1
    p99_ms: float | None


class RequestTelemetry(Protocol):
    def request_signals(self, role: str, start: float, end: float) -> Signals | None: ...


@dataclass
class Rollout:
    namespace: str
    name: str
    revision: int
    previous_revision: int | None
    replicaset: str
    template_hash: str | None
    started_at: float  # new ReplicaSet created
    detected_at: float
    images: list[str] = field(default_factory=list)
    service: str | None = None
    role: str | None = None
    baseline: Signals | None = None
    baseline_done: bool = False
    progress: tuple[int, ...] | None = None
    progress_at: float = 0.0

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"


@dataclass
class RolloutView:
    rollout: Rollout
    now: float
    complete: bool
    stalled_for: float
    deadline_exceeded: bool
    new_pods: int
    crashlooping: int
    restarts: int
    current: Signals | None = None
    paused: bool = False  # kubectl rollout pause: not "stuck"

    @property
    def elapsed(self) -> float:
        return self.now - self.rollout.started_at

    @property
    def crashloop_fraction(self) -> float:
        return self.crashlooping / self.new_pods if self.new_pods else 0.0

    def metrics(self) -> dict[str, Any]:
        r, b, c = self.rollout, self.rollout.baseline, self.current
        return {
            "revision": r.revision,
            "previous_revision": r.previous_revision,
            "replicaset": r.replicaset,
            "images": ", ".join(r.images),
            "elapsed_seconds": round(self.elapsed),
            "complete": self.complete,
            "stalled_seconds": round(self.stalled_for),
            "new_pods": self.new_pods,
            "crashlooping_pods": self.crashlooping,
            "restarts_new_replicaset": self.restarts,
            "telemetry": c.source if c else None,
            "error_rate": c.error_rate if c else None,
            "baseline_error_rate": b.error_rate if b else None,
            "p99_ms": c.p99_ms if c else None,
            "baseline_p99_ms": b.p99_ms if b else None,
            "requests": c.requests if c else None,
            "baseline_requests": b.requests if b else None,
        }


@dataclass(frozen=True)
class Blocked:
    namespace: str
    name: str
    since: str | None
    reason: str

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"


@dataclass
class Snapshot:
    now: float
    rollouts: list[RolloutView]
    blocked: list[Blocked]
    tracked: int = 0


# --------------------------------------------------------------------------- helpers
def auto_rollback(dep: Any) -> bool:
    ann = (dep.metadata.annotations or {}) if dep.metadata else {}
    return str(ann.get(AUTO_ROLLBACK_ANNOTATION, "")).strip().lower() == "true"


def revision_of(obj: Any) -> int:
    try:
        return int(((obj.metadata.annotations or {}) if obj.metadata else {}).get(REVISION_ANNOTATION, 0))
    except (TypeError, ValueError):
        return 0


def _ts(obj: Any) -> float:
    created = obj.metadata.creation_timestamp if obj.metadata else None
    return created.timestamp() if created else 0.0


def rollout_complete(dep: Any) -> bool:
    """The controller has seen the current spec and every replica runs the new template."""
    st, want = dep.status, dep.spec.replicas if dep.spec.replicas is not None else 1
    if st is None:
        return False
    return (
        (st.observed_generation or 0) >= (dep.metadata.generation or 0)
        and (st.updated_replicas or 0) == want
        and (st.replicas or 0) == want
        and (st.available_replicas or 0) == want
    )


def deadline_exceeded(dep: Any) -> bool:
    for c in (dep.status.conditions if dep.status else None) or []:
        if c.type == "Progressing" and c.reason == "ProgressDeadlineExceeded":
            return True
    return False


def service_for(dep: Any, services: list[Any]) -> str | None:
    labels = (dep.spec.template.metadata.labels or {}) if dep.spec.template.metadata else {}
    for svc in services:
        sel = svc.spec.selector or {}
        if sel and all(labels.get(k) == v for k, v in sel.items()):
            return svc.metadata.name
    return None


CRASHLOOP_MIN_RESTARTS = 2


def _crashlooping(pod: Any) -> bool:
    """CrashLoopBackOff, also between back-offs: kubelet reports the crashed container as
    ``terminated`` (kubectl shows "Error") until the next restart, so a not-ready container that
    has already restarted CRASHLOOP_MIN_RESTARTS times counts too."""
    for cs in [*(pod.status.init_container_statuses or []), *(pod.status.container_statuses or [])]:
        state = cs.state
        waiting = state.waiting if state else None
        if waiting is not None and waiting.reason == "CrashLoopBackOff":
            return True
        down = waiting is not None or (state is not None and state.terminated is not None)
        if down and not cs.ready and (cs.restart_count or 0) >= CRASHLOOP_MIN_RESTARTS:
            return True
    return False


def _restarts(pod: Any) -> int:
    return sum(cs.restart_count or 0 for cs in (pod.status.container_statuses or []))


# --------------------------------------------------------------------------- collector
class Collector:
    def __init__(
        self,
        cfg: Config,
        prom: PrometheusClient | None,
        k8s: K8sClient,
        appinsights: RequestTelemetry | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.cfg, self.prom, self.k8s, self.appinsights, self.clock = cfg, prom, k8s, appinsights, clock
        self.seen: dict[str, int] = {}  # last revision seen per Deployment
        self.active: dict[str, Rollout] = {}  # rollouts being monitored
        self.started: list[Rollout] = []  # found by the last collect() (missed by the watch)

    # ----------------------------------------------------------- tracking
    def seen_revision(self, key: str) -> int | None:
        return self.seen.get(key)

    def track(self, dep: Any) -> Rollout | None:
        """Update state from a Deployment; returns a rollout that starts being monitored now."""
        ns, name = dep.metadata.namespace, dep.metadata.name
        key = f"{ns}/{name}"
        if ns not in self.cfg.watched_namespaces or not auto_rollback(dep):
            self.seen.pop(key, None)
            self.active.pop(key, None)
            return None
        rev = revision_of(dep)
        if rev == 0:
            return None
        prev = self.seen.get(key)
        self.seen[key] = rev
        if prev is not None and rev <= prev:
            return None
        if prev is None and rollout_complete(dep):
            return None  # first sight (agent start) of a settled Deployment
        rss = self.k8s.list_replicasets_for_deployment(ns, dep)
        rs = next((r for r in rss if revision_of(r) == rev), None)
        if rs is None:
            return None  # the controller has not created/labelled it yet; the next event will
        self.active.pop(key, None)  # a newer revision supersedes a rollout still being monitored
        if any(_ts(r) > _ts(rs) for r in rss):
            log.info("%s revision %s re-activates an older ReplicaSet (rollback): not monitored", key, rev)
            return None
        older = [revision_of(r) for r in rss if 0 < revision_of(r) < rev]
        if not older:
            log.info("%s revision %s is its first: nothing to roll back to, not monitored", key, rev)
            return None
        now = self.clock()
        tmpl = dep.spec.template
        try:
            service = service_for(dep, self.k8s.list_services(ns))
        except Exception:  # telemetry is optional; Kubernetes rules still apply
            log.warning("listing services in %s failed", ns, exc_info=True)
            service = None
        rollout = Rollout(
            namespace=ns,
            name=name,
            revision=rev,
            previous_revision=prev if prev is not None and prev < rev else max(older),
            replicaset=rs.metadata.name,
            template_hash=(rs.metadata.labels or {}).get(TEMPLATE_HASH_LABEL),
            started_at=_ts(rs) or now,
            detected_at=now,
            images=[c.image for c in (tmpl.spec.containers or [])] if tmpl and tmpl.spec else [],
            service=service,
            role=((dep.metadata.annotations or {}).get(APPINSIGHTS_ROLE_ANNOTATION) or "").strip() or None,
            progress_at=now,
        )
        self.active[key] = rollout
        return rollout

    def finish(self, key: str) -> Rollout | None:
        return self.active.pop(key, None)

    # ------------------------------------------------------------ collect
    def collect(self) -> Snapshot:
        now = self.clock()
        deps: dict[str, Any] = {}
        for ns in self.cfg.watched_namespaces:
            for dep in self.k8s.list_deployments(ns):
                deps[f"{ns}/{dep.metadata.name}"] = dep
        self.started = []
        for dep in deps.values():  # polling fallback for missed watch events
            started = self.track(dep)
            if started:
                self.started.append(started)
        for key in [k for k in self.active if k not in deps]:
            self.active.pop(key)
        for key in [k for k in self.seen if k not in deps]:
            self.seen.pop(key)
        views = []
        for key, rollout in list(self.active.items()):
            try:
                views.append(self.view(rollout, deps[key], now))
            except Exception:
                log.exception("collecting rollout %s r%s failed", key, rollout.revision)
        blocked = [
            Blocked(
                d.metadata.namespace,
                d.metadata.name,
                (d.metadata.annotations or {}).get(BLOCKED_ANNOTATION),
                (d.metadata.annotations or {}).get(BLOCKED_REASON_ANNOTATION, ""),
            )
            for d in deps.values()
            if (d.metadata.annotations or {}).get(BLOCKED_ANNOTATION)
        ]
        return Snapshot(now, views, blocked, tracked=len(self.seen))

    def view(self, r: Rollout, dep: Any, now: float) -> RolloutView:
        st = dep.status
        progress = (
            (st.updated_replicas or 0, st.ready_replicas or 0, st.available_replicas or 0, st.replicas or 0)
            if st
            else (0, 0, 0, 0)
        )
        if progress != r.progress:
            r.progress, r.progress_at = progress, now
        pods = []
        if r.template_hash:
            sel = label_selector(dep.spec.selector.match_labels)
            pods = self.k8s.list_pods(r.namespace, label_selector=f"{sel},{TEMPLATE_HASH_LABEL}={r.template_hash}")
        v = RolloutView(
            rollout=r,
            now=now,
            complete=rollout_complete(dep),
            stalled_for=now - r.progress_at,
            deadline_exceeded=deadline_exceeded(dep),
            new_pods=len(pods),
            crashlooping=sum(1 for p in pods if _crashlooping(p)),
            restarts=sum(_restarts(p) for p in pods if p.status),
            paused=bool(dep.spec.paused),
        )
        if not r.baseline_done:
            r.baseline = self._signals(r, r.started_at - duration_seconds(self.cfg.baseline_window), r.started_at)
            r.baseline_done = r.baseline is not None
        v.current = self._signals(r, max(r.started_at, now - self.cfg.monitor_seconds), now)
        return v

    def _signals(self, r: Rollout, start: float, end: float) -> Signals | None:
        """Requests / error rate / p99 of the app in [start, end] (None = no telemetry source)."""
        try:
            if r.role and self.appinsights is not None:
                return self.appinsights.request_signals(r.role, start, end)
            if r.service and self.prom is not None:
                seconds = max(int(end - start), 60)  # rate() needs a couple of scrapes
                window = f"{seconds}s"
                rps = self.prom.request_rate(r.namespace, r.service, window, at=end) or 0.0
                if rps <= 0:
                    return Signals("prometheus", 0.0, None, None)
                return Signals(
                    "prometheus",
                    rps * seconds,
                    self.prom.error_rate(r.namespace, r.service, window, at=end),
                    self.prom.latency_quantile(r.namespace, r.service, 0.99, window, at=end),
                )
        except Exception as exc:  # telemetry outage: Kubernetes rules still apply
            log.warning("telemetry for %s failed: %s", r.key, exc)
        return None
