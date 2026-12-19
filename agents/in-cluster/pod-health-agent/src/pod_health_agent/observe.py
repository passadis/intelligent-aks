"""Observation: Prometheus (kube-state-metrics) finds the problems, the K8s API adds the details.

Prometheus answers "what is unhealthy"; the API answers what Prometheus can't: the last exit code
of a crash-looping container, the scheduler's message for a Pending pod, and the memory settings
of the Deployment that owns an OOMKilled container.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field

from kubernetes.client.exceptions import ApiException

from agent_shared.k8s_client import K8sClient
from agent_shared.metrics import PrometheusClient
from shared_contracts.guardrails import MAX_MEMORY_ANNOTATION

from .config import Config

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class ContainerRef:
    namespace: str
    pod: str
    container: str

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.pod}/{self.container}"


@dataclass
class CrashLoop:
    ref: ContainerRef
    restarts: int
    last_reason: str | None = None
    exit_code: int | None = None
    owner_kind: str | None = None
    owner_name: str | None = None


@dataclass
class OOMKill:
    ref: ContainerRef
    owner_kind: str | None = None
    owner_name: str | None = None
    mem_request: str | None = None
    mem_limit: str | None = None
    max_memory: str | None = None


@dataclass
class HighRestarts:
    ref: ContainerRef
    restarts_in_window: float


@dataclass
class PendingPod:
    namespace: str
    pod: str
    age_seconds: float
    message: str = ""
    unschedulable: bool = False

    @property
    def insufficient_resources(self) -> bool:
        return "Insufficient" in self.message


@dataclass
class NotReadyPod:
    namespace: str
    pod: str


@dataclass
class NodePressure:
    node: str
    conditions: list[str]
    cordoned: bool = False


@dataclass
class Snapshot:
    taken_at: float
    crashloops: list[CrashLoop] = field(default_factory=list)
    ooms: list[OOMKill] = field(default_factory=list)
    high_restarts: list[HighRestarts] = field(default_factory=list)
    pending: list[PendingPod] = field(default_factory=list)
    not_ready: list[NotReadyPod] = field(default_factory=list)
    node_pressure: list[NodePressure] = field(default_factory=list)

    def counts(self) -> dict[str, int]:
        return {
            "crashloop": len(self.crashloops),
            "oomkilled": len(self.ooms),
            "high_restarts": len(self.high_restarts),
            "pending": len(self.pending),
            "not_ready": len(self.not_ready),
            "node_pressure": len(self.node_pressure),
        }


def _cref(metric: dict[str, str]) -> ContainerRef:
    return ContainerRef(metric["namespace"], metric["pod"], metric.get("container", ""))


class Collector:
    def __init__(
        self, cfg: Config, prom: PrometheusClient, k8s: K8sClient, clock: Callable[[], float] = time.time
    ) -> None:
        self.cfg, self.prom, self.k8s, self.clock = cfg, prom, k8s, clock

    @property
    def _ns(self) -> str:
        return f'namespace=~"{self.cfg.namespace_regex}"'

    def collect(self) -> Snapshot:
        snap = Snapshot(taken_at=self.clock())
        snap.crashloops = self._crashloops()
        crashing = {c.ref for c in snap.crashloops}
        snap.ooms = self._ooms()
        snap.high_restarts = [h for h in self._high_restarts() if h.ref not in crashing]
        snap.pending = self._pending(snap.taken_at)
        snap.not_ready = self._not_ready()
        snap.node_pressure = self._node_pressure()
        return snap

    # ------------------------------------------------------------ containers
    def _restart_totals(self) -> dict[ContainerRef, int]:
        rows = self.prom.query(f"kube_pod_container_status_restarts_total{{{self._ns}}}")
        return {_cref(r["metric"]): int(float(r["value"][1])) for r in rows}

    def _crashloops(self) -> list[CrashLoop]:
        rows = self.prom.query(f'kube_pod_container_status_waiting_reason{{reason="CrashLoopBackOff",{self._ns}}} == 1')
        if not rows:
            return []
        totals = self._restart_totals()
        out = []
        for r in rows:
            ref = _cref(r["metric"])
            cl = CrashLoop(ref=ref, restarts=totals.get(ref, 0))
            try:
                pod = self.k8s.get_pod(ref.namespace, ref.pod)
            except ApiException as exc:
                if exc.status == 404:
                    continue  # already gone
                raise
            for cs in (pod.status.container_statuses or []) if pod.status else []:
                if cs.name == ref.container and cs.last_state and cs.last_state.terminated:
                    cl.last_reason = cs.last_state.terminated.reason
                    cl.exit_code = cs.last_state.terminated.exit_code
            owner = self.k8s.owner_workload(pod)
            if owner:
                cl.owner_kind, cl.owner_name = owner
            out.append(cl)
        return out

    def _ooms(self) -> list[OOMKill]:
        rows = self.prom.query(
            f'(kube_pod_container_status_last_terminated_reason{{reason="OOMKilled",{self._ns}}} == 1)'
            " and on (namespace, pod, container) "
            f"(increase(kube_pod_container_status_restarts_total[{self.cfg.restart_window}]) > 0)"
        )
        out = []
        for r in rows:
            ref = _cref(r["metric"])
            oom = OOMKill(ref=ref)
            try:
                pod = self.k8s.get_pod(ref.namespace, ref.pod)
            except ApiException as exc:
                if exc.status == 404:
                    continue
                raise
            owner = self.k8s.owner_workload(pod)
            if owner:
                oom.owner_kind, oom.owner_name = owner
            if oom.owner_kind == "Deployment":
                dep = self.k8s.get_deployment(ref.namespace, oom.owner_name)
                for c in dep.spec.template.spec.containers:
                    if c.name == ref.container and c.resources:
                        oom.mem_request = (c.resources.requests or {}).get("memory")
                        oom.mem_limit = (c.resources.limits or {}).get("memory")
                ann = dep.metadata.annotations or {}
                oom.max_memory = ann.get(MAX_MEMORY_ANNOTATION) or self.cfg.default_max_memory
            out.append(oom)
        return out

    def _high_restarts(self) -> list[HighRestarts]:
        rows = self.prom.query(
            f"(increase(kube_pod_container_status_restarts_total{{{self._ns}}}[{self.cfg.restart_window}])"
            f" > {self.cfg.restart_window_threshold})"
            # increase() still sees pods deleted within the window; keep only pods that exist now
            f" and on (namespace, pod) kube_pod_info{{{self._ns}}}"
        )
        return [HighRestarts(_cref(r["metric"]), float(r["value"][1])) for r in rows]

    # ------------------------------------------------------------------ pods
    def _pending(self, now: float) -> list[PendingPod]:
        rows = self.prom.query(f'kube_pod_status_phase{{phase="Pending",{self._ns}}} == 1')
        if not rows:
            return []
        created = {
            (r["metric"]["namespace"], r["metric"]["pod"]): float(r["value"][1])
            for r in self.prom.query(f"kube_pod_created{{{self._ns}}}")
        }
        out = []
        for r in rows:
            ns, name = r["metric"]["namespace"], r["metric"]["pod"]
            age = now - created.get((ns, name), now)
            pp = PendingPod(ns, name, age)
            if age >= self.cfg.pending_scale_seconds:  # only look up pods that matter
                try:
                    pod = self.k8s.get_pod(ns, name)
                except ApiException as exc:
                    if exc.status == 404:
                        continue
                    raise
                for c in (pod.status.conditions or []) if pod.status else []:
                    if c.type == "PodScheduled" and c.status == "False":
                        pp.unschedulable = c.reason == "Unschedulable"
                        pp.message = c.message or ""
            out.append(pp)
        return out

    def _not_ready(self) -> list[NotReadyPod]:
        rows = self.prom.query(
            f'(kube_pod_status_ready{{condition="false",{self._ns}}} == 1)'
            f' and on (namespace, pod) (kube_pod_status_phase{{phase="Running"}} == 1)'
        )
        return [NotReadyPod(r["metric"]["namespace"], r["metric"]["pod"]) for r in rows]

    # ----------------------------------------------------------------- nodes
    def _node_pressure(self) -> list[NodePressure]:
        pressure = self.prom.node_conditions()
        if not pressure:
            return []
        cordoned = set(self.prom.query_by("kube_node_spec_unschedulable == 1", "node"))
        return [NodePressure(node, sorted(conds), node in cordoned) for node, conds in sorted(pressure.items())]
