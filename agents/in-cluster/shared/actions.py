"""Reusable Kubernetes actions for in-cluster agents.

Every action runs the same pipeline (``ActionExecutor._run``):

    guardrails  ->  blocked?           -> ActionEvent(blocked)          + Warning K8s Event
                ->  needs approval?    -> ActionEvent(pending_approval) + Normal K8s Event (caller escalates)
                                          (skipped inside ``with executor.approved(by=...)``: a human
                                          approved this action in the ops portal; nothing else is)
                ->  dry-run?           -> ActionEvent(dry_run)          + Normal K8s Event
                ->  execute            -> record cooldown, ActionEvent(succeeded|failed) + K8s Event
    returns ActionResult {success, details, rollback_info, ...}

Module-level functions (``restart_pod(namespace, pod_name)`` ...) delegate to a default executor;
agents call ``configure(...)`` once at startup.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any, Protocol

from kubernetes import client
from kubernetes.client.exceptions import ApiException
from kubernetes.utils import parse_quantity
from prometheus_client import Counter, Histogram

from shared_contracts.actions import ActionResult, ActionType
from shared_contracts.events import E2E_ANNOTATION, ActionEvent, ActionOutcome, ResourceRef, Severity, event_resource
from shared_contracts.guardrails import LAST_ACTION_ANNOTATION_PREFIX, CurrentState

from .guardrails import Guardrails, deployment_state, node_state
from .k8s_client import CERT_MANAGER_GROUP, CERT_MANAGER_VERSION, REVISION_ANNOTATION, K8sClient

log = logging.getLogger(__name__)

POOL_LABEL = "kubernetes.azure.com/agentpool"
MIRROR_POD_ANNOTATION = "kubernetes.io/config.mirror"

ACTIONS_TOTAL = Counter("agents_actions_total", "Agent actions by outcome", ["agent", "action", "outcome"])
GUARDRAIL_BLOCKS = Counter("agents_guardrail_blocks_total", "Actions blocked by guardrails", ["agent", "action"])
ACTION_DURATION = Histogram("agents_action_duration_seconds", "Action execution time", ["agent", "action"])


# ---------------------------------------------------------------------------
# event sinks
# ---------------------------------------------------------------------------
class EventSink(Protocol):
    def publish(self, event: Any) -> None: ...


class LogEventSink:
    """Writes events as one-line JSON (picked up by Container Insights). CRD sink: agent_shared.agent_events."""

    def __init__(self, logger: logging.Logger | None = None) -> None:
        self.log = logger or logging.getLogger("agents.events")

    def publish(self, event: Any) -> None:
        self.log.info(event.model_dump_json())


class E2EMarker:
    """Sets ``e2e=True`` on events about integration-test workloads (annotation ``agents.io/e2e: "true"``).

    The flag travels with the event, so notifications ([E2E] prefix), AgentEvents (label) and the ops
    portal (badge) tell a test run from a real incident; agent behaviour does not change. Results are
    cached per resource for ``ttl`` seconds, negative ones included. A pod is looked up when its first
    event (the decision) is published, so the action event that follows its deletion is still marked.
    Only Pods and Deployments are looked up; a failed lookup (gone, forbidden) counts as "not a test".
    """

    LOOKUPS: Mapping[str, str] = {"Pod": "get_pod", "Deployment": "get_deployment"}

    def __init__(
        self, k8s: Any, ttl_seconds: float = 900, max_entries: int = 2000, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self.k8s, self.ttl, self.max_entries, self.clock = k8s, ttl_seconds, max_entries, clock
        self._cache: OrderedDict[str, tuple[float, bool]] = OrderedDict()
        self._lock = threading.Lock()

    def is_e2e(self, ref: ResourceRef | None) -> bool:
        if ref is None or not ref.namespace or ref.kind not in self.LOOKUPS:
            return False
        now = self.clock()
        with self._lock:
            hit = self._cache.get(ref.key)
            if hit is not None and now - hit[0] < self.ttl:
                return hit[1]
        try:
            obj = getattr(self.k8s, self.LOOKUPS[ref.kind])(ref.namespace, ref.name)
            marked = ((obj.metadata.annotations or {}).get(E2E_ANNOTATION) or "").lower() == "true"
        except Exception as exc:  # 404 after a pod was replaced, 403 for agents without read access
            log.debug("e2e lookup of %s failed: %s", ref.key, getattr(exc, "status", type(exc).__name__))
            marked = False
        with self._lock:
            self._cache[ref.key] = (now, marked)
            self._cache.move_to_end(ref.key)
            while len(self._cache) > self.max_entries:
                self._cache.popitem(last=False)
        return marked

    def __call__(self, event: Any) -> Any:
        if getattr(event, "e2e", True) or not self.is_e2e(event_resource(event)):
            return event
        return event.model_copy(update={"e2e": True})


class MultiSink:
    def __init__(self, *sinks: EventSink, marker: Callable[[Any], Any] | None = None) -> None:
        self.sinks = list(sinks)
        self.marker = marker  # e.g. E2EMarker: annotates the event before any sink sees it

    def publish(self, event: Any) -> None:
        if self.marker is not None:
            try:
                event = self.marker(event)
            except Exception:
                log.exception("event marker failed")
        for s in self.sinks:
            try:
                s.publish(event)
            except Exception:
                log.exception("event sink %s failed", type(s).__name__)

    def maintain(self) -> None:
        for s in self.sinks:
            maintain = getattr(s, "maintain", None)
            if maintain is None:
                continue
            try:
                maintain()
            except Exception:
                log.exception("event sink %s maintenance failed", type(s).__name__)


class ActionError(RuntimeError):
    """Raised inside an action body for an expected, explainable failure."""


BLOCKED_ANNOTATION = "agents.io/deploys-blocked"  # ISO-8601 time an agent blocked deploys of a Deployment
BLOCKED_REASON_ANNOTATION = "agents.io/deploys-blocked-reason"
FLUX_RECONCILE_ANNOTATION = "kustomize.toolkit.fluxcd.io/reconcile"  # "disabled": Flux stops applying Git


def _now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _env_flag(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _quantity(value: Any) -> float | None:
    return None if value in (None, "") else float(parse_quantity(str(value)))


def _ready(pod: client.V1Pod) -> bool:
    return any(c.type == "Ready" and c.status == "True" for c in (pod.status.conditions or [])) if pod.status else False


# ---------------------------------------------------------------------------
# executor
# ---------------------------------------------------------------------------
class ActionExecutor:
    def __init__(
        self,
        agent_name: str,
        k8s: K8sClient | None = None,
        guardrails: Guardrails | None = None,
        sink: EventSink | None = None,
        dry_run: bool | None = None,
    ) -> None:
        self.agent = agent_name
        self.k8s = k8s or K8sClient()
        self.guardrails = guardrails or Guardrails()
        self.sink = sink or LogEventSink()
        self.dry_run = _env_flag("AGENT_DRY_RUN") if dry_run is None else dry_run
        self._approval = threading.local()

    @contextmanager
    def approved(self, by: str) -> Iterator[None]:
        """Run actions a human approved: only the approval requirement is lifted (this thread only)."""
        previous = getattr(self._approval, "by", None)
        self._approval.by = by
        try:
            yield
        finally:
            self._approval.by = previous

    @contextmanager
    def novel(self) -> Iterator[None]:
        """Actions proposed outside a known rule (e.g. by the LLM advisor): disruptive ones need approval
        (``requires_approval(..., context={"novel": True})``). This thread only."""
        previous = getattr(self._approval, "novel", False)
        self._approval.novel = True
        try:
            yield
        finally:
            self._approval.novel = previous

    @contextmanager
    def preflight(self) -> Iterator[None]:
        """Evaluate guardrails against the live objects without acting: no change, no ActionEvent, no
        K8s Event, no metrics. Outcomes: BLOCKED, PENDING_APPROVAL or DRY_RUN (would run). This thread only."""
        previous = getattr(self._approval, "preflight", False)
        self._approval.preflight = True
        try:
            yield
        finally:
            self._approval.preflight = previous

    # ------------------------------------------------------------ pipeline
    def _run(
        self,
        action: ActionType,
        target: ResourceRef,
        execute: Callable[[], tuple[dict[str, Any], dict[str, Any] | None]],
        *,
        obj: Any = None,
        protect_objects: tuple[Any, ...] = (),
        state: CurrentState | None = None,
        severity: Severity = Severity.INFO,
        context: Mapping[str, Any] | None = None,
        reason: str = "",
        emit_k8s_event: bool = True,
    ) -> ActionResult:
        if getattr(self._approval, "novel", False):
            context = {**(context or {}), "novel": True}
        verdict = self.guardrails.evaluate(
            action, target, obj=obj, state=state, severity=severity, context=context, protect_objects=protect_objects
        )
        details: dict[str, Any] = {"reason": reason} if reason else {}
        rollback: dict[str, Any] | None = None
        approved_by = getattr(self._approval, "by", None)
        if approved_by and verdict.requires_approval:
            details["approved_by"] = approved_by
        if getattr(self._approval, "preflight", False):
            if not verdict.allowed:
                pre = ActionOutcome.BLOCKED
            elif verdict.requires_approval and not approved_by:
                pre = ActionOutcome.PENDING_APPROVAL
            else:
                pre = ActionOutcome.DRY_RUN
            return ActionResult(
                success=False,
                details={**details, "preflight": True},
                action_type=action.value,
                target=target,
                outcome=pre,
                requires_approval=verdict.requires_approval,
                guardrail_violations=verdict.violations,
            )

        if not verdict.allowed:
            outcome = ActionOutcome.BLOCKED
            GUARDRAIL_BLOCKS.labels(self.agent, action.value).inc()
        elif verdict.requires_approval and not approved_by:
            outcome = ActionOutcome.PENDING_APPROVAL
        elif self.dry_run:
            outcome = ActionOutcome.DRY_RUN
        else:
            started = time.monotonic()
            try:
                exec_details, rollback = execute()
                details.update(exec_details)
                outcome = ActionOutcome.SUCCEEDED
                self.guardrails.record(action, target)
            except Exception as exc:  # every attempt must end in an ActionEvent, whatever went wrong
                outcome = ActionOutcome.FAILED
                if not isinstance(exc, ActionError | ApiException):
                    log.exception("unexpected error in %s on %s", action.value, target)
                details["error"] = (
                    f"{exc.status} {exc.reason}: {(exc.body or '')[:300]}"
                    if isinstance(exc, ApiException)
                    else str(exc)
                )
            finally:
                ACTION_DURATION.labels(self.agent, action.value).observe(time.monotonic() - started)

        ACTIONS_TOTAL.labels(self.agent, action.value, outcome.value).inc()
        result = ActionResult(
            success=outcome is ActionOutcome.SUCCEEDED,
            details=details,
            rollback_info=rollback,
            action_type=action.value,
            target=target,
            outcome=outcome,
            requires_approval=verdict.requires_approval,
            guardrail_violations=verdict.violations,
        )
        self.sink.publish(
            ActionEvent(
                source_agent=self.agent,
                action_type=action.value,
                target_resource=target,
                result=outcome,
                details=details,
                rollback_info=rollback,
                guardrail_violations=verdict.violations,
            )
        )
        if emit_k8s_event:
            self._emit(target, action, outcome, details, verdict.violations)
        log.info("action %s on %s -> %s", action.value, target, outcome.value)
        return result

    def _emit(
        self,
        target: ResourceRef,
        action: ActionType,
        outcome: ActionOutcome,
        details: Mapping[str, Any],
        violations: list[str],
    ) -> None:
        """Best effort: a failed K8s Event must never fail the action itself."""
        bad = outcome in (ActionOutcome.BLOCKED, ActionOutcome.FAILED)
        parts = [f"[{self.agent}] {action.value} {outcome.value}"]
        if details.get("reason"):
            parts.append(f"reason: {details['reason']}")
        if violations:
            parts.append("guardrails: " + "; ".join(violations))
        if details.get("error"):
            parts.append(f"error: {details['error']}")
        reason = (
            "Agent"
            + "".join(p.title() for p in action.value.split("_"))
            + "".join(p.title() for p in outcome.value.split("_"))
        )
        try:
            self.k8s.create_event(
                target.namespace or "default",
                client.V1ObjectReference(
                    kind=target.kind,
                    name=target.name,
                    namespace=target.namespace,
                    uid=target.uid,
                    api_version=target.api_version,
                ),
                " | ".join(parts),
                type_="Warning" if bad else "Normal",
                reason=reason,
                component=self.agent,
            )
        except Exception:
            log.warning("could not emit K8s event for %s on %s", action.value, target, exc_info=True)

    @staticmethod
    def _last_action_patch(action: ActionType) -> dict[str, Any]:
        return {"metadata": {"annotations": {f"{LAST_ACTION_ANNOTATION_PREFIX}{action.value}": _now_iso()}}}

    def _owner_deployment(self, pod: client.V1Pod) -> client.V1Deployment | None:
        for o in pod.metadata.owner_references or []:
            if o.kind == "ReplicaSet" and o.controller:
                rs = self.k8s.apps.read_namespaced_replica_set(o.name, pod.metadata.namespace)
                for ro in rs.metadata.owner_references or []:
                    if ro.kind == "Deployment" and ro.controller:
                        return self.k8s.get_deployment(pod.metadata.namespace, ro.name)
        return None

    # ---------------------------------------------------------------- pods
    def restart_pod(
        self, namespace: str, pod_name: str, reason: str = "", severity: Severity = Severity.INFO
    ) -> ActionResult:
        pod = self.k8s.get_pod(namespace, pod_name)
        target = ResourceRef(kind="Pod", name=pod_name, namespace=namespace, uid=pod.metadata.uid, api_version="v1")
        dep = self._owner_deployment(pod)
        has_controller = any(o.controller for o in (pod.metadata.owner_references or []))
        state = CurrentState(
            pod_has_controller=has_controller,
            target_pod_ready=_ready(pod),
            ready_replicas=(dep.status.ready_replicas or 0) if dep and dep.status else None,
        )

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            deleted = self.k8s.delete_pod(namespace, pod_name)
            owner = dep.metadata.name if dep else None
            return (
                {"deleted": deleted, "owner_deployment": owner},
                {"reversible": False, "note": "pod is recreated by its controller", "owner_deployment": owner},
            )

        return self._run(
            ActionType.RESTART_POD,
            target,
            execute,
            obj=pod,
            protect_objects=(dep,) if dep else (),
            state=state,
            severity=severity,
            reason=reason,
        )

    # --------------------------------------------------------- deployments
    def _dep_target(self, dep: client.V1Deployment) -> ResourceRef:
        return ResourceRef(
            kind="Deployment",
            name=dep.metadata.name,
            namespace=dep.metadata.namespace,
            uid=dep.metadata.uid,
            api_version="apps/v1",
        )

    def scale_deployment(
        self, namespace: str, deployment: str, replicas: int, reason: str = "", severity: Severity = Severity.INFO
    ) -> ActionResult:
        dep = self.k8s.get_deployment(namespace, deployment)
        hpa = self.k8s.find_hpa_for_deployment(namespace, deployment)
        previous = dep.spec.replicas
        state = deployment_state(dep, hpa, target_replicas=replicas)

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            body = self._last_action_patch(ActionType.SCALE_DEPLOYMENT) | {"spec": {"replicas": replicas}}
            self.k8s.patch_deployment(namespace, deployment, body)
            return (
                {"from_replicas": previous, "to_replicas": replicas},
                {
                    "action": ActionType.SCALE_DEPLOYMENT.value,
                    "namespace": namespace,
                    "deployment": deployment,
                    "replicas": previous,
                },
            )

        return self._run(
            ActionType.SCALE_DEPLOYMENT,
            self._dep_target(dep),
            execute,
            obj=dep,
            state=state,
            severity=severity,
            reason=reason,
        )

    def adjust_hpa(
        self,
        namespace: str,
        deployment: str,
        min_replicas: int | None = None,
        max_replicas: int | None = None,
        reason: str = "",
        severity: Severity = Severity.INFO,
    ) -> ActionResult:
        dep = self.k8s.get_deployment(namespace, deployment)
        hpa = self.k8s.find_hpa_for_deployment(namespace, deployment)
        target = self._dep_target(dep)
        if hpa is None:

            def no_hpa() -> tuple[dict[str, Any], dict[str, Any] | None]:
                raise ActionError(f"no HPA targets deployment {namespace}/{deployment}")

            return self._run(ActionType.ADJUST_HPA, target, no_hpa, obj=dep, severity=severity, reason=reason)

        prev_min, prev_max = hpa.spec.min_replicas, hpa.spec.max_replicas
        new_min = prev_min if min_replicas is None else min_replicas
        new_max = prev_max if max_replicas is None else max_replicas
        state = deployment_state(dep, hpa, hpa_min_replicas=new_min, hpa_max_replicas=new_max)

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            self.k8s.patch_hpa(namespace, hpa.metadata.name, {"spec": {"minReplicas": new_min, "maxReplicas": new_max}})
            self.k8s.patch_deployment(namespace, deployment, self._last_action_patch(ActionType.ADJUST_HPA))
            return (
                {
                    "hpa": hpa.metadata.name,
                    "from": {"min": prev_min, "max": prev_max},
                    "to": {"min": new_min, "max": new_max},
                },
                {
                    "action": ActionType.ADJUST_HPA.value,
                    "namespace": namespace,
                    "deployment": deployment,
                    "min_replicas": prev_min,
                    "max_replicas": prev_max,
                },
            )

        return self._run(ActionType.ADJUST_HPA, target, execute, obj=dep, state=state, severity=severity, reason=reason)

    def patch_resources(
        self,
        namespace: str,
        deployment: str,
        container: str,
        cpu_request: str | None = None,
        mem_request: str | None = None,
        cpu_limit: str | None = None,
        mem_limit: str | None = None,
        reason: str = "",
        severity: Severity = Severity.INFO,
    ) -> ActionResult:
        dep = self.k8s.get_deployment(namespace, deployment)
        target = self._dep_target(dep)
        c = next((c for c in dep.spec.template.spec.containers if c.name == container), None)
        if c is None:

            def missing() -> tuple[dict[str, Any], dict[str, Any] | None]:
                raise ActionError(f"container '{container}' not found in {namespace}/{deployment}")

            return self._run(ActionType.PATCH_RESOURCES, target, missing, obj=dep, severity=severity, reason=reason)

        res = c.resources or client.V1ResourceRequirements()
        cur_req, cur_lim = dict(res.requests or {}), dict(res.limits or {})
        new_req = {k: v for k, v in (("cpu", cpu_request), ("memory", mem_request)) if v}
        new_lim = {k: v for k, v in (("cpu", cpu_limit), ("memory", mem_limit)) if v}
        nodes = node_state(self.k8s.list_nodes())
        state = CurrentState(
            current_memory_request=_quantity(cur_req.get("memory")),
            new_memory_request=_quantity(mem_request),
            current_cpu_request=(_quantity(cur_req.get("cpu")) or 0) * 1000 or None,
            new_cpu_request=(_quantity(cpu_request) or 0) * 1000 or None,
            max_node_allocatable_memory=nodes.max_node_allocatable_memory,
            max_node_allocatable_cpu=nodes.max_node_allocatable_cpu,
        )

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            for r in ("cpu", "memory"):
                req, lim = new_req.get(r, cur_req.get(r)), new_lim.get(r, cur_lim.get(r))
                if req and lim and _quantity(req) > _quantity(lim):
                    raise ActionError(f"{r} request {req} would exceed limit {lim}; pass a new {r} limit")
            resources: dict[str, Any] = {}
            if new_req:
                resources["requests"] = new_req
            if new_lim:
                resources["limits"] = new_lim
            body = self._last_action_patch(ActionType.PATCH_RESOURCES) | {
                "spec": {"template": {"spec": {"containers": [{"name": container, "resources": resources}]}}}
            }
            self.k8s.patch_deployment(namespace, deployment, body)
            return (
                {"container": container, "from": {"requests": cur_req, "limits": cur_lim}, "to": resources},
                {
                    "action": ActionType.PATCH_RESOURCES.value,
                    "namespace": namespace,
                    "deployment": deployment,
                    "container": container,
                    "cpu_request": cur_req.get("cpu"),
                    "mem_request": cur_req.get("memory"),
                    "cpu_limit": cur_lim.get("cpu"),
                    "mem_limit": cur_lim.get("memory"),
                },
            )

        return self._run(
            ActionType.PATCH_RESOURCES, target, execute, obj=dep, state=state, severity=severity, reason=reason
        )

    def rollback_deployment(
        self,
        namespace: str,
        deployment: str,
        revision: int | None = None,
        reason: str = "",
        severity: Severity = Severity.INFO,
    ) -> ActionResult:
        """Roll back to ``revision`` (default: the previous one) - same semantics as ``kubectl rollout undo``."""
        dep = self.k8s.get_deployment(namespace, deployment)
        target = self._dep_target(dep)
        current = int((dep.metadata.annotations or {}).get(REVISION_ANNOTATION, 0))

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            rss = self.k8s.list_replicasets_for_deployment(namespace, dep)
            by_rev = {int((rs.metadata.annotations or {}).get(REVISION_ANNOTATION, 0)): rs for rs in rss}
            if revision is not None:
                rev = revision
            else:
                older = [r for r in by_rev if r < current]
                if not older:
                    raise ActionError(f"no previous revision for {namespace}/{deployment} (current {current})")
                rev = max(older)
            if rev == current:
                raise ActionError(f"revision {rev} is already the current revision")
            rs = by_rev.get(rev)
            if rs is None:
                raise ActionError(f"revision {rev} not found (have {sorted(by_rev)})")
            template = client.ApiClient().sanitize_for_serialization(rs.spec.template)
            template.get("metadata", {}).get("labels", {}).pop("pod-template-hash", None)
            # list body => JSON patch: replace the whole pod template, like `kubectl rollout undo`
            self.k8s.patch_deployment(
                namespace, deployment, [{"op": "replace", "path": "/spec/template", "value": template}]
            )
            self.k8s.patch_deployment(namespace, deployment, self._last_action_patch(ActionType.ROLLBACK_DEPLOYMENT))
            return (
                {
                    "from_revision": current,
                    "to_revision": rev,
                    "images": [c["image"] for c in template["spec"]["containers"]],
                },
                {
                    "action": ActionType.ROLLBACK_DEPLOYMENT.value,
                    "namespace": namespace,
                    "deployment": deployment,
                    "revision": current,
                },
            )

        return self._run(ActionType.ROLLBACK_DEPLOYMENT, target, execute, obj=dep, severity=severity, reason=reason)

    def block_deployments(
        self, namespace: str, deployment: str, reason: str = "", severity: Severity = Severity.INFO
    ) -> ActionResult:
        """Stop GitOps deploys of a Deployment: Flux no longer applies Git changes to it.

        Sets ``kustomize.toolkit.fluxcd.io/reconcile: disabled`` on the in-cluster object (Flux's own
        per-resource switch) plus ``agents.io/deploys-blocked`` (+ ``-reason``). The running pods are
        untouched - unlike ``spec.paused``, this cannot freeze a rollback that is still rolling out.
        Only ``unblock_deployments``, which always needs a human's approval, lifts it.
        """
        dep = self.k8s.get_deployment(namespace, deployment)
        was_blocked = (dep.metadata.annotations or {}).get(FLUX_RECONCILE_ANNOTATION) == "disabled"

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            body = self._last_action_patch(ActionType.BLOCK_DEPLOYMENTS)
            body["metadata"]["annotations"].update(
                {
                    FLUX_RECONCILE_ANNOTATION: "disabled",
                    BLOCKED_ANNOTATION: _now_iso(),
                    BLOCKED_REASON_ANNOTATION: (reason or "blocked by an agent")[:250],
                }
            )
            self.k8s.patch_deployment(namespace, deployment, body)
            return (
                {"gitops": "disabled", "was_blocked": was_blocked},
                {"action": ActionType.UNBLOCK_DEPLOYMENTS.value, "namespace": namespace, "deployment": deployment},
            )

        return self._run(
            ActionType.BLOCK_DEPLOYMENTS, self._dep_target(dep), execute, obj=dep, severity=severity, reason=reason
        )

    def unblock_deployments(
        self, namespace: str, deployment: str, reason: str = "", severity: Severity = Severity.INFO
    ) -> ActionResult:
        """Hand the Deployment back to Flux: whatever Git has now is applied at the next reconcile."""
        dep = self.k8s.get_deployment(namespace, deployment)
        blocked_at = (dep.metadata.annotations or {}).get(BLOCKED_ANNOTATION)

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            body = self._last_action_patch(ActionType.UNBLOCK_DEPLOYMENTS)
            body["metadata"]["annotations"].update(
                {FLUX_RECONCILE_ANNOTATION: None, BLOCKED_ANNOTATION: None, BLOCKED_REASON_ANNOTATION: None}
            )
            self.k8s.patch_deployment(namespace, deployment, body)
            return (
                {"gitops": "enabled", "blocked_since": blocked_at},
                {"action": ActionType.BLOCK_DEPLOYMENTS.value, "namespace": namespace, "deployment": deployment},
            )

        return self._run(
            ActionType.UNBLOCK_DEPLOYMENTS, self._dep_target(dep), execute, obj=dep, severity=severity, reason=reason
        )

    # --------------------------------------------------------------- nodes
    @staticmethod
    def _node_target(node: client.V1Node) -> ResourceRef:
        return ResourceRef(kind="Node", name=node.metadata.name, uid=node.metadata.uid, api_version="v1")

    def _set_unschedulable(
        self, node_name: str, value: bool, action: ActionType, reason: str, severity: Severity
    ) -> ActionResult:
        node = self.k8s.get_node(node_name)
        state = node_state(self.k8s.list_nodes(), node_name, POOL_LABEL) if value else None

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            was = bool(node.spec and node.spec.unschedulable)
            self.k8s.patch_node(node_name, {"spec": {"unschedulable": value}})
            undo = ActionType.UNCORDON_NODE if value else ActionType.CORDON_NODE
            return (
                {"was_unschedulable": was, "unschedulable": value},
                None if was == value else {"action": undo.value, "node": node_name},
            )

        return self._run(
            action, self._node_target(node), execute, obj=node, state=state, severity=severity, reason=reason
        )

    def cordon_node(self, node_name: str, reason: str = "", severity: Severity = Severity.INFO) -> ActionResult:
        return self._set_unschedulable(node_name, True, ActionType.CORDON_NODE, reason, severity)

    def uncordon_node(self, node_name: str, reason: str = "", severity: Severity = Severity.INFO) -> ActionResult:
        return self._set_unschedulable(node_name, False, ActionType.UNCORDON_NODE, reason, severity)

    def drain_node(
        self, node_name: str, grace_period: int = 30, reason: str = "", severity: Severity = Severity.INFO
    ) -> ActionResult:
        """Cordon + evict every pod (Eviction API, PDBs respected) except DaemonSet and mirror pods."""
        node = self.k8s.get_node(node_name)
        state = node_state(self.k8s.list_nodes(), node_name, POOL_LABEL)

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            was = bool(node.spec and node.spec.unschedulable)
            if not was:
                self.k8s.patch_node(node_name, {"spec": {"unschedulable": True}})
            evicted, skipped, failed = [], [], {}
            for pod in self.k8s.list_pods_on_node(node_name):
                key = f"{pod.metadata.namespace}/{pod.metadata.name}"
                owners = pod.metadata.owner_references or []
                if (
                    any(o.kind == "DaemonSet" for o in owners)
                    or MIRROR_POD_ANNOTATION in (pod.metadata.annotations or {})
                    or pod.metadata.deletion_timestamp is not None
                    or (pod.status and pod.status.phase in ("Succeeded", "Failed"))
                ):
                    skipped.append(key)
                    continue
                try:
                    self.k8s.evict_pod(pod.metadata.namespace, pod.metadata.name, grace_period)
                    evicted.append(key)
                except ApiException as exc:
                    if exc.status == 404:
                        continue
                    failed[key] = f"{exc.status} {exc.reason}"
            details = {"evicted": evicted, "skipped": skipped, "failed": failed, "was_cordoned": was}
            rollback = {"action": ActionType.UNCORDON_NODE.value, "node": node_name}
            if failed:
                raise ActionError(f"{len(failed)} pod(s) could not be evicted (PDB?): {json.dumps(failed)}")
            return details, rollback

        return self._run(
            ActionType.DRAIN_NODE,
            self._node_target(node),
            execute,
            obj=node,
            state=state,
            severity=severity,
            reason=reason,
        )

    def cleanup_node(
        self,
        node_name: str,
        namespaces: Iterable[str] | None = None,
        reason: str = "",
        severity: Severity = Severity.INFO,
    ) -> ActionResult:
        """Delete finished (Succeeded/Failed) pods on a node to reclaim disk; ``namespaces`` limits the scope."""
        node = self.k8s.get_node(node_name)
        scope = set(namespaces) if namespaces else None

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            deleted, out_of_scope = [], []
            for pod in self.k8s.list_pods_on_node(node_name):
                if not pod.status or pod.status.phase not in ("Succeeded", "Failed"):
                    continue
                key = f"{pod.metadata.namespace}/{pod.metadata.name}"
                if scope is not None and pod.metadata.namespace not in scope:
                    out_of_scope.append(key)
                    continue
                if self.k8s.delete_pod(pod.metadata.namespace, pod.metadata.name):
                    deleted.append(key)
            return (
                {"deleted": deleted, "out_of_scope": out_of_scope},
                {"reversible": False, "note": "only finished pods were deleted"},
            )

        return self._run(
            ActionType.CLEANUP_NODE,
            self._node_target(node),
            execute,
            obj=node,
            severity=severity,
            reason=reason,
        )

    # -------------------------------------------------------- certificates
    def renew_certificate(
        self, namespace: str, certificate: str, reason: str = "", severity: Severity = Severity.INFO
    ) -> ActionResult:
        """Ask cert-manager to re-issue a Certificate now (what ``cmctl renew`` does): set the ``Issuing``
        condition to True. The current certificate stays in the Secret until the new one is issued."""
        cert = self.k8s.get_certificate(namespace, certificate)
        md = cert.get("metadata") or {}
        target = ResourceRef(
            kind="Certificate",
            name=certificate,
            namespace=namespace,
            uid=md.get("uid"),
            api_version=f"{CERT_MANAGER_GROUP}/{CERT_MANAGER_VERSION}",
        )

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            status = cert.get("status") or {}
            conditions = [dict(c) for c in status.get("conditions") or []]
            if any(c.get("type") == "Issuing" and c.get("status") == "True" for c in conditions):
                raise ActionError(f"certificate {namespace}/{certificate} is already being issued")
            issuing = {
                "type": "Issuing",
                "status": "True",
                "reason": "ManuallyTriggered",
                "message": f"Certificate re-issuance triggered by {self.agent}",
                "lastTransitionTime": _now_iso(),
                "observedGeneration": md.get("generation"),
            }
            conditions = [c for c in conditions if c.get("type") != "Issuing"] + [issuing]
            # merge patch replaces the list: send it whole, guarded by resourceVersion
            self.k8s.patch_certificate_status(
                namespace, certificate, {"conditions": conditions}, md.get("resourceVersion")
            )
            return (
                {"certificate": f"{namespace}/{certificate}", "not_after": status.get("notAfter")},
                {
                    "reversible": False,
                    "note": "re-issuance cannot be undone; the previous certificate stays valid until notAfter",
                },
            )

        return self._run(ActionType.RENEW_CERTIFICATE, target, execute, obj=cert, severity=severity, reason=reason)

    # -------------------------------------------------------------- events
    def create_event(
        self,
        namespace: str,
        regarding: ResourceRef | client.V1ObjectReference,
        message: str,
        type: str = "Normal",
        reason: str = "AgentNotice",
    ) -> ActionResult:
        ref = (
            regarding
            if isinstance(regarding, ResourceRef)
            else ResourceRef(
                kind=regarding.kind,
                name=regarding.name,
                namespace=regarding.namespace,
                uid=regarding.uid,
                api_version=regarding.api_version,
            )
        )

        def execute() -> tuple[dict[str, Any], dict[str, Any] | None]:
            ev = self.k8s.create_event(
                namespace,
                client.V1ObjectReference(
                    kind=ref.kind, name=ref.name, namespace=ref.namespace, uid=ref.uid, api_version=ref.api_version
                ),
                message,
                type_=type,
                reason=reason,
                component=self.agent,
            )
            return {"event": getattr(ev.metadata, "name", None), "message": message}, None

        # this action *is* the K8s event: don't emit a second one about it
        return self._run(ActionType.CREATE_EVENT, ref, execute, reason=reason, emit_k8s_event=False)


# ---------------------------------------------------------------------------
# module-level API (spec signatures)
# ---------------------------------------------------------------------------
_default: ActionExecutor | None = None


def configure(executor: ActionExecutor | None = None, **kwargs: Any) -> ActionExecutor:
    """Set the executor behind the module-level functions (``agent_name`` from AGENT_NAME by default)."""
    global _default
    _default = executor or ActionExecutor(kwargs.pop("agent_name", os.environ.get("AGENT_NAME", "agent")), **kwargs)
    return _default


def executor() -> ActionExecutor:
    return _default or configure()


def restart_pod(namespace: str, pod_name: str, **kw: Any) -> ActionResult:
    return executor().restart_pod(namespace, pod_name, **kw)


def scale_deployment(namespace: str, deployment: str, replicas: int, **kw: Any) -> ActionResult:
    return executor().scale_deployment(namespace, deployment, replicas, **kw)


def adjust_hpa(
    namespace: str, deployment: str, min_replicas: int | None = None, max_replicas: int | None = None, **kw: Any
) -> ActionResult:
    return executor().adjust_hpa(namespace, deployment, min_replicas, max_replicas, **kw)


def patch_resources(
    namespace: str,
    deployment: str,
    container: str,
    cpu_request: str | None = None,
    mem_request: str | None = None,
    cpu_limit: str | None = None,
    mem_limit: str | None = None,
    **kw: Any,
) -> ActionResult:
    return executor().patch_resources(
        namespace, deployment, container, cpu_request, mem_request, cpu_limit, mem_limit, **kw
    )


def rollback_deployment(namespace: str, deployment: str, revision: int | None = None, **kw: Any) -> ActionResult:
    return executor().rollback_deployment(namespace, deployment, revision, **kw)


def cordon_node(node_name: str, **kw: Any) -> ActionResult:
    return executor().cordon_node(node_name, **kw)


def uncordon_node(node_name: str, **kw: Any) -> ActionResult:
    return executor().uncordon_node(node_name, **kw)


def drain_node(node_name: str, grace_period: int = 30, **kw: Any) -> ActionResult:
    return executor().drain_node(node_name, grace_period, **kw)


def cleanup_node(node_name: str, namespaces: Iterable[str] | None = None, **kw: Any) -> ActionResult:
    return executor().cleanup_node(node_name, namespaces, **kw)


def create_event(
    namespace: str,
    regarding: ResourceRef | client.V1ObjectReference,
    message: str,
    type: str = "Normal",
    reason: str = "AgentNotice",
) -> ActionResult:
    return executor().create_event(namespace, regarding, message, type, reason)


def renew_certificate(namespace: str, certificate: str, **kw: Any) -> ActionResult:
    return executor().renew_certificate(namespace, certificate, **kw)
