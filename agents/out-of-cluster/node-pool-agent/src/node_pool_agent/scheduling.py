"""Could a pod run in a node pool? A small subset of the scheduler's predicates, checked against one node of
the pool (AKS pools are homogeneous: same VM size, labels and taints on every node):

* nodeSelector and required node affinity (In / NotIn / Exists / DoesNotExist / Gt / Lt);
* NoSchedule / NoExecute taints against the pod's tolerations;
* the pod's requests (containers summed, init containers at their max) against the node's allocatable.

Inter-pod affinity, topology spread and volume zones are not considered: the answer is "a fresh node of
this pool could take the pod", which is what raising the pool's autoscaler max can give.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from kubernetes.utils import parse_quantity


@dataclass(frozen=True)
class Requests:
    cpu: float = 0.0  # cores
    memory: float = 0.0  # bytes

    def describe(self) -> str:
        return f"{self.cpu:g} CPU / {self.memory / 2**20:.0f}Mi"


def _q(value: Any) -> float:
    return float(parse_quantity(str(value))) if value not in (None, "") else 0.0


def _container_requests(c: Any) -> Requests:
    req = (c.resources.requests if c.resources else None) or {}
    return Requests(_q(req.get("cpu")), _q(req.get("memory")))


def pod_requests(spec: Any) -> Requests:
    cpu = sum(_container_requests(c).cpu for c in spec.containers or [])
    mem = sum(_container_requests(c).memory for c in spec.containers or [])
    for c in spec.init_containers or []:
        r = _container_requests(c)
        cpu, mem = max(cpu, r.cpu), max(mem, r.memory)
    overhead = spec.overhead or {}
    return Requests(cpu + _q(overhead.get("cpu")), mem + _q(overhead.get("memory")))


def _expr_matches(expr: Any, labels: dict[str, str]) -> bool:
    value = labels.get(expr.key)
    values = expr.values or []
    match expr.operator:
        case "In":
            return value in values
        case "NotIn":
            return value not in values
        case "Exists":
            return expr.key in labels
        case "DoesNotExist":
            return expr.key not in labels
        case "Gt" | "Lt":
            try:
                a, b = int(value or ""), int(values[0])
            except (ValueError, IndexError):
                return False
            return a > b if expr.operator == "Gt" else a < b
    return False


def _affinity_ok(spec: Any, labels: dict[str, str]) -> bool:
    na = spec.affinity.node_affinity if spec.affinity else None
    required = na.required_during_scheduling_ignored_during_execution if na else None
    if not required or not required.node_selector_terms:
        return True
    # terms are ORed, expressions inside a term ANDed
    return any(all(_expr_matches(e, labels) for e in (t.match_expressions or [])) for t in required.node_selector_terms)


def _tolerates(taint: Any, tolerations: list[Any]) -> bool:
    for t in tolerations:
        if t.effect and t.effect != taint.effect:
            continue
        if t.operator == "Exists" and (not t.key or t.key == taint.key):
            return True
        if (t.operator in (None, "", "Equal")) and t.key == taint.key and (t.value or "") == (taint.value or ""):
            return True
    return False


def accepts(spec: Any, node: Any) -> bool:
    """Labels, affinity and taints of ``node`` allow the pod (resources not considered)."""
    labels = node.metadata.labels or {}
    if any(labels.get(k) != v for k, v in (spec.node_selector or {}).items()):
        return False
    if not _affinity_ok(spec, labels):
        return False
    tolerations = spec.tolerations or []
    return all(
        _tolerates(taint, tolerations)
        for taint in (node.spec.taints if node.spec else None) or []
        if taint.effect in ("NoSchedule", "NoExecute")
    )


def allocatable(node: Any) -> Requests:
    alloc = (node.status.allocatable if node.status else None) or {}
    return Requests(_q(alloc.get("cpu")), _q(alloc.get("memory")))


def fits_empty_node(req: Requests, node: Any) -> bool:
    """The pod would fit on an empty node like ``node`` (DaemonSet overhead ignored)."""
    a = allocatable(node)
    return req.cpu <= a.cpu and req.memory <= a.memory
