"""Prometheus HTTP API helpers used by in-cluster agents.

Prometheus is kube-prometheus-stack (``kps-prometheus.monitoring.svc:9090``). Ingress traffic
metrics come from F5 NGINX Ingress Controller: ``nginx_ingress_controller_upstream_server_
response_latency_ms_{bucket,sum,count}`` with labels ``code`` and ``upstream`` where
``upstream = <namespace>-<ingress>-<host>-<service>-<port>`` for an Ingress and
``vs_<namespace>_<virtualserver>_<upstream>`` for a VirtualServer (upstream named after the service).
"""

from __future__ import annotations

import logging
import os
import re
from typing import Any

import httpx

log = logging.getLogger(__name__)

DEFAULT_PROMETHEUS_URL = "http://kps-prometheus.monitoring.svc:9090"
NGINX_LATENCY = "nginx_ingress_controller_upstream_server_response_latency_ms"


class PrometheusError(RuntimeError):
    pass


def _q(value: str) -> str:
    """Escape a value for use inside a PromQL double-quoted label matcher."""
    return value.replace("\\", "\\\\").replace('"', '\\"')


def _re(value: str) -> str:
    """Escape a literal for use inside a PromQL regex matcher."""
    return _q(re.escape(value))


_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400}


def duration_seconds(duration: str) -> int:
    """Seconds in a simple PromQL duration such as "30s", "5m", "1h" (one unit)."""
    m = re.fullmatch(r"(\d+)([smhd])", duration.strip())
    if not m:
        raise ValueError(f"unsupported duration {duration!r}")
    return int(m.group(1)) * _UNITS[m.group(2)]


def pod_regex(deployment: str) -> str:
    """Pods of a Deployment: <deployment>-<rs-hash>-<pod-suffix>."""
    return f"{_re(deployment)}-[a-z0-9]{{5,10}}-[a-z0-9]{{5}}"


def upstream_regex(namespace: str, service: str) -> str:
    """Ingress upstreams of ``service`` - both Ingress and VirtualServer naming."""
    ns, svc = _re(namespace), _re(service)
    return f"({ns}-.+-{svc}-[0-9]+|vs_{ns}_[^_]+_{svc})"


class PrometheusClient:
    def __init__(self, base_url: str | None = None, timeout: float = 10.0, http: httpx.Client | None = None) -> None:
        self.base_url = (base_url or os.environ.get("PROMETHEUS_URL") or DEFAULT_PROMETHEUS_URL).rstrip("/")
        self._http = http or httpx.Client(timeout=timeout)

    def close(self) -> None:
        self._http.close()

    # --------------------------------------------------------------- raw API
    def query(self, promql: str, at: float | None = None) -> list[dict[str, Any]]:
        """Instant query (evaluated now, or at unix time ``at``); returns the ``result`` list of a vector."""
        params: dict[str, Any] = {"query": promql}
        if at is not None:
            params["time"] = f"{at:.3f}"
        try:
            resp = self._http.get(f"{self.base_url}/api/v1/query", params=params)
            resp.raise_for_status()
            body = resp.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise PrometheusError(f"query failed: {promql}: {exc}") from exc
        if body.get("status") != "success":
            raise PrometheusError(f"query error: {promql}: {body.get('error')}")
        data = body.get("data", {})
        if data.get("resultType") == "scalar":
            return [{"metric": {}, "value": data["result"]}]
        return data.get("result", [])

    def query_range(self, promql: str, start: float, end: float, step: str = "1h") -> list[dict[str, Any]]:
        """Range query; returns the ``result`` list of a matrix ({"metric": {...}, "values": [[t, "v"], ...]})."""
        params = {"query": promql, "start": f"{start:.3f}", "end": f"{end:.3f}", "step": step}
        try:
            resp = self._http.get(f"{self.base_url}/api/v1/query_range", params=params)
            resp.raise_for_status()
            body = resp.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise PrometheusError(f"range query failed: {promql}: {exc}") from exc
        if body.get("status") != "success":
            raise PrometheusError(f"range query error: {promql}: {body.get('error')}")
        return body.get("data", {}).get("result", [])

    def query_value(self, promql: str, default: float | None = None, at: float | None = None) -> float | None:
        """First sample of an instant query as float (``default`` when empty/NaN)."""
        result = self.query(promql, at=at)
        if not result:
            return default
        value = float(result[0]["value"][1])
        return default if value != value else value  # NaN check

    def query_by(self, promql: str, label: str) -> dict[str, float]:
        """{label value: sample} for a vector result."""
        out: dict[str, float] = {}
        for r in self.query(promql):
            v = float(r["value"][1])
            if v == v:
                out[r["metric"].get(label, "")] = v
        return out

    # ------------------------------------------------------------- pods/CPU
    def pod_cpu_usage(self, namespace: str, pod: str, window: str = "5m") -> float | None:
        """CPU cores used by a pod (rate over ``window``)."""
        return self.query_value(
            f'sum(rate(container_cpu_usage_seconds_total{{namespace="{_q(namespace)}",'
            f'pod="{_q(pod)}",container!="",container!="POD"}}[{window}]))'
        )

    def pod_memory_usage(self, namespace: str, pod: str) -> float | None:
        """Working-set bytes of a pod."""
        return self.query_value(
            f'sum(container_memory_working_set_bytes{{namespace="{_q(namespace)}",'
            f'pod="{_q(pod)}",container!="",container!="POD"}})'
        )

    @staticmethod
    def _usage_ratio(sel: str, usage: str, resource: str, by: str = "") -> str:
        """sum(usage) / sum(requests) over the pods that exist *now*.

        Usage of a pod deleted a few minutes ago is still inside rate()/avg_over_time() windows; joining
        on the live request series (kube-state-metrics drops them with the pod) keeps it out.
        """
        requests = f'kube_pod_container_resource_requests{{{sel},resource="{resource}"}}'
        agg = f"sum by ({by}) " if by else "sum"
        return f"{agg}({usage} and on (namespace, pod, container) {requests}) / {agg}({requests})"

    def deployment_avg_cpu(self, namespace: str, deployment: str, window: str = "5m") -> float | None:
        """Average CPU utilisation of a Deployment's pods as a fraction of their requests (0..n)."""
        sel = f'namespace="{_q(namespace)}",pod=~"{pod_regex(deployment)}"'
        usage = f'rate(container_cpu_usage_seconds_total{{{sel},container!="",container!="POD"}}[{window}])'
        return self.query_value(self._usage_ratio(sel, usage, "cpu"))

    def deployment_avg_cpu_over(
        self, namespace: str, deployment: str, duration: str, step: str = "1m", fn: str = "min"
    ) -> float | None:
        """``fn`` (min/max/avg) of the 1m CPU utilisation over ``duration`` (sustained-load checks).

        None unless there is a sample at every step of the window: ``min_over_time`` of a series that is
        only 1 minute old would otherwise claim "above X for 5 minutes".
        """
        sel = f'namespace="{_q(namespace)}",pod=~"{pod_regex(deployment)}"'
        usage = f'rate(container_cpu_usage_seconds_total{{{sel},container!="",container!="POD"}}[2m])'
        sub = f"({self._usage_ratio(sel, usage, 'cpu')})[{duration}:{step}]"
        points = duration_seconds(duration) // duration_seconds(step)
        return self.query_value(f"{fn}_over_time({sub}) and count_over_time({sub}) >= {points}")

    def deployment_avg_memory(self, namespace: str, deployment: str) -> float | None:
        """Average memory working set of a Deployment's pods as a fraction of their requests."""
        sel = f'namespace="{_q(namespace)}",pod=~"{pod_regex(deployment)}"'
        usage = f'container_memory_working_set_bytes{{{sel},container!="",container!="POD"}}'
        return self.query_value(self._usage_ratio(sel, usage, "memory"))

    def deployment_container_memory(self, namespace: str, deployment: str, window: str = "5m") -> dict[str, float]:
        """{container: average working set / memory request (0..n)} over ``window`` across the live pods."""
        sel = f'namespace="{_q(namespace)}",pod=~"{pod_regex(deployment)}"'
        usage = f'avg_over_time(container_memory_working_set_bytes{{{sel},container!="",container!="POD"}}[{window}])'
        return self.query_by(self._usage_ratio(sel, usage, "memory", by="container"), "container")

    def replica_changes(self, namespace: str, deployment: str, window: str = "10m") -> float | None:
        """How often spec.replicas changed within ``window`` (HPA flapping)."""
        return self.query_value(
            f'changes(kube_deployment_spec_replicas{{namespace="{_q(namespace)}",deployment="{_q(deployment)}"}}'
            f"[{window}])",
            default=0.0,
        )

    # ---------------------------------------------------------------- nodes
    def node_allocatable_vs_requested(self, resource: str = "cpu") -> dict[str, dict[str, float]]:
        """Per node: allocatable, requested and ratio for ``cpu`` or ``memory``."""
        alloc = self.query_by(f'sum by (node) (kube_node_status_allocatable{{resource="{_q(resource)}"}})', "node")
        req = self.query_by(
            f'sum by (node) (kube_pod_container_resource_requests{{resource="{_q(resource)}"}}'
            " * on (namespace, pod) group_left() max by (namespace, pod) "
            '(kube_pod_status_phase{phase=~"Pending|Running"} == 1))',
            "node",
        )
        return {
            node: {"allocatable": a, "requested": req.get(node, 0.0), "ratio": (req.get(node, 0.0) / a) if a else 0.0}
            for node, a in alloc.items()
        }

    def node_conditions(
        self, conditions: tuple[str, ...] = ("DiskPressure", "MemoryPressure", "PIDPressure")
    ) -> dict[str, list[str]]:
        """{node: [active pressure conditions]}"""
        cond = "|".join(conditions)
        out: dict[str, list[str]] = {}
        for r in self.query(f'kube_node_status_condition{{condition=~"{cond}",status="true"}} == 1'):
            out.setdefault(r["metric"]["node"], []).append(r["metric"]["condition"])
        return out

    # -------------------------------------------------------------- restarts
    def container_restart_count(self, namespace: str, pod: str | None = None, window: str = "15m") -> dict[str, float]:
        """{pod: restarts within ``window``} for a namespace (or one pod)."""
        sel = f'namespace="{_q(namespace)}"' + (f',pod="{_q(pod)}"' if pod else "")
        return self.query_by(
            f"sum by (pod) (increase(kube_pod_container_status_restarts_total{{{sel}}}[{window}]))", "pod"
        )

    # ------------------------------------------------------------- traffic
    def request_rate(self, namespace: str, service: str, window: str = "5m", at: float | None = None) -> float | None:
        """Requests/s through the ingress to ``service`` (over ``window`` ending now / at ``at``)."""
        return self.query_value(
            f'sum(rate({NGINX_LATENCY}_count{{upstream=~"{upstream_regex(namespace, service)}"}}[{window}]))',
            default=0.0,
            at=at,
        )

    def request_rate_baseline(
        self, namespace: str, service: str, lookback: str = "1h", offset: str = "10m", window: str = "5m"
    ) -> float | None:
        """Average requests/s over ``lookback`` ending ``offset`` ago (the spike excluded)."""
        up = upstream_regex(namespace, service)
        return self.query_value(
            f'avg_over_time((sum(rate({NGINX_LATENCY}_count{{upstream=~"{up}"}}[{window}])))[{lookback}:{window}]'
            f" offset {offset})"
        )

    def error_rate(self, namespace: str, service: str, window: str = "5m", at: float | None = None) -> float | None:
        """Fraction of ingress responses for ``service`` that are 5xx (0..1)."""
        up = upstream_regex(namespace, service)
        return self.query_value(
            f'sum(rate({NGINX_LATENCY}_count{{upstream=~"{up}",code=~"5.."}}[{window}]))'
            f' / sum(rate({NGINX_LATENCY}_count{{upstream=~"{up}"}}[{window}]))',
            default=0.0,
            at=at,
        )

    def latency_quantile(
        self, namespace: str, service: str, quantile: float = 0.99, window: str = "5m", at: float | None = None
    ) -> float | None:
        """Upstream response latency quantile in milliseconds."""
        up = upstream_regex(namespace, service)
        return self.query_value(
            f'histogram_quantile({quantile}, sum by (le) (rate({NGINX_LATENCY}_bucket{{upstream=~"{up}"}}[{window}])))',
            at=at,
        )
