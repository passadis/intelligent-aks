import re

import httpx
import pytest

from agent_shared.metrics import PrometheusClient, PrometheusError, duration_seconds, pod_regex, upstream_regex


def vector(*samples):
    """samples: (labels, value)"""
    return {
        "status": "success",
        "data": {"resultType": "vector", "result": [{"metric": m, "value": [1.0, str(v)]} for m, v in samples]},
    }


class FakeProm:
    def __init__(self, responses=None, default=None):
        self.queries: list[str] = []
        self.responses = responses or []
        self.default = default if default is not None else vector()

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/v1/query"
        q = request.url.params["query"]
        self.queries.append(q)
        for pattern, body in self.responses:
            if pattern in q:
                return httpx.Response(200, json=body)
        return httpx.Response(200, json=self.default)


def prom(handler) -> PrometheusClient:
    return PrometheusClient(base_url="http://prom:9090/", http=httpx.Client(transport=httpx.MockTransport(handler)))


# ------------------------------------------------------------------- raw API
def test_base_url_from_env(monkeypatch):
    monkeypatch.setenv("PROMETHEUS_URL", "http://custom:9090/")
    assert PrometheusClient().base_url == "http://custom:9090"
    monkeypatch.delenv("PROMETHEUS_URL")
    assert PrometheusClient().base_url == "http://kps-prometheus.monitoring.svc:9090"


def test_query_value():
    p = prom(FakeProm(default=vector(({}, 0.42))))
    assert p.query_value("up") == pytest.approx(0.42)


def test_query_value_empty_and_nan_use_default():
    assert prom(FakeProm()).query_value("up", default=7.0) == 7.0
    assert prom(FakeProm(default=vector(({}, "NaN")))).query_value("up") is None


def test_scalar_result():
    body = {"status": "success", "data": {"resultType": "scalar", "result": [1.0, "3"]}}
    assert prom(FakeProm(default=body)).query_value("scalar(1)") == 3.0


def test_query_error_status():
    body = {"status": "error", "error": "parse error"}
    with pytest.raises(PrometheusError, match="parse error"):
        prom(FakeProm(default=body)).query("bad(")


def test_http_errors_raise_prometheus_error():
    with pytest.raises(PrometheusError):
        prom(lambda r: httpx.Response(503, text="down")).query("up")

    def refuse(r):
        raise httpx.ConnectError("refused")

    with pytest.raises(PrometheusError):
        prom(refuse).query("up")


def test_query_by_skips_nan():
    p = prom(FakeProm(default=vector(({"pod": "a"}, 1), ({"pod": "b"}, "NaN"))))
    assert p.query_by("x", "pod") == {"a": 1.0}


# ------------------------------------------------------------------- helpers
def test_regexes_match_real_names():
    assert re.fullmatch(pod_regex("store-front").replace("\\\\", "\\"), "store-front-7d9f8b6c5d-x2k8p")
    assert not re.fullmatch(pod_regex("store").replace("\\\\", "\\"), "store-front-7d9f8b6c5d-x2k8p")
    up = upstream_regex("web-apps", "store-front").replace("\\\\", "\\")
    assert re.fullmatch(up, "web-apps-store-store.aks.example.com-store-front-80")
    assert not re.fullmatch(up, "web-apps-store-admin.aks.example.com-store-admin-80")
    admin = upstream_regex("web-apps", "store-admin").replace("\\\\", "\\")
    assert re.fullmatch(admin, "vs_web-apps_store-admin_store-admin")  # VirtualServer upstream
    assert not re.fullmatch(admin, "vs_other_store-admin_store-admin")


def test_label_values_are_escaped():
    fake = FakeProm()
    prom(fake).pod_cpu_usage('ns"x', "p")
    assert 'namespace="ns\\"x"' in fake.queries[0]


def test_pod_cpu_and_memory_queries():
    fake = FakeProm(default=vector(({}, 0.25)))
    p = prom(fake)
    assert p.pod_cpu_usage("web-apps", "web-1") == 0.25
    assert p.pod_memory_usage("web-apps", "web-1") == 0.25
    assert "rate(container_cpu_usage_seconds_total{" in fake.queries[0] and "[5m]" in fake.queries[0]
    assert 'pod="web-1"' in fake.queries[1] and "container_memory_working_set_bytes" in fake.queries[1]


def test_deployment_utilisation_queries():
    fake = FakeProm(default=vector(({}, 0.8)))
    p = prom(fake)
    assert p.deployment_avg_cpu("web-apps", "store-front") == 0.8
    assert p.deployment_avg_memory("web-apps", "store-front") == 0.8
    assert p.deployment_avg_cpu_over("web-apps", "store-front", "15m", fn="max") == 0.8
    assert 'resource="cpu"' in fake.queries[0] and "store\\\\-front" in fake.queries[0]
    assert 'resource="memory"' in fake.queries[1]
    assert fake.queries[2].startswith("max_over_time((") and "[15m:1m]" in fake.queries[2]
    # sustained = a sample at every step of the window (a young series must not qualify)
    assert fake.queries[2].endswith("[15m:1m]) >= 15") and " and count_over_time((" in fake.queries[2]


@pytest.mark.parametrize(("d", "s"), [("30s", 30), ("5m", 300), ("1h", 3600), ("2d", 172800)])
def test_duration_seconds(d, s):
    assert duration_seconds(d) == s


@pytest.mark.parametrize("bad", ["5", "1h30m", "m", "5w"])
def test_duration_seconds_rejects(bad):
    with pytest.raises(ValueError):
        duration_seconds(bad)


def test_node_allocatable_vs_requested():
    fake = FakeProm(
        responses=[
            ("kube_node_status_allocatable", vector(({"node": "n1"}, 4), ({"node": "n2"}, 4))),
            ("kube_pod_container_resource_requests", vector(({"node": "n1"}, 3))),
        ]
    )
    out = prom(fake).node_allocatable_vs_requested("cpu")
    assert out["n1"] == {"allocatable": 4.0, "requested": 3.0, "ratio": 0.75}
    assert out["n2"]["ratio"] == 0.0


def test_node_conditions():
    fake = FakeProm(
        default=vector(
            ({"node": "n1", "condition": "MemoryPressure"}, 1),
            ({"node": "n1", "condition": "DiskPressure"}, 1),
            ({"node": "n2", "condition": "PIDPressure"}, 1),
        )
    )
    assert prom(fake).node_conditions() == {"n1": ["MemoryPressure", "DiskPressure"], "n2": ["PIDPressure"]}


def test_container_restart_count():
    fake = FakeProm(default=vector(({"pod": "a"}, 4)))
    assert prom(fake).container_restart_count("web-apps", window="15m") == {"a": 4.0}
    assert "increase(kube_pod_container_status_restarts_total" in fake.queries[0] and "[15m]" in fake.queries[0]
    prom(fake).container_restart_count("web-apps", pod="a")
    assert 'pod="a"' in fake.queries[1]


def test_ingress_traffic_helpers():
    fake = FakeProm(default=vector(({}, 0.02)))
    p = prom(fake)
    assert p.request_rate("web-apps", "store-front") == 0.02
    assert p.error_rate("web-apps", "store-front") == 0.02
    assert p.latency_quantile("web-apps", "store-front", 0.99) == 0.02
    assert "nginx_ingress_controller_upstream_server_response_latency_ms_count" in fake.queries[0]
    assert 'code=~"5.."' in fake.queries[1]
    assert fake.queries[2].startswith("histogram_quantile(0.99,") and "_bucket" in fake.queries[2]


def test_traffic_defaults_to_zero_without_samples():
    p = prom(FakeProm())
    assert p.request_rate("web-apps", "idle") == 0.0
    assert p.error_rate("web-apps", "idle") == 0.0


def test_deployment_container_memory():
    fake = FakeProm(default=vector(({"container": "app"}, 0.9), ({"container": "sidecar"}, 0.2)))
    assert prom(fake).deployment_container_memory("web-apps", "web") == {"app": 0.9, "sidecar": 0.2}
    q = fake.queries[0]
    assert "sum by (container)" in q and "avg_over_time(container_memory_working_set_bytes" in q and "[5m]" in q
    assert 'resource="memory"' in q and pod_regex("web") in q


def test_replica_changes():
    fake = FakeProm(default=vector(({}, 5)))
    assert prom(fake).replica_changes("web-apps", "web", "10m") == 5.0
    assert 'changes(kube_deployment_spec_replicas{namespace="web-apps",deployment="web"}[10m])' in fake.queries[0]
    assert prom(FakeProm()).replica_changes("web-apps", "web") == 0.0


def test_request_rate_baseline():
    fake = FakeProm(default=vector(({}, 2.5)))
    assert prom(fake).request_rate_baseline("web-apps", "store-front", lookback="1h") == 2.5
    q = fake.queries[0]
    assert q.startswith("avg_over_time((sum(rate(") and "[1h:5m] offset 10m)" in q
    assert upstream_regex("web-apps", "store-front") in q
    assert prom(FakeProm()).request_rate_baseline("web-apps", "x") is None


@pytest.mark.parametrize(
    ("method", "args", "resource"),
    [
        ("deployment_avg_cpu", ("web-apps", "web"), "cpu"),
        ("deployment_avg_cpu_over", ("web-apps", "web", "5m"), "cpu"),
        ("deployment_avg_memory", ("web-apps", "web"), "memory"),
        ("deployment_container_memory", ("web-apps", "web"), "memory"),
    ],
)
def test_usage_counts_only_live_pods(method, args, resource):
    """Pods deleted minutes ago are still in rate()/avg_over_time(); the join on live requests drops them."""
    fake = FakeProm(default=vector(({"container": "app"}, 0.5)))
    getattr(prom(fake), method)(*args)
    q = fake.queries[0]
    live = (
        f'kube_pod_container_resource_requests{{namespace="web-apps",pod=~"{pod_regex("web")}",resource="{resource}"}}'
    )
    join = f"and on (namespace, pod, container) {live}"
    assert join in q


def test_queries_can_be_evaluated_in_the_past():
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(dict(request.url.params))
        return httpx.Response(200, json=vector(({}, 0.5)))

    p = prom(handler)
    assert p.error_rate("web-apps", "store-front", "1800s", at=1_800_000_000.0) == 0.5
    p.latency_quantile("web-apps", "store-front", 0.99, "60s")
    assert seen[0]["time"] == "1800000000.000" and "[1800s]" in seen[0]["query"]
    assert "time" not in seen[1]
