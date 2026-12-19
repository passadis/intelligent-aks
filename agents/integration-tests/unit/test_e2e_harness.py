"""Unit tests of the integration-test harness and workload (no cluster). The scenarios themselves
(integration-tests/tests) need the live cluster and run through run.sh."""

import subprocess
import sys
import threading
import time
import urllib.request
from http.server import ThreadingHTTPServer
from unittest.mock import patch

import pytest

from e2e import workload
from e2e.cluster import E2E, RUN_LABEL, Cluster, Timeout, parse_ts, wait_for


@pytest.fixture
def cluster():
    c = object.__new__(Cluster)  # no kube config needed for the builders
    c.run_id, c.image = "0112345601", "acr.example.io/integration-tests:abc1234"
    return c


def test_deployment_is_marked_and_restricted(cluster):
    d = cluster.deployment(cluster.name("oom"), ["oom", "--mib", "256"], annotations={"agents.io/max-memory": "80Mi"})
    meta, pod = d["metadata"], d["spec"]["template"]
    assert meta["name"] == "e2e-oom-0112345601"
    assert meta["annotations"] == {E2E: "true", "agents.io/max-memory": "80Mi"}
    assert pod["metadata"]["annotations"][E2E] == "true"  # pods are marked too (restart_pod targets pods)
    assert meta["labels"][RUN_LABEL] == pod["metadata"]["labels"][RUN_LABEL] == "0112345601"
    c = pod["spec"]["containers"][0]
    assert c["command"] == ["python", "-m", "e2e.workload", "oom", "--mib", "256"]
    assert c["image"] == cluster.image
    assert c["securityContext"]["readOnlyRootFilesystem"] and c["securityContext"]["capabilities"]["drop"] == ["ALL"]
    assert pod["spec"]["securityContext"]["runAsNonRoot"] is True
    assert "readinessProbe" not in c


def test_http_deployment_and_service(cluster):
    name = cluster.name("load")
    d = cluster.deployment(name, ["serve"], http=True, replicas=2, cpu=("100m", "200m"))
    c = d["spec"]["template"]["spec"]["containers"][0]
    assert c["readinessProbe"]["httpGet"]["path"] == "/healthz"
    assert c["resources"]["limits"]["cpu"] == "200m" and d["spec"]["replicas"] == 2
    s = cluster.service(name)
    assert s["spec"]["selector"] == {"app.kubernetes.io/name": name}
    assert s["spec"]["ports"][0]["targetPort"] == "http"


def test_names_fit_kubernetes_limits(cluster):
    assert len(cluster.name("a-very-long-scenario-name-that-goes-on-and-on-forever")) <= 50


def test_wait_for_returns_value_or_times_out():
    calls = iter([None, [], ["found"]])
    with patch("e2e.cluster.time.sleep"):
        assert wait_for(lambda: next(calls), 60, "thing") == ["found"]
    with patch("e2e.cluster.time.sleep"), pytest.raises(Timeout, match="never"):
        wait_for(lambda: None, 0, "never")


def test_parse_ts():
    assert parse_ts("2026-12-15T09:01:31Z") == parse_ts("2026-12-15T09:01:31+00:00") > 0
    assert parse_ts(None) == 0


def test_crash_mode_exits_with_the_same_error():
    r = subprocess.run(
        [sys.executable, "-m", "e2e.workload", "crash", "--after", "0", "--code", "3"],
        capture_output=True,
        text=True,
        timeout=60,
        env={"PYTHONPATH": workload.__file__.rsplit("e2e", 1)[0]},
    )
    assert r.returncode == 3 and "simulated failure" in r.stderr


def test_serve_and_load(monkeypatch):
    servers: list[ThreadingHTTPServer] = []
    real_server = workload.ThreadingHTTPServer

    def capture(*args, **kwargs):
        s = real_server(*args, **kwargs)
        servers.append(s)
        return s

    monkeypatch.setattr(workload, "ThreadingHTTPServer", capture)
    t = threading.Thread(target=workload.serve, args=(0, 1), daemon=True)
    t.start()
    deadline = time.monotonic() + 10
    while not servers and time.monotonic() < deadline:
        time.sleep(0.05)
    port = servers[0].server_address[1]
    assert urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=5).read() == b"ok"
    assert urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5).read().startswith(b"burned")
    workload.load(f"http://127.0.0.1:{port}/", workers=2, seconds=0.5)
    servers[0].shutdown()


def test_burn_spins_for_the_requested_time():
    start = time.perf_counter()
    assert workload.burn(20) > 0
    assert time.perf_counter() - start >= 0.019


def test_cleanup_deletes_only_labelled_objects():
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from e2e import cleanup

    item = SimpleNamespace(metadata=SimpleNamespace(name="e2e-oom-0112345601"))
    apps, core = MagicMock(), MagicMock()
    apps.list_namespaced_deployment.return_value.items = [item]
    core.list_namespaced_service.return_value.items = [item]
    assert cleanup.cleanup(apps, core, "0112345601") == 2
    apps.list_namespaced_deployment.assert_called_once_with("web-apps", label_selector="agents.io/e2e-run=0112345601")
    assert cleanup.selector(None) == "agents.io/e2e-run"  # every run, still never unlabelled objects
    with pytest.raises(ValueError):
        cleanup.selector("x,app=web")  # no selector injection


def test_session_cleanup_spares_the_other_scenarios_of_the_run(cluster):
    """Regression (first live run): every scenario Job shares the run id; the platform Job's teardown
    deleted the workloads the other scenarios were still testing."""
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    def items(*names):
        return SimpleNamespace(items=[SimpleNamespace(metadata=SimpleNamespace(name=n)) for n in names])

    cluster.apps, cluster.core, cluster.created = MagicMock(), MagicMock(), set()
    cluster.create(cluster.deployment(cluster.name("oom"), ["oom"]))
    cluster.apps.list_namespaced_deployment.return_value = items(cluster.name("oom"), cluster.name("crash"))
    cluster.core.list_namespaced_service.return_value = items(cluster.name("load"))
    cluster.delete_run()
    deleted = [c.args[0] for c in cluster.apps.delete_namespaced_deployment.call_args_list]
    assert deleted == [cluster.name("oom")]  # e2e-crash-<run> belongs to another Job
    cluster.core.delete_namespaced_service.assert_not_called()
