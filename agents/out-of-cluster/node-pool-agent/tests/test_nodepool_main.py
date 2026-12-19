import time
from types import SimpleNamespace

from fastapi import Response
from nodepool_builders import issue, pending, snapshot, versions, view

from node_pool_agent import main


def test_status_before_first_loop(monkeypatch):
    monkeypatch.setattr(main.runtime, "agent", None)
    monkeypatch.setattr(main.runtime, "error", "ClientAuthenticationError: no identity")
    assert main.status() == {"ready": False, "error": "ClientAuthenticationError: no identity"}


def test_status_reports_last_snapshot(monkeypatch):
    snap = snapshot(
        [view(high={"cpu": 0.5})], not_ready=[issue()], pending_pods=[pending()], versions=versions((1, 37), (1, 37))
    )
    monkeypatch.setattr(main.runtime, "agent", SimpleNamespace(last_snapshot=snap, last_success=time.time()))
    out = main.status()
    assert out["ready"] and out["cluster"]["name"] == "aks-test"
    assert out["pools"][0]["name"] == "workload" and out["pools"][0]["high"] == {"cpu": 0.5}
    assert out["unschedulable"][0]["pod"] == "web-apps/web-abc-12345"
    assert out["not_ready"][0]["name"] == "aks-workload-1234-vmss000001"
    assert out["versions"]["behind"] == 0


def test_healthz_fails_when_the_loop_stalls(monkeypatch):
    monkeypatch.setattr(main.runtime, "poller", None)
    monkeypatch.setattr(main.runtime, "agent", SimpleNamespace(last_success=time.time()))
    r = Response()
    assert main.healthz(r)["ok"] and r.status_code == 200
    monkeypatch.setattr(main.runtime, "agent", SimpleNamespace(last_success=time.time() - 3600))
    r = Response()
    assert not main.healthz(r)["ok"] and r.status_code == 503


def test_metrics_endpoint_exposes_agent_gauges():
    body = main.metrics().body.decode()
    assert "agents_nodepool_autoscaler_max" in body
