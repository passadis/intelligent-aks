import json

import httpx
import pytest

from deployment_agent.appinsights import AppInsightsClient, AppInsightsError
from deployment_agent.config import Config
from deployment_agent.observe import Signals

NOW = 1_800_000_000.0


class Api:
    def __init__(self, rows=None, fail_token=False):
        self.rows = [[600, 30, 250.0]] if rows is None else rows
        self.fail_token = fail_token
        self.token_calls = 0
        self.queries = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.url.host == "login.microsoftonline.com":
            self.token_calls += 1
            if self.fail_token:
                return httpx.Response(401, json={"error": "invalid_client", "secret": "do-not-log"})
            form = dict(x.split("=", 1) for x in request.content.decode().split("&"))
            assert form["client_assertion"] == "projected-sa-token"
            assert form["grant_type"] == "client_credentials" and form["client_id"] == "cid"
            assert "applicationinsights" in form["scope"]
            return httpx.Response(200, json={"access_token": "tok", "expires_in": 3600})
        assert request.headers["Authorization"] == "Bearer tok"
        assert request.url.path == "/v1/apps/app-1/query"
        self.queries.append(json.loads(request.content))
        cols = [{"name": "total"}, {"name": "failed"}, {"name": "p99"}]
        return httpx.Response(200, json={"tables": [{"name": "PrimaryResult", "columns": cols, "rows": self.rows}]})


@pytest.fixture
def token_file(tmp_path):
    p = tmp_path / "token"
    p.write_text("projected-sa-token\n")
    return str(p)


def client(api, token_file, clock=lambda: NOW):
    return AppInsightsClient(
        "app-1", "tenant", "cid", token_file, http=httpx.Client(transport=httpx.MockTransport(api)), clock=clock
    )


def test_request_signals_queries_the_role_in_the_window(token_file):
    api = Api()
    s = client(api, token_file).request_signals("store-api", NOW - 300, NOW)
    assert s == Signals("appinsights", 600.0, 0.05, 250.0)
    (q,) = api.queries
    assert 'cloud_RoleName == "store-api"' in q["query"] and "percentile(duration, 99)" in q["query"]
    assert q["timespan"].startswith("2027-01-15T07:55:00") and "/" in q["timespan"]


def test_no_requests_means_no_rates(token_file):
    assert client(Api(rows=[[0, 0, None]]), token_file).request_signals("x", NOW - 60, NOW) == Signals(
        "appinsights", 0.0, None, None
    )
    assert client(Api(rows=[]), token_file).request_signals("x", NOW - 60, NOW).requests == 0.0


def test_token_is_cached_until_close_to_expiry(token_file):
    api, t = Api(), [NOW]
    c = client(api, token_file, clock=lambda: t[0])
    c.request_signals("x", NOW - 60, NOW)
    c.request_signals("x", NOW - 60, NOW)
    assert api.token_calls == 1
    t[0] = NOW + 3600 - 299
    c.request_signals("x", NOW - 60, NOW)
    assert api.token_calls == 2


def test_token_failure_does_not_leak_the_response(token_file):
    with pytest.raises(AppInsightsError) as e:
        client(Api(fail_token=True), token_file).request_signals("x", NOW - 60, NOW)
    assert "do-not-log" not in str(e.value) and "HTTPStatusError" in str(e.value)


def test_suspicious_role_names_are_not_queried(token_file):
    api = Api()
    assert client(api, token_file).request_signals('x" | take 1 //', NOW - 60, NOW) is None
    assert api.queries == []


def test_from_env_needs_app_insights_and_workload_identity():
    full = {
        "APPINSIGHTS_APP_ID": "a",
        "AZURE_TENANT_ID": "t",
        "AZURE_CLIENT_ID": "c",
        "AZURE_FEDERATED_TOKEN_FILE": "/var/run/secrets/azure/tokens/azure-identity-token",
    }
    assert AppInsightsClient.from_env(full) is not None
    assert AppInsightsClient.from_env({**full, "AZURE_CLIENT_ID": ""}) is None


def test_config_from_env():
    cfg = Config.from_env({"MONITOR_SECONDS": "120", "WATCHED_NAMESPACES": "a, b", "ERROR_RATE_FLOOR": "0.05"})
    assert (cfg.monitor_seconds, cfg.watched_namespaces, cfg.error_rate_floor) == (120, ("a", "b"), 0.05)
    assert Config.from_env({}) == Config()
