import base64
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest
from kubernetes.client.exceptions import ApiException

from agent_shared.agent_events import Handling
from agent_shared.remote import (
    AKS_SERVER_SCOPE,
    AgentEventPoller,
    BearerAuth,
    aks_api_client,
    aks_k8s_client,
    kubeconfig_endpoint,
)
from shared_contracts.events import AgentEventPhase

CA = base64.b64encode(b"-----BEGIN CERTIFICATE-----\nfake\n-----END CERTIFICATE-----\n").decode()
KUBECONFIG = f"""
apiVersion: v1
kind: Config
clusters:
- name: aks-test
  cluster:
    server: https://aks-test.hcp.swedencentral.azmk8s.io:443
    certificate-authority-data: {CA}
users:
- name: clusterUser
  user:
    exec: {{command: kubelogin}}
"""


class FakeCredential:
    def __init__(self):
        self.scopes = []

    def get_token(self, *scopes, **_):
        self.scopes.extend(scopes)
        return SimpleNamespace(token=f"tok-{len(self.scopes)}", expires_on=0)


def test_kubeconfig_endpoint_reads_server_and_ca():
    for raw in (KUBECONFIG, KUBECONFIG.encode()):
        assert kubeconfig_endpoint(raw) == ("https://aks-test.hcp.swedencentral.azmk8s.io:443", CA)


def test_bearer_auth_adds_entra_token():
    cred = FakeCredential()
    seen = {}

    def handler(request):
        seen["auth"] = request.headers["Authorization"]
        return httpx.Response(200, json={})

    with httpx.Client(transport=httpx.MockTransport(handler), auth=BearerAuth(cred, "scope/.default")) as http:
        http.get("https://example.test/api")
    assert seen["auth"] == "Bearer tok-1"
    assert cred.scopes == ["scope/.default"]


def test_aks_api_client_uses_ca_and_refreshes_tokens():
    cred = FakeCredential()
    api = aks_api_client("https://aks-test:443", CA, cred)
    cfg = api.configuration
    assert cfg.host == "https://aks-test:443" and cfg.verify_ssl
    assert Path(cfg.ssl_ca_cert).read_bytes() == base64.b64decode(CA)
    # the header the generated API classes actually send (auth_settings), fresh token per request
    assert cfg.auth_settings()["BearerToken"]["value"] == "Bearer tok-2"
    assert cfg.auth_settings()["BearerToken"]["value"] == "Bearer tok-3"
    assert set(cred.scopes) == {AKS_SERVER_SCOPE}
    k8s = aks_k8s_client(api)
    assert k8s.core.api_client is api and k8s.custom.api_client is api


def event(name, phase=None, handled_by=None, rv="1"):
    obj = {"metadata": {"name": name, "resourceVersion": rv}, "spec": {}}
    if phase or handled_by:
        obj["status"] = {k: v for k, v in {"phase": phase, "handledBy": handled_by}.items() if v}
    return obj


@pytest.fixture
def agent():
    a = MagicMock()
    a.name = "node-pool-agent"
    a.handle_agent_event.return_value = Handling(AgentEventPhase.RESOLVED, "done")
    a.handle_approval.return_value = Handling(AgentEventPhase.RESOLVED, "executed")
    return a


def poller(agent, inbox=(), approvals=(), **kw):
    k8s = MagicMock()
    k8s.list_agent_events.side_effect = lambda ns, sel: list(
        inbox if "target-agent=node-pool-agent" in sel else approvals
    )
    return AgentEventPoller(agent, k8s, **kw), k8s


def test_inbox_events_without_status_or_pending_are_handled_once(agent):
    inbox = [
        event("new"),
        event("pending", "Pending"),
        event("done", "Resolved", "node-pool-agent"),
        event("human", "Rejected"),
    ]
    p, k8s = poller(agent, inbox=inbox)
    assert p.poll_once() == 2
    assert [c.args[0]["metadata"]["name"] for c in agent.handle_agent_event.call_args_list] == ["new", "pending"]
    ns, name, status = k8s.patch_agent_event_status.call_args_list[0].args
    assert (ns, name, status["phase"], status["handledBy"]) == ("agents", "new", "Resolved", "node-pool-agent")
    assert k8s.patch_agent_event_status.call_args_list[0].kwargs == {"resource_version": "1"}
    selectors = [c.args[1] for c in k8s.list_agent_events.call_args_list]
    assert selectors == [
        "agents.io/target-agent=node-pool-agent",
        "agents.io/source-agent=node-pool-agent,agents.io/target-agent=human,agents.io/requires-approval=true",
    ]


def test_only_approved_requests_go_to_handle_approval(agent):
    approvals = [event("a", "Approved"), event("p", "Pending"), event("r", "Resolved")]
    p, k8s = poller(agent, approvals=approvals)
    assert p.poll_once() == 1
    agent.handle_approval.assert_called_once()
    assert k8s.patch_agent_event_status.call_args.args[1] == "a"


def test_approval_without_action_is_left_alone(agent):
    agent.handle_approval.return_value = None
    p, k8s = poller(agent, approvals=[event("a", "Approved")])
    assert p.poll_once() == 0
    k8s.patch_agent_event_status.assert_not_called()


def test_conflict_is_skipped_and_errors_never_raise(agent):
    p, k8s = poller(agent, inbox=[event("new")])
    k8s.patch_agent_event_status.side_effect = ApiException(status=409)
    assert p.poll_once() == 1
    assert p.last_success is not None
    k8s.list_agent_events.side_effect = ApiException(status=403)
    p.last_success = None
    assert p.poll_once() == 0
    assert p.last_success is None


def test_maintenance_runs_each_poll(agent):
    task = MagicMock()
    p, _ = poller(agent, maintenance=(task,))
    p.poll_once()
    p.poll_once()
    assert task.call_count == 2
