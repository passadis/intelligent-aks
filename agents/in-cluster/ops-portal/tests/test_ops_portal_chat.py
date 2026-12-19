"""Step 18: the admin chat - read-only tools, proposals become AgentEvents, Claude (mocked) never acts."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest
from fastapi.testclient import TestClient
from kubernetes import client

from ops_portal.app import create_app
from ops_portal.chat import CallLimit, Chat, ChatSettings, ChatTools
from ops_portal.store import Store
from shared_contracts.events import EscalationEvent, ResourceRef, from_agent_event, to_agent_event

NOW = 1_800_000_000.0
USER = {"X-Forwarded-Email": "ops@example.com"}
SETTINGS = ChatSettings(base_url="https://foundry.example/anthropic", orchestrator_url="https://orch.internal")


def pod(name="web-1", reason=None, restarts=0):
    waiting = client.V1ContainerStateWaiting(reason=reason) if reason else None
    return client.V1Pod(
        metadata=client.V1ObjectMeta(name=name, namespace="web-apps"),
        spec=client.V1PodSpec(
            node_name="n1",
            containers=[
                client.V1Container(name="app", image="x", env=[client.V1EnvVar(name="DB_PASSWORD", value="s3cret")])
            ],
        ),
        status=client.V1PodStatus(
            phase="Running",
            container_statuses=[
                client.V1ContainerStatus(
                    name="app",
                    image="x",
                    image_id="i",
                    ready=reason is None,
                    restart_count=restarts,
                    state=client.V1ContainerState(waiting=waiting),
                )
            ],
        ),
    )


@pytest.fixture
def k8s():
    m = MagicMock()
    m.list_agent_events.return_value = []
    m.list_pods.return_value = [pod(), pod("web-2", "CrashLoopBackOff", 7)]
    m.get_pod.side_effect = lambda ns, name: pod(name)
    m.get_events.return_value = []
    m.list_nodes.return_value = [
        client.V1Node(
            metadata=client.V1ObjectMeta(name="n1", labels={"kubernetes.azure.com/agentpool": "workload"}),
            spec=client.V1NodeSpec(),
            status=client.V1NodeStatus(conditions=[client.V1NodeCondition(type="Ready", status="True")]),
        )
    ]
    return m


@pytest.fixture
def tools(k8s):
    def prom(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/incidents":
            return httpx.Response(200, json=[{"incident_id": "inc-1", "status": "open"}])
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": {"resultType": "vector", "result": [{"metric": {"a": "b"}, "value": [1, "42"]}]},
            },
        )

    http = httpx.Client(transport=httpx.MockTransport(prom))
    return ChatTools(k8s, Store(k8s, clock=lambda: NOW), SETTINGS, http=http, clock=lambda: NOW)


# ---------------------------------------------------------------- tools
def test_read_only_tools(tools):
    out, err = tools.run("list_pods", {"unhealthy_only": True}, "u")
    assert not err and "web-2" in out and "CrashLoopBackOff" in out and "web-1" not in out
    out, _ = tools.run("cluster_summary", {}, "u")
    assert '"workload"' in out and "web-apps/web-2: 7" in out
    out, _ = tools.run("prometheus_query", {"query": "up"}, "u")
    assert '"42"' in out
    out, _ = tools.run("incidents", {"status": "open"}, "u")
    assert "inc-1" in out


def test_describe_never_shows_env_values(tools):
    out, err = tools.run("describe", {"kind": "Pod", "namespace": "web-apps", "name": "web-1"}, "u")
    assert not err and "s3cret" not in out and "DB_PASSWORD" not in out


def test_tool_errors_are_returned_not_raised(tools, k8s):
    k8s.get_deployment.side_effect = RuntimeError("boom")
    out, err = tools.run("describe", {"kind": "Deployment", "namespace": "web-apps", "name": "x"}, "u")
    assert err and "boom" in out
    assert tools.run("delete_everything", {}, "u")[1]


def test_propose_action_creates_an_agent_event_for_the_orchestrator(tools, k8s):
    out, err = tools.run(
        "propose_action",
        {
            "action_type": "adjust_hpa",
            "target_kind": "Deployment",
            "namespace": "web-apps",
            "name": "web",
            "parameters": {"max_replicas": 12},
            "reasoning": "CPU at 90% with HPA at max",
        },
        "ops@example.com",
    )
    assert not err and "Nothing has been changed" in out
    ns, obj = k8s.create_agent_event.call_args.args
    event = from_agent_event(obj)
    assert ns == "agents" and isinstance(event, EscalationEvent)
    assert event.source_agent == "ops-portal" and event.escalate_to == "orchestrator-agent"
    plan = event.context["proposed_plan"]
    assert plan["proposed_by"] == "ops@example.com" and plan["steps"][0]["parameters"] == {"max_replicas": 12}
    k8s.patch_deployment.assert_not_called()


@pytest.mark.parametrize(
    ("args", "msg"),
    [
        ({"action_type": "delete_pvc", "target_kind": "Deployment", "name": "x"}, "cannot be proposed"),
        ({"action_type": "restart_pod", "target_kind": "Deployment", "name": "x", "namespace": "n"}, "acts on a Pod"),
        ({"action_type": "rollback_deployment", "target_kind": "Deployment", "name": "x"}, "namespace is required"),
    ],
)
def test_invalid_proposals_are_refused(tools, k8s, args, msg):
    out, _ = tools.run("propose_action", {**args, "reasoning": "r"}, "u")
    assert msg in out
    k8s.create_agent_event.assert_not_called()


# ----------------------------------------------------------------- chat loop
class FakeMessages:
    def __init__(self, replies):
        self.replies, self.calls = list(replies), []

    def create(self, **kw):
        self.calls.append(kw)
        return self.replies.pop(0)


def resp(stop, *blocks):
    return SimpleNamespace(
        stop_reason=stop,
        content=list(blocks),
        usage=SimpleNamespace(
            input_tokens=1000, output_tokens=100, cache_read_input_tokens=0, cache_creation_input_tokens=0
        ),
    )


def text(t):
    return SimpleNamespace(type="text", text=t)


def tool_use(name, inp, id_="t1"):
    return SimpleNamespace(type="tool_use", name=name, input=inp, id=id_)


def test_chat_runs_tools_and_answers(tools):
    msgs = FakeMessages(
        [resp("tool_use", tool_use("list_pods", {"unhealthy_only": True})), resp("end_turn", text("web-2 crashloops"))]
    )
    chat = Chat(SETTINGS, tools, client=SimpleNamespace(messages=msgs))
    turn = chat.ask([{"role": "user", "content": "what is broken?"}], "ops@example.com")
    assert turn.reply == "web-2 crashloops" and turn.error is None
    assert [t["name"] for t in turn.tools] == ["list_pods"]
    second = msgs.calls[1]["messages"]
    assert second[1]["role"] == "assistant" and second[2]["content"][0]["type"] == "tool_result"
    assert "web-2" in second[2]["content"][0]["content"]
    assert msgs.calls[0]["system"][0]["text"].startswith("You are the operations assistant")
    assert {t["name"] for t in msgs.calls[0]["tools"]} >= {"propose_action", "prometheus_query"}
    assert turn.usage["input_tokens"] == 2000 and turn.cost_usd == pytest.approx(0.012)


def test_chat_stops_at_the_tool_round_limit(tools):
    settings = ChatSettings(base_url="x", max_tool_rounds=2)
    msgs = FakeMessages([resp("tool_use", tool_use("cluster_summary", {})) for _ in range(3)])
    turn = Chat(settings, tools, client=SimpleNamespace(messages=msgs)).ask([{"role": "user", "content": "q"}], "u")
    assert "stopped after 2 tool rounds" in turn.error and len(msgs.calls) == 2


def test_chat_call_limit():
    clock = [NOW]
    limit = CallLimit(2, clock=lambda: clock[0])
    assert limit.acquire() and limit.acquire() and not limit.acquire()
    clock[0] += 3601
    assert limit.acquire()


def test_chat_refusal_and_bad_history(tools):
    chat = Chat(SETTINGS, tools, client=SimpleNamespace(messages=FakeMessages([resp("refusal")])))
    assert "declined" in chat.ask([{"role": "user", "content": "q"}], "u").error
    assert chat.ask([{"role": "assistant", "content": "hi"}], "u").error


# ------------------------------------------------------------------ routes
def test_chat_routes(k8s, tools):
    msgs = FakeMessages([resp("end_turn", text("all good"))])
    chat = Chat(SETTINGS, tools, client=SimpleNamespace(messages=msgs))
    app = create_app(Store(k8s, clock=lambda: NOW), settings={"portal_host": "ops.example.com"}, chat=chat)
    c = TestClient(app)
    assert "Ask Claude" in c.get("/chat", headers=USER).text
    r = c.post("/chat/api", json={"messages": [{"role": "user", "content": "status?"}]}, headers=USER)
    assert r.status_code == 200 and r.json()["reply"] == "all good"
    assert c.post("/chat/api", json={"messages": []}).status_code == 401
    bad = {**USER, "Origin": "https://evil.example"}
    assert c.post("/chat/api", json={"messages": []}, headers=bad).status_code == 403


def test_chat_off_without_foundry(k8s):
    c = TestClient(create_app(Store(k8s, clock=lambda: NOW)))
    assert c.get("/chat", headers=USER).status_code == 404
    assert "Ask Claude" not in c.get("/", headers=USER).text


def test_event_page_shows_a_proposed_plan(k8s):
    e = EscalationEvent(
        source_agent="orchestrator-agent",
        recommendation="Claude (90%): web saturated",
        target_resource=ResourceRef(kind="Deployment", name="web", namespace="web-apps"),
        escalate_to="human",
        requires_approval=True,
        timestamp=datetime.fromtimestamp(NOW - 60, UTC),
        context={
            "proposed_plan": {
                "steps": [
                    {
                        "action_type": "adjust_hpa",
                        "target": {"kind": "Deployment", "namespace": "web-apps", "name": "web"},
                        "parameters": {"max_replicas": 12},
                        "reasoning": "more headroom",
                    }
                ]
            }
        },
    )
    obj = to_agent_event(e)
    k8s.get_agent_event.return_value = obj
    k8s.list_agent_events.return_value = [obj]
    c = TestClient(create_app(Store(k8s, clock=lambda: NOW)))
    page = c.get(f"/approvals/{obj['metadata']['name']}", headers=USER).text
    assert "adjust_hpa" in page and "more headroom" in page and "orchestrator-agent runs these steps" in page
    assert "plan: adjust_hpa" in c.get("/", headers=USER).text


def test_settings_from_env():
    s = ChatSettings.from_env({"FOUNDRY_BASE_URL": "https://a/anthropic/", "ORCHESTRATOR_URL": "https://o/"})
    assert s.enabled and s.base_url == "https://a/anthropic" and s.orchestrator_url == "https://o"
    assert not ChatSettings.from_env({}).enabled
