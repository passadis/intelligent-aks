"""Feed parsing, pod resolution, the incident log (Table Storage REST) and settings."""

import json
from unittest.mock import MagicMock

import httpx
import pytest
from kubernetes.client.exceptions import ApiException
from orchestrator_builders import NOW, POD_A, WEB, action, escalation, not_found, pod

from agent_shared.loop import node_ref
from orchestrator_agent.config import Config
from orchestrator_agent.incidents import (
    MITIGATED,
    TABLE_API_VERSION,
    Incident,
    IncidentBook,
    MemoryStore,
    TableStore,
    iso,
)
from orchestrator_agent.signals import Collector, Resolver, parse
from shared_contracts.events import ActionOutcome, AgentEventPhase, ResourceRef, Severity


# ----------------------------------------------------------------- resolver
def _k8s(pods=None):
    k8s = MagicMock()
    pods = pods or {}

    def get_pod(ns, name):
        if name not in pods:
            raise not_found()
        return pods[name]

    k8s.get_pod.side_effect = get_pod
    k8s.owner_workload.side_effect = lambda p: ("ReplicaSet", p.metadata.owner_references[0].name)
    return k8s


def test_resolver_places_pods_on_their_deployment_and_node():
    k8s = _k8s({POD_A.name: pod(POD_A.name, node_name="n1")})
    r = Resolver(k8s, clock=lambda: NOW)
    assert r.locate(POD_A) == ("web-apps/Deployment/web", "n1")
    assert r.locate(POD_A) == ("web-apps/Deployment/web", "n1")
    assert k8s.get_pod.call_count == 1  # cached
    assert r.locate(node_ref("n2")) == (None, "n2")
    assert r.locate(WEB) == ("web-apps/Deployment/web", None)
    assert r.locate(ResourceRef(kind="ReplicaSet", name="web-7d4b9c8f6", namespace="web-apps"))[0] == (
        "web-apps/Deployment/web"
    )
    assert r.locate(ResourceRef(kind="Certificate", name="c", namespace="web-apps")) == (None, None)
    assert r.locate(None) == (None, None)


def test_resolver_guesses_the_deployment_of_a_gone_pod_and_keeps_what_it_knew():
    pods = {POD_A.name: pod(POD_A.name, node_name="n1")}
    now = [NOW]
    k8s = _k8s(pods)
    r = Resolver(k8s, ttl=60, clock=lambda: now[0])
    assert r.locate(ResourceRef(kind="Pod", name="api-5f6d7c8b9-abcde", namespace="shop")) == (
        "shop/Deployment/api",
        None,
    )
    r.locate(POD_A)
    del pods[POD_A.name]
    now[0] += 3600
    assert r.locate(POD_A) == ("web-apps/Deployment/web", "n1")


def test_resolver_survives_api_errors():
    k8s = MagicMock()
    k8s.get_pod.side_effect = ApiException(status=403, reason="Forbidden")
    assert Resolver(k8s).locate(POD_A) == ("web-apps/Deployment/web", None)


# -------------------------------------------------------------------- parse
def test_parse_escalations_and_actions():
    r = Resolver(_k8s({POD_A.name: pod(POD_A.name, node_name="n1")}))
    s = parse(
        escalation("pod-health-agent", "oom-at-max", POD_A, approval=True, severity=Severity.HIGH, phase="Approved"), r
    )
    assert s.kind == "escalation" and s.rules == ("oom-at-max",) and s.requires_approval
    assert s.phase is AgentEventPhase.APPROVED and s.handled and not s.pending and not s.terminal and s.awaiting
    assert s.workload == "web-apps/Deployment/web" and s.node == "n1" and s.severity is Severity.HIGH
    a = parse(action("node-pool-agent", "cordon_node", node_ref("n1"), result=ActionOutcome.FAILED), r)
    assert a.kind == "action" and a.outcome == "failed" and a.severity is Severity.HIGH and a.node == "n1"
    assert not a.awaiting and a.is_issue
    note = parse(escalation("security-agent", "runs-as-root", WEB), r)
    assert note.pending and not note.awaiting  # a notification to a human: nobody marks it handled
    assert parse({"metadata": {"name": "x"}, "spec": {"payload": {"kind": "bogus"}}}, r) is None


def test_collector_skips_old_and_own_events():
    k8s = _k8s()
    k8s.list_agent_events.return_value = [
        escalation("pod-health-agent", "x", WEB, at=NOW - 10),
        escalation("pod-health-agent", "x", WEB, at=NOW - 8000),
        escalation("orchestrator-agent", "no-rule-matched", WEB, at=NOW - 10),
    ]
    snap = Collector(k8s, "agents", 7200, clock=lambda: NOW).collect()
    assert len(snap.signals) == 1 and len(snap.by_name) == 3 and snap.listed
    k8s.list_agent_events.side_effect = RuntimeError("api down")
    snap = Collector(k8s, "agents", 7200, clock=lambda: NOW).collect()
    assert not snap.listed and not snap.signals


# ---------------------------------------------------------------- incidents
def _incident() -> Incident:
    inc = Incident.new("web-apps/Deployment/web", NOW)
    inc.add_event("escalation-1", "scaling-agent", Severity.HIGH, "cpu high at max", NOW)
    inc.add_event("escalation-2", "pod-health-agent", Severity.MEDIUM, "crashloop", NOW)
    inc.note("asked scaling-agent: scale_deployment {'replicas': 4}", NOW)
    inc.fired.add("capacity")
    inc.kind, inc.status, inc.suppressed_until = "capacity", MITIGATED, NOW + 60
    return inc


def test_incident_entity_has_the_step15_columns_and_round_trips():
    inc = _incident()
    e = inc.entity()
    for col in (
        "incident_id",
        "timestamp",
        "source_agent",
        "severity",
        "description",
        "actions_taken",
        "status",
        "resolution_notes",
    ):
        assert col in e
    assert e["PartitionKey"] == "2027-01" and e["RowKey"] == inc.incident_id == e["incident_id"]
    assert e["timestamp"] == iso(NOW) and e["source_agent"] == "pod-health-agent,scaling-agent"
    assert e["severity"] == "high" and e["description"] == "cpu high at max" and e["status"] == "mitigated"
    assert all(isinstance(v, str) for v in e.values())
    back = Incident.from_entity(json.loads(json.dumps(e)))
    assert back.incident_id == inc.incident_id and back.sources == inc.sources and back.events == inc.events
    assert back.fired == {"capacity"} and back.suppressed_until == NOW + 60 and back.opened == NOW
    assert back.actions_taken == inc.actions_taken and not back.dirty


def test_book_flush_retries_failed_writes():
    store = MagicMock()
    store.upsert.side_effect = [RuntimeError("503"), None]
    book = IncidentBook(store, clock=lambda: NOW)
    inc = book.get_or_open("web-apps/Deployment/web", NOW)
    assert book.flush() == 0 and inc.dirty and book.write_errors == 1
    assert book.flush() == 1 and not inc.dirty
    assert book.flush() == 0


def test_book_load_and_suppression_lookup():
    store = MemoryStore()
    inc = _incident()
    store.upsert(inc.entity())
    old = Incident.new("x", NOW - 90000)
    store.upsert(old.entity())
    book = IncidentBook(store, clock=lambda: NOW)
    book.load(7200)
    assert list(book.incidents) == [inc.incident_id]
    assert book.suppressed("web-apps/Deployment/web", NOW) is not None
    assert book.suppressed("web-apps/Deployment/web", NOW + 61) is None
    assert book.of_event("escalation-2").incident_id == inc.incident_id


# --------------------------------------------------------------- TableStore
def _table(handler) -> TableStore:
    return TableStore(
        "https://st.table.core.windows.net/", "incidents", httpx.Client(transport=httpx.MockTransport(handler))
    )


def test_table_store_rest_calls():
    calls = []

    def handler(req: httpx.Request) -> httpx.Response:
        calls.append(req)
        if req.method == "POST":
            return httpx.Response(409, json={"odata.error": {"code": "TableAlreadyExists"}})
        if req.method == "PUT":
            return httpx.Response(204)
        if "NextPartitionKey" not in req.url.params:
            return httpx.Response(
                200,
                json={"value": [{"RowKey": "a"}]},
                headers={"x-ms-continuation-NextPartitionKey": "p2", "x-ms-continuation-NextRowKey": "r2"},
            )
        return httpx.Response(200, json={"value": [{"RowKey": "b"}]})

    t = _table(handler)
    t.ensure()
    entity = _incident().entity()
    t.upsert(entity)
    rows = t.updated_since(NOW - 3600)
    assert [r["RowKey"] for r in rows] == ["a", "b"]
    post, put, get1, get2 = calls
    assert post.url.path == "/Tables" and json.loads(post.content) == {"TableName": "incidents"}
    assert put.url.path == f"/incidents(PartitionKey='2027-01',RowKey='{entity['RowKey']}')"
    assert "If-Match" not in put.headers and json.loads(put.content)["status"] == "mitigated"
    for req in calls:
        assert req.headers["x-ms-version"] == TABLE_API_VERSION and req.headers["x-ms-date"].endswith("GMT")
        assert req.headers["Accept"] == "application/json;odata=nometadata"
    assert get1.url.params["$filter"] == f"updated_at ge '{iso(NOW - 3600)}'"
    assert get2.url.params["NextPartitionKey"] == "p2" and get2.url.params["NextRowKey"] == "r2"


def test_table_store_raises_on_errors():
    t = _table(lambda req: httpx.Response(403, json={"odata.error": {"code": "AuthorizationPermissionMismatch"}}))
    with pytest.raises(httpx.HTTPStatusError):
        t.ensure()
    with pytest.raises(httpx.HTTPStatusError):
        t.upsert(_incident().entity())


# ------------------------------------------------------------------- config
def test_config_from_env():
    c = Config.from_env(
        {
            "AZURE_SUBSCRIPTION_ID": "s",
            "TABLE_ENDPOINT": "https://st.table.core.windows.net/",
            "NODE_HOTSPOT_AGENTS": "4",
            "SCALE_UP_FACTOR": "0.5",
            "SUPPRESS_SECONDS": "600",
        }
    )
    assert c.subscription_id == "s" and c.table_endpoint == "https://st.table.core.windows.net"
    assert c.node_hotspot_agents == 4 and c.scale_up_factor == 0.5 and c.suppress_seconds == 600
    d = Config.from_env({})
    assert d.table_name == "incidents" and d.correlation_window_seconds == 1800 and d.loop_interval_seconds == 30
