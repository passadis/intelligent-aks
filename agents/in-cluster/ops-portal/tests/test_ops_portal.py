from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient
from kubernetes.client.exceptions import ApiException

from ops_portal.app import create_app
from ops_portal.store import Decision, DecisionError, Store
from shared_contracts.events import (
    ActionEvent,
    ActionOutcome,
    EscalationEvent,
    ResourceRef,
    Severity,
    to_agent_event,
)

NOW = 1_800_000_000.0
USER = {"X-Forwarded-Email": "ops@example.com"}


def approval(age=600, phase=None, requires_approval=True, to="human", proposed=None):
    e = EscalationEvent(
        source_agent="pod-health-agent",
        recommendation="OOMKilled at the memory cap",
        severity=Severity.HIGH,
        target_resource=ResourceRef(kind="Deployment", name="web", namespace="web-apps"),
        escalate_to=to,
        requires_approval=requires_approval,
        timestamp=datetime.fromtimestamp(NOW - age, UTC),
        context={"proposed_action": proposed} if proposed else {},
    )
    obj = to_agent_event(e)
    obj["metadata"]["resourceVersion"] = "11"
    if phase:
        obj["status"] = {"phase": phase, "handledBy": "someone"}
    return obj


@pytest.fixture
def k8s():
    m = MagicMock()
    m.list_agent_events.return_value = []
    m.get_agent_event.return_value = None
    m.patch_agent_event_status.side_effect = lambda ns, name, status, resource_version=None: {
        **m.get_agent_event.return_value,
        "status": status,
    }
    return m


@pytest.fixture
def store(k8s):
    return Store(k8s, clock=lambda: NOW)


# ===================================================================== store
def test_approve_writes_status_with_precondition(store, k8s):
    obj = approval()
    k8s.get_agent_event.return_value = obj
    view = store.decide(obj["metadata"]["name"], Decision.APPROVE, "ops@example.com", " looks right ")
    ns, name, status = k8s.patch_agent_event_status.call_args.args
    assert k8s.patch_agent_event_status.call_args.kwargs == {"resource_version": "11"}
    assert (ns, name) == ("agents", obj["metadata"]["name"])
    assert status["phase"] == "Approved" and status["approvedBy"] == "ops@example.com"
    assert status["approvedAt"] == status["handledAt"] == "2027-01-15T08:00:00Z"
    assert status["message"] == "approved by ops@example.com: looks right"
    assert view.phase == "Approved"


def test_reject(store, k8s):
    k8s.get_agent_event.return_value = approval()
    store.decide("x", Decision.REJECT, "ops@example.com")
    status = k8s.patch_agent_event_status.call_args.args[2]
    assert status["phase"] == "Rejected" and "approvedBy" not in status


@pytest.mark.parametrize(
    ("obj", "code", "text"),
    [
        (None, 404, "no such event"),
        (approval(to="scaling-agent"), 400, "not an approval request"),
        (approval(requires_approval=False), 400, "not an approval request"),
        (approval(phase="Rejected"), 409, "already decided: Rejected by someone"),
        (approval(age=3700), 409, "approval window"),
    ],
)
def test_decision_rules(store, k8s, obj, code, text):
    k8s.get_agent_event.return_value = obj
    with pytest.raises(DecisionError) as err:
        store.decide("x", Decision.APPROVE, "ops@example.com")
    assert err.value.status_code == code and text in str(err.value)
    k8s.patch_agent_event_status.assert_not_called()


def test_concurrent_decision_conflict(store, k8s):
    k8s.get_agent_event.return_value = approval()
    k8s.patch_agent_event_status.side_effect = ApiException(status=409)
    with pytest.raises(DecisionError, match="someone else changed"):
        store.decide("x", Decision.APPROVE, "ops@example.com")


def test_listing_filters_and_pending(store, k8s):
    pending, old, other = approval(age=60), approval(age=3700), approval(to="scaling-agent", requires_approval=False)
    k8s.list_agent_events.return_value = [old, other, pending]
    assert [v.name for v in store.events()] == [v["metadata"]["name"] for v in (pending, other, old)]
    assert [v.name for v in store.pending_approvals()] == [pending["metadata"]["name"]]
    assert [v.name for v in store.events(agent="scaling-agent")] == [other["metadata"]["name"]]
    assert store.events(type_="action") == []
    assert len(store.events(phase="Pending")) == 3


def action(age=600, result=ActionOutcome.SUCCEEDED, agent="scaling-agent"):
    return to_agent_event(
        ActionEvent(
            source_agent=agent,
            action_type="scale_deployment",
            target_resource=ResourceRef(kind="Deployment", name="web", namespace="web-apps"),
            result=result,
            timestamp=datetime.fromtimestamp(NOW - age, UTC),
        )
    )


def test_overview_counts_one_listing(store, k8s):
    k8s.list_agent_events.return_value = [
        approval(age=60),  # pending approval, this hour
        approval(age=3700, to="scaling-agent", requires_approval=False),  # agent-to-agent escalation
        action(age=120),
        action(age=7300, result=ActionOutcome.FAILED),
        action(age=200_000, result=ActionOutcome.BLOCKED, agent="pod-health-agent"),  # > 24 h: no hourly bucket
    ]
    ov = store.overview(type_="action")
    k8s.list_agent_events.assert_called_once()
    assert [v.spec["eventType"] for v in ov.events] == ["action"] * 3  # filtered timeline
    assert ov.total == 5 and len(ov.pending) == 1  # counts ignore the filter
    assert ov.by_type == {"escalation": 2, "action": 3}
    assert (ov.actions_succeeded, ov.actions_failed, ov.actions_blocked) == (1, 1, 1)
    assert ov.success_rate == 50 and ov.escalations_to_human == 1
    assert ov.by_agent == [("pod-health-agent", 3), ("scaling-agent", 2)]
    assert ov.agents == ["pod-health-agent", "scaling-agent"]
    assert len(ov.hourly) == 24 and sum(n for _, n in ov.hourly) == 4 and ov.hourly_max == 2
    # NOW is exactly 08:00 UTC: the current-hour bucket is still empty, minutes-old events are in 07:00
    assert ov.hourly[-4:] == [("05:00", 1), ("06:00", 1), ("07:00", 2), ("08:00", 0)]
    assert ov.updated == "2027-01-15T08:00:00Z"


def test_overview_without_events(store):
    ov = store.overview()
    assert ov.success_rate is None and ov.hourly_max == 0 and ov.by_agent == [] and ov.pending == []


# ======================================================================= app
@pytest.fixture
def notifier():
    n = MagicMock()
    n.link.side_effect = lambda name: f"https://ops.example.com/events/{name}"
    return n


@pytest.fixture
def client(store, notifier):
    app = create_app(store, notifier, {"portal_host": "ops.example.com", "grafana_url": "https://grafana.example.com"})
    return TestClient(app)


def test_index_lists_pending_and_timeline(client, k8s):
    obj = approval(proposed={"action_type": "patch_resources", "parameters": {}})
    k8s.list_agent_events.return_value = [obj]
    r = client.get("/", headers=USER)
    assert r.status_code == 200
    assert 'Pending approvals <span class="pill">1</span>' in r.text
    assert f"/approvals/{obj['metadata']['name']}" in r.text
    assert "action: patch_resources" in r.text
    assert "ops@example.com" in r.text and "https://grafana.example.com" in r.text


def test_approval_page_preselects_decision(client, k8s):
    k8s.get_agent_event.return_value = approval()
    r = client.get("/approvals/x?decision=reject", headers=USER)
    assert r.status_code == 200 and 'class="reject selected"' in r.text
    assert "No automated action is attached" in r.text


def test_unknown_event_404(client):
    assert client.get("/events/nope", headers=USER).status_code == 404


def test_post_decision_redirects_and_notifies(client, k8s, notifier):
    k8s.get_agent_event.return_value = approval()
    r = client.post(
        "/approvals/x",
        content="decision=approve&comment=ok",
        headers={**USER, "Content-Type": "application/x-www-form-urlencoded", "Origin": "https://ops.example.com"},
        follow_redirects=False,
    )
    assert r.status_code == 303 and r.headers["location"] == "/events/x"
    (n,), _ = notifier.notify.call_args
    assert n.agent == "ops-portal" and n.action == "APPROVED" and "(by ops@example.com)" in n.details


def test_post_requires_user_valid_decision_and_same_origin(client, k8s):
    k8s.get_agent_event.return_value = approval()
    form = {"Content-Type": "application/x-www-form-urlencoded"}
    assert client.post("/approvals/x", content="decision=approve", headers=form).status_code == 401
    assert client.post("/approvals/x", content="decision=maybe", headers={**USER, **form}).status_code == 400
    evil = {**USER, **form, "Origin": "https://evil.example.com"}
    assert client.post("/approvals/x", content="decision=approve", headers=evil).status_code == 403
    k8s.patch_agent_event_status.assert_not_called()


def test_post_shows_decision_errors(client, k8s):
    k8s.get_agent_event.return_value = approval(phase="Approved")
    r = client.post(
        "/approvals/x",
        content="decision=reject",
        headers={**USER, "Content-Type": "application/x-www-form-urlencoded"},
    )
    assert r.status_code == 409 and "already decided" in r.text


def test_healthz(client):
    assert client.get("/healthz").json() == {"status": "ok"}


def test_portal_does_not_need_kopf():
    """The portal image has no kopf: importing the portal must not import it."""
    import os
    import subprocess
    import sys

    code = (
        "import sys; sys.modules['kopf'] = None\n"  # any 'import kopf' now raises ImportError
        "import ops_portal.app, ops_portal.store, agent_shared.notifications, agent_shared.agent_events"
    )
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p)}
    subprocess.run([sys.executable, "-c", code], check=True, env=env)


def test_late_click_explains_the_outcome(client, k8s):
    obj = approval(age=3800)
    obj["status"] = {"phase": "Rejected", "handledBy": "auto-reject", "handledAt": "2027-01-15T07:26:58Z"}
    k8s.get_agent_event.return_value = obj
    r = client.get("/approvals/x?decision=approve", headers=USER)
    assert "Your approve was not recorded" in r.text and "Rejected by auto-reject at 2027-01-15T07:26:58Z" in r.text
    assert 'name="decision"' not in r.text  # no form

    k8s.get_agent_event.return_value = approval(age=3800)  # expired, janitor not run yet
    assert "Too late to approve" in client.get("/approvals/x?decision=approve", headers=USER).text


def test_e2e_events_get_a_badge(client, k8s):
    real, test = approval(), approval()
    test["metadata"]["name"] += "-e2e"
    test["metadata"]["labels"]["agents.io/e2e"] = "true"
    k8s.list_agent_events.return_value = [real, test]
    r = client.get("/", headers=USER)
    assert r.text.count('<span class="pill e2e">E2E</span>') == 2  # pending list + timeline, test event only
    k8s.get_agent_event.return_value = test
    assert "E2E test</span>" in client.get(f"/events/{test['metadata']['name']}", headers=USER).text
    k8s.get_agent_event.return_value = real
    assert "E2E test</span>" not in client.get(f"/events/{real['metadata']['name']}", headers=USER).text


def test_overview_page_shows_stats_and_charts(client, k8s):
    k8s.list_agent_events.return_value = [action(age=120), action(age=300, result=ActionOutcome.FAILED), approval()]
    page = client.get("/", headers=USER).text
    assert "Action success rate" in page and ">50<small>%</small>" in page
    assert "1 succeeded · 1 failed" in page
    assert 'aria-label="07:00 UTC: 3 events"' in page  # hourly column with its accessible label
    assert 'href="/?agent=scaling-agent#timeline"' in page  # events-by-agent bar links to the filtered timeline
    assert '<option value="pod-health-agent">' in page  # agent filter suggestions
    assert client.get("/", headers=USER).status_code == 200


@pytest.mark.parametrize(
    ("obj", "label"),
    [
        (approval(age=600), ("Awaiting approval", "Pending")),
        (approval(age=3700), ("Expired", "Expired")),  # past the hour, not yet auto-rejected
        (approval(requires_approval=False), ("For info", "Info")),  # informs a human, nothing to decide
        (approval(to="scaling-agent", requires_approval=False), ("Pending", "Pending")),  # agent has not handled it
        (approval(phase="Approved"), ("Approved", "Approved")),
    ],
)
def test_status_label(store, k8s, obj, label):
    k8s.list_agent_events.return_value = [obj]
    assert store.events()[0].status_label == label


def test_quick_decisions_on_overview_and_info_notice(client, k8s):
    pending, info = approval(age=60), approval(requires_approval=False)
    k8s.list_agent_events.return_value = [pending, info]
    page = client.get("/", headers=USER).text
    assert f'<form method="post" action="/approvals/{pending["metadata"]["name"]}" class="quick"' in page
    assert page.count('class="quick"') == 1  # only the open approval request gets buttons
    assert ">For info</span>" in page and ">Awaiting approval</span>" in page
    k8s.get_agent_event.return_value = info
    detail = client.get(f"/events/{info['metadata']['name']}", headers=USER).text
    assert "For information only." in detail and 'name="decision"' not in detail
