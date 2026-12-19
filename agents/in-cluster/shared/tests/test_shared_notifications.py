import json

import httpx
import pytest
from k8s_builders import NS

from agent_shared.loop import deployment_ref
from agent_shared.notifications import (
    Notification,
    NotificationSink,
    Notifier,
    slack_payload,
    teams_payload,
)
from shared_contracts.events import (
    ActionEvent,
    ActionOutcome,
    DecisionEvent,
    EscalationEvent,
    Severity,
    agent_event_name,
)

PORTAL = "https://ops.example.com"
SLACK = "https://hooks.slack.com/services/T/B/secret"
TEAMS = "https://prod.westeurope.logic.azure.com/workflows/x"
WEB = deployment_ref(NS, "web")


def test_line_format():
    n = Notification("scaling-agent", "scale_deployment", "deployment/web-apps/web", "4 -> 6", confidence=0.9)
    assert n.line == "[scaling-agent] scale_deployment on deployment/web-apps/web: 4 -> 6 (confidence: 90%)"
    assert Notification("a", "x", "r", "d").line.endswith("(confidence: n/a)")


def test_slack_payload_with_approval_buttons():
    n = Notification("pod-health-agent", "APPROVAL REQUEST", "pod/a/b", "d", severity=Severity.HIGH, approval="esc-1")
    p = slack_payload(n, PORTAL + "/")
    assert p["text"] == n.line
    (actions,) = [b for b in p["blocks"] if b["type"] == "actions"]
    urls = [e["url"] for e in actions["elements"]]
    assert urls == [f"{PORTAL}/approvals/esc-1?decision=approve", f"{PORTAL}/approvals/esc-1?decision=reject"]
    assert "Auto-rejected after 1 hour" in json.dumps(p)


def test_slack_payload_without_approval_or_portal():
    n = Notification("a", "x", "r", "d", approval="esc-1", link=f"{PORTAL}/events/e")
    p = slack_payload(n, None)  # no portal configured: no buttons
    assert not [b for b in p["blocks"] if b["type"] == "actions"]
    assert f"<{PORTAL}/events/e|details>" in json.dumps(p)


def test_teams_adaptive_card():
    n = Notification("a", "APPROVAL REQUEST", "r", "d", approval="esc-1", severity=Severity.HIGH)
    card = teams_payload(n, PORTAL)["attachments"][0]["content"]
    assert card["type"] == "AdaptiveCard"
    assert [a["title"] for a in card["actions"]] == ["Approve", "Reject"]
    assert card["body"][0]["text"] == n.line


# ------------------------------------------------------------------ Notifier
@pytest.fixture
def secrets(tmp_path):
    (tmp_path / "slack-webhook-url").write_text(SLACK + "\n")
    return tmp_path


def recording(status=200):
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((str(request.url), json.loads(request.content)))
        return httpx.Response(status)

    return calls, httpx.Client(transport=httpx.MockTransport(handler))


def test_notifier_reads_webhooks_from_files(secrets):
    calls, http = recording()
    notifier = Notifier("a", secrets_dir=secrets, portal_url=PORTAL, http=http, background=False)
    assert notifier.channels() == [("slack", SLACK)]
    (secrets / "teams-webhook-url").write_text(TEAMS)  # picked up without a restart
    assert notifier.send(Notification("a", "x", "r", "d")) == 2
    assert [u for u, _ in calls] == [SLACK, TEAMS]
    assert calls[1][1]["type"] == "message"


def test_notifier_without_files_or_disabled_sends_nothing(tmp_path, secrets):
    calls, http = recording()
    empty = tmp_path / "empty"
    empty.mkdir()
    assert Notifier("a", secrets_dir=empty, http=http, background=False).send(Notification("a", "x", "r", "d")) == 0
    Notifier("a", secrets_dir=secrets, http=http, background=False, enabled=False).notify(
        Notification("a", "x", "r", "d")
    )
    assert calls == []


def test_notifier_failure_never_raises_nor_logs_the_url(secrets, caplog):
    calls, http = recording(status=500)
    notifier = Notifier("a", secrets_dir=secrets, http=http, background=False)
    assert notifier.send(Notification("a", "x", "r", "d")) == 0
    assert "secret" not in caplog.text and "slack notification failed" in caplog.text

    def boom(request):
        raise httpx.ConnectError(f"cannot reach {request.url}")

    notifier.http = httpx.Client(transport=httpx.MockTransport(boom))
    assert notifier.send(Notification("a", "x", "r", "d")) == 0
    assert "secret" not in caplog.text


def test_notifier_from_env(monkeypatch, secrets):
    monkeypatch.setenv("NOTIFY_SECRETS_DIR", str(secrets))
    monkeypatch.setenv("OPS_PORTAL_URL", PORTAL)
    monkeypatch.setenv("NOTIFY_ENABLED", "false")
    n = Notifier.from_env("a")
    assert (n.portal_url, n.enabled, n.link("e1")) == (PORTAL, False, f"{PORTAL}/events/e1")


# ---------------------------------------------------------------------- sink
class Rec:
    portal_url = PORTAL

    def __init__(self):
        self.sent = []

    def notify(self, n):
        self.sent.append(n)

    def link(self, name):
        return f"{PORTAL}/events/{name}"


@pytest.fixture
def rec():
    return Rec()


def action(result=ActionOutcome.SUCCEEDED, action_type="scale_deployment", details=None):
    return ActionEvent(
        source_agent="scaling-agent",
        action_type=action_type,
        target_resource=WEB,
        result=result,
        details={"reason": "cpu high", "from_replicas": 4, "to_replicas": 6} if details is None else details,
    )


def test_action_carries_decision_confidence(rec):
    sink = NotificationSink(rec)
    sink.publish(
        DecisionEvent(
            source_agent="scaling-agent",
            action_type="scale_deployment",
            target_resource=WEB,
            reasoning="cpu high",
            confidence=0.85,
        )
    )
    sink.publish(action())
    (n,) = rec.sent
    assert n.line == (
        "[scaling-agent] scale_deployment on deployment/web-apps/web: "
        "succeeded (from_replicas=4, to_replicas=6): cpu high (confidence: 85%)"
    )
    sink.publish(action())
    assert rec.sent[1].confidence is None  # used once


def test_failed_action_is_high_severity_with_error(rec):
    NotificationSink(rec).publish(action(ActionOutcome.FAILED, details={"error": "422 Invalid"}))
    (n,) = rec.sent
    assert n.severity is Severity.HIGH and n.details == "failed: 422 Invalid"


@pytest.mark.parametrize(
    "event",
    [
        action(ActionOutcome.BLOCKED),
        action(ActionOutcome.PENDING_APPROVAL),
        action(ActionOutcome.DRY_RUN),
        action(action_type="create_event"),
    ],
)
def test_quiet_actions(rec, event):
    NotificationSink(rec).publish(event)
    assert rec.sent == []


def test_dry_run_can_be_notified(rec):
    NotificationSink(rec, notify_dry_run=True).publish(action(ActionOutcome.DRY_RUN))
    assert len(rec.sent) == 1


def esc(**kw):
    base = {
        "source_agent": "pod-health-agent",
        "recommendation": "OOMKilled at the memory cap",
        "target_resource": WEB,
        "severity": Severity.HIGH,
    }
    return EscalationEvent(**{**base, **kw})


def test_approval_request_gets_buttons(rec):
    e = esc(escalate_to="human", requires_approval=True)
    NotificationSink(rec).publish(e)
    (n,) = rec.sent
    assert (n.action, n.approval) == ("APPROVAL REQUEST", agent_event_name(e))
    assert n.link == f"{PORTAL}/events/{agent_event_name(e)}"


def test_human_escalation_without_approval(rec):
    NotificationSink(rec).publish(esc(escalate_to="human", requires_approval=False, severity=Severity.LOW))
    (n,) = rec.sent
    assert n.approval is None and n.action == "escalate to human"


def test_agent_escalations_only_from_min_severity(rec):
    sink = NotificationSink(rec, min_severity=Severity.HIGH)
    sink.publish(esc(escalate_to="scaling-agent", severity=Severity.MEDIUM, requires_approval=False))
    assert rec.sent == []
    sink.publish(esc(escalate_to="orchestrator-agent", severity=Severity.HIGH, requires_approval=False))
    assert rec.sent[0].action == "escalate to orchestrator-agent"
