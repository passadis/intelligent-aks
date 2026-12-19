"""Slack / Teams notifications for agent actions, escalations and approval requests.

Every message starts with the line (CLAUDE.md Step 11)::

    [AGENT_NAME] ACTION on RESOURCE: DETAILS (confidence: X%)

prefixed with ``[E2E]`` when the event is about an integration-test workload (``event.e2e``, Step 19).

Approval requests (escalations to "human" with ``requires_approval``) also get Approve / Reject
buttons. They open the ops portal (``OPS_PORTAL_URL``/approvals/<AgentEvent>), where an approver
signs in with Entra ID and confirms; the decision is written to the AgentEvent. Requests nobody
answers are rejected automatically after an hour (``agent_shared.agent_events.ApprovalJanitor``).

Webhook URLs are files mounted from Key Vault by the CSI Secrets Store driver (never env vars):
``<NOTIFY_SECRETS_DIR>/slack-webhook-url`` and/or ``.../teams-webhook-url``; a missing file means the
channel is off. Files are read on every send, so a rotated secret is picked up without a restart.

Sending never raises and does not block the observation loop (background thread).
"""

from __future__ import annotations

import logging
import os
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
from prometheus_client import Counter

from shared_contracts.events import (
    HUMAN,
    ActionEvent,
    ActionOutcome,
    DecisionEvent,
    EscalationEvent,
    ResourceRef,
    Severity,
    agent_event_name,
)

log = logging.getLogger(__name__)

SENT = Counter("agents_notifications_total", "Notifications sent", ["agent", "channel", "result"])

CHANNEL_FILES = {"slack": "slack-webhook-url", "teams": "teams-webhook-url"}
# bookkeeping actions: their outcome is part of another notification already
QUIET_ACTIONS = frozenset({"create_event", "notify", "escalate"})


@dataclass(frozen=True)
class Notification:
    agent: str
    action: str
    resource: str
    details: str
    confidence: float | None = None
    severity: Severity | None = None
    approval: str | None = None  # AgentEvent name of an approval request -> Approve/Reject buttons
    link: str | None = None  # ops portal page for this event
    e2e: bool = False  # about an integration-test workload: a test run, not an incident

    @property
    def line(self) -> str:
        conf = f"{self.confidence * 100:.0f}%" if self.confidence is not None else "n/a"
        prefix = "[E2E] " if self.e2e else ""
        return f"{prefix}[{self.agent}] {self.action} on {self.resource}: {self.details} (confidence: {conf})"


def _resource(ref: ResourceRef | None) -> str:
    return str(ref) if ref is not None else "cluster"


# --------------------------------------------------------------------------------- payloads
def slack_payload(n: Notification, portal_url: str | None) -> dict[str, Any]:
    blocks: list[dict[str, Any]] = [{"type": "section", "text": {"type": "mrkdwn", "text": n.line[:2900]}}]
    context = [f"severity: *{n.severity.value}*"] if n.severity else []
    if n.link:
        context.append(f"<{n.link}|details>")
    if context:
        blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": " · ".join(context)}]})
    if n.approval and portal_url:
        url = f"{portal_url.rstrip('/')}/approvals/{n.approval}"
        blocks.append(
            {
                "type": "actions",
                "elements": [
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "Approve"},
                        "style": "primary",
                        "url": f"{url}?decision=approve",
                        "action_id": "approve",
                    },
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "Reject"},
                        "style": "danger",
                        "url": f"{url}?decision=reject",
                        "action_id": "reject",
                    },
                ],
            }
        )
        blocks.append(
            {
                "type": "context",
                "elements": [{"type": "mrkdwn", "text": "Approval required. Auto-rejected after 1 hour."}],
            }
        )
    return {"text": n.line[:2900], "blocks": blocks}


def teams_payload(n: Notification, portal_url: str | None) -> dict[str, Any]:
    """Adaptive Card for a Teams Workflows ("When a Teams webhook request is received") webhook."""
    body: list[dict[str, Any]] = [{"type": "TextBlock", "text": n.line[:2900], "wrap": True}]
    if n.severity:
        body.append({"type": "TextBlock", "text": f"severity: {n.severity.value}", "isSubtle": True, "spacing": "None"})
    actions: list[dict[str, Any]] = []
    if n.approval and portal_url:
        url = f"{portal_url.rstrip('/')}/approvals/{n.approval}"
        actions = [
            {"type": "Action.OpenUrl", "title": "Approve", "url": f"{url}?decision=approve", "style": "positive"},
            {"type": "Action.OpenUrl", "title": "Reject", "url": f"{url}?decision=reject", "style": "destructive"},
        ]
        body.append({"type": "TextBlock", "text": "Approval required. Auto-rejected after 1 hour.", "wrap": True})
    elif n.link:
        actions = [{"type": "Action.OpenUrl", "title": "Details", "url": n.link}]
    card = {
        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
        "type": "AdaptiveCard",
        "version": "1.4",
        "body": body,
        "actions": actions,
    }
    return {
        "type": "message",
        "attachments": [{"contentType": "application/vnd.microsoft.card.adaptive", "content": card}],
    }


PAYLOADS = {"slack": slack_payload, "teams": teams_payload}


# --------------------------------------------------------------------------------- notifier
class Notifier:
    def __init__(
        self,
        agent: str,
        secrets_dir: str | os.PathLike[str] = "/mnt/secrets",
        portal_url: str | None = None,
        http: httpx.Client | None = None,
        background: bool = True,
        enabled: bool = True,
    ) -> None:
        self.agent, self.secrets_dir, self.portal_url = agent, Path(secrets_dir), portal_url or None
        self.http = http or httpx.Client(timeout=5.0)
        self.enabled = enabled
        self._pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="notify") if background else None

    @classmethod
    def from_env(cls, agent: str) -> Notifier:
        return cls(
            agent,
            secrets_dir=os.environ.get("NOTIFY_SECRETS_DIR", "/mnt/secrets"),
            portal_url=os.environ.get("OPS_PORTAL_URL"),
            enabled=os.environ.get("NOTIFY_ENABLED", "true").lower() in ("1", "true", "yes"),
        )

    def channels(self) -> list[tuple[str, str]]:
        out = []
        for channel, filename in CHANNEL_FILES.items():
            path = self.secrets_dir / filename
            try:
                url = path.read_text(encoding="utf-8").strip()
            except OSError:
                continue
            if url.startswith("https://"):
                out.append((channel, url))
        return out

    def link(self, event_name: str) -> str | None:
        return f"{self.portal_url.rstrip('/')}/events/{event_name}" if self.portal_url else None

    def notify(self, n: Notification) -> None:
        if not self.enabled:
            return
        if self._pool is None:
            self.send(n)
        else:
            self._pool.submit(self.send, n)

    def send(self, n: Notification) -> int:
        """Deliver to every configured channel; returns how many accepted it."""
        delivered = 0
        for channel, url in self.channels():
            try:
                resp = self.http.post(url, json=PAYLOADS[channel](n, self.portal_url))
                resp.raise_for_status()
                delivered += 1
                SENT.labels(self.agent, channel, "ok").inc()
            except Exception as exc:  # the webhook URL is a secret: never log it
                SENT.labels(self.agent, channel, "error").inc()
                log.warning("%s notification failed: %s", channel, getattr(exc, "response", None) or type(exc).__name__)
        return delivered


# ------------------------------------------------------------------------------------- sink
class NotificationSink:
    """EventSink that turns agent events into notifications.

    * actions that succeeded or failed (blocked / pending approval ones are followed by an escalation);
    * escalations to a human (Approve / Reject buttons when approval is required) and escalations to
      other agents at ``min_severity`` or above.
    The confidence of the DecisionEvent behind an action is carried into its message.
    """

    def __init__(self, notifier: Notifier, min_severity: Severity = Severity.HIGH, notify_dry_run: bool = False):
        self.notifier, self.min_severity, self.notify_dry_run = notifier, min_severity, notify_dry_run
        self._confidence: OrderedDict[tuple[str, str], float] = OrderedDict()

    @classmethod
    def from_env(cls, agent: str) -> NotificationSink:
        return cls(Notifier.from_env(agent), Severity(os.environ.get("NOTIFY_MIN_SEVERITY", "high")))

    def publish(self, event: Any) -> None:
        match event:
            case DecisionEvent():
                self._confidence[(event.action_type, event.target_resource.key)] = event.confidence
                while len(self._confidence) > 500:
                    self._confidence.popitem(last=False)
            case ActionEvent():
                self._action(event)
            case EscalationEvent():
                self._escalation(event)

    def _action(self, e: ActionEvent) -> None:
        if e.action_type in QUIET_ACTIONS:
            return
        notify = {ActionOutcome.SUCCEEDED, ActionOutcome.FAILED} | (
            {ActionOutcome.DRY_RUN} if self.notify_dry_run else set()
        )
        confidence = self._confidence.pop((e.action_type, e.target_resource.key), None)
        if e.result not in notify:
            return
        if isinstance(e.details, dict):
            parts = [f"{k}={v}" for k, v in e.details.items() if k not in ("reason", "error")]
            reason = e.details.get("error") or e.details.get("reason")
            details = (
                f"{e.result.value}" + (f" ({', '.join(parts)})" if parts else "") + (f": {reason}" if reason else "")
            )
        else:
            details = f"{e.result.value}: {e.details}"
        self.notifier.notify(
            Notification(
                agent=e.source_agent,
                action=e.action_type,
                resource=_resource(e.target_resource),
                details=details[:1500],
                confidence=confidence,
                severity=Severity.HIGH if e.result is ActionOutcome.FAILED else None,
                e2e=e.e2e,
            )
        )

    def _escalation(self, e: EscalationEvent) -> None:
        to_human = e.escalate_to == HUMAN
        if not to_human and e.severity < self.min_severity:
            return
        name = agent_event_name(e)
        self.notifier.notify(
            Notification(
                agent=e.source_agent,
                action="APPROVAL REQUEST" if to_human and e.requires_approval else f"escalate to {e.escalate_to}",
                resource=_resource(e.target_resource),
                details=e.recommendation[:1500],
                severity=e.severity,
                approval=name if to_human and e.requires_approval else None,
                link=self.notifier.link(name),
                e2e=e.e2e,
            )
        )
