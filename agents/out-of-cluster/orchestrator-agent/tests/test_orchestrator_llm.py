"""Step 18: the orchestrator's LLM reasoning layer - Claude (mocked) proposes, guardrails decide."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import anthropic
import httpx
import pytest
from orchestrator_builders import NODE, NOW, POD_A, WEB, World, escalation, hpa, pod, ts

from agent_shared.loop import pod_ref
from orchestrator_agent.audit import AuditLog, BlobStore, blob_endpoint
from orchestrator_agent.incidents import RESOLVED, Incident, MemoryStore
from orchestrator_agent.llm import (
    SYSTEM_PROMPT,
    ClaudeAdvisor,
    LlmSettings,
    Outcome,
    RateLimiter,
    SpendTracker,
    cost_usd,
)
from orchestrator_agent.reasoning import (
    ActionPlan,
    Anomaly,
    AnomalyReport,
    ContextBuilder,
    IncidentReview,
    Parameters,
    PlannedAction,
    Reasoner,
    Step,
    Target,
    validate,
)
from shared_contracts.actions import ActionType
from shared_contracts.events import ActionEvent, ActionOutcome, DecisionEvent, EscalationEvent, Severity, to_agent_event


# ------------------------------------------------------------------ fakes
class FakeMessages:
    def __init__(self) -> None:
        self.replies: list[Any] = []
        self.calls: list[dict[str, Any]] = []

    def parse(self, **kw: Any) -> Any:
        self.calls.append(kw)
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply


class FakeClient:
    def __init__(self) -> None:
        self.messages = FakeMessages()


def reply(parsed: Any, stop: str = "end_turn", inp: int = 2000, out: int = 800, details: Any = None) -> Any:
    return SimpleNamespace(
        stop_reason=stop,
        stop_details=details,
        parsed_output=parsed,
        content=[SimpleNamespace(type="text", text=parsed.model_dump_json() if parsed is not None else "")],
        usage=SimpleNamespace(
            input_tokens=inp, output_tokens=out, cache_read_input_tokens=0, cache_creation_input_tokens=0
        ),
    )


def act(action_type: str, kind: str, name: str, ns: str | None = "web-apps", **params: Any) -> PlannedAction:
    return PlannedAction(
        action_type=action_type,
        target=Target(kind=kind, namespace=ns, name=name),
        parameters=Parameters(**params),
        reasoning=f"because {action_type}",
    )


def plan(*actions: PlannedAction, confidence: float = 0.9, needs_human: bool = False) -> ActionPlan:
    return ActionPlan(
        summary="web is saturated",
        root_cause="too few replicas",
        confidence=confidence,
        actions=list(actions),
        needs_human=needs_human,
        human_reason="unsure" if needs_human else "",
    )


SETTINGS = LlmSettings(base_url="https://foundry.example/anthropic", deployment="claude-opus-5-5")


class LlmWorld(World):
    def __init__(self, monkeypatch: Any, settings: LlmSettings = SETTINGS, **cfg: Any) -> None:
        super().__init__(monkeypatch, **cfg)
        self.client = FakeClient()
        self.alerts: list[float] = []
        self.k8s.list_pods.side_effect = lambda *a, **kw: list(self.pods.values())
        self.k8s.get_events.return_value = []
        self.advisor = ClaudeAdvisor(settings, client=self.client, clock=self.clock, on_spend_alert=self.alerts.append)
        self.audit = AuditLog()
        self.context = ContextBuilder(self.k8s, self.prom, "aks-test", settings.min_confidence, clock=self.clock)
        self.reasoner = Reasoner(settings, self.advisor, self.audit, self.context, clock=self.clock)
        self.reasoner.agent = self.agent
        self.reasoner.last_anomaly_scan = NOW  # no anomaly scan unless a test asks for it
        self.agent.reasoner = self.reasoner

    def drain(self) -> int:
        n = 0
        while not self.reasoner.queue.empty():
            job = self.reasoner.queue.get()
            self.reasoner.run(job)
            self.reasoner.queued.discard(job.key)
            n += 1
        return n

    def record(self) -> dict[str, Any]:
        return self.audit.latest(1)[0]


def _unmatched(w: LlmWorld) -> Any:
    w.pods = {"web-7d4b9c8f6-x2x9z": pod("web-7d4b9c8f6-x2x9z")}
    obj = escalation("pod-health-agent", "crashloop-varied-errors", POD_A, to="orchestrator-agent")
    w.add(obj)
    w.run()
    return w.agent.handle_agent_event(obj)


# --------------------------------------------------------------- validate
def test_validate_accepts_a_reversible_plan():
    v = validate(plan(act("adjust_hpa", "Deployment", "web", min_replicas=3, max_replicas=12)), 0.7)
    assert v.auto and v.steps[0].action is ActionType.ADJUST_HPA
    assert v.steps[0].params == {"min_replicas": 3, "max_replicas": 12}
    assert v.steps[0].target.api_version == "apps/v1"


@pytest.mark.parametrize(
    ("action", "reason"),
    [
        (act("delete_namespace", "Other", "web-apps"), "not a supported action"),
        (act("delete_pvc", "Other", "data"), "never deletes PVCs"),
        (act("restart_pod", "Deployment", "web"), "acts on a Pod"),
        (act("scale_deployment", "Deployment", "web"), "replicas missing"),
        (act("patch_resources", "Deployment", "web", container="app"), "no resource value"),
        (act("scale_deployment", "Deployment", "web", ns=None, replicas=3), "namespace missing"),
    ],
)
def test_validate_rejects_unsupported_or_malformed_actions(action, reason):
    v = validate(plan(action), 0.7)
    assert not v.steps and not v.auto
    assert reason in v.rejected[0]
    assert any("rejected" in h for h in v.human)


def test_validate_sends_disruptive_major_and_unsure_plans_to_a_human():
    assert "disruptive" in validate(plan(act("restart_pod", "Pod", "web-1")), 0.7).human[0]
    assert "always human-approved" in validate(plan(act("unblock_deployments", "Deployment", "web")), 0.7).human[0]
    low = validate(plan(act("rollback_deployment", "Deployment", "web"), confidence=0.4), 0.7)
    assert low.steps and "confidence 40% below 70%" in low.human
    unsure = validate(plan(act("rollback_deployment", "Deployment", "web"), needs_human=True), 0.7)
    assert "Claude: unsure" in unsure.human
    pool = validate(plan(act("scale_node_pool", "NodePool", "workload", ns=None)), 0.7)
    assert pool.advice and not pool.steps and not pool.auto


def test_validate_ignores_bookkeeping_actions_but_honours_escalate():
    v = validate(plan(act("notify", "Other", "x"), act("adjust_hpa", "Deployment", "web", max_replicas=12)), 0.7)
    assert v.auto and len(v.steps) == 1
    v = validate(plan(act("escalate", "Other", "x")), 0.7)
    assert v.human == ["Claude recommends escalating to a human"] and not v.steps


# --------------------------------------------------------- escalation flow
def test_unmatched_escalation_goes_to_the_llm_and_a_valid_plan_runs(monkeypatch):
    w = LlmWorld(monkeypatch)
    w.hpas["web"] = hpa(min_replicas=2, max_replicas=10)
    w.client.messages.replies.append(
        reply(plan(act("adjust_hpa", "Deployment", "web", min_replicas=3, max_replicas=12)))
    )
    h = _unmatched(w)
    assert h.phase.value == "Forwarded" and "LLM advisor" in h.message
    assert not [e for e in w.sink.of(EscalationEvent) if e.attempted_rules[-1] == "no-rule-matched"]
    assert w.drain() == 1

    call = w.client.messages.calls[0]
    assert call["model"] == "claude-opus-5-5" and call["output_format"] is ActionPlan
    assert call["system"][0]["text"] == SYSTEM_PROMPT
    assert "adjust_hpa" in call["system"][1]["text"] and "Guardrails" in call["system"][1]["text"]
    assert call["system"][1]["cache_control"] == {"type": "ephemeral"}
    assert "temperature" not in call and call["output_config"] == {"effort": "medium"}
    prompt = call["messages"][0]["content"]
    for section in ("# Escalation", "crashloop-varied-errors", "# Cluster state", "# Agent actions", "# Incident"):
        assert section in prompt

    w.k8s.patch_hpa.assert_called_once()
    [dec] = [e for e in w.sink.of(DecisionEvent) if e.rule == "llm-plan"]
    assert dec.action_type == "adjust_hpa" and dec.confidence == 0.9
    [done] = [e for e in w.sink.of(ActionEvent) if e.action_type == "adjust_hpa"]
    assert done.result is ActionOutcome.SUCCEEDED
    rec = w.record()
    assert rec["verdict"] == "auto" and rec["outcome"] == "ok" and rec["cost_usd"] == pytest.approx(0.024)
    inc = w.incident("web-apps/Deployment/web")
    assert any("LLM plan executed" in a for a in inc.actions_taken) and "llm-plan" in inc.fired


def test_disruptive_plan_becomes_an_approval_request(monkeypatch):
    w = LlmWorld(monkeypatch)
    w.client.messages.replies.append(reply(plan(act("restart_pod", "Pod", "web-7d4b9c8f6-x2x9z"))))
    _unmatched(w)
    w.drain()
    w.k8s.delete_pod.assert_not_called()
    [req] = [e for e in w.sink.of(EscalationEvent) if e.attempted_rules[-1] == "llm-plan"]
    assert req.escalate_to == "human" and req.requires_approval
    assert req.context["proposed_plan"]["steps"][0]["action_type"] == "restart_pod"
    assert "Claude (90%)" in req.recommendation and "disruptive" in req.recommendation
    assert w.record()["verdict"] == "human"


def test_plan_breaking_a_guardrail_goes_to_a_human(monkeypatch):
    w = LlmWorld(monkeypatch)
    w.deployments["web"].metadata.annotations = {"agents.io/max-replicas": "5"}
    w.client.messages.replies.append(reply(plan(act("scale_deployment", "Deployment", "web", replicas=8))))
    _unmatched(w)
    w.drain()
    w.k8s.patch_deployment.assert_not_called()
    assert not [e for e in w.sink.of(ActionEvent) if e.action_type == "scale_deployment"]  # preflight is silent
    [req] = [e for e in w.sink.of(EscalationEvent) if e.attempted_rules[-1] == "llm-plan"]
    assert req.requires_approval and "max-replicas" in req.recommendation
    assert w.record()["result"]["preflight"] == {"scale_deployment deployment/web-apps/web (replicas=8)": "blocked"}


def test_plan_for_a_missing_target_goes_to_a_human(monkeypatch):
    w = LlmWorld(monkeypatch)
    w.client.messages.replies.append(reply(plan(act("rollback_deployment", "Deployment", "ghost"))))
    _unmatched(w)
    w.drain()
    [req] = [e for e in w.sink.of(EscalationEvent) if e.attempted_rules[-1] == "llm-plan"]
    assert "cannot run" in req.recommendation and "ApiException" in req.recommendation


def test_plan_without_actions_is_sent_as_advice(monkeypatch):
    w = LlmWorld(monkeypatch)
    w.client.messages.replies.append(reply(plan()))
    _unmatched(w)
    w.drain()
    [note] = [e for e in w.sink.of(EscalationEvent) if e.attempted_rules[-1] == "llm-plan"]
    assert not note.requires_approval and "no safe action proposed" in note.recommendation
    assert w.record()["verdict"] == "advice"


@pytest.mark.parametrize(
    ("failure", "text"),
    [
        (anthropic.APITimeoutError(request=httpx.Request("POST", "https://x")), "did not answer within the timeout"),
        (reply(None, stop="refusal", details=SimpleNamespace(category="cyber", explanation=None)), "declined (cyber)"),
        (reply(None, stop="max_tokens"), "Claude call failed"),
    ],
)
def test_no_answer_falls_back_to_a_human(monkeypatch, failure, text):
    w = LlmWorld(monkeypatch)
    w.client.messages.replies.append(failure)
    _unmatched(w)
    w.drain()
    [fwd] = [e for e in w.sink.of(EscalationEvent) if e.attempted_rules[-1] == "no-rule-matched"]
    assert fwd.escalate_to == "human" and text in fwd.recommendation
    assert fwd.context["llm_call_id"] == w.record()["call_id"]
    assert w.record()["verdict"] == "fallback"


def test_llm_layer_off_keeps_the_human_forward(monkeypatch):
    w = LlmWorld(monkeypatch, settings=LlmSettings())
    h = _unmatched(w)
    assert h.phase.value == "Forwarded" and h.forwarded_to
    assert w.reasoner.pending() == 0 and not w.client.messages.calls


# ---------------------------------------------------------------- approvals
def _approved(w: LlmWorld, steps: list[Step], approved_at: float) -> dict[str, Any]:
    e = EscalationEvent(
        source_agent="orchestrator-agent",
        timestamp=ts(NOW - 120),
        context={"proposed_plan": {"llm_call_id": "llm-1", "steps": [s.as_dict() for s in steps]}, "incident_id": None},
        attempted_rules=["llm-plan"],
        recommendation="Claude: cordon",
        target_resource=NODE,
        escalate_to="human",
        requires_approval=True,
    )
    obj = to_agent_event(e)
    obj["status"] = {"phase": "Approved", "approvedBy": "ops@example.com", "approvedAt": ts(approved_at).isoformat()}
    return obj


def test_approved_plan_is_executed_by_the_orchestrator(monkeypatch):
    w = LlmWorld(monkeypatch)
    cordon = Step(ActionType.CORDON_NODE, NODE, {}, "")
    h = w.agent.handle_approval(_approved(w, [cordon], NOW - 60))
    assert h is not None and h.phase.value == "Resolved" and "approved by ops@example.com" in h.message
    w.k8s.patch_node.assert_called_once_with(NODE.name, {"spec": {"unschedulable": True}})
    [done] = [e for e in w.sink.of(ActionEvent) if e.action_type == "cordon_node"]
    assert done.details["approved_by"] == "ops@example.com"
    assert w.record()["purpose"] == "approval"


def test_plan_approved_too_late_is_not_executed(monkeypatch):
    w = LlmWorld(monkeypatch)
    h = w.agent.handle_approval(_approved(w, [Step(ActionType.CORDON_NODE, NODE, {}, "")], NOW + 7200))
    assert h is not None and h.phase.value == "Rejected"
    w.k8s.patch_node.assert_not_called()


# ------------------------------------------------------------ limits & spend
def test_rate_limit_keeps_a_reserve_for_incidents():
    clock = [NOW]
    r = RateLimiter(10, reserve=3, clock=lambda: clock[0])
    assert all(r.acquire(priority=False) for _ in range(7))
    assert not r.acquire(priority=False)
    assert all(r.acquire(priority=True) for _ in range(3))
    assert not r.acquire(priority=True)
    clock[0] += 3601
    assert r.acquire(priority=False)


def test_eleventh_call_in_an_hour_is_not_sent(monkeypatch):
    w = LlmWorld(monkeypatch)
    w.client.messages.replies.extend(reply(plan()) for _ in range(10))
    outcomes = [w.advisor.ask("escalation", "p", ActionPlan).outcome for _ in range(11)]
    assert outcomes[:10] == [Outcome.OK] * 10 and outcomes[10] is Outcome.RATE_LIMITED
    assert len(w.client.messages.calls) == 10


def test_daily_spend_alert_fires_once_per_day():
    clock = [NOW]
    s = SpendTracker(10.0, clock=lambda: clock[0])
    assert not s.add(6.0)
    assert s.add(5.0)
    assert not s.add(5.0)
    clock[0] += 86400
    assert s.today() == 0.0 and not s.add(1.0)


def test_spend_alert_callback(monkeypatch):
    w = LlmWorld(monkeypatch)
    w.client.messages.replies.append(reply(plan(), inp=1_000_000, out=400_000))  # $4 + $8
    w.advisor.ask("escalation", "p", ActionPlan)
    assert w.alerts == [pytest.approx(12.0)]


def test_cost_uses_opus_5_5_prices():
    usage = {
        "input_tokens": 1000,
        "output_tokens": 1000,
        "cache_read_input_tokens": 1000,
        "cache_creation_input_tokens": 1000,
    }
    assert cost_usd(usage) == pytest.approx((4 + 20 + 0.2 + 5) / 1000)


def test_seed_restores_the_hourly_limit_and_todays_spend(monkeypatch):
    w = LlmWorld(monkeypatch)
    index = MemoryStore()
    w.reasoner.audit = AuditLog(index=index)
    for i in range(3):
        w.reasoner.audit.write(
            {
                "call_id": f"c{i}",
                "started": ts(NOW - 600).isoformat(),
                "purpose": "anomaly",
                "outcome": "ok",
                "cost_usd": 0.5,
            }
        )
    w.reasoner.seed()
    assert w.advisor.limiter.used() == 3
    assert w.advisor.spend.today() == pytest.approx(1.5)
    assert w.reasoner.last_anomaly_scan == pytest.approx(NOW - 600)


# --------------------------------------------------------- correlation, review, anomaly
def test_correlated_incident_without_a_rule_is_analysed_once(monkeypatch):
    w = LlmWorld(monkeypatch)
    inc = Incident.new("web-apps/Deployment/web", NOW - 300)
    inc.sources = {"pod-health-agent", "security-agent"}
    inc.events = ["a", "b", "c"]
    w.book.incidents[inc.incident_id] = inc
    w.client.messages.replies.append(reply(plan(act("adjust_hpa", "Deployment", "web", max_replicas=12))))
    w.hpas["web"] = hpa()
    w.run()
    w.run()
    assert w.drain() == 1
    assert w.client.messages.calls[0]["messages"][0]["content"].startswith("# Task\nSeveral agents")
    w.k8s.patch_hpa.assert_called_once()
    assert "llm-plan" in inc.fired


def test_resolved_incident_gets_a_post_incident_review(monkeypatch):
    w = LlmWorld(monkeypatch)
    inc = Incident.new("web-apps/Deployment/web", NOW - 3000)
    inc.status, inc.resolved_at, inc.severity = RESOLVED, NOW - 60, Severity.HIGH
    w.book.incidents[inc.incident_id] = inc
    review = IncidentReview(
        summary="s",
        root_cause="bad config",
        contributing_factors=["f"],
        detection="d",
        response="r",
        improvements=["add alert"],
        confidence=0.8,
    )
    w.client.messages.replies.append(reply(review))
    w.run()
    assert w.drain() == 1
    assert w.client.messages.calls[0]["output_format"] is IncidentReview
    assert "Root cause: bad config" in inc.review and "add alert" in inc.review
    assert inc.entity()["llm_review"] == inc.review
    assert Incident.from_entity(inc.entity()).review == inc.review
    w.run()
    assert w.drain() == 0  # reviewed once


def test_anomaly_scan_reports_novel_patterns_to_a_human(monkeypatch):
    w = LlmWorld(monkeypatch)
    w.reasoner.last_anomaly_scan = None
    w.prom.query_range.return_value = [
        {"metric": {"namespace": "web-apps"}, "values": [[NOW - 3600, "1"], [NOW, "250"]]}
    ]
    report = AnomalyReport(
        summary="restarts climbing",
        anomalies=[
            Anomaly(
                title="restart storm",
                resource="web-apps",
                evidence="1 -> 250",
                severity="high",
                matches_known_failure_mode=False,
                recommendation="check config",
            ),
            Anomaly(
                title="crashloop",
                resource="web-apps/web",
                evidence="x",
                severity="medium",
                matches_known_failure_mode=True,
                recommendation="pod health agent handles it",
            ),
        ],
    )
    w.client.messages.replies.append(reply(report))
    w.run()
    assert w.drain() == 1
    call = w.client.messages.calls[0]
    assert call["output_format"] is AnomalyReport and "namespace=web-apps: 1 250" in call["messages"][0]["content"]
    [note] = [e for e in w.sink.of(EscalationEvent) if e.attempted_rules == ["llm-anomaly-scan"]]
    assert note.escalate_to == "human" and not note.requires_approval and note.severity is Severity.HIGH
    assert len(note.context["anomalies"]) == 1
    assert w.reasoner.status()["last_anomalies"]["summary"] == "restarts climbing"
    w.run()
    assert w.drain() == 0  # next scan in 4 h


# ------------------------------------------------------------- executor modes
def test_preflight_evaluates_without_acting_or_publishing(monkeypatch):
    w = World(monkeypatch)
    with w.executor.preflight():
        r = w.executor.cordon_node(NODE.name)
    assert r.outcome is ActionOutcome.DRY_RUN and r.details["preflight"]
    w.k8s.patch_node.assert_not_called()
    w.k8s.create_event.assert_not_called()
    assert not w.sink.events


def test_novel_disruptive_actions_need_approval(monkeypatch):
    w = World(monkeypatch)
    with w.executor.novel():
        r = w.executor.cordon_node(NODE.name)
    assert r.outcome is ActionOutcome.PENDING_APPROVAL
    w.k8s.patch_node.assert_not_called()
    assert w.executor.cordon_node(NODE.name).outcome is ActionOutcome.SUCCEEDED  # a rule's cordon: no approval


def test_plan_steps_cannot_be_requested_by_other_agents(monkeypatch):
    from orchestrator_builders import decision

    w = LlmWorld(monkeypatch)
    h = w.agent.handle_agent_event(
        decision("scaling-agent", "restart_pod", pod_ref("web-apps", "p"), to="orchestrator-agent")
    )
    assert h.phase.value == "Rejected"


# --------------------------------------------------------------------- audit
def test_audit_blob_and_index_row():
    seen: list[httpx.Request] = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen.append(req)
        return httpx.Response(201)

    http = httpx.Client(transport=httpx.MockTransport(handler))
    index = MemoryStore()
    audit = AuditLog(BlobStore(blob_endpoint("https://st.table.core.windows.net"), "llm-audit", http), index)
    record = {
        "call_id": "llm-20270115-080000-abc123",
        "started": "2027-01-15T08:00:00+00:00",
        "purpose": "escalation",
        "outcome": "ok",
        "verdict": "auto",
        "usage": {"input_tokens": 10, "output_tokens": 5},
        "cost_usd": 0.0001,
        "prompt": "full prompt",
        "parsed": {"summary": "web saturated"},
    }
    path = audit.write(record)
    assert path == "2027/01/15/llm-20270115-080000-abc123.json"
    [req] = seen
    assert str(req.url) == f"https://st.blob.core.windows.net/llm-audit/{path}"
    assert req.headers["x-ms-blob-type"] == "BlockBlob" and b"full prompt" in req.content
    [row] = index.updated_since(0)
    assert row["PartitionKey"] == "2027-01-15" and row["verdict"] == "auto" and row["blob"] == path
    assert audit.latest(1)[0]["summary"] == "web saturated"


def test_audit_write_failures_never_raise():
    http = httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(403)))
    audit = AuditLog(BlobStore("https://st.blob.core.windows.net", "llm-audit", http))
    assert audit.write({"call_id": "c", "started": ts(NOW).isoformat()}) is None
    assert audit.latest(1)[0]["call_id"] == "c"


def test_settings_from_env():
    s = LlmSettings.from_env(
        {
            "FOUNDRY_BASE_URL": "https://a.services.ai.azure.com/anthropic/",
            "LLM_MAX_CALLS_PER_HOUR": "5",
            "ANOMALY_INTERVAL_HOURS": "2",
            "LLM_DAILY_SPEND_ALERT_USD": "3",
        }
    )
    assert s.enabled and s.base_url.endswith("/anthropic") and s.max_calls_per_hour == 5
    assert s.anomaly_interval_seconds == 7200 and s.daily_spend_alert_usd == 3.0
    assert not LlmSettings.from_env({"FOUNDRY_BASE_URL": "https://x", "LLM_ENABLED": "false"}).enabled
    assert WEB.kind == "Deployment"


# ------------------------------------------------------------- admin-chat proposals
def _proposal(step: dict) -> dict:
    e = EscalationEvent(
        source_agent="ops-portal",
        timestamp=ts(NOW - 30),
        context={"proposed_plan": {"steps": [step], "summary": "more headroom", "proposed_by": "ops@example.com"}},
        attempted_rules=["admin-chat"],
        recommendation="Admin chat (ops@example.com) proposes adjust_hpa",
        target_resource=WEB,
        escalate_to="orchestrator-agent",
        requires_approval=False,
    )
    return to_agent_event(e)


def _step(action_type: str, kind: str = "Deployment", name: str = "web", **params) -> dict:
    return {
        "action_type": action_type,
        "target": {"kind": kind, "namespace": "web-apps" if kind != "Node" else None, "name": name},
        "parameters": params,
        "reasoning": "r",
    }


def test_chat_proposal_always_becomes_an_approval_request(monkeypatch):
    w = LlmWorld(monkeypatch)
    w.hpas["web"] = hpa()
    h = w.agent.handle_agent_event(_proposal(_step("adjust_hpa", max_replicas=12)))
    assert h.phase.value == "Forwarded" and h.forwarded_to
    w.k8s.patch_hpa.assert_not_called()  # even a non-destructive proposal waits for a human
    [req] = [e for e in w.sink.of(EscalationEvent) if e.attempted_rules[-1] == "llm-plan"]
    assert req.requires_approval and req.context["proposed_plan"]["steps"][0]["action_type"] == "adjust_hpa"
    assert "ops@example.com" in req.recommendation
    assert not w.client.messages.calls  # no LLM call
    assert w.record()["purpose"] == "chat-proposal"


def test_chat_proposal_blocked_by_a_guardrail_is_rejected(monkeypatch):
    w = LlmWorld(monkeypatch)
    w.deployments["web"].metadata.annotations = {"agents.io/protected": "true"}
    h = w.agent.handle_agent_event(_proposal(_step("rollback_deployment")))
    assert h.phase.value == "Rejected" and "protected" in h.message
    assert not [e for e in w.sink.of(EscalationEvent) if e.attempted_rules[-1] == "llm-plan"]


def test_chat_proposal_of_an_unsupported_action_is_rejected(monkeypatch):
    w = LlmWorld(monkeypatch)
    h = w.agent.handle_agent_event(_proposal(_step("delete_pvc", name="data")))
    assert h.phase.value == "Rejected" and "never deletes PVCs" in h.message
