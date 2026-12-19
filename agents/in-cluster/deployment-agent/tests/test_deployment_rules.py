import pytest
from rollout_builders import NOW, NS

from deployment_agent.config import Config
from deployment_agent.observe import Blocked, Rollout, RolloutView, Signals, Snapshot
from deployment_agent.rules import (
    CRASHLOOP_RULE,
    ERROR_RULE,
    LATENCY_RULE,
    STUCK_RULE,
    TIMEOUT_RULE,
    UNBLOCK_RULE,
    VERIFIED_RULE,
    RuleEngine,
)
from shared_contracts.actions import ActionType
from shared_contracts.events import Severity

CFG = Config()


def rollout(baseline=None, started=NOW - 60):
    return Rollout(
        namespace=NS,
        name="web",
        revision=3,
        previous_revision=2,
        replicaset="web-h3",
        template_hash="h3",
        started_at=started,
        detected_at=started,
        images=["repo/web:2"],
        baseline=baseline,
        baseline_done=baseline is not None,
    )


def view(baseline=None, current=None, started=NOW - 60, **kw):
    base = {"complete": False, "stalled_for": 10, "deadline_exceeded": False, "new_pods": 2, "crashlooping": 0}
    base.update(kw)
    return RolloutView(rollout(baseline, started), NOW, restarts=0, current=current, **base)


def evaluate(*views, blocked=()):
    return RuleEngine(CFG).evaluate(Snapshot(NOW, list(views), list(blocked)))


def sig(requests=600.0, error_rate=0.0, p99=100.0, source="prometheus"):
    return Signals(source, requests, error_rate, p99)


# ----------------------------------------------------------------- crashloop
def test_crashloop_more_than_half_rolls_back():
    (d,) = evaluate(view(new_pods=3, crashlooping=2))
    assert (d.rule, d.kind, d.action) == (CRASHLOOP_RULE, "action", ActionType.ROLLBACK_DEPLOYMENT)
    assert d.params == {"revision": 2}
    assert not d.requires_approval
    assert d.severity is Severity.HIGH
    assert "2/3 new pods in CrashLoopBackOff" in d.reasoning and "rolling back to revision 2" in d.reasoning
    assert d.metrics["crashlooping_pods"] == 2


def test_crashloop_exactly_half_is_not_enough():
    assert evaluate(view(new_pods=2, crashlooping=1)) == []


def test_single_new_pod_crashlooping_rolls_back():
    (d,) = evaluate(view(new_pods=1, crashlooping=1))
    assert d.rule == CRASHLOOP_RULE


# --------------------------------------------------------------------- stuck
def test_stuck_after_three_minutes_without_progress():
    assert evaluate(view(stalled_for=179)) == []
    (d,) = evaluate(view(stalled_for=180))
    assert d.rule == STUCK_RULE and "no progress for 180s" in d.reasoning


def test_progress_deadline_exceeded_is_stuck():
    (d,) = evaluate(view(deadline_exceeded=True))
    assert d.rule == STUCK_RULE and "ProgressDeadlineExceeded" in d.reasoning


def test_complete_or_paused_rollout_is_never_stuck():
    assert evaluate(view(complete=True, stalled_for=900)) == []
    assert evaluate(view(paused=True, stalled_for=900)) == []


# ---------------------------------------------------------------- error rate
@pytest.mark.parametrize(
    ("base", "now", "fires"),
    [
        (0.04, 0.06, True),  # +50%
        (0.04, 0.059, False),
        (0.0, 0.02, True),  # from nothing to the floor
        (0.0, 0.019, False),  # below the floor: noise
        (0.10, 0.12, False),  # +20%
    ],
)
def test_error_rate_regression(base, now, fires):
    out = evaluate(view(baseline=sig(error_rate=base), current=sig(error_rate=now)))
    assert [d.rule for d in out] == ([ERROR_RULE] if fires else [])


def test_error_rate_needs_traffic_now_and_before():
    assert evaluate(view(baseline=sig(error_rate=0.0), current=sig(requests=10, error_rate=0.5))) == []
    assert evaluate(view(baseline=sig(requests=5, error_rate=0.0), current=sig(error_rate=0.5))) == []
    assert evaluate(view(baseline=None, current=sig(error_rate=0.5))) == []


def test_error_rate_reasoning_names_the_source():
    base, now = sig(error_rate=0.01, source="appinsights"), sig(error_rate=0.2, source="appinsights")
    (d,) = evaluate(view(baseline=base, current=now))
    assert "error rate 20.0% vs 1.0% before the deploy" in d.reasoning and "appinsights" in d.reasoning
    assert d.metrics["telemetry"] == "appinsights"


# ------------------------------------------------------------------- latency
@pytest.mark.parametrize(
    ("base", "now", "fires"),
    [
        (100.0, 200.0, True),  # +100%
        (100.0, 199.0, False),
        (20.0, 60.0, False),  # tripled but only +40ms: below LATENCY_MIN_INCREASE_MS
        (40.0, 90.0, True),
    ],
)
def test_latency_regression(base, now, fires):
    out = evaluate(view(baseline=sig(p99=base), current=sig(p99=now)))
    assert [d.rule for d in out] == ([LATENCY_RULE] if fires else [])


def test_first_matching_rule_wins():
    (d,) = evaluate(view(baseline=sig(p99=100), current=sig(error_rate=0.5, p99=900), new_pods=2, crashlooping=2))
    assert d.rule == CRASHLOOP_RULE


# ------------------------------------------------------------ end of watch
def test_verified_after_five_minutes_once_complete():
    assert evaluate(view(complete=True, started=NOW - 299)) == []
    (d,) = evaluate(view(complete=True, started=NOW - 300))
    assert (d.rule, d.kind, d.severity) == (VERIFIED_RULE, "observation", Severity.INFO)


def test_still_rolling_out_after_five_minutes_keeps_watching_until_the_cap():
    assert evaluate(view(started=NOW - 600)) == []
    (d,) = evaluate(view(started=NOW - 1800))
    assert d.rule == TIMEOUT_RULE


# ------------------------------------------------------------------- unblock
def test_blocked_deployment_gets_an_approval_required_unblock():
    (d,) = evaluate(blocked=[Blocked(NS, "web", "2026-12-14T10:00:00+00:00", "revision 3 rolled back")])
    assert (d.rule, d.action, d.requires_approval) == (UNBLOCK_RULE, ActionType.UNBLOCK_DEPLOYMENTS, True)
    assert "fix Git first" in d.reasoning and "revision 3 rolled back" in d.reasoning
