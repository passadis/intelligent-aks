import pytest

from scaling_agent.config import Config
from scaling_agent.observe import ContainerView, DeploymentView, HpaView, Snapshot
from scaling_agent.rules import RuleEngine, step
from shared_contracts.actions import ActionType

NS = "web-apps"
NOW = 1_800_000_000.0
MI = 1024 * 1024


@pytest.fixture
def engine():
    return RuleEngine(Config(), clock=lambda: NOW)


def view(replicas=3, hpa=None, **kw):
    """A calm, managed deployment; override what the test is about."""
    base = {
        "namespace": NS,
        "name": "web",
        "replicas": replicas,
        "min_replicas": 2,
        "max_replicas": 10,
        "cpu_now": 0.5,
        "cpu_min_high_window": 0.5,
        "cpu_max_low_window": 0.5,
        "replica_changes": 0,
        "hpa": hpa,
        "containers": [ContainerView("app", mem_request=256 * MI, mem_limit=512 * MI, cpu_request=0.1)],
    }
    base.update(kw)
    return DeploymentView(**base)


def hpa(min_=2, max_=10):
    return HpaView("web", min_, max_)


def decide(engine, v):
    return engine.evaluate(Snapshot([v]))


def only(ds):
    assert len(ds) == 1, ds
    return ds[0]


def test_step():
    assert [step(n, 0.3) for n in (0, 1, 3, 4, 10)] == [1, 1, 1, 2, 3]
    assert step(4, 0.5) == 2


def test_calm_deployment_no_decisions(engine):
    assert decide(engine, view()) == []
    assert decide(engine, view(hpa=hpa())) == []


@pytest.mark.parametrize("kw", [{"protected": True}, {"strategy": "off"}, {"measured": False}])
def test_unmanaged_or_unmeasured_skipped(engine, kw):
    assert decide(engine, view(replicas=1, cpu_min_high_window=0.99, **kw)) == []


# --------------------------------------------------------------- min floor
def test_enforce_min_replicas_without_hpa(engine):
    d = only(decide(engine, view(replicas=1)))
    assert (d.rule, d.action, d.params) == ("enforce-min-replicas", ActionType.SCALE_DEPLOYMENT, {"replicas": 2})


def test_enforce_min_on_hpa_raises_hpa_min(engine):
    d = only(decide(engine, view(replicas=1, hpa=hpa(min_=1))))
    assert (d.rule, d.action) == ("enforce-min-replicas", ActionType.ADJUST_HPA)
    assert d.params == {"min_replicas": 2, "max_replicas": 10}


# ----------------------------------------------------------------- scale up
def test_cpu_high_scales_up_by_30_percent(engine):
    d = only(decide(engine, view(replicas=4, cpu_min_high_window=0.8)))
    assert (d.rule, d.action, d.params) == ("cpu-high-scale-up", ActionType.SCALE_DEPLOYMENT, {"replicas": 6})
    assert not d.requires_approval


def test_cpu_high_needs_whole_window(engine):
    """min over 5 min at 0.7: it was not above 75% for the whole window."""
    assert decide(engine, view(cpu_now=0.9, cpu_min_high_window=0.7)) == []


def test_cpu_high_capped_at_max(engine):
    d = only(decide(engine, view(replicas=9, cpu_min_high_window=0.9)))
    assert d.params == {"replicas": 10}


def test_cpu_high_at_max_escalates(engine):
    d = only(decide(engine, view(replicas=10, cpu_min_high_window=0.9)))
    assert (d.kind, d.rule, d.escalate_to) == ("escalation", "cpu-high-at-max", "orchestrator-agent")


def test_cpu_high_with_hpa_moves_hpa_min_not_replicas(engine):
    d = only(decide(engine, view(replicas=4, cpu_min_high_window=0.8, hpa=hpa())))
    assert (d.action, d.params) == (ActionType.ADJUST_HPA, {"min_replicas": 6, "max_replicas": 10})


def test_cpu_high_with_hpa_at_its_max_raises_max(engine):
    d = only(decide(engine, view(replicas=4, cpu_min_high_window=0.8, hpa=hpa(2, 4))))
    assert d.params == {"min_replicas": 6, "max_replicas": 6}


def test_aggressive_strategy_reacts_earlier_and_bigger(engine):
    v = view(replicas=4, cpu_min_high_window=0.7, strategy="aggressive")
    d = only(decide(engine, v))
    assert d.params == {"replicas": 6}  # 4 + ceil(4*0.5)
    assert decide(engine, view(replicas=4, cpu_min_high_window=0.7)) == []  # conservative: 70% < 75%


# --------------------------------------------------------------- spikes
def test_request_spike_scales_preemptively(engine):
    d = only(decide(engine, view(replicas=4, request_rate=40.0, request_baseline=10.0)))
    assert (d.rule, d.params, d.confidence) == ("request-spike-preemptive", {"replicas": 6}, 0.7)


@pytest.mark.parametrize(
    ("rate", "baseline"),
    [(25.0, 10.0), (0.8, 0.0), (2.5, 0.1), (None, 1.0), (40.0, None)],
)
def test_no_spike(engine, rate, baseline):
    """below 3x; under the min rps; baseline floored at min rps; missing data."""
    assert decide(engine, view(request_rate=rate, request_baseline=baseline)) == []


def test_cpu_rule_wins_over_spike(engine):
    d = only(decide(engine, view(replicas=4, cpu_min_high_window=0.9, request_rate=40.0, request_baseline=1.0)))
    assert d.rule == "cpu-high-scale-up"


# --------------------------------------------------------------- scale down
def test_cpu_low_scales_down_by_one(engine):
    d = only(decide(engine, view(replicas=4, cpu_max_low_window=0.1)))
    assert (d.rule, d.params) == ("cpu-low-scale-down", {"replicas": 3})


def test_cpu_low_at_min_does_nothing(engine):
    assert decide(engine, view(replicas=2, cpu_max_low_window=0.1)) == []


def test_cpu_low_with_hpa_lowers_raised_min(engine):
    d = only(decide(engine, view(replicas=5, cpu_max_low_window=0.1, hpa=hpa(5, 10))))
    assert (d.rule, d.action, d.params) == (
        "cpu-low-scale-down",
        ActionType.ADJUST_HPA,
        {"min_replicas": 4, "max_replicas": 10},
    )


def test_cpu_low_with_hpa_at_floor_left_to_hpa(engine):
    assert decide(engine, view(replicas=5, cpu_max_low_window=0.1, hpa=hpa(2, 10))) == []


def test_hpa_relax_after_window(engine):
    v = view(replicas=5, hpa=hpa(5, 10), last_hpa_adjust=NOW - 1801)
    d = only(decide(engine, v))
    assert (d.rule, d.params["min_replicas"]) == ("hpa-relax", 4)
    assert decide(engine, view(replicas=5, hpa=hpa(5, 10), last_hpa_adjust=NOW - 600)) == []


# ---------------------------------------------------------------- flapping
def test_hpa_flapping_pins_min_at_current(engine):
    d = only(decide(engine, view(replicas=6, replica_changes=5, hpa=hpa(2, 10))))
    assert (d.rule, d.params) == ("hpa-flapping-stabilize", {"min_replicas": 6, "max_replicas": 10})


def test_hpa_flapping_already_pinned_is_observed(engine):
    d = only(decide(engine, view(replicas=6, replica_changes=5, hpa=hpa(6, 10))))
    assert (d.kind, d.rule) == ("observation", "hpa-flapping")


def test_flapping_ignored_without_hpa(engine):
    assert decide(engine, view(replica_changes=9)) == []


def test_flapping_beats_cpu_rules(engine):
    d = only(decide(engine, view(replicas=6, replica_changes=5, cpu_min_high_window=0.9, hpa=hpa(2, 10))))
    assert d.rule == "hpa-flapping-stabilize"


# ---------------------------------------------------------------- capacity
def test_scale_beyond_node_capacity_requests_node_pool(engine):
    ds = decide(engine, view(replicas=4, cpu_min_high_window=0.9, pods_that_fit=1))
    assert [d.rule for d in ds] == ["cpu-high-scale-up", "capacity-request"]
    req = ds[1]
    assert (req.kind, req.escalate_to, req.requires_approval) == ("escalation", "node-pool-agent", False)
    assert (req.metrics["pods_needed"], req.metrics["pods_that_fit"]) == (2, 1)


def test_scale_within_capacity_no_request(engine):
    ds = decide(engine, view(replicas=4, cpu_min_high_window=0.9, pods_that_fit=2))
    assert [d.rule for d in ds] == ["cpu-high-scale-up"]


def test_scale_down_never_requests_capacity(engine):
    ds = decide(engine, view(replicas=4, cpu_max_low_window=0.1, pods_that_fit=0))
    assert [d.rule for d in ds] == ["cpu-low-scale-down"]


# ------------------------------------------------------------------ memory
def test_memory_high_increases_request_15_percent(engine):
    v = view(containers=[ContainerView("app", mem_request=256 * MI, mem_limit=512 * MI, memory_ratio=0.9)])
    d = only(decide(engine, v))
    assert (d.rule, d.action) == ("memory-high-increase-request", ActionType.PATCH_RESOURCES)
    assert d.params == {"container": "app", "mem_request": "295Mi"}  # ceil(256*1.15)


def test_memory_high_raises_limit_when_request_would_exceed_it(engine):
    v = view(containers=[ContainerView("app", mem_request=256 * MI, mem_limit=256 * MI, memory_ratio=0.9)])
    assert only(decide(engine, v)).params == {"container": "app", "mem_request": "295Mi", "mem_limit": "295Mi"}


def test_memory_increase_capped_at_max_memory(engine):
    v = view(max_memory="280Mi", containers=[ContainerView("app", mem_request=256 * MI, memory_ratio=0.9)])
    assert only(decide(engine, v)).params["mem_request"] == "280Mi"


def test_memory_at_max_escalates_with_approval(engine):
    v = view(max_memory="256Mi", containers=[ContainerView("app", mem_request=256 * MI, memory_ratio=0.95)])
    d = only(decide(engine, v))
    assert (d.rule, d.escalate_to, d.requires_approval) == ("memory-high-at-max", "human", True)


@pytest.mark.parametrize("c", [ContainerView("app", mem_request=256 * MI, memory_ratio=0.8), ContainerView("app")])
def test_memory_ok_or_unknown(engine, c):
    assert decide(engine, view(containers=[c])) == []


def test_memory_and_scaling_decided_independently(engine):
    v = view(
        replicas=4,
        cpu_min_high_window=0.9,
        containers=[ContainerView("app", mem_request=256 * MI, memory_ratio=0.9)],
    )
    assert [d.rule for d in decide(engine, v)] == ["cpu-high-scale-up", "memory-high-increase-request"]
