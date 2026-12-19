from nodepool_builders import config, issue, pending, pool, snapshot, versions, view

from node_pool_agent.rules import RuleEngine
from shared_contracts.actions import ActionType

ENGINE = RuleEngine(config())


def only(snap):
    decisions = ENGINE.evaluate(snap)
    assert len(decisions) == 1, decisions
    return decisions[0]


# ------------------------------------------------------------------ high utilisation
def test_high_utilization_at_max_raises_max_by_two():
    d = only(snapshot([view(pool(count=8, max_count=8), high={"cpu": 0.86, "memory": 0.5})]))
    assert d.rule == "high-utilization"
    assert d.action is ActionType.SCALE_NODE_POOL
    assert d.target.kind == "AgentPool" and d.target.name == "workload"
    assert d.params == {"node_pool": "workload", "max_count": 10, "min_count": None}
    assert "cpu 86%" in d.reasoning


def test_high_utilization_one_node_below_max_counts_as_near_max():
    d = only(snapshot([view(pool(count=7, max_count=8), high={"memory": 0.81})]))
    assert d.params["max_count"] == 10


def test_high_utilization_with_headroom_leaves_it_to_the_autoscaler():
    assert ENGINE.evaluate(snapshot([view(pool(count=3, max_count=8), high={"cpu": 0.95})])) == []


def test_utilization_below_threshold_or_missing_does_nothing():
    assert ENGINE.evaluate(snapshot([view(pool(count=8, max_count=8), high={"cpu": 0.79, "memory": 0.7})])) == []
    assert ENGINE.evaluate(snapshot([view(pool(count=8, max_count=8))])) == []


# -------------------------------------------------------------- unschedulable pods
def test_unschedulable_pods_with_pool_at_max_raise_max():
    snap = snapshot([view(pool(count=8, max_count=8))], pending_pods=[pending(), pending("api-x-1")])
    d = only(snap)
    assert d.rule == "unschedulable-at-max"
    assert d.params["max_count"] == 10
    assert d.metrics["unschedulable_pods"] == 2
    assert "web-apps/web-abc-12345" in d.reasoning


def test_unschedulable_wins_over_high_utilization():
    snap = snapshot([view(pool(count=8, max_count=8), high={"cpu": 0.9})], pending_pods=[pending()])
    assert only(snap).rule == "unschedulable-at-max"


def test_young_unschedulable_pods_wait():
    assert ENGINE.evaluate(snapshot([view(pool(count=8, max_count=8))], pending_pods=[pending(age=60)])) == []


def test_unschedulable_pods_of_other_pools_are_ignored():
    snap = snapshot([view(pool(count=8, max_count=8))], pending_pods=[pending(pools=("system",))])
    assert ENGINE.evaluate(snap) == []


def test_unschedulable_with_headroom_elsewhere_waits_for_the_autoscaler():
    pools = [view(pool(count=8, max_count=8)), view(pool("batch", count=1, max_count=4), managed=False)]
    snap = snapshot(pools, pending_pods=[pending(pools=("workload", "batch"))])
    assert ENGINE.evaluate(snap) == []


def test_unschedulable_below_max_waits_for_the_autoscaler():
    assert ENGINE.evaluate(snapshot([view(pool(count=5, max_count=8))], pending_pods=[pending()])) == []


def test_new_max_above_threshold_is_still_decided_guardrail_asks_for_approval():
    d = only(snapshot([view(pool(count=14, max_count=14))], pending_pods=[pending()]))
    assert d.params["max_count"] == 16  # > 15: the executor's guardrail turns it into an approval request


# ----------------------------------------------------------------- low utilisation
def test_low_utilization_lowers_max_toward_baseline():
    d = only(snapshot([view(pool(count=3, max_count=12), low={"cpu": 0.2, "memory": 0.25})]))
    assert d.rule == "low-utilization"
    assert d.params["max_count"] == 10
    assert "12 -> 10" in d.reasoning


def test_low_utilization_never_below_baseline_or_node_count():
    d = only(snapshot([view(pool(count=3, max_count=9), low={"cpu": 0.1, "memory": 0.1})]))
    assert d.params["max_count"] == 8  # baseline workload=8
    d = only(snapshot([view(pool(count=10, max_count=12), low={"cpu": 0.1, "memory": 0.1})]))
    assert d.params["max_count"] == 10  # current node count


def test_low_utilization_at_baseline_does_nothing():
    assert ENGINE.evaluate(snapshot([view(pool(count=3, max_count=8), low={"cpu": 0.1, "memory": 0.1})])) == []


def test_low_utilization_needs_both_resources_and_a_full_window():
    assert ENGINE.evaluate(snapshot([view(pool(count=3, max_count=12), low={"cpu": 0.1, "memory": 0.4})])) == []
    assert ENGINE.evaluate(snapshot([view(pool(count=3, max_count=12), low={"cpu": 0.1})])) == []
    short = view(pool(count=3, max_count=12), low={"cpu": 0.1, "memory": 0.1}, coverage=0.5)
    assert ENGINE.evaluate(snapshot([short])) == []


def test_low_utilization_at_min_nodes_does_nothing():
    assert ENGINE.evaluate(snapshot([view(pool(count=2, max_count=12), low={"cpu": 0.1, "memory": 0.1})])) == []


def test_baseline_defaults_to_current_max_for_pools_without_one():
    engine = RuleEngine(config(managed_pools=("batch",), pool_baseline_max={}))
    snap = snapshot([view(pool("batch", count=3, max_count=8), low={"cpu": 0.1, "memory": 0.1})])
    assert engine.evaluate(snap) == []


# ------------------------------------------------------------------ pool filters
def test_unmanaged_pools_without_autoscaler_or_busy_are_left_alone():
    hot = {"cpu": 0.95}
    assert ENGINE.evaluate(snapshot([view(pool("system", count=3, max_count=3), managed=False, high=hot)])) == []
    assert ENGINE.evaluate(snapshot([view(pool(count=8, max_count=8, autoscaling=False), high=hot)])) == []
    assert ENGINE.evaluate(snapshot([view(pool(count=8, max_count=8, state="Updating"), high=hot)])) == []


# ------------------------------------------------------------------- NotReady nodes
def test_notready_node_over_five_minutes_is_drained():
    d = only(snapshot(not_ready=[issue(seconds=360)]))
    assert d.rule == "node-notready"
    assert d.action is ActionType.DRAIN_NODE
    assert d.target.kind == "Node" and d.target.name == "aks-workload-1234-vmss000001"
    assert d.params == {"grace_period": 30}
    assert not d.requires_approval


def test_notready_node_under_five_minutes_waits():
    assert ENGINE.evaluate(snapshot(not_ready=[issue(seconds=240)])) == []


def test_drained_notready_node_is_not_drained_again():
    assert ENGINE.evaluate(snapshot(not_ready=[issue(cordoned=True, pods=0)])) == []
    assert only(snapshot(not_ready=[issue(cordoned=True, pods=2)])).action is ActionType.DRAIN_NODE


# ------------------------------------------------------------------------ versions
def test_n_minus_2_proposes_upgrade_needing_approval():
    d = only(snapshot(versions=versions((1, 35), (1, 37), "1.36.4"), checked=True))
    assert d.rule == "kubernetes-n-minus-2"
    assert d.action is ActionType.UPGRADE_CLUSTER
    assert d.requires_approval
    assert d.params == {"kubernetes_version": "1.36.4"}
    assert d.target.kind == "ManagedCluster"


def test_n_minus_1_or_current_is_fine():
    assert ENGINE.evaluate(snapshot(versions=versions((1, 36), (1, 37)), checked=True)) == []
    assert ENGINE.evaluate(snapshot(versions=versions((1, 37), (1, 37)), checked=True)) == []


def test_version_rule_only_when_freshly_checked():
    assert ENGINE.evaluate(snapshot(versions=versions((1, 34), (1, 37)), checked=False)) == []


def test_no_upgrade_path_escalates_to_a_human():
    d = only(snapshot(versions=versions((1, 34), (1, 37), None), checked=True))
    assert d.kind == "escalation" and d.escalate_to == "human"
    assert "3 minors behind" in d.reasoning
