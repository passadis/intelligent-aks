from unittest.mock import MagicMock

import pytest
from kubernetes import client
from rollout_builders import NOW, NS, deployment, pod, replicaset, service

from deployment_agent.config import Config
from deployment_agent.observe import Collector, Signals, rollout_complete


class FakeProm:
    def __init__(self, rps=2.0, err=0.01, p99=120.0):
        self.rps, self.err, self.p99 = rps, err, p99
        self.calls = []

    def request_rate(self, ns, svc, window, at=None):
        self.calls.append(("rps", svc, window, at))
        return self.rps

    def error_rate(self, ns, svc, window, at=None):
        self.calls.append(("err", svc, window, at))
        return self.err

    def latency_quantile(self, ns, svc, q, window, at=None):
        self.calls.append(("p99", svc, window, at))
        return self.p99


@pytest.fixture
def k8s():
    m = MagicMock()
    m.list_replicasets_for_deployment.return_value = [replicaset(2, NOW - 3600), replicaset(3, NOW - 20)]
    m.list_services.return_value = [service()]
    m.list_pods.return_value = []
    return m


def collector(k8s, prom=None, appinsights=None, now=NOW):
    return Collector(Config(), prom if prom is not None else FakeProm(), k8s, appinsights, clock=lambda: now)


# ----------------------------------------------------------------- tracking
def test_first_sight_of_a_settled_deployment_is_not_a_rollout(k8s):
    c = collector(k8s)
    assert c.track(deployment(revision=3)) is None
    assert c.seen_revision(f"{NS}/web") == 3
    k8s.list_replicasets_for_deployment.assert_not_called()


def test_new_revision_starts_monitoring(k8s):
    c = collector(k8s)
    c.track(deployment(revision=2))
    r = c.track(deployment(revision=3, updated=1))
    assert r is not None
    assert (r.revision, r.previous_revision, r.replicaset, r.template_hash) == (3, 2, "web-h3", "h3")
    assert r.started_at == NOW - 20 and r.images == ["repo/web:2"] and r.service == "web"
    assert c.active[f"{NS}/web"] is r
    assert c.track(deployment(revision=3, updated=2)) is None  # same revision: status update only


def test_rollout_in_progress_at_agent_start_is_monitored(k8s):
    r = collector(k8s).track(deployment(revision=3, updated=1, total=3))
    assert r is not None and r.previous_revision == 2


def test_rollback_reactivating_an_older_replicaset_is_not_monitored(k8s):
    # kubectl rollout undo / the agent's own rollback: rev 4 is the old ReplicaSet with a bumped revision
    k8s.list_replicasets_for_deployment.return_value = [replicaset(4, NOW - 3600), replicaset(3, NOW - 120)]
    c = collector(k8s)
    c.track(deployment(revision=3, updated=1))
    assert c.track(deployment(revision=4, updated=1)) is None
    assert f"{NS}/web" not in c.active
    assert c.seen_revision(f"{NS}/web") == 4


def test_newer_rollout_supersedes_the_one_being_monitored(k8s):
    c = collector(k8s)
    c.track(deployment(revision=2))
    c.track(deployment(revision=3, updated=1))
    k8s.list_replicasets_for_deployment.return_value = [
        *k8s.list_replicasets_for_deployment.return_value,
        replicaset(4, NOW - 5),
    ]
    r = c.track(deployment(revision=4, updated=1))
    assert (r.revision, r.previous_revision) == (4, 3)


def test_without_auto_rollback_or_outside_watched_namespaces_nothing_is_tracked(k8s):
    c = collector(k8s)
    c.track(deployment(revision=2))
    assert c.track(deployment(revision=3, updated=1, auto_rollback=False)) is None
    assert c.seen_revision(f"{NS}/web") is None
    assert c.track(deployment(revision=3, updated=1, namespace="other")) is None


def test_replicaset_not_there_yet_retries_on_the_next_event(k8s):
    k8s.list_replicasets_for_deployment.return_value = [replicaset(2, NOW - 3600)]
    c = collector(k8s)
    c.track(deployment(revision=2))
    assert c.track(deployment(revision=3, updated=0)) is None


def test_rollout_complete():
    assert rollout_complete(deployment())
    assert not rollout_complete(deployment(updated=1))
    assert not rollout_complete(deployment(total=3))  # an old pod still terminating
    assert not rollout_complete(deployment(observed=4))  # controller has not seen the new spec


# ------------------------------------------------------------------ collect
def test_collect_views_pods_progress_and_telemetry(k8s):
    prom = FakeProm(rps=2.0, err=0.25, p99=300.0)
    c = collector(k8s, prom)
    c.track(deployment(revision=2))
    dep = deployment(revision=3, updated=2, ready=1, available=1, total=3)
    k8s.list_deployments.return_value = [dep]
    c.track(dep)
    k8s.list_pods.return_value = [pod("a", crashloop=True, restarts=4), pod("b", restarts=1)]

    snap = c.collect()

    (v,) = snap.rollouts
    assert (v.new_pods, v.crashlooping, v.restarts, v.complete) == (2, 1, 5, False)
    assert k8s.list_pods.call_args.kwargs["label_selector"] == "app=web,pod-template-hash=h3"
    assert v.current == Signals("prometheus", 2.0 * 60, 0.25, 300.0)  # 20s in: a 60s window (two scrapes)
    assert v.rollout.baseline == Signals("prometheus", 2.0 * 1800, 0.25, 300.0)
    baseline_calls = [call for call in prom.calls if call[3] == NOW - 20]
    assert {(k, w) for k, _, w, _ in baseline_calls} == {("rps", "1800s"), ("err", "1800s"), ("p99", "1800s")}
    assert snap.tracked == 1 and snap.blocked == []


def test_stall_is_measured_from_the_last_progress(k8s):
    clock = [NOW]
    c = Collector(Config(), FakeProm(rps=0), k8s, clock=lambda: clock[0])
    c.track(deployment(revision=2))
    dep = deployment(revision=3, updated=1, ready=2, available=2, total=3)
    k8s.list_deployments.return_value = [dep]
    c.track(dep)
    assert c.collect().rollouts[0].stalled_for == 0
    clock[0] = NOW + 200
    v = c.collect().rollouts[0]
    assert v.stalled_for == 200 and v.current == Signals("prometheus", 0.0, None, None)
    dep.status.ready_replicas = 3
    clock[0] = NOW + 210
    assert c.collect().rollouts[0].stalled_for == 0


def test_polling_finds_a_rollout_the_watch_missed_and_forgets_deleted_deployments(k8s):
    c = collector(k8s)
    k8s.list_deployments.return_value = [deployment(revision=2)]
    c.collect()
    k8s.list_deployments.return_value = [deployment(revision=3, updated=1)]
    snap = c.collect()
    assert [r.revision for r in c.started] == [3] and len(snap.rollouts) == 1
    k8s.list_deployments.return_value = []
    assert c.collect().rollouts == [] and c.seen == {}


def test_blocked_deployments_are_reported(k8s):
    c = collector(k8s)
    k8s.list_deployments.return_value = [
        deployment(
            annotations={
                "agents.io/deploys-blocked": "2026-12-14T10:00:00Z",
                "agents.io/deploys-blocked-reason": "rolled back",
            }
        )
    ]
    (b,) = c.collect().blocked
    assert (b.key, b.since, b.reason) == (f"{NS}/web", "2026-12-14T10:00:00Z", "rolled back")


def test_appinsights_role_wins_over_ingress_metrics(k8s):
    ai = MagicMock()
    ai.request_signals.return_value = Signals("appinsights", 500, 0.01, 80.0)
    prom = FakeProm()
    c = collector(k8s, prom, ai)
    c.track(deployment(revision=2))
    dep = deployment(revision=3, updated=1, annotations={"agents.io/appinsights-role": "web-api"})
    k8s.list_deployments.return_value = [dep]
    c.track(dep)
    (v,) = c.collect().rollouts
    assert v.current.source == "appinsights" and prom.calls == []
    (base_call, cur_call) = ai.request_signals.call_args_list
    assert base_call.args == ("web-api", NOW - 20 - 1800, NOW - 20)
    assert cur_call.args == ("web-api", NOW - 20, NOW)


def test_telemetry_failure_leaves_kubernetes_rules_working(k8s):
    prom = MagicMock()
    prom.request_rate.side_effect = RuntimeError("prometheus down")
    c = collector(k8s, prom)
    c.track(deployment(revision=2))
    dep = deployment(revision=3, updated=1)
    k8s.list_deployments.return_value = [dep]
    c.track(dep)
    (v,) = c.collect().rollouts
    assert v.current is None and v.rollout.baseline is None and not v.rollout.baseline_done


def test_paused_deployment_is_flagged(k8s):
    c = collector(k8s)
    c.track(deployment(revision=2))
    dep = deployment(revision=3, updated=1, paused=True)
    k8s.list_deployments.return_value = [dep]
    c.track(dep)
    assert c.collect().rollouts[0].paused


def test_deadline_exceeded_condition(k8s):
    c = collector(k8s)
    c.track(deployment(revision=2))
    cond = client.V1DeploymentCondition(type="Progressing", status="False", reason="ProgressDeadlineExceeded")
    dep = deployment(revision=3, updated=1, conditions=[cond])
    k8s.list_deployments.return_value = [dep]
    c.track(dep)
    assert c.collect().rollouts[0].deadline_exceeded


def test_crashed_container_between_backoffs_counts_as_crashlooping(k8s):
    c = collector(k8s)
    c.track(deployment(revision=2))
    dep = deployment(revision=3, updated=2, ready=0, available=0)
    k8s.list_deployments.return_value = [dep]
    c.track(dep)
    k8s.list_pods.return_value = [
        pod("a", terminated=True, restarts=5),  # Error, waiting for the next restart
        pod("b", terminated=True, restarts=1),  # first crash: not (yet) a loop
        pod("c", restarts=7),  # restarted a lot but running and ready now
    ]
    (v,) = c.collect().rollouts
    assert (v.new_pods, v.crashlooping) == (3, 1)


def test_first_revision_has_nothing_to_roll_back_to(k8s):
    k8s.list_replicasets_for_deployment.return_value = [replicaset(1, NOW - 10)]
    c = collector(k8s)
    assert c.track(deployment(revision=1, updated=0, available=0)) is None  # a brand-new Deployment
    assert c.seen_revision(f"{NS}/web") == 1 and c.active == {}
