from kubernetes import client
from nodepool_builders import node, pod

from node_pool_agent.scheduling import Requests, accepts, allocatable, fits_empty_node, pod_requests

AGENT_TAINT = [("role", "agent", "NoSchedule")]
SYSTEM_TAINT = [("CriticalAddonsOnly", "true", "NoSchedule")]


def test_pod_requests_sum_containers_and_take_init_max():
    r = pod_requests(pod(cpu="500m", mem="1Gi").spec)
    assert r == Requests(0.5, 2**30)
    r = pod_requests(pod(cpu="500m", mem="1Gi", init=("2", "256Mi")).spec)
    assert r.cpu == 2.0 and r.memory == 2**30


def test_untainted_pool_accepts_plain_pod():
    assert accepts(pod().spec, node())


def test_taints_need_tolerations():
    assert not accepts(pod().spec, node(pool="agent", taints=AGENT_TAINT))
    assert accepts(pod(tolerations=[("role", "Equal", "agent")]).spec, node(pool="agent", taints=AGENT_TAINT))
    assert accepts(pod(tolerations=[("role", "Exists", "")]).spec, node(pool="agent", taints=AGENT_TAINT))
    assert not accepts(pod(tolerations=[("role", "Equal", "other")]).spec, node(pool="agent", taints=AGENT_TAINT))
    assert not accepts(pod().spec, node(pool="system", taints=SYSTEM_TAINT))


def test_prefer_no_schedule_taint_does_not_block():
    assert accepts(pod().spec, node(taints=[("x", "y", "PreferNoSchedule")]))


def test_node_selector():
    spec = pod(node_selector={"role": "agent"}).spec
    assert accepts(spec, node(labels={"role": "agent"}))
    assert not accepts(spec, node())


def test_required_node_affinity():
    spec = pod().spec
    spec.affinity = client.V1Affinity(
        node_affinity=client.V1NodeAffinity(
            required_during_scheduling_ignored_during_execution=client.V1NodeSelector(
                node_selector_terms=[
                    client.V1NodeSelectorTerm(
                        match_expressions=[
                            client.V1NodeSelectorRequirement(
                                key="kubernetes.azure.com/agentpool", operator="In", values=["workload"]
                            ),
                            client.V1NodeSelectorRequirement(key="gpu", operator="DoesNotExist"),
                        ]
                    )
                ]
            )
        )
    )
    assert accepts(spec, node(pool="workload"))
    assert not accepts(spec, node(pool="batch"))
    assert not accepts(spec, node(pool="workload", labels={"gpu": "1"}))


def test_fits_empty_node_against_allocatable():
    n = node(cpu="3860m", mem="13Gi")
    assert allocatable(n) == Requests(3.86, 13 * 2**30)
    assert fits_empty_node(Requests(3.5, 12 * 2**30), n)
    assert not fits_empty_node(Requests(4, 1), n)
    assert not fits_empty_node(Requests(1, 14 * 2**30), n)
