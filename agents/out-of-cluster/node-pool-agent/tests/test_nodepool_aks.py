from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from azure.mgmt.containerservice import models

from node_pool_agent.aks import AksClient, minor


def agent_pool(name="workload", count=3, min_count=2, max_count=8, autoscaling=True, state="Succeeded"):
    ap = models.AgentPool(
        count=count,
        min_count=min_count,
        max_count=max_count,
        enable_auto_scaling=autoscaling,
        mode="User",
        vm_size="Standard_D4s_v5",
        orchestrator_version="1.37",
    )
    ap.name = name
    ap.provisioning_state = state
    return ap


@pytest.fixture
def arm():
    return MagicMock(name="ContainerServiceClient")


@pytest.fixture
def aks(arm):
    return AksClient(None, "sub", "rg", "aks-test", client=arm)


def test_minor():
    assert minor("1.37.2") == (1, 37)
    assert minor("v1.35") == (1, 35)
    assert minor("") is None


def test_list_pools_maps_arm_models(aks, arm):
    arm.agent_pools.list.return_value = [agent_pool(), agent_pool("system", 2, 2, 3)]
    pools = aks.list_pools()
    assert [(p.name, p.count, p.min_count, p.max_count, p.autoscaling) for p in pools] == [
        ("workload", 3, 2, 8, True),
        ("system", 2, 2, 3, True),
    ]
    assert pools[0].mode == "User" and pools[0].provisioning_state == "Succeeded"
    assert not pools[0].at_max
    arm.agent_pools.list.assert_called_once_with("rg", "aks-test")


def test_set_autoscaler_range_puts_the_pool_and_waits(aks, arm):
    ap = agent_pool()
    arm.agent_pools.get.return_value = ap
    poller = arm.agent_pools.begin_create_or_update.return_value
    poller.done.return_value = True
    poller.result.return_value = SimpleNamespace(provisioning_state="Succeeded")
    out = aks.set_autoscaler_range("workload", None, 10)
    assert out == {
        "before": {"min_count": 2, "max_count": 8, "count": 3},
        "min_count": 2,
        "max_count": 10,
        "provisioning_state": "Succeeded",
    }
    args = arm.agent_pools.begin_create_or_update.call_args.args
    assert args[:3] == ("rg", "aks-test", "workload") and args[3].max_count == 10
    poller.wait.assert_called_once()


def test_set_autoscaler_range_still_running_is_reported_not_failed(aks, arm):
    arm.agent_pools.get.return_value = agent_pool()
    arm.agent_pools.begin_create_or_update.return_value.done.return_value = False
    assert aks.set_autoscaler_range("workload", 3, 10)["provisioning_state"] == "Updating"


def test_set_autoscaler_range_failures(aks, arm):
    arm.agent_pools.get.return_value = agent_pool(autoscaling=False)
    with pytest.raises(RuntimeError, match="no cluster autoscaler"):
        aks.set_autoscaler_range("workload", None, 10)
    arm.agent_pools.get.return_value = agent_pool()
    poller = arm.agent_pools.begin_create_or_update.return_value
    poller.done.return_value = True
    poller.result.return_value = SimpleNamespace(provisioning_state="Failed")
    with pytest.raises(RuntimeError, match="Failed"):
        aks.set_autoscaler_range("workload", None, 10)


def versions_listing(*entries):
    return models.KubernetesVersionListResult(
        {
            "values": [
                {"version": v, "isPreview": preview, "capabilities": {"supportPlan": plans}}
                for v, preview, plans in entries
            ]
        }
    )


OFFICIAL = ["KubernetesOfficial", "AKSLongTermSupport"]
LTS = ["AKSLongTermSupport"]


def test_version_info_n_minus_2_with_next_minor_upgrade(aks, arm):
    arm.managed_clusters.list_kubernetes_versions.return_value = versions_listing(
        ("1.38", True, OFFICIAL),
        ("1.37", False, OFFICIAL),
        ("1.36", False, OFFICIAL),
        ("1.35", False, OFFICIAL),
        ("1.33", False, LTS),
    )
    arm.managed_clusters.get_upgrade_profile.return_value = models.ManagedClusterUpgradeProfile(
        {
            "properties": {
                "controlPlaneProfile": {
                    "kubernetesVersion": "1.35.4",
                    "upgrades": [
                        {"kubernetesVersion": "1.35.6"},
                        {"kubernetesVersion": "1.36.2"},
                        {"kubernetesVersion": "1.36.10"},
                        {"kubernetesVersion": "1.37.0", "isPreview": True},
                    ],
                }
            }
        }
    )
    v = aks.version_info("swedencentral", "1.35.4")
    assert v.cluster_minor == (1, 35) and v.latest_minor == (1, 37)  # 1.38 is preview
    assert v.behind == 2
    assert v.next_version == "1.36.10"  # newest patch, numeric order


def test_version_info_current_cluster(aks, arm):
    arm.managed_clusters.list_kubernetes_versions.return_value = versions_listing(("1.37", False, OFFICIAL))
    arm.managed_clusters.get_upgrade_profile.return_value = models.ManagedClusterUpgradeProfile({"properties": {}})
    v = aks.version_info("swedencentral", "1.37.2")
    assert v.behind == 0 and v.next_version is None


def test_version_info_unknown(aks, arm):
    arm.managed_clusters.list_kubernetes_versions.return_value = versions_listing(("1.33", False, LTS))
    assert aks.version_info("swedencentral", "1.33.1") is None


def test_start_upgrade_sets_control_plane_and_pools(aks, arm):
    mc = models.ManagedCluster(location="swedencentral", kubernetes_version="1.35")
    mc.current_kubernetes_version = "1.35.4"
    mc.agent_pool_profiles = [models.ManagedClusterAgentPoolProfile(name="system", orchestrator_version="1.35")]
    arm.managed_clusters.get.return_value = mc
    out = aks.start_upgrade("1.36.10")
    assert out["from_version"] == "1.35.4" and out["to_version"] == "1.36.10"
    sent = arm.managed_clusters.begin_create_or_update.call_args.args[2]
    assert sent.kubernetes_version == "1.36.10"
    assert sent.agent_pool_profiles[0].orchestrator_version == "1.36.10"


def test_user_kubeconfig(aks, arm):
    arm.managed_clusters.list_cluster_user_credentials.return_value = SimpleNamespace(
        kubeconfigs=[SimpleNamespace(name="clusterUser", value=b"apiVersion: v1")]
    )
    assert aks.user_kubeconfig() == b"apiVersion: v1"
