"""Azure Resource Manager adapter: the AKS operations this agent needs, as plain data.

Authenticated with the agent's user-assigned managed identity; its custom roles allow exactly these
operations (terraform/main.tf, ``node-pool-agent``):

* managedClusters read / write, agentPools read / write, upgradeProfiles read
* listClusterUserCredential (server URL + CA for the Kubernetes API)
* locations/kubernetesversions read (subscription)
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Any

log = logging.getLogger(__name__)

LRO_WAIT_SECONDS = 600
OFFICIAL_SUPPORT = "KubernetesOfficial"


def minor(version: str | None) -> tuple[int, int] | None:
    """(1, 37) for "1.37" / "1.37.2"."""
    m = re.match(r"^v?(\d+)\.(\d+)", version or "")
    return (int(m.group(1)), int(m.group(2))) if m else None


def _semver(version: str) -> tuple[int, ...]:
    return tuple(int(p) for p in re.findall(r"\d+", version)[:3])


@dataclass(frozen=True)
class ClusterInfo:
    name: str
    location: str
    kubernetes_version: str  # current control plane version, e.g. 1.37.2
    provisioning_state: str | None = None


@dataclass(frozen=True)
class PoolInfo:
    name: str
    mode: str  # System / User
    count: int
    min_count: int | None
    max_count: int | None
    autoscaling: bool
    vm_size: str
    orchestrator_version: str | None = None
    provisioning_state: str | None = None
    power_state: str | None = None

    @property
    def at_max(self) -> bool:
        return self.autoscaling and self.max_count is not None and self.count >= self.max_count


@dataclass(frozen=True)
class VersionInfo:
    cluster_minor: tuple[int, int]
    latest_minor: tuple[int, int]  # N: the newest minor AKS supports officially (not preview, not LTS-only)
    behind: int  # minors behind N
    next_version: str | None  # newest patch of the next minor the control plane can upgrade to


def _str(value: Any) -> str | None:
    return None if value is None else str(getattr(value, "value", value))


class AksClient:
    def __init__(self, credential: Any, subscription_id: str, resource_group: str, cluster: str, client: Any = None):
        if client is None:
            from azure.mgmt.containerservice import ContainerServiceClient

            client = ContainerServiceClient(credential, subscription_id)
        self.client, self.rg, self.cluster = client, resource_group, cluster

    # ------------------------------------------------------------ reads
    def get_cluster(self) -> ClusterInfo:
        mc = self.client.managed_clusters.get(self.rg, self.cluster)
        return ClusterInfo(
            name=mc.name or self.cluster,
            location=mc.location,
            kubernetes_version=mc.current_kubernetes_version or mc.kubernetes_version or "",
            provisioning_state=_str(mc.provisioning_state),
        )

    @staticmethod
    def _pool(ap: Any) -> PoolInfo:
        return PoolInfo(
            name=ap.name,
            mode=_str(ap.mode) or "User",
            count=int(ap.count or 0),
            min_count=ap.min_count,
            max_count=ap.max_count,
            autoscaling=bool(ap.enable_auto_scaling),
            vm_size=ap.vm_size or "",
            orchestrator_version=ap.current_orchestrator_version or ap.orchestrator_version,
            provisioning_state=_str(ap.provisioning_state),
            power_state=_str(getattr(ap.power_state, "code", None)),
        )

    def list_pools(self) -> list[PoolInfo]:
        return [self._pool(ap) for ap in self.client.agent_pools.list(self.rg, self.cluster)]

    def get_pool(self, name: str) -> PoolInfo:
        return self._pool(self.client.agent_pools.get(self.rg, self.cluster, name))

    def user_kubeconfig(self) -> bytes:
        creds = self.client.managed_clusters.list_cluster_user_credentials(self.rg, self.cluster)
        return creds.kubeconfigs[0].value

    def version_info(self, location: str, current: str) -> VersionInfo | None:
        """None if the versions could not be worked out (the check is then skipped)."""
        listing = self.client.managed_clusters.list_kubernetes_versions(location).as_dict()
        official = [
            minor(v.get("version"))
            for v in listing.get("values") or []
            if not v.get("isPreview") and OFFICIAL_SUPPORT in ((v.get("capabilities") or {}).get("supportPlan") or [])
        ]
        official = [m for m in official if m]
        cur = minor(current)
        if not official or cur is None:
            return None
        latest = max(official)
        behind = latest[1] - cur[1] if latest[0] == cur[0] else 99
        profile = self.client.managed_clusters.get_upgrade_profile(self.rg, self.cluster).as_dict()
        upgrades = ((profile.get("properties") or {}).get("controlPlaneProfile") or {}).get("upgrades") or []
        next_minor = (cur[0], cur[1] + 1)
        candidates = [
            u["kubernetesVersion"]
            for u in upgrades
            if not u.get("isPreview") and minor(u.get("kubernetesVersion")) == next_minor
        ]
        return VersionInfo(
            cluster_minor=cur,
            latest_minor=latest,
            behind=max(behind, 0),
            next_version=max(candidates, key=_semver) if candidates else None,
        )

    # ----------------------------------------------------------- writes
    def set_autoscaler_range(self, pool: str, min_count: int | None, max_count: int) -> dict[str, Any]:
        """Change a pool's autoscaler min/max (GET -> PUT, as ``az aks nodepool update``); waits for ARM."""
        ap = self.client.agent_pools.get(self.rg, self.cluster, pool)
        before = {"min_count": ap.min_count, "max_count": ap.max_count, "count": ap.count}
        if not ap.enable_auto_scaling:
            raise RuntimeError(f"node pool {pool} has no cluster autoscaler")
        ap.max_count = max_count
        if min_count is not None:
            ap.min_count = min_count
        poller = self.client.agent_pools.begin_create_or_update(self.rg, self.cluster, pool, ap)
        poller.wait(LRO_WAIT_SECONDS)
        done = poller.done()
        state = _str(poller.result().provisioning_state) if done else "Updating"
        if done and state not in (None, "Succeeded"):
            raise RuntimeError(f"node pool {pool} update ended in {state}")
        return {"before": before, "min_count": ap.min_count, "max_count": max_count, "provisioning_state": state}

    def start_upgrade(self, version: str) -> dict[str, Any]:
        """Start a control plane + node pool upgrade (takes tens of minutes; not awaited)."""
        mc = self.client.managed_clusters.get(self.rg, self.cluster)
        before = mc.current_kubernetes_version or mc.kubernetes_version
        mc.kubernetes_version = version
        for profile in mc.agent_pool_profiles or []:  # node pools too, as `az aks upgrade` does
            profile.orchestrator_version = version
        self.client.managed_clusters.begin_create_or_update(self.rg, self.cluster, mc)
        return {"from_version": before, "to_version": version, "provisioning_state": "Upgrading"}
