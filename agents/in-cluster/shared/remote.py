"""Plumbing for agents that run OUTSIDE the cluster (Azure Container Apps, Steps 13-15).

* ``aks_k8s_client``: a ``K8sClient`` for the AKS API server, authenticated with the agent's managed
  identity (Entra ID token for the AKS server application; the cluster has local accounts disabled).
  Server URL and CA come from ``listClusterUserCredential`` (ARM); Kubernetes RBAC binds the
  identity's object ID to the ``agent-infra`` ClusterRole (k8s-base/rbac).
* ``BearerAuth``: httpx auth with an Entra token, e.g. for the Azure Monitor workspace PromQL API.
* ``AgentEventPoller``: what kopf does for in-cluster agents - the AgentEvent inbox (events addressed
  to the agent) and approvals of its requests - by polling the CRD.

The ``credential`` parameters take any azure-identity ``TokenCredential`` (duck-typed: ``get_token``).
"""

from __future__ import annotations

import asyncio
import base64
import logging
import os
import tempfile
import time
from collections.abc import Callable, Generator
from typing import TYPE_CHECKING, Any, Protocol

import httpx
import yaml
from kubernetes import client
from kubernetes.client.exceptions import ApiException

from shared_contracts.events import (
    HUMAN,
    LABEL_REQUIRES_APPROVAL,
    LABEL_SOURCE_AGENT,
    LABEL_TARGET_AGENT,
    AgentEventPhase,
    agent_event_phase,
)

from .k8s_client import K8sClient

if TYPE_CHECKING:
    from .agent_events import Handling

log = logging.getLogger(__name__)

AKS_SERVER_SCOPE = "6dae42f8-4368-4678-94ff-3960e28e3630/.default"  # Azure Kubernetes Service AAD Server
AZURE_MONITOR_PROMETHEUS_SCOPE = "https://prometheus.monitor.azure.com/.default"


class TokenCredential(Protocol):
    def get_token(self, *scopes: str, **kwargs: Any) -> Any: ...


class BearerAuth(httpx.Auth):
    """Adds ``Authorization: Bearer <Entra token>``; azure-identity caches and refreshes the token."""

    def __init__(self, credential: TokenCredential, scope: str) -> None:
        self.credential, self.scope = credential, scope

    def auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        request.headers["Authorization"] = f"Bearer {self.credential.get_token(self.scope).token}"
        yield request


def kubeconfig_endpoint(kubeconfig: bytes | str) -> tuple[str, str]:
    """(server URL, base64 CA data) of the first cluster in a kubeconfig."""
    doc = yaml.safe_load(kubeconfig if isinstance(kubeconfig, str) else kubeconfig.decode())
    cluster = doc["clusters"][0]["cluster"]
    return cluster["server"], cluster["certificate-authority-data"]


def aks_api_client(server: str, ca_data_b64: str, credential: TokenCredential) -> client.ApiClient:
    cfg = client.Configuration()
    cfg.host = server
    fd, ca_path = tempfile.mkstemp(prefix="aks-ca-", suffix=".crt")
    with os.fdopen(fd, "wb") as f:
        f.write(base64.b64decode(ca_data_b64))
    cfg.ssl_ca_cert = ca_path
    cfg.verify_ssl = True
    cfg.api_key_prefix["authorization"] = "Bearer"

    def refresh(c: client.Configuration) -> None:
        c.api_key["authorization"] = credential.get_token(AKS_SERVER_SCOPE).token

    cfg.refresh_api_key_hook = refresh
    # auth_settings() only adds the header when a key is present; the hook then refreshes it per request
    refresh(cfg)
    return client.ApiClient(cfg)


def aks_k8s_client(api: client.ApiClient) -> K8sClient:
    return K8sClient(
        core=client.CoreV1Api(api),
        apps=client.AppsV1Api(api),
        autoscaling=client.AutoscalingV2Api(api),
        custom=client.CustomObjectsApi(api),
        load=False,
    )


class EventHandler(Protocol):
    name: str

    def handle_agent_event(self, obj: dict[str, Any]) -> Handling: ...

    def handle_approval(self, obj: dict[str, Any]) -> Handling | None: ...


class AgentEventPoller:
    """Inbox + approvals for an agent without kopf. ``poll_once`` never raises."""

    def __init__(
        self,
        agent: EventHandler,
        k8s: K8sClient,
        namespace: str = "agents",
        interval: int = 30,
        maintenance: tuple[Callable[[], Any], ...] = (),
    ) -> None:
        self.agent, self.k8s, self.namespace, self.interval = agent, k8s, namespace, interval
        self.maintenance = maintenance
        self.last_success: float | None = None

    def _patch(self, obj: dict[str, Any], handling: Handling) -> None:
        md = obj.get("metadata") or {}
        try:
            self.k8s.patch_agent_event_status(
                self.namespace, md["name"], handling.status(self.agent.name), resource_version=md.get("resourceVersion")
            )
        except ApiException as exc:
            if exc.status == 409:  # someone else (a person in the portal) changed it meanwhile
                log.info("AgentEvent %s changed while being handled; next poll sees it again", md.get("name"))
            else:
                raise

    def poll_once(self) -> int:
        """Handle new inbox events and fresh approvals; returns how many were handled."""
        handled = 0
        try:
            for obj in self.k8s.list_agent_events(self.namespace, f"{LABEL_TARGET_AGENT}={self.agent.name}"):
                status = obj.get("status") or {}
                if status.get("handledBy") or status.get("phase") not in (None, "", AgentEventPhase.PENDING.value):
                    continue  # handled already (by this agent, another one or a human in the ops portal)
                self._patch(obj, self.agent.handle_agent_event(obj))
                handled += 1
            selector = (
                f"{LABEL_SOURCE_AGENT}={self.agent.name},{LABEL_TARGET_AGENT}={HUMAN},{LABEL_REQUIRES_APPROVAL}=true"
            )
            for obj in self.k8s.list_agent_events(self.namespace, selector):
                if agent_event_phase(obj) is not AgentEventPhase.APPROVED:
                    continue
                handling = self.agent.handle_approval(obj)
                if handling is not None:
                    self._patch(obj, handling)
                    handled += 1
            for task in self.maintenance:
                task()
            self.last_success = time.time()
        except Exception:
            log.exception("polling AgentEvents failed")
        return handled

    async def run_forever(self) -> None:
        while True:
            await asyncio.to_thread(self.poll_once)
            await asyncio.sleep(self.interval)
