"""Thin, retrying wrapper around kubernetes-client/python for in-cluster agents.

* Loads in-cluster config (falls back to local kubeconfig for development).
* Every API call goes through ``with_retry``: exponential backoff with full jitter on
  throttling (429), server errors (5xx) and connection failures. 4xx errors are raised at once.
"""

from __future__ import annotations

import functools
import logging
import random
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, TypeVar

import urllib3
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

from shared_contracts.events import AGENT_EVENT_GROUP, AGENT_EVENT_PLURAL, AGENT_EVENT_VERSION

log = logging.getLogger(__name__)

T = TypeVar("T")

RETRYABLE_STATUS = {0, 429, 500, 502, 503, 504}
REVISION_ANNOTATION = "deployment.kubernetes.io/revision"
CERT_MANAGER_GROUP, CERT_MANAGER_VERSION = "cert-manager.io", "v1"


def _is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, ApiException):
        return exc.status in RETRYABLE_STATUS
    return isinstance(exc, urllib3.exceptions.HTTPError | ConnectionError | TimeoutError)


def with_retry(
    attempts: int = 5,
    base_delay: float = 0.5,
    max_delay: float = 10.0,
    sleep: Callable[[float], None] = time.sleep,
) -> Callable[[Callable[..., T]], Callable[..., T]]:
    """Retry a call on transient errors with exponential backoff and full jitter."""

    def decorator(fn: Callable[..., T]) -> Callable[..., T]:
        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> T:
            for attempt in range(1, attempts + 1):
                try:
                    return fn(*args, **kwargs)
                except Exception as exc:
                    if attempt == attempts or not _is_retryable(exc):
                        raise
                    delay = random.uniform(0, min(max_delay, base_delay * 2 ** (attempt - 1)))
                    log.warning(
                        "k8s call %s failed (%s), retry %d/%d in %.2fs", fn.__name__, exc, attempt, attempts - 1, delay
                    )
                    sleep(delay)
            raise AssertionError("unreachable")

        return wrapper

    return decorator


def load_config() -> None:
    try:
        config.load_incluster_config()
    except config.ConfigException:
        config.load_kube_config()


def label_selector(match_labels: dict[str, str] | None) -> str:
    return ",".join(f"{k}={v}" for k, v in sorted((match_labels or {}).items()))


class K8sClient:
    """High-level helpers used by agents. Inject API objects in tests."""

    def __init__(
        self,
        core: client.CoreV1Api | None = None,
        apps: client.AppsV1Api | None = None,
        autoscaling: client.AutoscalingV2Api | None = None,
        custom: client.CustomObjectsApi | None = None,
        load: bool = True,
    ) -> None:
        if load and not all((core, apps, autoscaling, custom)):
            load_config()
        self.core = core or client.CoreV1Api()
        self.apps = apps or client.AppsV1Api()
        self.autoscaling = autoscaling or client.AutoscalingV2Api()
        self.custom = custom or client.CustomObjectsApi()

    # ------------------------------------------------------------ deployments
    @with_retry()
    def get_deployment(self, namespace: str, name: str) -> client.V1Deployment:
        return self.apps.read_namespaced_deployment(name, namespace)

    @with_retry()
    def list_deployments(self, namespace: str, label_selector: str | None = None) -> list[client.V1Deployment]:
        return self.apps.list_namespaced_deployment(namespace, label_selector=label_selector or "").items

    @with_retry()
    def patch_deployment(self, namespace: str, name: str, body: dict[str, Any]) -> client.V1Deployment:
        return self.apps.patch_namespaced_deployment(name, namespace, body)

    @with_retry()
    def list_replicasets_for_deployment(
        self, namespace: str, deployment: client.V1Deployment
    ) -> list[client.V1ReplicaSet]:
        sel = label_selector(deployment.spec.selector.match_labels)
        rss = self.apps.list_namespaced_replica_set(namespace, label_selector=sel).items
        uid = deployment.metadata.uid
        owned = [rs for rs in rss if any(o.uid == uid for o in (rs.metadata.owner_references or []))]
        return sorted(owned, key=lambda rs: int((rs.metadata.annotations or {}).get(REVISION_ANNOTATION, 0)))

    # ------------------------------------------------------------------- pods
    @with_retry()
    def get_replicaset(self, namespace: str, name: str) -> client.V1ReplicaSet:
        return self.apps.read_namespaced_replica_set(name, namespace)

    def owner_workload(self, pod: client.V1Pod) -> tuple[str, str] | None:
        """(kind, name) of the workload that controls a pod: resolves ReplicaSet -> Deployment."""
        ctrl = next((o for o in pod.metadata.owner_references or [] if o.controller), None)
        if ctrl is None:
            return None
        if ctrl.kind == "ReplicaSet":
            try:
                rs = self.get_replicaset(pod.metadata.namespace, ctrl.name)
            except ApiException as exc:
                if exc.status == 404:
                    return ("ReplicaSet", ctrl.name)
                raise
            dep = next((o for o in rs.metadata.owner_references or [] if o.controller), None)
            if dep is not None:
                return (dep.kind, dep.name)
        return (ctrl.kind, ctrl.name)

    @with_retry()
    def get_pod(self, namespace: str, name: str) -> client.V1Pod:
        return self.core.read_namespaced_pod(name, namespace)

    @with_retry()
    def list_pods(
        self, namespace: str | None = None, label_selector: str | None = None, field_selector: str | None = None
    ) -> list[client.V1Pod]:
        kw = {"label_selector": label_selector or "", "field_selector": field_selector or ""}
        if namespace:
            return self.core.list_namespaced_pod(namespace, **kw).items
        return self.core.list_pod_for_all_namespaces(**kw).items

    def get_pods_for_deployment(self, namespace: str, name: str) -> list[client.V1Pod]:
        dep = self.get_deployment(namespace, name)
        return self.list_pods(namespace, label_selector=label_selector(dep.spec.selector.match_labels))

    def list_pods_on_node(self, node_name: str) -> list[client.V1Pod]:
        return self.list_pods(field_selector=f"spec.nodeName={node_name}")

    @with_retry()
    def delete_pod(self, namespace: str, name: str, grace_period: int | None = None) -> bool:
        """Delete a pod; True if deleted, False if it was already gone."""
        try:
            self.core.delete_namespaced_pod(name, namespace, grace_period_seconds=grace_period)
            return True
        except ApiException as exc:
            if exc.status == 404:
                return False
            raise

    @with_retry()
    def evict_pod(self, namespace: str, name: str, grace_period: int | None = None) -> None:
        body = client.V1Eviction(
            metadata=client.V1ObjectMeta(name=name, namespace=namespace),
            delete_options=client.V1DeleteOptions(grace_period_seconds=grace_period),
        )
        self.core.create_namespaced_pod_eviction(name, namespace, body)

    # ------------------------------------------------------------------ nodes
    @with_retry()
    def list_nodes(self, label_selector: str | None = None) -> list[client.V1Node]:
        return self.core.list_node(label_selector=label_selector or "").items

    @with_retry()
    def get_node(self, name: str) -> client.V1Node:
        return self.core.read_node(name)

    @with_retry()
    def patch_node(self, name: str, body: dict[str, Any]) -> client.V1Node:
        return self.core.patch_node(name, body)

    # -------------------------------------------------------------------- HPA
    @with_retry()
    def list_hpas(self, namespace: str) -> list[client.V2HorizontalPodAutoscaler]:
        return self.autoscaling.list_namespaced_horizontal_pod_autoscaler(namespace).items

    def find_hpa_for_deployment(self, namespace: str, name: str) -> client.V2HorizontalPodAutoscaler | None:
        for hpa in self.list_hpas(namespace):
            ref = hpa.spec.scale_target_ref
            if ref.kind == "Deployment" and ref.name == name:
                return hpa
        return None

    # --------------------------------------------------------------- services
    @with_retry()
    def list_services(self, namespace: str) -> list[client.V1Service]:
        return self.core.list_namespaced_service(namespace).items

    @with_retry()
    def patch_hpa(self, namespace: str, name: str, body: dict[str, Any]) -> client.V2HorizontalPodAutoscaler:
        return self.autoscaling.patch_namespaced_horizontal_pod_autoscaler(name, namespace, body)

    # ---------------------------------------------------------------- metrics
    @with_retry()
    def get_node_metrics(self, name: str | None = None) -> list[dict[str, Any]] | dict[str, Any]:
        """metrics.k8s.io NodeMetrics (one node, or the list)."""
        if name:
            return self.custom.get_cluster_custom_object("metrics.k8s.io", "v1beta1", "nodes", name)
        return self.custom.list_cluster_custom_object("metrics.k8s.io", "v1beta1", "nodes")["items"]

    @with_retry()
    def get_pod_metrics(self, namespace: str, name: str | None = None) -> list[dict[str, Any]] | dict[str, Any]:
        """metrics.k8s.io PodMetrics (one pod, or all pods in the namespace)."""
        if name:
            return self.custom.get_namespaced_custom_object("metrics.k8s.io", "v1beta1", namespace, "pods", name)
        return self.custom.list_namespaced_custom_object("metrics.k8s.io", "v1beta1", namespace, "pods")["items"]

    # ------------------------------------------------- AgentEvents (agents.io)
    _AEV = (AGENT_EVENT_GROUP, AGENT_EVENT_VERSION)

    @with_retry()
    def create_agent_event(self, namespace: str, body: dict[str, Any]) -> dict[str, Any]:
        """Create an AgentEvent; raises ApiException 409 if one with the same name exists."""
        return self.custom.create_namespaced_custom_object(*self._AEV, namespace, AGENT_EVENT_PLURAL, body)

    @with_retry()
    def list_agent_events(self, namespace: str, label_selector: str | None = None) -> list[dict[str, Any]]:
        kwargs = {"label_selector": label_selector} if label_selector else {}
        return self.custom.list_namespaced_custom_object(*self._AEV, namespace, AGENT_EVENT_PLURAL, **kwargs)["items"]

    @with_retry()
    def get_agent_event(self, namespace: str, name: str) -> dict[str, Any] | None:
        try:
            return self.custom.get_namespaced_custom_object(*self._AEV, namespace, AGENT_EVENT_PLURAL, name)
        except ApiException as exc:
            if exc.status == 404:
                return None
            raise

    @with_retry()
    def patch_agent_event_status(
        self, namespace: str, name: str, status: dict[str, Any], resource_version: str | None = None
    ) -> dict[str, Any]:
        """Merge-patch ``status``; with ``resource_version`` the patch fails (409) if the object changed."""
        body: dict[str, Any] = {"status": status}
        if resource_version:
            body["metadata"] = {"resourceVersion": resource_version}
        return self.custom.patch_namespaced_custom_object_status(*self._AEV, namespace, AGENT_EVENT_PLURAL, name, body)

    @with_retry()
    def delete_agent_event(self, namespace: str, name: str) -> bool:
        """False if it was already gone."""
        try:
            self.custom.delete_namespaced_custom_object(*self._AEV, namespace, AGENT_EVENT_PLURAL, name)
        except ApiException as exc:
            if exc.status == 404:
                return False
            raise
        return True

    # ------------------------------------------------- cert-manager Certificates
    @with_retry()
    def get_certificate(self, namespace: str, name: str) -> dict[str, Any]:
        return self.custom.get_namespaced_custom_object(
            CERT_MANAGER_GROUP, CERT_MANAGER_VERSION, namespace, "certificates", name
        )

    @with_retry()
    def list_certificates(self, namespace: str | None = None) -> list[dict[str, Any]]:
        if namespace:
            return self.custom.list_namespaced_custom_object(
                CERT_MANAGER_GROUP, CERT_MANAGER_VERSION, namespace, "certificates"
            )["items"]
        return self.custom.list_cluster_custom_object(CERT_MANAGER_GROUP, CERT_MANAGER_VERSION, "certificates")["items"]

    def patch_certificate_status(
        self, namespace: str, name: str, status: dict[str, Any], resource_version: str | None = None
    ) -> dict[str, Any]:
        """Merge-patch ``status`` (no retry: with ``resource_version`` a conflict must surface as 409)."""
        body: dict[str, Any] = {"status": status}
        if resource_version:
            body["metadata"] = {"resourceVersion": resource_version}
        return self.custom.patch_namespaced_custom_object_status(
            CERT_MANAGER_GROUP, CERT_MANAGER_VERSION, namespace, "certificates", name, body
        )

    # ----------------------------------------------------------------- events
    @with_retry()
    def get_events(
        self, namespace: str | None = None, involved_name: str | None = None, involved_kind: str | None = None
    ) -> list[client.CoreV1Event]:
        sel = ",".join(
            s
            for s in (
                f"involvedObject.name={involved_name}" if involved_name else "",
                f"involvedObject.kind={involved_kind}" if involved_kind else "",
            )
            if s
        )
        if namespace:
            return self.core.list_namespaced_event(namespace, field_selector=sel).items
        return self.core.list_event_for_all_namespaces(field_selector=sel).items

    @with_retry()
    def create_event(
        self,
        namespace: str,
        regarding: client.V1ObjectReference,
        message: str,
        type_: str = "Normal",
        reason: str = "AgentAction",
        component: str = "intelligent-aks-agent",
    ) -> client.CoreV1Event:
        now = datetime.now(UTC)
        body = client.CoreV1Event(
            metadata=client.V1ObjectMeta(generate_name=f"{regarding.name}.agent.", namespace=namespace),
            involved_object=regarding,
            reason=reason[:128],
            message=message[:1024],
            type=type_,
            source=client.V1EventSource(component=component),
            reporting_component=component,
            reporting_instance=component,
            first_timestamp=now,
            last_timestamp=now,
            event_time=None,
            count=1,
            action=reason[:128],
        )
        return self.core.create_namespaced_event(namespace, body)


def object_ref(
    kind: str, name: str, namespace: str | None = None, uid: str | None = None, api_version: str | None = None
) -> client.V1ObjectReference:
    return client.V1ObjectReference(kind=kind, name=name, namespace=namespace, uid=uid, api_version=api_version)
