"""Black-box harness for the integration tests: create test workloads, then watch what the agents do.

The tests only use the Kubernetes API and the agents' HTTP endpoints. The agents' own code is never
imported, so a test passes only if the deployed agents really responded. Evidence of a response:

* the cluster changed (pod replaced, Deployment patched, scaled or rolled back);
* an AgentEvent was recorded (``agents`` namespace) and carries the ``agents.io/e2e`` label, so the
  event marker worked;
* a Kubernetes Event was emitted on the target (reason ``Agent<Action><Outcome>``).

Every test object is named ``e2e-<scenario>-<run id>``, carries ``agents.io/e2e-run: <run id>`` and the
annotation ``agents.io/e2e: "true"``. Notifications about it are prefixed ``[E2E]``.
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from typing import Any

import httpx
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

WEB_APPS = os.environ.get("E2E_NAMESPACE", "web-apps")  # watched by the in-cluster agents
AGENTS = "agents"
RUN_LABEL = "agents.io/e2e-run"
E2E = "agents.io/e2e"
AGENT_EVENTS = ("agents.io", "v1alpha1", "agentevents")


def log(msg: str) -> None:
    print(f"{datetime.now(UTC):%H:%M:%S} {msg}", flush=True)


def parse_ts(value: str | None) -> float:
    if not value:
        return 0.0
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


class Timeout(AssertionError):
    pass


def wait_for[T](check: Callable[[], T], timeout: float, what: str, interval: float = 10) -> T:
    """Polls ``check`` until it returns something truthy; fails with ``what`` and the last error after ``timeout``."""
    deadline, last_error = time.monotonic() + timeout, None
    started = time.monotonic()
    log(f"waiting up to {timeout / 60:.0f} min for {what}")
    while True:
        try:
            value = check()
            if value:
                log(f"ok after {time.monotonic() - started:.0f}s: {what}")
                return value
        except ApiException as exc:
            last_error = f"API {exc.status}: {exc.reason}"
        if time.monotonic() >= deadline:
            raise Timeout(
                f"timed out after {timeout:.0f}s waiting for {what}" + (f" ({last_error})" if last_error else "")
            )
        time.sleep(interval)


class Cluster:
    def __init__(self, run_id: str, image: str) -> None:
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.run_id, self.image = run_id, image
        self.apps, self.core = client.AppsV1Api(), client.CoreV1Api()
        self.custom = client.CustomObjectsApi()
        self.started = time.time()
        # names this process created: one run = several Jobs (one per scenario) sharing the run id,
        # so a session must never clean up by run id alone, or it deletes the other scenarios' workloads
        self.created: set[str] = set()

    # ------------------------------------------------------------- names
    def name(self, scenario: str) -> str:
        return f"e2e-{scenario}-{self.run_id}"[:50]

    @property
    def selector(self) -> str:
        return f"{RUN_LABEL}={self.run_id}"

    # ------------------------------------------------------------ builders
    def deployment(
        self,
        name: str,
        args: list[str],
        *,
        replicas: int = 1,
        annotations: dict[str, str] | None = None,
        cpu: tuple[str, str] = ("50m", "200m"),
        memory: tuple[str, str] = ("64Mi", "128Mi"),
        http: bool = False,
        image: str | None = None,
    ) -> dict[str, Any]:
        """A Deployment of the test workload (pod security: restricted)."""
        ann = {E2E: "true", **(annotations or {})}
        labels = {"app.kubernetes.io/name": name, "app.kubernetes.io/part-of": "e2e", RUN_LABEL: self.run_id}
        container: dict[str, Any] = {
            "name": "workload",
            "image": image or self.image,
            "command": ["python", "-m", "e2e.workload", *args],  # the image's entrypoint is pytest
            "resources": {
                "requests": {"cpu": cpu[0], "memory": memory[0]},
                "limits": {"cpu": cpu[1], "memory": memory[1]},
            },
            "securityContext": {
                "allowPrivilegeEscalation": False,
                "readOnlyRootFilesystem": True,
                "capabilities": {"drop": ["ALL"]},
            },
        }
        if http:
            container["ports"] = [{"name": "http", "containerPort": 8080}]
            container["readinessProbe"] = {
                "httpGet": {"path": "/healthz", "port": "http"},
                "periodSeconds": 5,
                "timeoutSeconds": 5,
                "failureThreshold": 6,
            }
        return {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": name, "namespace": WEB_APPS, "labels": labels, "annotations": ann},
            "spec": {
                "replicas": replicas,
                "revisionHistoryLimit": 5,
                "progressDeadlineSeconds": 600,
                "strategy": {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 1, "maxUnavailable": 0}},
                "selector": {"matchLabels": {"app.kubernetes.io/name": name}},
                "template": {
                    "metadata": {"labels": labels, "annotations": {E2E: "true"}},
                    "spec": {
                        "automountServiceAccountToken": False,
                        "terminationGracePeriodSeconds": 5,
                        "securityContext": {
                            "runAsNonRoot": True,
                            "runAsUser": 10001,
                            "runAsGroup": 10001,
                            "seccompProfile": {"type": "RuntimeDefault"},
                        },
                        "containers": [container],
                    },
                },
            },
        }

    def service(self, name: str) -> dict[str, Any]:
        return {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": name, "namespace": WEB_APPS, "labels": {RUN_LABEL: self.run_id}},
            "spec": {
                "selector": {"app.kubernetes.io/name": name},
                "ports": [{"name": "http", "port": 80, "targetPort": "http"}],
            },
        }

    # --------------------------------------------------------- lifecycle
    def create(self, *objs: dict[str, Any]) -> None:
        for o in objs:
            if o["kind"] == "Deployment":
                self.apps.create_namespaced_deployment(WEB_APPS, o)
            elif o["kind"] == "Service":
                self.core.create_namespaced_service(WEB_APPS, o)
            else:
                raise ValueError(o["kind"])
            self.created.add(o["metadata"]["name"])
            log(f"created {o['kind'].lower()}/{o['metadata']['name']}")

    def delete_run(self, names: Iterable[str] | None = None) -> None:
        """Deletes ``names`` (default: everything this process created) among this run's workloads.

        Other scenarios of the same run run in parallel Jobs: their objects are left alone. Whole runs
        are cleaned by ``python -m e2e.cleanup`` (run.sh cleanup)."""
        wanted = set(names) if names is not None else set(self.created)
        for d in self.apps.list_namespaced_deployment(WEB_APPS, label_selector=self.selector).items:
            if d.metadata.name in wanted:
                self.apps.delete_namespaced_deployment(d.metadata.name, WEB_APPS, propagation_policy="Foreground")
                log(f"deleted deployment/{d.metadata.name}")
        for s in self.core.list_namespaced_service(WEB_APPS, label_selector=self.selector).items:
            if s.metadata.name in wanted:
                self.core.delete_namespaced_service(s.metadata.name, WEB_APPS)
                log(f"deleted service/{s.metadata.name}")

    # --------------------------------------------------------- observing
    def get(self, name: str) -> client.V1Deployment:
        return self.apps.read_namespaced_deployment(name, WEB_APPS)

    def pods(self, name: str) -> list[client.V1Pod]:
        pods = self.core.list_namespaced_pod(WEB_APPS, label_selector=f"app.kubernetes.io/name={name}").items
        return [p for p in pods if p.metadata.deletion_timestamp is None]

    def available(self, name: str, replicas: int | None = None) -> bool:
        d = self.get(name)
        want = d.spec.replicas if replicas is None else replicas
        st = d.status
        return (
            (st.observed_generation or 0) >= d.metadata.generation
            and (st.updated_replicas or 0) == want
            and (st.available_replicas or 0) == want
            and (st.replicas or 0) == want
        )

    def agent_events(
        self,
        *,
        resource: str,
        source: str | None = None,
        event_type: str | None = None,
        action: str | None = None,
        result: str | None = None,
        prefix: bool = False,
    ) -> list[dict[str, Any]]:
        """AgentEvents about ``resource`` (a name, or a name prefix) recorded since this run started."""
        items = self.custom.list_namespaced_custom_object(*AGENT_EVENTS[:2], AGENTS, AGENT_EVENTS[2])["items"]
        out = []
        for o in items:
            spec = o.get("spec") or {}
            ref = (spec.get("resourceRef") or {}).get("name", "")
            if not (ref.startswith(resource) if prefix else ref == resource):
                continue
            if parse_ts(spec.get("timestamp")) < self.started - 5:
                continue
            if source and spec.get("sourceAgent") != source:
                continue
            if event_type and spec.get("eventType") != event_type:
                continue
            if action and spec.get("actionType") != action:
                continue
            if result and spec.get("result") != result:
                continue
            out.append(o)
        return sorted(out, key=lambda o: parse_ts(o["spec"].get("timestamp")))

    def k8s_events(self, name: str, reason: str, prefix: bool = False) -> list[client.CoreV1Event]:
        events = self.core.list_namespaced_event(WEB_APPS).items
        return [
            e
            for e in events
            if e.reason == reason
            and (e.involved_object.name.startswith(name) if prefix else e.involved_object.name == name)
        ]

    def agent_event_status(self, name: str) -> dict[str, Any]:
        o = self.custom.get_namespaced_custom_object(*AGENT_EVENTS[:2], AGENTS, AGENT_EVENTS[2], name)
        return o.get("status") or {}


def is_e2e(event: dict[str, Any]) -> bool:
    return (event["metadata"].get("labels") or {}).get(E2E) == "true"


def http_get(url: str, timeout: float = 15) -> httpx.Response:
    with httpx.Client(timeout=timeout) as h:
        return h.get(url)
