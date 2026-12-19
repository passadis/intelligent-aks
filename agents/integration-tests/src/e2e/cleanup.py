"""Delete the integration-test workloads of one run (or of every run) from web-apps.

    python -m e2e.cleanup [run id]

Runs as a Job under the e2e-runner ServiceAccount (run.sh cleanup), so whoever starts the run (CI)
needs no rights in web-apps. Only objects labelled agents.io/e2e-run are touched.
"""

from __future__ import annotations

import re
import sys

from kubernetes import client, config

from e2e.cluster import RUN_LABEL, WEB_APPS, log


def selector(run_id: str | None) -> str:
    if run_id is None:
        return RUN_LABEL
    if not re.fullmatch(r"[a-z0-9]{1,12}", run_id):
        raise ValueError(f"invalid run id: {run_id!r}")
    return f"{RUN_LABEL}={run_id}"


def cleanup(apps: client.AppsV1Api, core: client.CoreV1Api, run_id: str | None) -> int:
    sel, deleted = selector(run_id), 0
    for d in apps.list_namespaced_deployment(WEB_APPS, label_selector=sel).items:
        apps.delete_namespaced_deployment(d.metadata.name, WEB_APPS, propagation_policy="Foreground")
        log(f"deleted deployment/{d.metadata.name}")
        deleted += 1
    for s in core.list_namespaced_service(WEB_APPS, label_selector=sel).items:
        core.delete_namespaced_service(s.metadata.name, WEB_APPS)
        log(f"deleted service/{s.metadata.name}")
        deleted += 1
    log(f"cleanup of {sel}: {deleted} objects deleted")
    return deleted


def main(argv: list[str]) -> None:
    try:
        config.load_incluster_config()
    except config.ConfigException:
        config.load_kube_config()
    cleanup(client.AppsV1Api(), client.CoreV1Api(), argv[0] if argv else None)


if __name__ == "__main__":
    main(sys.argv[1:])
