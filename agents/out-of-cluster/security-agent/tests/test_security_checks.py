"""TLS, pod security, RBAC drift and Key Vault checks (pure functions)."""

import socket
import ssl

import httpx
import pytest
from security_builders import (
    DAY,
    NOW,
    certificate,
    config,
    container,
    endpoint,
    ingress,
    kustomization,
    mf,
    pod,
    rbac_obj,
    virtual_server,
)

from security_agent.config import DEFAULT_RBAC_IGNORE, DEFAULT_RBAC_MANAGERS, SYSTEM_NAMESPACES
from security_agent.findings import Check
from security_agent.keyvault import KeyVaultSecrets, SecretMeta, check_secrets, vault_name
from security_agent.observe import tls_findings
from security_agent.rbac import check_rbac, git_inventory, parse_inventory_id
from security_agent.tls import Unreachable, attach_certificates, endpoints, probe, probe_all
from security_agent.workloads import check_pods
from shared_contracts.events import Severity


# ------------------------------------------------------------------------- TLS
def test_endpoints_merge_ingresses_and_virtual_servers_by_secret():
    eps = endpoints(
        [ingress(), ingress(name="store-2", hosts=("store.example.com", "www.example.com", "*.example.com"))],
        [virtual_server()],
    )
    assert [(e.secret, e.hosts, e.sources) for e in eps] == [
        ("admin-tls", ["admin.example.com"], ["VirtualServer/store-admin"]),
        ("store-tls", ["store.example.com", "www.example.com"], ["Ingress/store", "Ingress/store-2"]),
    ]
    attach_certificates(eps, [certificate()])
    assert eps[1].certificate == "store-tls" and eps[1].not_after == pytest.approx(NOW + 60 * DAY)
    assert eps[0].certificate is None


def test_probe_all_separates_verification_failures_from_unreachable_hosts():
    ep = endpoint()
    ep.hosts = ["ok", "bad", "down", "weird"]

    def prober(host):
        if host == "bad":
            err = ssl.SSLCertVerificationError("certificate verify failed")
            err.verify_message = "certificate has expired"
            raise err
        if host == "down":
            raise Unreachable("timeout")
        if host == "weird":
            raise ValueError("boom")
        return NOW + DAY

    probe_all([ep], prober)
    assert ep.probed == {"ok": NOW + DAY}
    assert ep.probe_errors == {"bad": "certificate has expired"}
    assert set(ep.unreachable) == {"down", "weird"}


def test_probe_reports_a_closed_port_as_unreachable():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    with pytest.raises(Unreachable):
        probe("127.0.0.1", timeout=2, port=port)


def test_tls_findings_by_days_left():
    cfg = config()
    assert tls_findings([endpoint(days=30)], cfg, NOW) == []
    [alert] = tls_findings([endpoint(days=10)], cfg, NOW)
    assert alert.severity is Severity.MEDIUM and not alert.details["renew"]
    assert "renews it automatically" in alert.summary
    [renew] = tls_findings([endpoint(days=3)], cfg, NOW)
    assert renew.severity is Severity.HIGH and renew.details["renew"] and "renewal triggered" in renew.summary
    [expired] = tls_findings([endpoint(days=-1)], cfg, NOW)
    assert expired.severity is Severity.CRITICAL and "expired" in expired.summary
    [manual] = tls_findings([endpoint(days=None, certificate=None, probed=5)], cfg, NOW)
    assert "renew it by hand" in manual.summary and manual.target.kind == "Ingress"
    assert alert.fingerprint != renew.fingerprint  # a state change raises the finding again


def test_tls_findings_spot_a_stale_certificate_on_the_wire():
    [f] = tls_findings([endpoint(days=80, probed=3)], config(), NOW)
    assert "still serves the old one" in f.summary and not f.details["renew"]


def test_tls_verification_failure_is_a_finding():
    ep = endpoint(days=80)
    ep.probe_errors["store.example.com"] = "hostname mismatch"
    [f] = tls_findings([ep], config(), NOW)
    assert f.severity is Severity.HIGH and "does not verify" in f.summary and f.target.kind == "Certificate"


# ------------------------------------------------------------------ workloads
def test_privileged_containers_one_finding_per_workload():
    pods = [
        pod(containers=[container("app", privileged=True, run_as_non_root=True)]),
        pod(name="web-7d4b9c-other", containers=[container("app", privileged=True, run_as_non_root=True)]),
        pod(
            name="agent-x",
            owner=("DaemonSet", "agent"),
            template_hash=None,
            containers=[container("probe", caps=["sys_admin", "NET_ADMIN"], run_as_user=1000)],
        ),
    ]
    findings = [f for f in check_pods(pods, SYSTEM_NAMESPACES, ()) if f.check is Check.PRIVILEGED]
    assert [(f.target.kind, f.target.name) for f in findings] == [("DaemonSet", "agent"), ("Deployment", "web")]
    assert findings[0].details["containers"] == {"probe": ["capability SYS_ADMIN"]}
    assert findings[1].severity is Severity.HIGH


def test_root_findings_are_grouped_per_namespace():
    pods = [
        pod(containers=[container("app")]),  # nothing set: image decides
        pod(name="db-0", owner=("StatefulSet", "db"), template_hash=None, containers=[container("db", run_as_user=0)]),
        pod(name="ok-1", owner=("StatefulSet", "ok"), template_hash=None, pod_user=1000),
        pod(name="ok-2", owner=("StatefulSet", "ok2"), template_hash=None, containers=[container()], pod_non_root=True),
        pod(ns="kube-system", containers=[container("app", run_as_user=0)]),
        pod(name="done", containers=[container("app", run_as_user=0)], phase="Succeeded"),
    ]
    [f] = check_pods(pods, SYSTEM_NAMESPACES, ())
    assert f.check is Check.ROOT and f.target.kind == "Namespace" and f.target.name == "web-apps"
    assert f.severity is Severity.MEDIUM  # one explicit uid 0
    assert f.details["workloads"] == {"Deployment/web": {"app": "unset"}, "StatefulSet/db": {"db": "uid 0"}}


def test_allow_list_exempts_workloads():
    pods = [pod(containers=[container("app", privileged=True)])]
    assert check_pods(pods, SYSTEM_NAMESPACES, [r"web-apps/Deployment/web"]) == []


# ----------------------------------------------------------------------- RBAC
def test_parse_inventory_id():
    assert parse_inventory_id("_agent-infra_rbac.authorization.k8s.io_ClusterRole") == (
        "",
        "agent-infra",
        "rbac.authorization.k8s.io",
        "ClusterRole",
    )
    assert parse_inventory_id("agents_my_role_rbac.authorization.k8s.io_Role")[1] == "my_role"
    assert parse_inventory_id("bad") is None


INV = git_inventory(
    [
        kustomization(
            "_agent-infra_rbac.authorization.k8s.io_ClusterRole",
            "_node-pool-agent-infra_rbac.authorization.k8s.io_ClusterRoleBinding",
            "monitoring_kube-prometheus-stack_helm.toolkit.fluxcd.io_HelmRelease",
            "agents_pod-health-agent__ServiceAccount",
        ),
        {"status": {}},
    ]
)


def _check(*objects, ignore=DEFAULT_RBAC_IGNORE):
    return check_rbac(objects, INV, SYSTEM_NAMESPACES, ignore, DEFAULT_RBAC_MANAGERS)


def test_git_inventory_collects_rbac_objects_and_helm_releases():
    assert ("ClusterRole", "", "agent-infra") in INV.objects
    assert INV.helm_releases == frozenset({("monitoring", "kube-prometheus-stack")})
    assert len(INV.objects) == 2


def test_rbac_from_git_platform_and_ignored_objects_are_quiet():
    helm = {"helm.toolkit.fluxcd.io/name": "kube-prometheus-stack", "helm.toolkit.fluxcd.io/namespace": "monitoring"}
    quiet = [
        ("ClusterRole", rbac_obj("agent-infra", managed=[mf("kustomize-controller", "rules", operation="Apply")])),
        ("ClusterRole", rbac_obj("agent-infra-base", labels={"kustomize.toolkit.fluxcd.io/name": "rbac"})),
        ("ClusterRole", rbac_obj("kps-operator", labels=helm, managed=[mf("helm-controller", "rules")])),
        ("ClusterRole", rbac_obj("system:node")),
        ("ClusterRole", rbac_obj("admin", labels={"kubernetes.io/bootstrapping": "rbac-defaults"})),
        ("ClusterRole", rbac_obj("cilium", labels={"app.kubernetes.io/actually-managed-by": "Eno"})),
        ("ClusterRole", rbac_obj("x", labels={"kubernetes.azure.com/managedby": "aks"})),
        ("ClusterRole", rbac_obj("flux-ext", labels={"clusterconfig.azure.com/extension-version": "1.0"})),
        ("Role", rbac_obj("nodeNetConfigEditor", ns="kube-system")),
        (
            "ClusterRole",
            rbac_obj(
                "ama-logs",
                labels={"app.kubernetes.io/managed-by": "Helm"},
                annotations={"meta.helm.sh/release-namespace": "kube-system"},
            ),
        ),
        ("ClusterRoleBinding", rbac_obj("crb-" + "0" * 32, role_ref="cluster-admin")),
        ("ClusterRoleBinding", rbac_obj("flux-applier-binding", role_ref="cluster-admin")),
        ("ClusterRole", rbac_obj("cr-" + "0" * 32, rules=[{"resources": ["users"], "verbs": ["impersonate"]}])),
        (
            "ClusterRole",
            rbac_obj(
                "eraser-imagejob-pods-cluster-role",
                labels={
                    "app.kubernetes.io/managed-by": "Helm",
                    "helm.toolkit.fluxcd.io/name": "image-cleaner-adapter-helmrelease",
                    "helm.toolkit.fluxcd.io/namespace": "6b1f01f91c79970001ccd57a",
                },
                annotations={"meta.helm.sh/release-namespace": "kube-system"},
            ),
        ),
    ]
    assert _check(*quiet) == []


def test_rbac_object_not_in_git_is_drift_with_a_diff():
    [f] = _check(
        ("ClusterRoleBinding", rbac_obj("oops", role_ref="cluster-admin", subjects=[{"kind": "User", "name": "eve"}]))
    )
    assert f.check is Check.RBAC and f.severity is Severity.HIGH and f.details["drift"] == "not-in-git"
    assert "+ ClusterRoleBinding/oops (not in Git)" in f.details["diff"]
    assert "roleRef: ClusterRole/cluster-admin" in f.summary and "subject: User eve" in f.summary

    [role] = _check(("Role", rbac_obj("reader", ns="web-apps")))
    assert role.severity is Severity.MEDIUM and role.target.namespace == "web-apps"
    assert "rule: apiGroups= resources=pods verbs=get" in role.details["diff"]

    [secrets] = _check(("Role", rbac_obj("s", ns="web-apps", rules=[{"resources": ["secrets"], "verbs": ["list"]}])))
    assert secrets.severity is Severity.HIGH


def test_manual_helm_release_outside_platform_namespaces_is_drift():
    obj = rbac_obj(
        "manual",
        labels={"app.kubernetes.io/managed-by": "Helm"},
        annotations={"meta.helm.sh/release-namespace": "web-apps"},
    )
    assert len(_check(("ClusterRole", obj))) == 1


def test_git_object_changed_by_another_manager_is_drift():
    obj = rbac_obj(
        "agent-infra",
        rules=[{"apiGroups": ["*"], "resources": ["*"], "verbs": ["*"]}],
        managed=[
            mf("kustomize-controller", "rules", operation="Apply"),
            mf("kubectl-edit", "rules"),
            mf("kubectl", "labels"),
        ],
    )
    [f] = _check(("ClusterRole", obj))
    assert f.details["drift"] == "changed" and f.severity is Severity.HIGH
    assert [w["manager"] for w in f.details["writers"]] == ["kubectl-edit"]
    assert "changed outside Git by kubectl-edit" in f.summary


def test_rbac_ignore_patterns_match_kind_and_name():
    obj = ("ClusterRoleBinding", rbac_obj("team-x", role_ref="view"))
    assert len(_check(obj)) == 1
    assert _check(obj, ignore=[r"ClusterRoleBinding/team-.*"]) == []


# ------------------------------------------------------------------ Key Vault
def test_key_vault_metadata_listing_follows_next_links():
    def handler(request):
        if "page2" in str(request.url):
            return httpx.Response(
                200, json={"value": [{"id": "https://kv.vault.azure.net/secrets/b", "managed": True}]}
            )
        assert request.url.params["api-version"] == "7.4"
        value = [{"id": "https://kv.vault.azure.net/secrets/a", "attributes": {"enabled": True, "updated": 100}}]
        return httpx.Response(200, json={"value": value, "nextLink": "https://kv.vault.azure.net/secrets?page2"})

    kv = KeyVaultSecrets("https://kv.vault.azure.net", httpx.Client(transport=httpx.MockTransport(handler)))
    out = kv.list()
    assert [(s.name, s.updated, s.managed) for s in out] == [("a", 100, False), ("b", None, True)]
    assert vault_name(kv.vault_uri) == "kv"


def test_secrets_older_than_the_policy_are_findings():
    secrets = [
        SecretMeta("fresh", True, NOW - 10 * DAY, None, False),
        SecretMeta("old", True, NOW - 100 * DAY, None, False),
        SecretMeta("ancient", True, NOW - 200 * DAY, None, False),
        SecretMeta("disabled", False, NOW - 200 * DAY, None, False),
        SecretMeta("cert", True, NOW - 200 * DAY, None, True),
    ]
    findings = check_secrets(secrets, 90, NOW, "kv")
    assert [(f.target.name, f.severity) for f in findings] == [("old", Severity.MEDIUM), ("ancient", Severity.HIGH)]
    assert findings[0].details["age_days"] == 100 and findings[0].target.kind == "KeyVaultSecret"
