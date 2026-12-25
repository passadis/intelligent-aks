import json
import subprocess

import httpx
import pytest
from security_builders import DIGEST, pod

from security_agent.images import (
    ACR_TOKEN_USER,
    AcrCredentials,
    DefenderResults,
    ScanError,
    TrivyScanner,
    image_ref,
    owner,
    parse_trivy,
    running_images,
    split_registry,
    strip_tag,
)


@pytest.mark.parametrize(
    ("image", "expected"),
    [
        ("nginx", ("docker.io", "library/nginx")),
        ("grafana/grafana", ("docker.io", "grafana/grafana")),
        ("ghcr.io/azure-samples/aks-store-demo/store-front", ("ghcr.io", "azure-samples/aks-store-demo/store-front")),
        ("localhost/x", ("localhost", "x")),
        ("registry:5000/team/app", ("registry:5000", "team/app")),
    ],
)
def test_split_registry(image, expected):
    assert split_registry(image) == expected


def test_strip_tag_keeps_registry_ports():
    assert strip_tag("registry:5000/team/app:1.2") == "registry:5000/team/app"
    assert strip_tag("nginx:1.27") == "nginx"


def test_image_ref_prefers_the_digest_the_node_runs():
    assert image_ref("nginx:1.27", f"docker.io/library/nginx@{DIGEST}") == (
        f"docker.io/library/nginx@{DIGEST}",
        "docker.io",
        DIGEST,
    )
    # docker-pullable prefix (older runtimes) and a digest pinned in the spec
    assert image_ref("x", f"docker-pullable://quay.io/a/b@{DIGEST}")[0] == f"quay.io/a/b@{DIGEST}"
    assert image_ref(f"quay.io/a/b:1@{DIGEST}", "")[0] == f"quay.io/a/b@{DIGEST}"
    # no digest at all: scanned by tag
    assert image_ref("acr.azurecr.io/app:1.0", "") == ("acr.azurecr.io/app:1.0", "acr.azurecr.io", None)


def test_owner_resolves_deployments_without_api_calls():
    assert owner(pod()) == ("Deployment", "web")
    assert owner(pod(owner=("StatefulSet", "db"), template_hash=None)) == ("StatefulSet", "db")
    assert owner(pod(name="lonely", owner=None)) == ("Pod", "lonely")


def test_running_images_groups_by_digest_and_skips_platform_namespaces():
    pods = [
        pod(images=[("nginx:1.27", f"docker.io/library/nginx@{DIGEST}")]),
        pod(name="api-5f-1", owner=("ReplicaSet", "api-5f"), template_hash="5f", images=[("nginx", f"nginx@{DIGEST}")]),
        pod(ns="kube-system", images=[("mcr.microsoft.com/coredns", "mcr.microsoft.com/coredns@sha256:b")]),
    ]
    images = running_images(pods, ["kube-system"])
    assert len(images) == 1
    assert images[0].digest == DIGEST
    assert images[0].workloads == ["web-apps/Deployment/web", "web-apps/Deployment/api"]


def _transport(handler):
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_defender_results_follow_skip_tokens_and_keep_only_wanted_severities():
    calls = []

    def handler(request):
        body = json.loads(request.content)
        calls.append(body)
        assert body["subscriptions"] == ["sub"]
        if "$skipToken" not in body["options"]:
            data = [{"digest": DIGEST, "vulns": ["CRITICAL|CVE-1", "HIGH|CVE-2"]}]
            return httpx.Response(200, json={"data": data, "$skipToken": "t1"})
        return httpx.Response(200, json={"data": [{"digest": "sha256:b", "vulns": "[]"}]})

    out = DefenderResults(_transport(handler), "sub").fetch()
    assert out == {DIGEST: ["CVE-1"], "sha256:b": []}  # sha256:b: covered by Defender, nothing critical
    assert calls[1]["options"]["$skipToken"] == "t1"


def test_acr_credentials_exchange_the_entra_token_once_per_run():
    seen = []

    def handler(request):
        seen.append(request.url.host)
        assert b"grant_type=access_token" in request.content and b"access_token=aad" in request.content
        return httpx.Response(200, json={"refresh_token": "rt"})

    cred = type("C", (), {"get_token": lambda self, scope: type("T", (), {"token": "aad"})()})()
    creds = AcrCredentials(cred, _transport(handler))
    assert creds("docker.io") is None
    assert creds("acr.azurecr.io") == (ACR_TOKEN_USER, "rt")
    assert creds("acr.azurecr.io") == (ACR_TOKEN_USER, "rt")
    assert seen == ["acr.azurecr.io"]
    creds.reset()
    creds("acr.azurecr.io")
    assert len(seen) == 2


TRIVY_JSON = json.dumps(
    {
        "Results": [
            {"Vulnerabilities": [{"VulnerabilityID": "CVE-9", "Severity": "CRITICAL"}]},
            {"Vulnerabilities": [{"VulnerabilityID": "CVE-8", "Severity": "HIGH"}, {"Severity": "CRITICAL"}]},
            {"Vulnerabilities": None},
        ]
    }
)


def test_parse_trivy():
    assert parse_trivy(TRIVY_JSON, ["CRITICAL"]) == ["CVE-9"]
    assert parse_trivy(TRIVY_JSON, ["CRITICAL", "HIGH"]) == ["CVE-8", "CVE-9"]
    with pytest.raises(ScanError):
        parse_trivy("not json", ["CRITICAL"])


def test_trivy_scan_passes_registry_credentials_in_the_environment_only():
    runs = []

    def run(cmd, **kw):
        runs.append((cmd, kw["env"]))
        return subprocess.CompletedProcess(cmd, 0, stdout=TRIVY_JSON, stderr="")

    def credentials_for_registry(reg):
        if reg == "azurecr.io" or reg.endswith(".azurecr.io"):
            return ("u", "secret-token")
        return None

    t = TrivyScanner(credentials=credentials_for_registry, run=run)
    assert t.scan("acr.azurecr.io/app@sha256:x", "acr.azurecr.io") == ["CVE-9"]
    cmd, env = runs[0]
    assert "secret-token" not in " ".join(cmd)
    assert env["TRIVY_USERNAME"] == "u" and env["TRIVY_PASSWORD"] == "secret-token"
    assert "--skip-db-update" in cmd and cmd[-1] == "acr.azurecr.io/app@sha256:x"
    t.scan("docker.io/library/nginx", "docker.io")
    assert "TRIVY_PASSWORD" not in runs[1][1] or runs[1][1]["TRIVY_PASSWORD"] != "secret-token"


def test_trivy_failures_raise_scan_errors():
    def failing(cmd, **kw):
        return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="a\nb\nFATAL unauthorized")

    with pytest.raises(ScanError, match="unauthorized"):
        TrivyScanner(run=failing).scan("x", "docker.io")

    def slow(cmd, **kw):
        raise subprocess.TimeoutExpired(cmd, 5)

    with pytest.raises(ScanError, match="timed out"):
        TrivyScanner(run=slow).prepare()

    def missing(cmd, **kw):
        raise FileNotFoundError("trivy")

    with pytest.raises(ScanError, match="not runnable"):
        TrivyScanner(run=missing).prepare()
