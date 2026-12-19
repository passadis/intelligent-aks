"""TLS certificates served by the Ingresses (and NGINX VirtualServers).

Expiry comes from two places, the earlier wins:

* the cert-manager ``Certificate`` that writes the TLS Secret (``status.notAfter``);
* a TLS handshake with each host (verified against the system trust store): what clients really see,
  e.g. a stale certificate the controller still serves. A host whose certificate does not verify is a
  finding; a host that cannot be reached (DNS, firewall) is not - it is reported in /status only.

The agent never reads Secrets.
"""

from __future__ import annotations

import logging
import socket
import ssl
from collections.abc import Callable, Iterable
from datetime import datetime
from typing import Any

from kubernetes.client.exceptions import ApiException

from .findings import TlsEndpoint

log = logging.getLogger(__name__)

VIRTUAL_SERVER = ("k8s.nginx.org", "v1", "virtualservers")


class Unreachable(Exception):
    """Connection-level failure: not a statement about the certificate."""


def probe(host: str, timeout: float = 10.0, port: int = 443) -> float:
    """notAfter (epoch seconds) of the certificate ``host`` serves; raises ``ssl.SSLCertVerificationError``
    when it does not verify and ``Unreachable`` when there is no TLS conversation at all."""
    ctx = ssl.create_default_context()
    try:
        with (
            socket.create_connection((host, port), timeout=timeout) as sock,
            ctx.wrap_socket(sock, server_hostname=host) as tls,
        ):
            cert = tls.getpeercert()
    except ssl.SSLCertVerificationError:
        raise
    except (OSError, ssl.SSLError) as exc:
        raise Unreachable(f"{type(exc).__name__}: {exc}") from exc
    return float(ssl.cert_time_to_seconds(cert["notAfter"]))


def parse_time(value: Any) -> float | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def endpoints(ingresses: Iterable[Any], virtual_servers: Iterable[dict[str, Any]]) -> list[TlsEndpoint]:
    """One endpoint per (namespace, TLS Secret), with every host and source that uses it."""
    found: dict[tuple[str, str], TlsEndpoint] = {}

    def add(ns: str, secret: str | None, hosts: Iterable[str], source: str) -> None:
        if not secret:
            return
        ep = found.setdefault((ns, secret), TlsEndpoint(namespace=ns, secret=secret, hosts=[], sources=[]))
        ep.hosts.extend(h for h in hosts if h and "*" not in h and h not in ep.hosts)
        if source not in ep.sources:
            ep.sources.append(source)

    for ing in ingresses:
        md = ing.metadata
        for t in ing.spec.tls or []:
            hosts = t.hosts or [r.host for r in ing.spec.rules or [] if r.host]
            add(md.namespace, t.secret_name, hosts, f"Ingress/{md.name}")
    for vs in virtual_servers:
        md, spec = vs.get("metadata") or {}, vs.get("spec") or {}
        add(
            md.get("namespace", ""),
            (spec.get("tls") or {}).get("secret"),
            [spec.get("host", "")],
            f"VirtualServer/{md.get('name')}",
        )
    return sorted(found.values(), key=lambda e: (e.namespace, e.secret))


def attach_certificates(eps: list[TlsEndpoint], certificates: Iterable[dict[str, Any]]) -> None:
    by_secret = {
        ((c.get("metadata") or {}).get("namespace"), (c.get("spec") or {}).get("secretName")): c for c in certificates
    }
    for ep in eps:
        cert = by_secret.get((ep.namespace, ep.secret))
        if cert is not None:
            ep.certificate = cert["metadata"]["name"]
            ep.not_after = parse_time((cert.get("status") or {}).get("notAfter"))


def probe_all(eps: list[TlsEndpoint], prober: Callable[[str], float]) -> None:
    for ep in eps:
        for host in ep.hosts:
            try:
                ep.probed[host] = prober(host)
            except ssl.SSLCertVerificationError as exc:
                ep.probe_errors[host] = str(exc.verify_message or exc)
            except Unreachable as exc:
                ep.unreachable[host] = str(exc)
            except Exception as exc:  # a probe must never fail the scan
                ep.unreachable[host] = f"{type(exc).__name__}: {exc}"


def list_virtual_servers(custom: Any) -> list[dict[str, Any]]:
    try:
        return custom.list_cluster_custom_object(*VIRTUAL_SERVER)["items"]
    except ApiException as exc:
        if exc.status == 404:  # CRD not installed
            return []
        raise
