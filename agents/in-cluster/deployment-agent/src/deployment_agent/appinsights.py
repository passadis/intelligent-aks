"""Application Insights request telemetry (REST query API) for apps that report there.

Authentication is AKS workload identity, with no SDK: the projected ServiceAccount token
(``AZURE_FEDERATED_TOKEN_FILE``, injected by the workload identity webhook together with
``AZURE_CLIENT_ID`` / ``AZURE_TENANT_ID``) is exchanged for an Entra token (client-credentials
grant with a JWT client assertion). The identity has Monitoring Reader on the App Insights
resource (Terraform: ``azurerm_user_assigned_identity.deployment_agent``).

A Deployment opts in with ``agents.io/appinsights-role: <cloud_RoleName>``.
"""

from __future__ import annotations

import logging
import os
import re
import threading
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any

import httpx

from .observe import Signals

log = logging.getLogger(__name__)

API_URL = "https://api.applicationinsights.io/v1/apps/{app_id}/query"
SCOPE = "https://api.applicationinsights.io/.default"
DEFAULT_AUTHORITY = "https://login.microsoftonline.com/"
ASSERTION_TYPE = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
ROLE_RE = re.compile(r"^[A-Za-z0-9._:/-]{1,128}$")  # cloud_RoleName we are willing to put in a query


class AppInsightsError(RuntimeError):
    pass


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class AppInsightsClient:
    def __init__(
        self,
        app_id: str,
        tenant_id: str,
        client_id: str,
        token_file: str,
        authority: str = DEFAULT_AUTHORITY,
        http: httpx.Client | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.app_id, self.tenant_id, self.client_id, self.token_file = app_id, tenant_id, client_id, token_file
        self.authority = authority.rstrip("/") + "/"
        self._http = http or httpx.Client(timeout=15.0)
        self._clock = clock
        self._token: str | None = None
        self._expires = 0.0
        self._lock = threading.Lock()

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> AppInsightsClient | None:
        """None unless App Insights and workload identity are both configured."""
        e = os.environ if env is None else env
        keys = ("APPINSIGHTS_APP_ID", "AZURE_TENANT_ID", "AZURE_CLIENT_ID", "AZURE_FEDERATED_TOKEN_FILE")
        if not all(e.get(k) for k in keys):
            return None
        return cls(
            e["APPINSIGHTS_APP_ID"],
            e["AZURE_TENANT_ID"],
            e["AZURE_CLIENT_ID"],
            e["AZURE_FEDERATED_TOKEN_FILE"],
            authority=e.get("AZURE_AUTHORITY_HOST") or DEFAULT_AUTHORITY,
        )

    # ------------------------------------------------------------------ auth
    def token(self) -> str:
        with self._lock:
            if self._token and self._clock() < self._expires - 300:
                return self._token
            try:
                with open(self.token_file, encoding="utf-8") as f:
                    assertion = f.read().strip()
                resp = self._http.post(
                    f"{self.authority}{self.tenant_id}/oauth2/v2.0/token",
                    data={
                        "client_id": self.client_id,
                        "scope": SCOPE,
                        "grant_type": "client_credentials",
                        "client_assertion_type": ASSERTION_TYPE,
                        "client_assertion": assertion,
                    },
                )
                resp.raise_for_status()
                body = resp.json()
            except (OSError, httpx.HTTPError, ValueError) as exc:
                # never log the response body or the assertion: only what went wrong
                raise AppInsightsError(f"token request failed: {type(exc).__name__}") from exc
            self._token = body["access_token"]
            self._expires = self._clock() + float(body.get("expires_in", 3600))
            return self._token

    # ----------------------------------------------------------------- query
    def query(self, kql: str, start: float, end: float) -> list[dict[str, Any]]:
        """Rows of the primary result table as dicts."""
        try:
            resp = self._http.post(
                API_URL.format(app_id=self.app_id),
                json={"query": kql, "timespan": f"{_iso(start)}/{_iso(end)}"},
                headers={"Authorization": f"Bearer {self.token()}"},
            )
            resp.raise_for_status()
            tables = resp.json().get("tables") or []
        except (httpx.HTTPError, ValueError) as exc:
            raise AppInsightsError(f"query failed: {exc}") from exc
        if not tables:
            return []
        cols = [c["name"] for c in tables[0].get("columns", [])]
        return [dict(zip(cols, row, strict=False)) for row in tables[0].get("rows", [])]

    def request_signals(self, role: str, start: float, end: float) -> Signals | None:
        """Requests, failure rate and p99 (ms) of ``cloud_RoleName == role`` in [start, end]."""
        if not ROLE_RE.match(role):
            log.warning("ignoring invalid agents.io/appinsights-role %r", role)
            return None
        kql = (
            "requests"
            f" | where timestamp between (datetime({_iso(start)}) .. datetime({_iso(end)}))"
            f' | where cloud_RoleName == "{role}"'
            " | summarize total = count(), failed = countif(success == false), p99 = percentile(duration, 99)"
        )
        rows = self.query(kql, start, end)
        if not rows:
            return Signals("appinsights", 0.0, None, None)
        r = rows[0]
        total = float(r.get("total") or 0)
        failed = float(r.get("failed") or 0)
        p99 = r.get("p99")
        return Signals(
            "appinsights",
            total,
            failed / total if total else None,
            float(p99) if total and p99 is not None else None,
        )
