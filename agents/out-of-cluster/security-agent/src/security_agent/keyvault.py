"""Key Vault secrets not rotated for more than ``SECRET_MAX_AGE_DAYS`` (90).

Reads secret *metadata* only (``GET /secrets``: name, enabled, created / updated, expiry) with the
"Key Vault Reader" role: the agent cannot read any secret value. "Rotated" = a new version, i.e.
``attributes.updated``. Disabled secrets and the ones Key Vault manages for certificates are skipped.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import httpx

from shared_contracts.events import ResourceRef, Severity

from .findings import Check, Finding

KEYVAULT_SCOPE = "https://vault.azure.net/.default"
API_VERSION = "7.4"
DAY = 86400


@dataclass(frozen=True)
class SecretMeta:
    name: str
    enabled: bool
    updated: float | None
    expires: float | None
    managed: bool


class KeyVaultSecrets:
    def __init__(self, vault_uri: str, http: httpx.Client) -> None:
        self.vault_uri, self.http = vault_uri.rstrip("/") + "/", http

    def list(self) -> list[SecretMeta]:
        out: list[SecretMeta] = []
        url: str | None = f"{self.vault_uri}secrets?api-version={API_VERSION}&maxresults=25"
        while url:
            r = self.http.get(url)
            r.raise_for_status()
            doc = r.json()
            for s in doc.get("value") or []:
                attrs: dict[str, Any] = s.get("attributes") or {}
                out.append(
                    SecretMeta(
                        name=str(s.get("id", "")).rstrip("/").rsplit("/", 1)[-1],
                        enabled=bool(attrs.get("enabled", True)),
                        updated=attrs.get("updated") or attrs.get("created"),
                        expires=attrs.get("exp"),
                        managed=bool(s.get("managed")),
                    )
                )
            url = doc.get("nextLink")
        return out


def vault_name(vault_uri: str) -> str:
    return vault_uri.split("//", 1)[-1].split(".", 1)[0]


def check_secrets(secrets: list[SecretMeta], max_age_days: int, now: float, vault: str) -> list[Finding]:
    findings = []
    for s in secrets:
        if not s.enabled or s.managed or s.updated is None:
            continue
        age = (now - s.updated) / DAY
        if age <= max_age_days:
            continue
        findings.append(
            Finding(
                check=Check.SECRET,
                target=ResourceRef(
                    kind="KeyVaultSecret", name=s.name, namespace=None, api_version="keyvault.azure.com/v1"
                ),
                severity=Severity.HIGH if age > 2 * max_age_days else Severity.MEDIUM,
                summary=f"Key Vault {vault}: secret {s.name} was last rotated {int(age)} days ago "
                f"(policy: {max_age_days} days). Add a new version and update its consumers",
                details={"vault": vault, "age_days": int(age), "updated": s.updated},
                identity=f"{vault}/{s.name}",
                state=str(s.updated),
            )
        )
    return findings
