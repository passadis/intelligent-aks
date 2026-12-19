"""Audit trail of every LLM interaction (CLAUDE.md Step 18: "log full prompt, response, and outcome").

* the full record (system prompt, user prompt with the cluster context, Claude's JSON answer, the plan's
  validation and what was executed or sent to a human) as one JSON blob per call:
  ``<container>/<yyyy>/<mm>/<dd>/<call_id>.json`` in the orchestrator's storage account (Blob REST API
  over httpx, Entra token, "Storage Blob Data Contributor");
* an index row per call in Table Storage (``llmcalls``: purpose, outcome, verdict, tokens, cost, blob),
  which also seeds the hourly call limit and the day's spend after a restart;
* the last records in memory for the ``/llm`` endpoint.

Writes never raise: a failed audit write is logged and counted (``agents_llm_audit_errors_total``).
"""

from __future__ import annotations

import json
import logging
import threading
from collections import deque
from datetime import UTC, datetime
from email.utils import formatdate
from typing import Any, Protocol

import httpx
from prometheus_client import Counter

from .incidents import Store, iso

log = logging.getLogger(__name__)

BLOB_API_VERSION = "2023-11-03"
AUDIT_ERRORS = Counter("agents_llm_audit_errors_total", "Failed LLM audit writes", ["target"])
SUMMARY_KEYS = (
    "call_id",
    "purpose",
    "started",
    "outcome",
    "verdict",
    "cost_usd",
    "latency_seconds",
    "usage",
    "incident_id",
    "subject",
    "refusal",
    "error",
    "result",
)


def blob_endpoint(table_endpoint: str) -> str:
    """https://<account>.table.core.windows.net -> https://<account>.blob.core.windows.net"""
    return table_endpoint.replace(".table.", ".blob.", 1).rstrip("/")


class BlobWriter(Protocol):
    def ensure(self) -> None: ...

    def put_json(self, path: str, body: dict[str, Any]) -> None: ...


class BlobStore:
    def __init__(self, endpoint: str, container: str, http: httpx.Client) -> None:
        self.endpoint, self.container, self.http = endpoint.rstrip("/"), container, http

    @staticmethod
    def _headers(extra: dict[str, str] | None = None) -> dict[str, str]:
        return {"x-ms-version": BLOB_API_VERSION, "x-ms-date": formatdate(usegmt=True), **(extra or {})}

    def ensure(self) -> None:
        resp = self.http.put(
            f"{self.endpoint}/{self.container}", params={"restype": "container"}, headers=self._headers()
        )
        if resp.status_code not in (201, 409):  # 409: ContainerAlreadyExists
            resp.raise_for_status()

    def put_json(self, path: str, body: dict[str, Any]) -> None:
        resp = self.http.put(
            f"{self.endpoint}/{self.container}/{path}",
            content=json.dumps(body, ensure_ascii=False, default=str).encode("utf-8"),
            headers=self._headers({"x-ms-blob-type": "BlockBlob", "Content-Type": "application/json; charset=utf-8"}),
        )
        resp.raise_for_status()


class AuditLog:
    def __init__(self, blobs: BlobWriter | None = None, index: Store | None = None, keep: int = 100) -> None:
        self.blobs, self.index = blobs, index
        self.recent: deque[dict[str, Any]] = deque(maxlen=keep)
        self._lock = threading.Lock()

    def ensure(self) -> None:
        for target in (self.blobs, self.index):
            if target is None:
                continue
            try:
                target.ensure()
            except Exception:
                log.warning("LLM audit store %s not ready", type(target).__name__, exc_info=True)

    def write(self, record: dict[str, Any]) -> str | None:
        """Store one call record; returns the blob path (None when blobs are not configured or failed)."""
        started = datetime.fromisoformat(record["started"]) if record.get("started") else datetime.now(UTC)
        path = f"{started:%Y/%m/%d}/{record['call_id']}.json"
        stored: str | None = None
        if self.blobs is not None:
            try:
                self.blobs.put_json(path, record)
                stored = path
            except Exception:
                AUDIT_ERRORS.labels("blob").inc()
                log.warning("LLM audit blob %s not written", path, exc_info=True)
        if self.index is not None:
            try:
                self.index.upsert(self._row(record, stored, started))
            except Exception:
                AUDIT_ERRORS.labels("table").inc()
                log.warning("LLM audit index row %s not written", record["call_id"], exc_info=True)
        summary = {k: record.get(k) for k in SUMMARY_KEYS}
        summary["blob"] = stored
        parsed = record.get("parsed") or {}
        summary["summary"] = parsed.get("summary") or parsed.get("root_cause") or ""
        with self._lock:
            self.recent.appendleft(summary)
        return stored

    @staticmethod
    def _row(record: dict[str, Any], blob: str | None, started: datetime) -> dict[str, Any]:
        usage = record.get("usage") or {}
        parsed = record.get("parsed") or {}
        return {
            "PartitionKey": f"{started:%Y-%m-%d}",
            "RowKey": record["call_id"],
            "updated_at": iso(started.timestamp()),
            "purpose": record.get("purpose", ""),
            "outcome": record.get("outcome", ""),
            "verdict": record.get("verdict", ""),
            "model": record.get("model", ""),
            "input_tokens": int(usage.get("input_tokens", 0)),
            "output_tokens": int(usage.get("output_tokens", 0)),
            "cache_read_input_tokens": int(usage.get("cache_read_input_tokens", 0)),
            "cache_creation_input_tokens": int(usage.get("cache_creation_input_tokens", 0)),
            "cost_usd": f"{float(record.get('cost_usd') or 0):.6f}",
            "latency_seconds": f"{float(record.get('latency_seconds') or 0):.2f}",
            "incident_id": record.get("incident_id") or "",
            "subject": record.get("subject") or "",
            "summary": str(parsed.get("summary") or parsed.get("root_cause") or "")[:4000],
            "error": str(record.get("error") or record.get("refusal") or "")[:1000],
            "blob": blob or "",
        }

    def since(self, ts: float) -> list[dict[str, Any]]:
        """Index rows written since ``ts`` (to seed the call limit and the day's spend after a restart)."""
        if self.index is None:
            return []
        try:
            return self.index.updated_since(ts)
        except Exception:
            log.warning("LLM audit index not readable", exc_info=True)
            return []

    def latest(self, n: int = 50) -> list[dict[str, Any]]:
        with self._lock:
            return list(self.recent)[:n]
