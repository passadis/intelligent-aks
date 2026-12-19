"""Incident log: the orchestrator's state, kept in Azure Table Storage.

One row per incident (PartitionKey = month opened, ``YYYY-MM``; RowKey = incident_id) with the columns of
CLAUDE.md Step 15 - incident_id, timestamp, source_agent, severity, description, actions_taken, status,
resolution_notes - plus kind, subject, the AgentEvents it groups and the correlation rules that fired.

The table is written through the Table service REST API with the container app's managed identity
(Entra token, role "Storage Table Data Contributor"; the storage account has shared keys disabled).
Writes that fail are retried on the next loop; the in-memory book stays authoritative meanwhile.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from email.utils import formatdate
from typing import Any, Protocol

import httpx

from shared_contracts.events import Severity

log = logging.getLogger(__name__)

STORAGE_SCOPE = "https://storage.azure.com/.default"
TABLE_API_VERSION = "2020-12-06"
MAX_TEXT = 30000  # Table string properties hold 64 KiB (UTF-16): stay well below

OPEN, MITIGATED, RESOLVED = "open", "mitigated", "resolved"


def iso(ts: float | None) -> str:
    if ts is None:
        return ""
    return datetime.fromtimestamp(ts, UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def from_iso(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


@dataclass
class Incident:
    incident_id: str
    subject: str  # workload (ns/Kind/name), node (node/<name>) or another resource key
    opened: float
    kind: str = "escalation"  # escalation | capacity | bad-deploy | node-hotspot
    updated: float = 0.0
    severity: Severity = Severity.INFO
    sources: set[str] = field(default_factory=set)
    description: str = ""
    actions_taken: list[str] = field(default_factory=list)
    status: str = OPEN
    resolution_notes: str = ""
    events: list[str] = field(default_factory=list)
    fired: set[str] = field(default_factory=set)  # correlation rules applied (not applied again)
    suppressed_until: float | None = None
    resolved_at: float | None = None
    detection_seconds: float | None = None  # problem onset -> first escalation (MTTD)
    resolution_seconds: float | None = None  # opened -> last activity, set at resolution (MTTR)
    review: str = ""  # post-incident review (root cause analysis) by the LLM advisor
    dirty: bool = True

    @classmethod
    def new(cls, subject: str, now: float) -> Incident:
        stamp = datetime.fromtimestamp(now, UTC).strftime("%Y%m%d-%H%M%S")
        return cls(incident_id=f"inc-{stamp}-{uuid.uuid4().hex[:6]}", subject=subject, opened=now, updated=now)

    @property
    def open(self) -> bool:
        return self.status != RESOLVED

    def touch(self, now: float) -> None:
        self.updated, self.dirty = now, True

    def note(self, text: str, now: float) -> None:
        """An entry of actions_taken (what the agents and the orchestrator did about it)."""
        line = f"{iso(now)} {text}"
        if line not in self.actions_taken:
            self.actions_taken.append(line)
            del self.actions_taken[:-100]
        self.touch(now)

    def add_event(self, name: str, source: str, severity: Severity, summary: str, now: float) -> bool:
        if name in self.events:
            return False
        self.events.append(name)
        self.sources.add(source)
        if severity > self.severity:
            self.severity = severity
        if not self.description:
            self.description = summary
        self.touch(now)
        return True

    # ------------------------------------------------------------ table
    def entity(self) -> dict[str, Any]:
        return {
            "PartitionKey": datetime.fromtimestamp(self.opened, UTC).strftime("%Y-%m"),
            "RowKey": self.incident_id,
            "incident_id": self.incident_id,
            "timestamp": iso(self.opened),
            "source_agent": ",".join(sorted(self.sources)),
            "severity": self.severity.value,
            "description": self.description[:MAX_TEXT],
            "actions_taken": "\n".join(self.actions_taken)[-MAX_TEXT:],
            "status": self.status,
            "resolution_notes": self.resolution_notes[:MAX_TEXT],
            "kind": self.kind,
            "subject": self.subject,
            "updated_at": iso(self.updated),
            "resolved_at": iso(self.resolved_at),
            "suppressed_until": iso(self.suppressed_until),
            "events": json.dumps(self.events[-200:]),
            "rules_fired": json.dumps(sorted(self.fired)),
            "detection_seconds": "" if self.detection_seconds is None else f"{self.detection_seconds:.0f}",
            "resolution_seconds": "" if self.resolution_seconds is None else f"{self.resolution_seconds:.0f}",
            "llm_review": self.review[:MAX_TEXT],
        }

    @classmethod
    def from_entity(cls, e: dict[str, Any]) -> Incident:
        try:
            severity = Severity(e.get("severity") or "info")
        except ValueError:
            severity = Severity.INFO
        opened = from_iso(e.get("timestamp")) or time.time()
        return cls(
            incident_id=e["RowKey"],
            subject=e.get("subject") or "",
            opened=opened,
            kind=e.get("kind") or "escalation",
            updated=from_iso(e.get("updated_at")) or opened,
            severity=severity,
            sources={s for s in (e.get("source_agent") or "").split(",") if s},
            description=e.get("description") or "",
            actions_taken=[a for a in (e.get("actions_taken") or "").split("\n") if a],
            status=e.get("status") or OPEN,
            resolution_notes=e.get("resolution_notes") or "",
            events=list(json.loads(e.get("events") or "[]")),
            fired=set(json.loads(e.get("rules_fired") or "[]")),
            suppressed_until=from_iso(e.get("suppressed_until")),
            resolved_at=from_iso(e.get("resolved_at")),
            detection_seconds=float(e["detection_seconds"]) if e.get("detection_seconds") else None,
            resolution_seconds=float(e["resolution_seconds"]) if e.get("resolution_seconds") else None,
            review=e.get("llm_review") or "",
            dirty=False,
        )


class Store(Protocol):
    def ensure(self) -> None: ...

    def upsert(self, entity: dict[str, Any]) -> None: ...

    def updated_since(self, ts: float) -> list[dict[str, Any]]: ...


class MemoryStore:
    """No table configured (local runs, tests)."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], dict[str, Any]] = {}

    def ensure(self) -> None:
        return None

    def upsert(self, entity: dict[str, Any]) -> None:
        self.rows[(entity["PartitionKey"], entity["RowKey"])] = dict(entity)

    def updated_since(self, ts: float) -> list[dict[str, Any]]:
        since = iso(ts)
        return [r for r in self.rows.values() if (r.get("updated_at") or "") >= since]


class TableStore:
    """Azure Table service REST API (JSON, no metadata) over httpx with an Entra bearer token."""

    def __init__(self, endpoint: str, table: str, http: httpx.Client) -> None:
        self.endpoint, self.table, self.http = endpoint.rstrip("/"), table, http

    @staticmethod
    def _headers(extra: dict[str, str] | None = None) -> dict[str, str]:
        return {
            "x-ms-version": TABLE_API_VERSION,
            "x-ms-date": formatdate(usegmt=True),
            "Accept": "application/json;odata=nometadata",
            "DataServiceVersion": "3.0;NetFx",
            **(extra or {}),
        }

    def ensure(self) -> None:
        resp = self.http.post(
            f"{self.endpoint}/Tables",
            json={"TableName": self.table},
            headers=self._headers({"Content-Type": "application/json", "Prefer": "return-no-content"}),
        )
        if resp.status_code not in (201, 204, 409):  # 409: TableAlreadyExists
            resp.raise_for_status()

    def upsert(self, entity: dict[str, Any]) -> None:
        """Insert or replace (PUT without If-Match)."""
        pk, rk = entity["PartitionKey"].replace("'", "''"), entity["RowKey"].replace("'", "''")
        resp = self.http.put(
            f"{self.endpoint}/{self.table}(PartitionKey='{pk}',RowKey='{rk}')",
            json=entity,
            headers=self._headers({"Content-Type": "application/json"}),
        )
        resp.raise_for_status()

    def updated_since(self, ts: float) -> list[dict[str, Any]]:
        params: dict[str, str] = {"$filter": f"updated_at ge '{iso(ts)}'"}
        rows: list[dict[str, Any]] = []
        while True:
            resp = self.http.get(f"{self.endpoint}/{self.table}()", params=params, headers=self._headers())
            resp.raise_for_status()
            rows.extend(resp.json().get("value", []))
            npk = resp.headers.get("x-ms-continuation-NextPartitionKey")
            if not npk:
                return rows
            params["NextPartitionKey"] = npk
            nrk = resp.headers.get("x-ms-continuation-NextRowKey")
            if nrk:
                params["NextRowKey"] = nrk
            else:
                params.pop("NextRowKey", None)


class IncidentBook:
    """Incidents in memory (open ones and those resolved within the lookback), persisted to a Store."""

    def __init__(self, store: Store, clock: Callable[[], float] = time.time) -> None:
        self.store, self.clock = store, clock
        self.incidents: dict[str, Incident] = {}
        self.loaded = False
        self.write_errors = 0

    def load(self, lookback_seconds: int) -> None:
        """Incidents touched within the lookback: correlation state survives a restart."""
        self.store.ensure()
        for row in self.store.updated_since(self.clock() - lookback_seconds):
            inc = Incident.from_entity(row)
            self.incidents[inc.incident_id] = inc
        self.loaded = True
        log.info("loaded %d incident(s) from the incident log", len(self.incidents))

    # ----------------------------------------------------------- lookup
    def all(self) -> Iterable[Incident]:
        return self.incidents.values()

    def open_for(self, subject: str) -> Incident | None:
        return next((i for i in self.incidents.values() if i.open and i.subject == subject), None)

    def get_or_open(self, subject: str, now: float) -> Incident:
        inc = self.open_for(subject)
        if inc is None:
            inc = Incident.new(subject, now)
            self.incidents[inc.incident_id] = inc
            log.info("incident %s opened on %s", inc.incident_id, subject)
        return inc

    def of_event(self, name: str) -> Incident | None:
        return next((i for i in self.incidents.values() if name in i.events), None)

    def known_events(self) -> set[str]:
        return {e for i in self.incidents.values() for e in i.events}

    def suppressed(self, subject: str, now: float) -> Incident | None:
        """The bad-deploy incident that suppresses capacity escalations on ``subject`` right now."""
        return next(
            (
                i
                for i in self.incidents.values()
                if i.subject == subject and i.suppressed_until is not None and i.suppressed_until > now
            ),
            None,
        )

    # ------------------------------------------------------------ write
    def flush(self) -> int:
        """Write dirty incidents; failed ones stay dirty (next loop). Returns how many were written."""
        written = 0
        for inc in self.incidents.values():
            if not inc.dirty:
                continue
            try:
                self.store.upsert(inc.entity())
            except Exception as exc:
                self.write_errors += 1
                log.warning("writing incident %s failed (retried next loop): %s", inc.incident_id, exc)
                continue
            inc.dirty = False
            written += 1
        return written

    def forget_older_than(self, ts: float) -> None:
        for key in [k for k, i in self.incidents.items() if not i.open and not i.dirty and i.updated < ts]:
            del self.incidents[key]
