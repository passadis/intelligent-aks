"""Claude on Microsoft Foundry: the orchestrator's LLM advisor (CLAUDE.md Phase 4, Step 18).

* Client: ``anthropic.AnthropicFoundry`` with an Entra token from the container app's managed identity
  (scope ``https://ai.azure.com/.default``, role "Cognitive Services User" on the Foundry account): no API
  key anywhere. The model is the Foundry deployment name (FOUNDRY_DEPLOYMENT, ``claude-opus-5-5``).
* Structured output: ``messages.parse(output_format=<pydantic model>)`` - the reply is validated JSON.
* Safety (CLAUDE.md): at most LLM_MAX_CALLS_PER_HOUR calls in any 60 minutes (the last
  LLM_RESERVE_FOR_ESCALATIONS of them only for incidents), LLM_TIMEOUT_SECONDS per call without retries
  (the caller falls back to a human), token usage and cost per call, and a once-a-day alert when the
  day's spend passes LLM_DAILY_SPEND_ALERT_USD. Every call - refused, failed or rate limited too - ends
  in an ``LlmCall`` that the reasoner writes to the audit log with the plan's outcome.
* Claude Opus 5.5 specifics: thinking is always on (depth via ``output_config.effort``), no sampling
  parameters, and a safety classifier may answer ``stop_reason == "refusal"``. Foundry has no
  server-side fallback model, so a refusal goes to a human like a timeout.
"""

from __future__ import annotations

import logging
import os
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from prometheus_client import Counter, Gauge, Histogram
from pydantic import BaseModel

log = logging.getLogger(__name__)

# CLAUDE.md Step 18, verbatim.
SYSTEM_PROMPT = (
    "You are a Kubernetes operations expert. Analyze cluster health data and recommend remediation actions. "
    "Respond with structured JSON action plans. Be conservative — prefer reversible actions. "
    "Never recommend deleting PVCs or stateful data."
)
FOUNDRY_SCOPE = "https://ai.azure.com/.default"

# USD per million tokens (Claude Opus 5.5, Foundry bills at the Claude API rates).
PRICE_INPUT = 4.0
PRICE_OUTPUT = 20.0
PRICE_CACHE_READ = 0.20
PRICE_CACHE_WRITE = 5.0

CALLS = Counter("agents_llm_calls_total", "LLM calls", ["purpose", "outcome"])
TOKENS = Counter("agents_llm_tokens_total", "LLM tokens", ["purpose", "kind"])
COST = Counter("agents_llm_cost_usd_total", "LLM cost (USD, list price)", ["purpose"])
COST_TODAY = Gauge("agents_llm_cost_today_usd", "LLM cost since 00:00 UTC (USD)")
CALLS_LAST_HOUR = Gauge("agents_llm_calls_last_hour", "LLM calls in the last 60 minutes")
LATENCY = Histogram(
    "agents_llm_latency_seconds", "LLM call latency", ["purpose"], buckets=(1, 2, 5, 10, 15, 20, 30, 45, 60, 120)
)


class Outcome(StrEnum):
    OK = "ok"
    REFUSAL = "refusal"  # the model's safety classifier declined
    TIMEOUT = "timeout"
    ERROR = "error"  # API / network / auth error
    INVALID = "invalid"  # no parseable plan (truncated or not matching the schema)
    RATE_LIMITED = "rate_limited"  # not sent: hourly limit reached
    DISABLED = "disabled"  # not sent: no Foundry endpoint configured


def _int(env: Mapping[str, str], key: str, default: int) -> int:
    raw = env.get(key)
    return int(raw) if raw not in (None, "") else default


def _float(env: Mapping[str, str], key: str, default: float) -> float:
    raw = env.get(key)
    return float(raw) if raw not in (None, "") else default


@dataclass(frozen=True)
class LlmSettings:
    base_url: str = ""  # https://<account>.services.ai.azure.com/anthropic (empty: LLM layer off)
    deployment: str = "claude-opus-5-5"
    max_calls_per_hour: int = 10
    reserve_for_escalations: int = 3  # background analysis (anomalies, reviews) never takes these
    timeout_seconds: float = 30.0
    max_tokens: int = 8000
    effort: str = "medium"  # low | medium | high | xhigh | max (Opus 5.5 default: medium)
    daily_spend_alert_usd: float = 10.0
    min_confidence: float = 0.7  # plans below this go to a human
    anomaly_interval_seconds: int = 4 * 3600
    review_min_severity: str = "medium"  # post-incident review for incidents at or above
    audit_container: str = "llm-audit"
    audit_table: str = "llmcalls"

    @property
    def enabled(self) -> bool:
        return bool(self.base_url)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> LlmSettings:
        e = os.environ if env is None else env
        d = cls()
        enabled = e.get("LLM_ENABLED", "true").lower() in ("1", "true", "yes")
        return cls(
            base_url=e.get("FOUNDRY_BASE_URL", "").rstrip("/") if enabled else "",
            deployment=e.get("FOUNDRY_DEPLOYMENT", d.deployment),
            max_calls_per_hour=_int(e, "LLM_MAX_CALLS_PER_HOUR", d.max_calls_per_hour),
            reserve_for_escalations=_int(e, "LLM_RESERVE_FOR_ESCALATIONS", d.reserve_for_escalations),
            timeout_seconds=_float(e, "LLM_TIMEOUT_SECONDS", d.timeout_seconds),
            max_tokens=_int(e, "LLM_MAX_TOKENS", d.max_tokens),
            effort=e.get("LLM_EFFORT", d.effort),
            daily_spend_alert_usd=_float(e, "LLM_DAILY_SPEND_ALERT_USD", d.daily_spend_alert_usd),
            min_confidence=_float(e, "LLM_MIN_CONFIDENCE", d.min_confidence),
            anomaly_interval_seconds=int(_float(e, "ANOMALY_INTERVAL_HOURS", 4.0) * 3600),
            review_min_severity=e.get("LLM_REVIEW_MIN_SEVERITY", d.review_min_severity),
            audit_container=e.get("LLM_AUDIT_CONTAINER", d.audit_container),
            audit_table=e.get("LLM_AUDIT_TABLE", d.audit_table),
        )


def cost_usd(usage: Mapping[str, int]) -> float:
    return (
        usage.get("input_tokens", 0) * PRICE_INPUT
        + usage.get("output_tokens", 0) * PRICE_OUTPUT
        + usage.get("cache_read_input_tokens", 0) * PRICE_CACHE_READ
        + usage.get("cache_creation_input_tokens", 0) * PRICE_CACHE_WRITE
    ) / 1_000_000


def day_of(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%d")


class RateLimiter:
    """Sliding 60-minute window. Incidents (``priority=True``) may use every slot; background analysis
    leaves the last ``reserve`` free for them."""

    def __init__(self, per_hour: int, reserve: int = 0, clock: Callable[[], float] = time.time) -> None:
        self.per_hour, self.reserve, self.clock = per_hour, max(0, reserve), clock
        self.calls: deque[float] = deque()

    def _trim(self) -> None:
        horizon = self.clock() - 3600
        while self.calls and self.calls[0] <= horizon:
            self.calls.popleft()

    def used(self) -> int:
        self._trim()
        return len(self.calls)

    def acquire(self, priority: bool) -> bool:
        limit = self.per_hour if priority else max(0, self.per_hour - self.reserve)
        if self.used() >= limit:
            return False
        self.calls.append(self.clock())
        return True

    def seed(self, timestamps: list[float]) -> None:
        """Calls made before a restart (from the audit index)."""
        self.calls = deque(sorted([*self.calls, *timestamps]))
        self._trim()


class SpendTracker:
    """Cost since 00:00 UTC; ``add`` returns True once a day, when the total first passes the threshold."""

    def __init__(self, alert_usd: float, clock: Callable[[], float] = time.time) -> None:
        self.alert_usd, self.clock = alert_usd, clock
        self.day, self.total, self.alerted = day_of(clock()), 0.0, False

    def _roll(self) -> None:
        today = day_of(self.clock())
        if today != self.day:
            self.day, self.total, self.alerted = today, 0.0, False

    def today(self) -> float:
        self._roll()
        return self.total

    def add(self, usd: float) -> bool:
        self._roll()
        self.total += usd
        COST_TODAY.set(self.total)
        if self.total >= self.alert_usd and not self.alerted:
            self.alerted = True
            return True
        return False

    def seed(self, usd: float, alerted: bool = False) -> None:
        self._roll()
        self.total += usd
        self.alerted = self.alerted or alerted or self.total >= self.alert_usd
        COST_TODAY.set(self.total)


@dataclass
class LlmCall:
    """One call (or attempt) and what came of it; the audit record."""

    purpose: str
    model: str
    system: str
    prompt: str
    started: float
    call_id: str = field(default_factory=lambda: f"llm-{datetime.now(UTC):%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:6]}")
    outcome: Outcome = Outcome.OK
    parsed: BaseModel | None = None
    text: str = ""  # the raw JSON text Claude returned
    stop_reason: str | None = None
    refusal: str | None = None
    error: str | None = None
    usage: dict[str, int] = field(default_factory=dict)
    cost_usd: float = 0.0
    latency_seconds: float = 0.0
    # filled in by the reasoner: what was done with the answer
    verdict: str = ""
    result: dict[str, Any] = field(default_factory=dict)
    incident_id: str | None = None
    subject: str | None = None

    @property
    def ok(self) -> bool:
        return self.outcome is Outcome.OK and self.parsed is not None

    @property
    def failure(self) -> str:
        """Why there is no usable answer (for the human fallback)."""
        if self.outcome is Outcome.REFUSAL:
            return f"Claude declined ({self.refusal or 'refusal'})"
        if self.outcome is Outcome.TIMEOUT:
            return "Claude did not answer within the timeout"
        if self.outcome is Outcome.RATE_LIMITED:
            return "LLM call limit reached (calls per hour)"
        if self.outcome is Outcome.DISABLED:
            return "LLM layer disabled"
        return f"Claude call failed: {self.error or self.outcome.value}"

    def record(self) -> dict[str, Any]:
        return {
            "call_id": self.call_id,
            "purpose": self.purpose,
            "model": self.model,
            "started": datetime.fromtimestamp(self.started, UTC).isoformat(timespec="seconds"),
            "latency_seconds": round(self.latency_seconds, 2),
            "outcome": self.outcome.value,
            "stop_reason": self.stop_reason,
            "refusal": self.refusal,
            "error": self.error,
            "usage": self.usage,
            "cost_usd": round(self.cost_usd, 6),
            "incident_id": self.incident_id,
            "subject": self.subject,
            "system": self.system,
            "prompt": self.prompt,
            "response": self.text,
            "parsed": self.parsed.model_dump(mode="json") if self.parsed is not None else None,
            "verdict": self.verdict,
            "result": self.result,
        }


class ClaudeAdvisor:
    """Thread-safe: the limiter and the spend tracker are shared by the reasoner's worker and the loop."""

    def __init__(
        self,
        settings: LlmSettings,
        client: Any = None,
        credential: Any = None,
        clock: Callable[[], float] = time.time,
        on_spend_alert: Callable[[float], None] | None = None,
    ) -> None:
        self.settings, self._client, self._credential, self.clock = settings, client, credential, clock
        self.limiter = RateLimiter(settings.max_calls_per_hour, settings.reserve_for_escalations, clock)
        self.spend = SpendTracker(settings.daily_spend_alert_usd, clock)
        self.on_spend_alert = on_spend_alert
        self._lock = threading.Lock()

    @property
    def client(self) -> Any:
        if self._client is None:
            from anthropic import AnthropicFoundry
            from azure.identity import get_bearer_token_provider

            self._client = AnthropicFoundry(
                azure_ad_token_provider=get_bearer_token_provider(self._credential, FOUNDRY_SCOPE),
                base_url=self.settings.base_url,
                timeout=self.settings.timeout_seconds,
                max_retries=0,  # a retry would break the timeout: the fallback is a human
            )
        return self._client

    def calls_last_hour(self) -> int:
        with self._lock:
            return self.limiter.used()

    def ask(
        self,
        purpose: str,
        prompt: str,
        output_format: type[BaseModel],
        reference: str = "",
        priority: bool = True,
        effort: str | None = None,
    ) -> LlmCall:
        """``reference`` (action catalog + guardrails) is stable between calls: it is sent as a cached
        system block after the fixed system prompt."""
        system = SYSTEM_PROMPT + (f"\n\n{reference}" if reference else "")
        call = LlmCall(purpose, self.settings.deployment, system, prompt, self.clock())
        if not self.settings.enabled:
            call.outcome = Outcome.DISABLED
        else:
            with self._lock:
                allowed = self.limiter.acquire(priority)
                CALLS_LAST_HOUR.set(self.limiter.used())
            if not allowed:
                call.outcome = Outcome.RATE_LIMITED
            else:
                self._send(call, output_format, reference, effort or self.settings.effort)
        CALLS.labels(purpose, call.outcome.value).inc()
        return call

    def _send(self, call: LlmCall, output_format: type[BaseModel], reference: str, effort: str) -> None:
        import anthropic

        system_blocks: list[dict[str, Any]] = [{"type": "text", "text": SYSTEM_PROMPT}]
        if reference:
            system_blocks.append({"type": "text", "text": reference, "cache_control": {"type": "ephemeral"}})
        started = time.monotonic()
        try:
            resp = self.client.messages.parse(
                model=self.settings.deployment,
                max_tokens=self.settings.max_tokens,
                system=system_blocks,
                messages=[{"role": "user", "content": call.prompt}],
                output_format=output_format,
                output_config={"effort": effort},
            )
        except anthropic.APITimeoutError:
            call.outcome, call.error = Outcome.TIMEOUT, f"timeout after {self.settings.timeout_seconds:.0f}s"
        except anthropic.APIStatusError as exc:
            call.outcome, call.error = Outcome.ERROR, f"{exc.status_code}: {str(exc)[:300]}"
        except anthropic.APIConnectionError as exc:
            call.outcome, call.error = Outcome.ERROR, f"connection: {exc}"[:300]
        except Exception as exc:  # e.g. the reply did not validate against the schema, credential errors
            call.outcome, call.error = Outcome.INVALID, f"{type(exc).__name__}: {exc}"[:300]
            log.warning("LLM %s call failed: %s", call.purpose, call.error)
        else:
            self._read(call, resp)
        finally:
            call.latency_seconds = time.monotonic() - started
            LATENCY.labels(call.purpose).observe(call.latency_seconds)

    def _read(self, call: LlmCall, resp: Any) -> None:
        u = resp.usage
        call.usage = {
            "input_tokens": int(getattr(u, "input_tokens", 0) or 0),
            "output_tokens": int(getattr(u, "output_tokens", 0) or 0),
            "cache_read_input_tokens": int(getattr(u, "cache_read_input_tokens", 0) or 0),
            "cache_creation_input_tokens": int(getattr(u, "cache_creation_input_tokens", 0) or 0),
        }
        for kind, n in call.usage.items():
            TOKENS.labels(call.purpose, kind.removesuffix("_tokens")).inc(n)
        call.cost_usd = cost_usd(call.usage)
        COST.labels(call.purpose).inc(call.cost_usd)
        with self._lock:
            crossed = self.spend.add(call.cost_usd)
        if crossed and self.on_spend_alert is not None:
            try:
                self.on_spend_alert(self.spend.today())
            except Exception:
                log.exception("spend alert failed")
        call.stop_reason = resp.stop_reason
        call.text = "".join(getattr(b, "text", "") for b in resp.content if getattr(b, "type", "") == "text")
        if resp.stop_reason == "refusal":
            details = getattr(resp, "stop_details", None)
            category = getattr(details, "category", None)
            explanation = getattr(details, "explanation", None)
            call.outcome = Outcome.REFUSAL
            call.refusal = ": ".join(str(x) for x in (category, explanation) if x) or "refusal"
            return
        parsed = getattr(resp, "parsed_output", None)
        if resp.stop_reason == "max_tokens" or parsed is None:
            call.outcome, call.error = Outcome.INVALID, f"no parsed output (stop_reason={resp.stop_reason})"
            return
        call.parsed = parsed
