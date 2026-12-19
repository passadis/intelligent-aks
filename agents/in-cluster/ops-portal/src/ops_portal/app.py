"""Ops portal web app (FastAPI + Jinja).

Runs on 127.0.0.1 behind the oauth2-proxy sidecar (Entra ID sign-in, approvers group only), so every
request that reaches it is authenticated; the user comes from the X-Forwarded-Email /
X-Forwarded-Preferred-Username headers oauth2-proxy sets (and strips from client requests).

    GET  /                      pending approvals + agent timeline (filters: agent, type, phase)
    GET  /events/{name}         one AgentEvent (payload, status)
    GET  /approvals/{name}      the same page with the Approve / Reject form (Slack / Teams buttons)
    POST /approvals/{name}      record the decision (decision=approve|reject, comment)
    GET  /chat                  admin chat with Claude (read-only tools; changes only as approval requests)
    POST /chat/api              one chat turn: {"messages": [{"role", "content"}, ...]} -> {"reply", ...}
    GET  /healthz

    uvicorn ops_portal.app:app --host 127.0.0.1 --port 8000
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.templating import Jinja2Templates

from agent_shared.notifications import Notification, Notifier

from . import PORTAL_NAME
from .chat import Chat, ChatSettings, ChatTools
from .store import Decision, DecisionError, Store

log = logging.getLogger(__name__)

TEMPLATES = Jinja2Templates(directory=str(Path(__file__).parent / "templates"))
TEMPLATES.env.filters["pretty"] = lambda v: json.dumps(v, indent=2, sort_keys=True, default=str)
USER_HEADERS = ("x-forwarded-email", "x-forwarded-preferred-username", "x-forwarded-user")


def current_user(request: Request) -> str | None:
    for header in USER_HEADERS:
        value = request.headers.get(header)
        if value:
            return value.strip()[:256]
    return None


def create_app(
    store: Store,
    notifier: Notifier | None = None,
    settings: dict[str, Any] | None = None,
    chat: Chat | None = None,
) -> FastAPI:
    cfg = {"portal_host": None, "grafana_url": None, **(settings or {})}
    app = FastAPI(title="Intelligent AKS ops portal", docs_url=None, redoc_url=None, openapi_url=None)

    def render(request: Request, template: str, status_code: int = 200, **ctx: Any) -> HTMLResponse:
        ctx.update(user=current_user(request), grafana_url=cfg["grafana_url"], chat_enabled=chat is not None)
        return TEMPLATES.TemplateResponse(request, template, ctx, status_code=status_code)

    def same_site(request: Request) -> None:
        origin = request.headers.get("origin")
        if origin and cfg["portal_host"] and urlparse(origin).netloc != cfg["portal_host"]:
            raise HTTPException(403, "cross-site request refused")

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/", response_class=HTMLResponse)
    def index(request: Request, agent: str | None = None, type: str | None = None, phase: str | None = None):
        ov = store.overview(agent=agent or None, type_=type or None, phase=phase or None)
        return render(
            request,
            "index.html",
            page="overview",
            ov=ov,
            pending=ov.pending,
            events=ov.events,
            filters={"agent": agent or "", "type": type or "", "phase": phase or ""},
        )

    def detail(request: Request, name: str, decision: str | None = None, error: str | None = None, code: int = 200):
        view = store.get(name)
        if view is None:
            raise HTTPException(404, "no such event")
        return render(
            request, "event.html", status_code=code, page="events", event=view, decision=decision, error=error
        )

    @app.get("/events/{name}", response_class=HTMLResponse)
    def event(request: Request, name: str):
        return detail(request, name)

    @app.get("/approvals/{name}", response_class=HTMLResponse)
    def approval(request: Request, name: str, decision: str | None = None):
        return detail(request, name, decision=decision if decision in ("approve", "reject") else None)

    @app.post("/approvals/{name}")
    async def decide(request: Request, name: str):
        user = current_user(request)
        if not user:
            raise HTTPException(401, "not signed in")
        same_site(request)
        form = parse_qs((await request.body()).decode("utf-8", "replace"))
        try:
            decision = Decision((form.get("decision") or [""])[0])
        except ValueError:
            raise HTTPException(400, "decision must be approve or reject") from None
        comment = (form.get("comment") or [""])[0]
        try:
            view = store.decide(name, decision, user, comment)
        except DecisionError as exc:
            return detail(request, name, error=str(exc), code=exc.status_code)
        log.info("%s %s by %s", name, view.phase, user)
        if notifier is not None:
            notifier.notify(
                Notification(
                    agent=PORTAL_NAME,
                    action="APPROVED" if decision is Decision.APPROVE else "REJECTED",
                    resource=view.resource or "cluster",
                    details=f"{view.spec.get('summary', '')[:800]} (by {user})",
                    link=notifier.link(name),
                )
            )
        return RedirectResponse(f"/events/{name}", status_code=303)

    @app.get("/chat", response_class=HTMLResponse)
    def chat_page(request: Request):
        if chat is None:
            raise HTTPException(404, "the admin chat is not configured")
        return render(request, "chat.html", page="chat", deployment=chat.settings.deployment)

    @app.post("/chat/api")
    async def chat_api(request: Request):
        if chat is None:
            raise HTTPException(404, "the admin chat is not configured")
        user = current_user(request)
        if not user:
            raise HTTPException(401, "not signed in")
        same_site(request)
        if request.headers.get("content-type", "").split(";")[0] != "application/json":
            raise HTTPException(415, "JSON only")
        body = await request.json()
        history = body.get("messages") if isinstance(body, dict) else None
        if not isinstance(history, list):
            raise HTTPException(400, "messages must be a list")
        turn = await run_in_threadpool(chat.ask, [m for m in history if isinstance(m, dict)], user)
        return JSONResponse(
            {
                "reply": turn.reply,
                "error": turn.error,
                "tools": [{"name": t["name"], "input": t["input"], "error": t["error"]} for t in turn.tools],
                "usage": turn.usage,
                "cost_usd": round(turn.cost_usd, 4),
            }
        )

    return app


def _app_from_env() -> FastAPI:
    from agent_shared.k8s_client import K8sClient

    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))
    logging.getLogger("httpx").setLevel(logging.WARNING)
    k8s = K8sClient()
    store = Store(k8s, namespace=os.environ.get("AGENT_EVENT_NAMESPACE", "agents"))
    chat_settings = ChatSettings.from_env()
    chat = Chat(chat_settings, ChatTools(k8s, store, chat_settings)) if chat_settings.enabled else None
    return create_app(
        store,
        Notifier.from_env(PORTAL_NAME),
        {"portal_host": os.environ.get("PORTAL_HOST"), "grafana_url": os.environ.get("GRAFANA_URL")},
        chat,
    )


def __getattr__(name: str) -> Any:  # ``ops_portal.app:app`` builds the real app on first use only
    if name == "app":
        global app
        app = _app_from_env()
        return app
    raise AttributeError(name)
