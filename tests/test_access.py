from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from db_backup.access import SESSION_COOKIE, AccessMiddleware, safe_next
from db_backup.app import create_app
from db_backup.auth import SessionStore
from db_backup.config import AppConfig, AuthSettings
from tests import test_api
from tests.auth_helpers import API_TOKEN, AUTH, METRICS_TOKEN

cfg = test_api.cfg
app = test_api.app
client = test_api.client


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
async def anon(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


async def test_open_paths(anon: httpx.AsyncClient) -> None:
    assert (await anon.get("/healthz")).status_code in (200, 503)  # scheduler not started
    assert (await anon.get("/static/logo.svg")).status_code == 200
    assert (await anon.get("/favicon.ico")).status_code == 308


@pytest.mark.parametrize("url", ["/healthzx", "/login/x", "/static", "/metrics/x"])
async def test_lookalike_paths_not_open(anon: httpx.AsyncClient, url: str) -> None:
    assert (await anon.get(url)).status_code == 303


async def test_metrics_token(anon: httpx.AsyncClient) -> None:
    assert (await anon.get("/metrics")).status_code == 401
    assert (await anon.get("/metrics", headers=bearer("wrong-token-0123456789"))).status_code == 401
    assert (await anon.get("/metrics", headers=bearer(METRICS_TOKEN))).status_code == 200
    assert (await anon.get("/metrics", headers=bearer(API_TOKEN))).status_code == 401
    r = await anon.get("/metrics", headers={"Authorization": f"bearer {METRICS_TOKEN}"})
    assert r.status_code == 200  # scheme is case-insensitive
    r = await anon.get("/metrics", headers={"Authorization": f"Basic {METRICS_TOKEN}"})
    assert r.status_code == 401


async def test_metrics_open_without_token(cfg: AppConfig) -> None:
    auth = {k: v for k, v in AUTH.items() if k != "metrics_token"}
    cfg2 = cfg.model_copy(update={"auth": AuthSettings.model_validate(auth)})
    app2 = create_app(cfg2, start_background=False)
    async with app2.router.lifespan_context(app2):
        transport = httpx.ASGITransport(app=app2)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            assert (await c.get("/metrics")).status_code == 200
            # A configured API token never opens /metrics-less kinds either way.
            assert (await c.get("/api/v1/status")).status_code == 401


async def test_api_requires_auth(app: FastAPI, anon: httpx.AsyncClient) -> None:
    r = await anon.get("/api/v1/status")
    assert r.status_code == 401
    assert r.json() == {"detail": "unauthorized"}
    assert r.headers["www-authenticate"] == "Bearer"
    assert (await anon.get("/api/v1/status", headers=bearer(API_TOKEN))).status_code == 200
    assert (await anon.get("/api/v1/status", headers=bearer(METRICS_TOKEN))).status_code == 401
    assert (await anon.get("/api/v1/status", headers=bearer("x" * 25))).status_code == 401

    anon.cookies.set(SESSION_COOKIE, app.state.sessions.create())
    assert (await anon.get("/api/v1/status")).status_code == 200


async def test_expired_session_rejected(app: FastAPI, anon: httpx.AsyncClient) -> None:
    now = [datetime(2026, 1, 1, tzinfo=UTC)]
    sessions: SessionStore = app.state.sessions
    sessions._clock = lambda: now[0]  # type: ignore[attr-defined]
    anon.cookies.set(SESSION_COOKIE, sessions.create())
    assert (await anon.get("/api/v1/status")).status_code == 200
    now[0] += timedelta(hours=13)
    assert (await anon.get("/api/v1/status")).status_code == 401


async def test_ui_redirects_to_login(anon: httpx.AsyncClient) -> None:
    r = await anon.get("/jobs/j?x=1")
    assert r.status_code == 303
    assert r.headers["location"] == "/login?next=%2Fjobs%2Fj%3Fx%3D1"
    for url in ("/docs", "/openapi.json", "/redoc"):
        assert (await anon.get(url)).status_code == 303, url


async def test_api_token_does_not_open_ui(anon: httpx.AsyncClient) -> None:
    r = await anon.get("/", headers=bearer(API_TOKEN))
    assert r.status_code == 303


def _route_paths(routes: Any) -> list[str]:
    """Flatten app routes, including routers included via ``include_router``."""
    out: list[str] = []
    for route in routes:
        if hasattr(route, "path"):
            out.append(route.path)
        else:  # FastAPI's include_router wrapper
            out.extend(_route_paths(route.original_router.routes))
    return out


async def test_every_route_protected(app: FastAPI, anon: httpx.AsyncClient) -> None:
    whitelist = ("/healthz", "/static", "/favicon.ico", "/login", "/metrics")
    checked = 0
    for path in _route_paths(app.routes):
        for part in [p for p in path.split("/") if p.startswith("{")]:
            path = path.replace(part, "x")
        if path in whitelist or path == "/static" or path.startswith("/static/"):
            continue
        r = await anon.get(path)
        assert r.status_code in (401, 303), (path, r.status_code)
        checked += 1
    assert checked >= 6


async def test_cross_origin_post_rejected(client: httpx.AsyncClient) -> None:
    r = await client.post("/logout", headers={"Origin": "http://evil.example"})
    assert r.status_code == 403
    r = await client.post("/logout", headers={"Origin": "null"})
    assert r.status_code == 403
    r = await client.post("/logout", headers={"Origin": "http://test"})
    assert r.status_code == 303


async def test_cross_origin_rejection_logged(
    anon: httpx.AsyncClient, caplog: pytest.LogCaptureFixture
) -> None:
    # Typical nginx default: Host rewritten to the upstream, Origin is the public URL.
    caplog.set_level(logging.WARNING, logger="db_backup.access")
    r = await anon.post(
        "/login",
        headers={"Origin": "https://backup.example.com", "Host": "db-backup:8080"},
    )
    assert r.status_code == 403
    recs = [rec for rec in caplog.records if rec.name == "db_backup.access"]
    assert len(recs) == 1
    rec = recs[0]
    assert rec.levelno == logging.WARNING
    assert rec.origin == "https://backup.example.com"  # type: ignore[attr-defined]
    assert rec.host == "db-backup:8080"  # type: ignore[attr-defined]
    assert rec.path == "/login"  # type: ignore[attr-defined]
    text = rec.getMessage()
    assert "https://backup.example.com" in text and "db-backup:8080" in text


async def test_cross_origin_checked_before_auth(anon: httpx.AsyncClient) -> None:
    r = await anon.post("/login", headers={"Origin": "http://evil.example"})
    assert r.status_code == 403


@pytest.mark.parametrize("value", ["/jobs/j", "/", "/a?b=c"])
def test_safe_next_ok(value: str) -> None:
    assert safe_next(value) == value


@pytest.mark.parametrize(
    "value", ["//evil", "/\\evil", "https://evil", "javascript:x", None, "", "/a\nb", "/a\rb"]
)
def test_safe_next_rejected(value: str | None) -> None:
    assert safe_next(value) == "/"


async def test_metrics_accepts_session(app: FastAPI, anon: httpx.AsyncClient) -> None:
    anon.cookies.set(SESSION_COOKIE, app.state.sessions.create())
    assert (await anon.get("/metrics")).status_code == 200


@pytest.mark.parametrize("junk", ['a={"x":1}', "theme=a b", "a=1; b=\\"])
async def test_session_cookie_after_malformed_cookie(
    app: FastAPI, anon: httpx.AsyncClient, junk: str
) -> None:
    sid = app.state.sessions.create()
    r = await anon.get("/api/v1/status", headers={"Cookie": f"{junk}; {SESSION_COOKIE}={sid}"})
    assert r.status_code == 200


async def test_websocket_scope_closed_without_calling_app(app: FastAPI) -> None:
    calls: list[str] = []

    async def inner(scope: Any, receive: Any, send: Any) -> None:
        calls.append("called")

    mw = AccessMiddleware(inner, auth=app.state.config.auth, sessions=app.state.sessions)
    sent: list[dict[str, Any]] = []

    async def send(msg: dict[str, Any]) -> None:
        sent.append(msg)

    async def receive() -> dict[str, Any]:
        return {}

    await mw({"type": "websocket", "path": "/ws", "headers": []}, receive, send)
    assert sent == [{"type": "websocket.close", "code": 1008}]
    assert calls == []
