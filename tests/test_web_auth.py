from __future__ import annotations

import logging
from collections.abc import AsyncIterator

import httpx
import pytest
from fastapi import FastAPI

from db_backup.access import SESSION_COOKIE
from tests import test_api
from tests.auth_helpers import TEST_PASSWORD, TEST_USER, login

cfg = test_api.cfg
app = test_api.app


@pytest.fixture
async def anon(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


def form(password: str = TEST_PASSWORD, **extra: str) -> dict[str, str]:
    return {"username": TEST_USER, "password": password, **extra}


async def test_login_page_renders(anon: httpx.AsyncClient) -> None:
    r = await anon.get("/login")
    assert r.status_code == 200
    assert 'name="username"' in r.text and 'name="password"' in r.text
    assert "Sign in" in r.text
    assert 'action="/logout"' not in r.text
    de = await anon.get("/login?lang=de")
    assert "Anmelden" in de.text
    assert 'action="/logout"' not in de.text


async def test_login_success_sets_cookie_and_redirects(anon: httpx.AsyncClient) -> None:
    r = await anon.post("/login", data=form(next="/jobs/j"))
    assert r.status_code == 303
    assert r.headers["location"] == "/jobs/j"
    cookie = r.headers["set-cookie"]
    assert f"{SESSION_COOKIE}=" in cookie
    assert "HttpOnly" in cookie
    assert "SameSite=strict" in cookie
    assert "Path=/" in cookie
    assert "Secure" not in cookie
    home = await anon.get("/")
    assert home.status_code == 200
    assert TEST_USER in home.text
    assert 'action="/logout"' in home.text


async def test_login_secure_cookie_on_https(app: FastAPI) -> None:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://test"
    ) as c:
        r = await c.post("/login", data=form())
    assert "Secure" in r.headers["set-cookie"]


async def test_login_replaces_existing_session(app: FastAPI, anon: httpx.AsyncClient) -> None:
    old = app.state.sessions.create()
    anon.cookies.set(SESSION_COOKIE, old)
    r = await anon.post("/login", data=form())
    assert r.status_code == 303
    assert not app.state.sessions.valid(old)
    assert app.state.sessions.valid(r.cookies[SESSION_COOKIE])


@pytest.mark.parametrize("username,password", [(TEST_USER, "wrong"), ("nobody", TEST_PASSWORD)])
async def test_login_failure(
    anon: httpx.AsyncClient, caplog: pytest.LogCaptureFixture, username: str, password: str
) -> None:
    with caplog.at_level(logging.INFO):
        r = await anon.post("/login", data={"username": username, "password": password})
    assert r.status_code == 401
    assert "Invalid username or password" in r.text
    assert "set-cookie" not in r.headers
    records = [x for x in caplog.records if x.getMessage() == "login failed"]
    assert len(records) == 1
    assert getattr(records[0], "client_ip", None)
    assert password not in caplog.text


async def test_login_open_redirect_blocked(anon: httpx.AsyncClient) -> None:
    r = await anon.post("/login", data=form(next="//evil.example"))
    assert r.status_code == 303
    assert r.headers["location"] == "/"


async def test_login_throttled(anon: httpx.AsyncClient) -> None:
    for _ in range(5):
        assert (await anon.post("/login", data=form("wrong"))).status_code == 401
    r = await anon.post("/login", data=form())
    assert r.status_code == 429
    assert "set-cookie" not in r.headers


async def test_throttled_attempt_is_not_counted(app: FastAPI, anon: httpx.AsyncClient) -> None:
    for _ in range(5):
        await anon.post("/login", data=form("wrong"))
    before = {k: list(v) for k, v in app.state.throttle._failures.items()}
    await anon.post("/login", data=form("wrong"))
    assert {k: list(v) for k, v in app.state.throttle._failures.items()} == before


async def test_login_body_too_large(anon: httpx.AsyncClient) -> None:
    r = await anon.post("/login", data=form("x" * 5000))
    assert r.status_code == 413


async def test_login_missing_fields(anon: httpx.AsyncClient) -> None:
    assert (await anon.post("/login", data={})).status_code == 401


async def test_logout(app: FastAPI, anon: httpx.AsyncClient) -> None:
    await login(anon)
    sid = anon.cookies[SESSION_COOKIE]
    r = await anon.post("/logout")
    assert r.status_code == 303
    assert r.headers["location"] == "/login"
    cookie = r.headers["set-cookie"]
    assert f"{SESSION_COOKIE}=" in cookie and "Max-Age=0" in cookie
    assert "HttpOnly" in cookie and "SameSite=strict" in cookie and "Path=/" in cookie
    assert not app.state.sessions.valid(sid)
    anon.cookies.set(SESSION_COOKIE, sid)
    assert (await anon.get("/")).status_code == 303


@pytest.mark.parametrize("username", [TEST_USER, "someone-else"])
async def test_password_always_verified(
    anon: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch, username: str
) -> None:
    import db_backup.web_auth as web_auth

    real = web_auth.verify_password
    calls: list[str] = []

    def spy(password: str, encoded: str) -> bool:
        calls.append(password)
        return real(password, encoded)

    monkeypatch.setattr(web_auth, "verify_password", spy)
    r = await anon.post("/login", data={"username": username, "password": TEST_PASSWORD})
    assert r.status_code == (303 if username == TEST_USER else 401)
    assert len(calls) == 1  # also for a wrong username: no username timing oracle


async def test_concurrent_wrong_logins_throttled(anon: httpx.AsyncClient) -> None:
    import asyncio

    rs = await asyncio.gather(
        *[
            anon.post("/login", data={"username": TEST_USER, "password": f"wrong{i}"})
            for i in range(30)
        ]
    )
    codes = [r.status_code for r in rs]
    assert (codes.count(401), codes.count(429)) == (5, 25)
