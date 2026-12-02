from __future__ import annotations

import logging

import httpx
import pytest
from fastapi import FastAPI

from tests import test_api
from tests.auth_helpers import API_TOKEN

cfg = test_api.cfg
app = test_api.app
client = test_api.client


class FakeScheduler:
    """Wraps the real scheduler for page rendering but records triggers."""

    def __init__(self, real: object, result: str) -> None:
        self._real = real
        self.result = result
        self.calls: list[str] = []

    def trigger(self, name: str) -> str:
        self.calls.append(name)
        return self.result

    def __getattr__(self, attr: str) -> object:
        return getattr(self._real, attr)


def _fake(app: FastAPI, result: str) -> FakeScheduler:
    fake = FakeScheduler(app.state.scheduler, result)
    app.state.scheduler = fake
    return fake


async def test_job_page_has_run_button(client: httpx.AsyncClient) -> None:
    r = await client.get("/jobs/j")
    assert 'action="/jobs/j/run"' in r.text and 'method="post"' in r.text
    assert "Run backup now" in r.text
    assert "Backup jetzt starten" in (await client.get("/jobs/j?lang=de")).text


async def test_run_button_triggers_job(
    app: FastAPI, client: httpx.AsyncClient, caplog: pytest.LogCaptureFixture
) -> None:
    fake = _fake(app, "started")
    with caplog.at_level(logging.INFO, logger="db_backup.admin"):
        r = await client.post("/jobs/j/run")
    assert r.status_code == 303
    assert r.headers["location"] == "/jobs/j?run=started"
    assert fake.calls == ["j"]
    [rec] = [x for x in caplog.records if x.getMessage() == "manual run requested"]
    assert rec.__dict__["job"] == "j" and rec.__dict__["result"] == "started"
    page = await client.get("/jobs/j?run=started")
    assert "Backup run started" in page.text
    assert "Backup-Lauf gestartet" in (await client.get("/jobs/j?run=started&lang=de")).text


async def test_run_button_while_running(app: FastAPI, client: httpx.AsyncClient) -> None:
    _fake(app, "running")
    r = await client.post("/jobs/j/run")
    assert r.headers["location"] == "/jobs/j?run=running"
    page = await client.get("/jobs/j?run=running")
    assert "already running" in page.text


async def test_run_button_scheduler_unavailable(app: FastAPI, client: httpx.AsyncClient) -> None:
    # The test app does not start the scheduler: the real trigger answers "unavailable".
    r = await client.post("/jobs/j/run")
    assert r.headers["location"] == "/jobs/j?run=unavailable"
    page = await client.get("/jobs/j?run=unavailable")
    assert "could not be started" in page.text


async def test_run_unknown_job_404(app: FastAPI, client: httpx.AsyncClient) -> None:
    fake = _fake(app, "unknown")
    r = await client.post("/jobs/nope/run")
    assert r.status_code == 404
    assert fake.calls == ["nope"]


async def test_run_notice_ignores_other_values(client: httpx.AsyncClient) -> None:
    r = await client.get("/jobs/j?run=<b>xss-marker</b>")
    assert r.status_code == 200
    assert "<b>xss-marker</b>" not in r.text
    assert 'class="alert' not in r.text


async def test_run_requires_session(app: FastAPI) -> None:
    fake = _fake(app, "started")
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as anon:
        r = await anon.post("/jobs/j/run", headers={"Authorization": f"Bearer {API_TOKEN}"})
    assert r.status_code == 303 and r.headers["location"].startswith("/login")
    assert fake.calls == []


async def test_run_get_not_allowed(client: httpx.AsyncClient) -> None:
    assert (await client.get("/jobs/j/run")).status_code == 405
