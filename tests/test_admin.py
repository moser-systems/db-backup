from __future__ import annotations

import dataclasses
from datetime import UTC, datetime

import httpx
from fastapi import FastAPI

from db_backup.state import StateService
from tests import test_api
from tests.auth_helpers import API_TOKEN

cfg = test_api.cfg
app = test_api.app
client = test_api.client


class FakeImporter:
    def __init__(self, *, running: bool = False) -> None:
        self.running = running
        self.calls = 0

    def start(self) -> bool:
        self.calls += 1
        if self.running:
            return False
        self.running = True
        return True


async def test_import_button_starts_import(app: FastAPI, client: httpx.AsyncClient) -> None:
    app.state.importer = fake = FakeImporter()
    r = await client.post("/admin/import-history")
    assert r.status_code == 303
    assert r.headers["location"] == "/?import=started"
    assert fake.calls == 1
    page = await client.get("/?import=started")
    assert "History import started" in page.text
    de = await client.get("/?import=started&lang=de")
    assert "Historie-Import gestartet" in de.text
    assert 'action="/admin/import-history"' in page.text
    assert "Load history from store" in page.text


async def test_import_already_running(app: FastAPI, client: httpx.AsyncClient) -> None:
    app.state.importer = fake = FakeImporter(running=True)
    r = await client.post("/admin/import-history")
    assert r.status_code == 303
    assert r.headers["location"] == "/?import=running"
    assert fake.calls == 1
    page = await client.get("/?import=running")
    assert "already running" in page.text
    de = await client.get("/?import=running&lang=de")
    assert "läuft bereits" in de.text


async def test_import_notice_close_is_focusable_button(client: httpx.AsyncClient) -> None:
    page = (await client.get("/?import=started")).text
    assert '<a class="btn-close"' not in page
    assert (
        '<button type="button" class="btn-close" data-bs-dismiss="alert" aria-label="Close">'
        in page
    )
    de = (await client.get("/?import=started&lang=de")).text
    assert 'aria-label="Schliessen"' in de


async def test_unknown_import_value_ignored(client: httpx.AsyncClient) -> None:
    r = await client.get("/?import=bogus&status=failed")
    assert r.status_code == 200
    assert "History import started" not in r.text
    ok = await client.get("/?import=started&status=failed&lang=de")
    assert "Historie-Import gestartet" in ok.text


async def test_import_banner_while_running(app: FastAPI, client: httpx.AsyncClient) -> None:
    app.state.importer = FakeImporter(running=True)
    r = await client.get("/")
    assert "History import running" in r.text
    de = await client.get("/?lang=de")
    assert "Historie-Import läuft" in de.text
    app.state.importer = FakeImporter()
    assert "History import running" not in (await client.get("/")).text


async def test_last_import_shown(app: FastAPI, client: httpx.AsyncClient) -> None:
    assert "Last history import" not in (await client.get("/")).text
    state: StateService = app.state.state
    when = datetime(2026, 3, 4, 5, 6, 7, tzinfo=UTC)
    state._view = dataclasses.replace(state._view, last_history_import=when)
    r = await client.get("/")
    assert "Last history import" in r.text
    assert "2026" in r.text.split("Last history import", 1)[1][:200]


async def test_import_requires_session(app: FastAPI) -> None:
    app.state.importer = fake = FakeImporter()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as anon:
        r = await anon.post(
            "/admin/import-history", headers={"Authorization": f"Bearer {API_TOKEN}"}
        )
    assert r.status_code == 303
    assert r.headers["location"].startswith("/login")
    assert fake.calls == 0


async def test_import_get_not_allowed(client: httpx.AsyncClient) -> None:
    assert (await client.get("/admin/import-history")).status_code == 405


async def test_manual_import_does_not_set_rebuilding(
    app: FastAPI, client: httpx.AsyncClient
) -> None:
    app.state.importer = FakeImporter()
    await client.post("/admin/import-history")
    assert app.state.state.rebuilding is False
