from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
from fastapi import FastAPI

from db_backup.app import create_app
from db_backup.config import AppConfig
from db_backup.state import StateService
from db_backup.web import filesize, relative
from tests import test_api
from tests.test_state import result

# Reuse the API test fixtures (seeded app + client).
cfg = test_api.cfg
app = test_api.app
client = test_api.client


def rows(html: str) -> list[str]:
    return re.findall(r'<tr data-status="(\w+)"', html)


async def test_index_lists_entries_and_counts(app: FastAPI, client: httpx.AsyncClient) -> None:
    r = await client.get("/")
    assert r.status_code == 200
    assert "Fehler" in r.text
    assert 'href="/jobs/j"' in r.text
    # The fixture's newer job-level failure overrides entry errors, so the index
    # shows connection_failed; the per-run auth_failed shows in the job history.
    assert "connection_failed" in r.text
    state: StateService = app.state.state
    counts = state.snapshot(state.clock()).counts()
    for status, n in counts.items():
        m = re.search(rf'data-count="{status.value}">(\d+)<', r.text)
        assert m, status
        assert int(m.group(1)) == n
    assert len(rows(r.text)) == sum(counts.values())


async def test_filter_by_status(client: httpx.AsyncClient) -> None:
    r = await client.get("/?status=failed")
    got = rows(r.text)
    assert got and set(got) == {"failed"}
    # Unknown value: filter ignored, everything shown.
    r = await client.get("/?status=bogus")
    assert r.status_code == 200
    assert len(rows(r.text)) == len(rows((await client.get("/")).text))


async def test_rebuild_banner(app: FastAPI, client: httpx.AsyncClient) -> None:
    assert "Status wird ermittelt" not in (await client.get("/")).text
    app.state.state.rebuilding = True
    assert "Status wird ermittelt" in (await client.get("/")).text


async def test_job_page_history(client: httpx.AsyncClient) -> None:
    r = await client.get("/jobs/j")
    assert r.status_code == 200
    assert "shop" in r.text and "crm" in r.text
    assert "auth_failed" in r.text
    assert len(re.findall(r'<tr class="history-row"', r.text)) >= 3
    r = await client.get("/jobs/nope")
    assert r.status_code == 404
    assert "<html" in r.text


async def test_assets_local(client: httpx.AsyncClient) -> None:
    html = (await client.get("/")).text
    refs = re.findall(r'<(?:link|script)[^>]*(?:href|src)="([^"]+)"', html)
    assert refs
    assert all(ref.startswith("/static/") for ref in refs), refs
    assert 'http-equiv="refresh"' in html
    assert (await client.get("/static/tabler/tabler.min.css")).status_code == 200
    assert (await client.get("/static/tabler/tabler.min.js")).status_code == 200


def test_relative_and_filesize() -> None:
    now = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
    assert relative(now - timedelta(hours=2), now) == "vor 2 h"
    assert relative(now - timedelta(minutes=5), now) == "vor 5 min"
    assert relative(now - timedelta(days=3), now) == "vor 3 d"
    assert relative(now + timedelta(hours=4), now) == "in 4 h"
    assert relative(None, now) == "nie"
    assert filesize(1_288_490_189) == "1.2 GiB"
    assert filesize(512) == "512 B"


async def test_tenant_controlled_names_are_html_escaped(tmp_path: Path) -> None:
    evil = "<script>alert(1)</script>"
    cfg = AppConfig.model_validate(
        {
            "server": {"cache_path": str(tmp_path / "state.sqlite")},
            "targets": {"nas": {"type": "local", "path": str(tmp_path / "nas")}},
            "servers": {"db1": {"type": "mariadb", "host": "h", "user": "u", "password": "p"}},
            "jobs": [{"name": "w", "server": "db1", "databases": "*", "targets": ["nas"]}],
        }
    )
    app = create_app(cfg, start_background=False)
    async with app.router.lifespan_context(app):
        await app.state.state.record(result("w", evil, "nas"))
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as c:
            for url in ("/", "/jobs/w"):
                html = (await c.get(url)).text
                assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html, url
                assert evil not in html, url


async def test_logo_favicon_and_brand(client: httpx.AsyncClient) -> None:
    html = (await client.get("/")).text
    assert '<link rel="icon" type="image/svg+xml" href="/static/logo.svg">' in html
    assert re.search(r'<a class="navbar-brand"[^>]*>\s*<img src="/static/logo.svg"', html)
    logo = await client.get("/static/logo.svg")
    assert logo.status_code == 200
    assert logo.headers["content-type"].startswith("image/svg+xml")
    assert logo.text.lstrip().startswith("<svg")
    ico = await client.get("/favicon.ico", follow_redirects=False)
    assert ico.status_code in (301, 302, 307, 308)
    assert ico.headers["location"] == "/static/logo.svg"
