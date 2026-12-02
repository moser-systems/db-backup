from __future__ import annotations

import re
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

from db_backup.access import SESSION_COOKIE
from db_backup.app import create_app
from db_backup.config import AppConfig
from db_backup.state import StateService
from db_backup.web import TEMPLATES_DIR, filesize, icon
from tests import test_api
from tests.auth_helpers import AUTH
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
    assert "Failed" in r.text  # English by default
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
    assert "Determining status" not in (await client.get("/")).text
    app.state.state.rebuilding = True
    assert "Determining status" in (await client.get("/")).text
    assert "Status wird ermittelt" in (await client.get("/?lang=de")).text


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


def test_filesize() -> None:
    assert filesize(1_288_490_189) == "1.2 GiB"
    assert filesize(512) == "512 B"


async def test_tenant_controlled_names_are_html_escaped(tmp_path: Path) -> None:
    evil = "<script>alert(1)</script>"
    cfg = AppConfig.model_validate(
        {
            "auth": AUTH,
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
            c.cookies.set(SESSION_COOKIE, app.state.sessions.create())
            for url in ("/", "/jobs/w"):
                html = (await c.get(url)).text
                assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html, url
                assert evil not in html, url


async def test_logo_favicon_and_brand(client: httpx.AsyncClient) -> None:
    html = (await client.get("/")).text
    assert '<link rel="icon" type="image/svg+xml" href="/static/logo.svg">' in html
    assert re.search(r'<a class="navbar-brand[^"]*"[^>]*>\s*<img src="/static/logo.svg"', html)
    logo = await client.get("/static/logo.svg")
    assert logo.status_code == 200
    assert logo.headers["content-type"].startswith("image/svg+xml")
    assert logo.text.lstrip().startswith("<svg")
    ico = await client.get("/favicon.ico", follow_redirects=False)
    assert ico.status_code in (301, 302, 307, 308)
    assert ico.headers["location"] == "/static/logo.svg"


def html_lang(html: str) -> str:
    m = re.search(r'<html lang="(\w+)"', html)
    assert m, html[:200]
    return m.group(1)


async def test_language_defaults_to_english(client: httpx.AsyncClient) -> None:
    r = await client.get("/")
    assert html_lang(r.text) == "en"
    assert "Last success" in r.text and "Letzter Erfolg" not in r.text


async def test_language_from_accept_language(client: httpx.AsyncClient) -> None:
    r = await client.get("/", headers={"Accept-Language": "de-CH,de;q=0.9,en;q=0.8"})
    assert html_lang(r.text) == "de"
    assert "Letzter Erfolg" in r.text and "Fehler" in r.text
    assert "set-cookie" not in r.headers  # nothing chosen explicitly, nothing stored


async def test_language_switch_is_remembered(client: httpx.AsyncClient) -> None:
    r = await client.get("/jobs/j?lang=de")
    assert html_lang(r.text) == "de"
    assert "Historie" in r.text
    cookie = r.headers["set-cookie"]
    assert cookie.startswith("lang=de;") and "samesite=lax" in cookie.lower()
    # The cookie now wins over the browser preference.
    r = await client.get("/", headers={"Accept-Language": "en"})
    assert html_lang(r.text) == "de"
    r = await client.get("/?lang=en")
    assert html_lang(r.text) == "en" and "History" not in r.text


async def test_language_switcher_keeps_filter(client: httpx.AsyncClient) -> None:
    html = (await client.get("/?status=failed")).text
    assert 'href="?status=failed&amp;lang=de"' in html
    assert 'href="?status=failed&amp;lang=en"' in html


async def test_not_found_page_localized(client: httpx.AsyncClient) -> None:
    r = await client.get("/jobs/nope?lang=de")
    assert r.status_code == 404
    assert "Job nicht gefunden" in r.text
    r = await client.get("/jobs/nope?lang=en")
    assert r.status_code == 404
    assert "Job not found" in r.text


async def test_theme_switcher_defaults_to_system(client: httpx.AsyncClient) -> None:
    html = (await client.get("/")).text
    assert '<meta name="color-scheme" content="light dark">' in html
    # Inline script (no external resource) applies the stored or system theme before CSS loads.
    head = html.split("</head>")[0]
    assert "prefers-color-scheme: dark" in head and "data-bs-theme" in head
    assert head.index("prefers-color-scheme") < head.index("tabler.min.css")
    assert '|| "system"' in head
    for choice in ("system", "light", "dark"):
        assert f'data-theme-choice="{choice}"' in html


def test_icon_inlines_vendored_svg() -> None:
    svg = str(icon("sun"))
    assert svg.startswith("<svg") and 'class="icon icon-tabler' in svg
    assert 'aria-hidden="true"' in svg
    assert "icon-lg" in str(icon("sun", "icon-lg"))
    with pytest.raises(KeyError):
        icon("no-such-icon")


def test_every_icon_used_in_templates_is_vendored() -> None:
    names = set()
    for tpl in TEMPLATES_DIR.glob("*.html"):
        names |= set(re.findall(r'icon\("([a-z0-9-]+)"', tpl.read_text()))
    assert names, "templates use icons"
    for name in names:
        icon(name)  # raises if the SVG was not vendored


async def test_navbar_menu(client: httpx.AsyncClient) -> None:
    html = (await client.get("/")).text
    nav = html.split("</header>")[0]
    # main menu with icons, the current page marked active
    assert re.search(r'<li class="nav-item active">\s*<a class="nav-link" href="/"', nav)
    for href, label in [("/", "Overview"), ("/docs", "API"), ("/metrics", "Metrics")]:
        assert f'href="{href}"' in nav and label in nav
    assert nav.count('class="nav-link-icon') >= 3
    # user menu (signed in), theme and language are dropdowns with icons
    assert nav.count('data-bs-toggle="dropdown"') == 3
    assert 'action="/logout"' in nav and "icon-tabler-logout" in nav
    for choice, icon_name in [("system", "device-desktop"), ("light", "sun"), ("dark", "moon")]:
        assert f'data-theme-choice="{choice}"' in nav
        assert f"icon-tabler-{icon_name}" in nav
    assert "icon-tabler-language" in nav
    de = (await client.get("/?lang=de")).text.split("</header>")[0]
    assert "Übersicht" in de and "Metriken" in de and "Darstellung" in de


async def test_status_cards_have_icons(client: httpx.AsyncClient) -> None:
    html = (await client.get("/")).text
    for name in ["circle-check", "clock-exclamation", "alert-triangle", "help-circle"]:
        assert f"icon-tabler-{name}" in html


async def test_footer_links_to_github_repo(client: httpx.AsyncClient) -> None:
    r = await client.get("/")
    assert 'href="https://github.com/moser-systems/db-backup"' in r.text
    assert 'rel="noopener noreferrer"' in r.text
