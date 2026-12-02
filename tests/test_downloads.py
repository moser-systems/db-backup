from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from db_backup.access import SESSION_COOKIE
from db_backup.app import create_app
from db_backup.config import AppConfig
from db_backup.downloads import PAGE_SIZE
from db_backup.storage import LocalStorage, Storage, StorageError
from tests.auth_helpers import API_TOKEN, AUTH
from tests.fakes import FailingListStorage, FailingStorage
from tests.test_api import forbidden_values, make_config

SHOP = "shop/shop-20261201T020000Z.sql.gz"
SHOP_OLD = "shop/shop-20261130T020000Z.sql.gz"
BODY = b"dump-bytes-" * 100


def put(root: Path, key: str, data: bytes = BODY) -> None:
    path = root / "j" / key
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)


def config(tmp_path: Path, targets: list[str]) -> AppConfig:
    return AppConfig.model_validate(
        {
            "auth": AUTH,
            "server": {"cache_path": str(tmp_path / "cache" / "state.sqlite")},
            "targets": {n: {"type": "local", "path": str(tmp_path / n)} for n in targets},
            "servers": {
                "db1": {"type": "mariadb", "host": "h", "user": "u", "password": "p"},
            },
            "jobs": [
                {"name": "j", "server": "db1", "databases": ["shop", "crm"], "targets": targets}
            ],
        }
    )


async def make_client(app: FastAPI) -> httpx.AsyncClient:
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
    c.cookies.set(SESSION_COOKIE, app.state.sessions.create())
    return c


@pytest.fixture
def roots(tmp_path: Path) -> dict[str, Path]:
    return {"a": tmp_path / "a", "b": tmp_path / "b"}


@pytest.fixture
async def app(tmp_path: Path, roots: dict[str, Path]) -> AsyncIterator[FastAPI]:
    for r in roots.values():
        r.mkdir()
    storages: dict[str, Storage] = {n: LocalStorage(n, r) for n, r in roots.items()}
    app = create_app(config(tmp_path, list(roots)), storages=storages, start_background=False)
    async with app.router.lifespan_context(app):
        yield app


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with await make_client(app) as c:
        yield c


async def test_backups_page_lists_per_database(
    client: httpx.AsyncClient, roots: dict[str, Path]
) -> None:
    put(roots["a"], SHOP)
    put(roots["b"], SHOP)
    put(roots["a"], SHOP_OLD)
    put(roots["a"], "crm/crm-20261201T020000Z.sql.gz")
    put(roots["a"], "shop/history.json", b"{}")
    put(roots["a"], "shop/shop-20261201T030000Z.sql.gz.partial")
    put(roots["a"], "shop/notes.txt")
    (roots["a"] / "other").mkdir()
    put(roots["a"], "x", b"")  # not under a database dir
    (roots["a"] / "other" / "shop").mkdir()
    (roots["a"] / "other" / "shop" / "shop-20261201T020000Z.sql.gz").write_bytes(b"x")
    r = await client.get("/jobs/j/backups")
    assert r.status_code == 200
    html = r.text
    base = "/jobs/j/backups"
    assert html.count(f"{base}/a/shop/shop-20261201T020000Z.sql.gz") == 1
    assert html.count(f"{base}/b/shop/shop-20261201T020000Z.sql.gz") == 1
    assert f"{base}/a/shop/shop-20261130T020000Z.sql.gz" in html
    assert f"{base}/b/shop/shop-20261130T020000Z.sql.gz" not in html
    assert f"{base}/a/crm/crm-20261201T020000Z.sql.gz" in html
    assert html.index("20261201T020000Z.sql.gz") < html.index("20261130T020000Z.sql.gz")
    for hidden in ("history.json", ".partial", "notes.txt", "/other/"):
        assert hidden not in html


async def test_backups_page_does_not_auto_refresh(client: httpx.AsyncClient) -> None:
    # Each load lists every target live; no 60 s meta refresh.
    r = await client.get("/jobs/j/backups")
    assert r.status_code == 200
    assert 'http-equiv="refresh"' not in r.text


async def test_backups_page_unknown_job(client: httpx.AsyncClient) -> None:
    assert (await client.get("/jobs/nope/backups")).status_code == 404


async def test_backups_page_unreachable_target(tmp_path: Path, roots: dict[str, Path]) -> None:
    for r in roots.values():
        r.mkdir()
    put(roots["a"], SHOP)
    storages: dict[str, Storage] = {
        "a": LocalStorage("a", roots["a"]),
        "b": FailingListStorage("b"),
    }
    app = create_app(config(tmp_path, ["a", "b"]), storages=storages, start_background=False)
    async with app.router.lifespan_context(app), await make_client(app) as c:
        r = await c.get("/jobs/j/backups")
    assert r.status_code == 200
    assert "Target unreachable: b" in r.text
    assert "/jobs/j/backups/a/shop/shop-20261201T020000Z.sql.gz" in r.text
    assert "secret" not in r.text


async def test_backups_page_no_secrets(tmp_path: Path) -> None:
    cfg = make_config(tmp_path)
    storages: dict[str, Storage] = {n: FailingListStorage(n) for n in cfg.targets}
    app = create_app(cfg, storages=storages, start_background=False)
    async with app.router.lifespan_context(app), await make_client(app) as c:
        r = await c.get("/jobs/j/backups")
    assert r.status_code == 200
    for value in forbidden_values(cfg):
        assert value not in r.text


async def test_download_ok(
    client: httpx.AsyncClient, roots: dict[str, Path], caplog: pytest.LogCaptureFixture
) -> None:
    put(roots["a"], SHOP)
    caplog.set_level(logging.INFO, logger="db_backup.downloads")
    r = await client.get("/jobs/j/backups/a/shop/shop-20261201T020000Z.sql.gz")
    assert r.status_code == 200
    assert r.content == BODY
    assert r.headers["content-disposition"] == 'attachment; filename="shop-20261201T020000Z.sql.gz"'
    assert r.headers["content-type"] == "application/octet-stream"
    assert r.headers["content-length"] == str(len(BODY))
    (rec,) = [x for x in caplog.records if x.name == "db_backup.downloads"]
    assert rec.getMessage() == "download"
    assert (
        rec.event,  # type: ignore[attr-defined]
        rec.job,  # type: ignore[attr-defined]
        rec.database,  # type: ignore[attr-defined]
        rec.target,  # type: ignore[attr-defined]
        rec.file,  # type: ignore[attr-defined]
        rec.size,  # type: ignore[attr-defined]
        rec.client_ip,  # type: ignore[attr-defined]
        rec.result,  # type: ignore[attr-defined]
    ) == (
        "download",
        "j",
        "shop",
        "a",
        "shop-20261201T020000Z.sql.gz",
        len(BODY),
        "127.0.0.1",
        "ok",
    )


@pytest.mark.parametrize(
    "path",
    [
        "/jobs/nope/backups/a/shop/shop-20261201T020000Z.sql.gz",
        "/jobs/j/backups/zzz/shop/shop-20261201T020000Z.sql.gz",
        "/jobs/j/backups/a/shop/history.json",
        "/jobs/j/backups/a/shop/shop-20261201T020000Z.sql.gz.partial",
        "/jobs/j/backups/a/shop/crm-20261201T020000Z.sql.gz",
        "/jobs/j/backups/a/shop/..%2F..%2Fetc%2Fpasswd",
        "/jobs/j/backups/a/shop/..",
        "/jobs/j/backups/a/..%2Fshop/shop-20261201T020000Z.sql.gz",
        "/jobs/j/backups/a/shop/shop-20261201T020000Z.tar",
        "/jobs/j/backups/a/shop/shop-20261202T020000Z.sql.gz",  # missing object
    ],
)
async def test_download_rejects(
    client: httpx.AsyncClient, roots: dict[str, Path], path: str
) -> None:
    put(roots["a"], SHOP)
    put(roots["a"], "shop/history.json", b"{}")
    put(roots["a"], "shop/shop-20261201T020000Z.sql.gz.partial")
    r = await client.get(path)
    assert r.status_code == 404


async def test_download_storage_error_502(tmp_path: Path) -> None:
    storages: dict[str, Storage] = {"a": FailingStorage("a")}
    app = create_app(config(tmp_path, ["a"]), storages=storages, start_background=False)
    async with app.router.lifespan_context(app), await make_client(app) as c:
        r = await c.get("/jobs/j/backups/a/shop/shop-20261201T020000Z.sql.gz")
    assert r.status_code == 502
    assert "secret" not in r.text


class _BrokenReader:
    size: int | None = 10_000

    def __init__(self) -> None:
        self.closed = 0

    async def chunks(self) -> AsyncIterator[bytes]:
        yield b"x" * 100
        raise StorageError("boom: host secret.example")

    async def aclose(self) -> None:
        self.closed += 1


class _BrokenStorage(FailingStorage):
    def __init__(self) -> None:
        super().__init__("a")
        self.reader = _BrokenReader()

    async def open_reader(self, key: str) -> Any:
        return self.reader


async def test_download_midstream_error_aborts(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    storage = _BrokenStorage()
    storages: dict[str, Storage] = {"a": storage}
    app = create_app(config(tmp_path, ["a"]), storages=storages, start_background=False)
    caplog.set_level(logging.INFO)
    async with app.router.lifespan_context(app), await make_client(app) as c:
        received = 0
        with pytest.raises(Exception):  # noqa: B017 - transport-specific, must not end cleanly
            async with c.stream("GET", "/jobs/j/backups/a/shop/shop-20261201T020000Z.sql.gz") as r:
                assert r.headers["content-length"] == "10000"
                async for part in r.aiter_bytes():
                    received += len(part)
        assert received < 10_000
    assert storage.reader.closed >= 1
    audit = [x for x in caplog.records if x.getMessage() == "download"]
    assert [x.result for x in audit] == ["aborted"]  # type: ignore[attr-defined]
    assert "secret.example" not in caplog.text  # any level, incl. tracebacks
    info_text = " ".join(x.getMessage() for x in caplog.records if x.levelno <= logging.INFO)
    assert "secret.example" not in info_text


async def test_download_streams_in_chunks(app: FastAPI, roots: dict[str, Path]) -> None:
    data = bytes(range(256)) * (3 * 4096)  # 3 MiB
    put(roots["a"], SHOP, data)
    cookie = f"{SESSION_COOKIE}={app.state.sessions.create()}".encode()
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "path": "/jobs/j/backups/a/shop/shop-20261201T020000Z.sql.gz",
        "raw_path": b"/jobs/j/backups/a/shop/shop-20261201T020000Z.sql.gz",
        "query_string": b"",
        "root_path": "",
        "scheme": "http",
        "headers": [(b"host", b"test"), (b"cookie", cookie)],
        "client": ("127.0.0.1", 1234),
        "server": ("test", 80),
    }
    sent: list[dict[str, Any]] = []

    first = True

    async def receive() -> dict[str, Any]:
        nonlocal first
        if first:
            first = False
            return {"type": "http.request", "body": b"", "more_body": False}
        await asyncio.Event().wait()  # no disconnect during the test
        raise AssertionError("unreachable")

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    await app(scope, receive, send)  # type: ignore[arg-type]
    assert sent[0]["status"] == 200
    bodies = [m["body"] for m in sent if m["type"] == "http.response.body"]
    assert len([b for b in bodies if b]) >= 3
    assert b"".join(bodies) == data


async def test_download_requires_session(app: FastAPI, roots: dict[str, Path]) -> None:
    put(roots["a"], SHOP)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        r = await c.get(
            "/jobs/j/backups/a/shop/shop-20261201T020000Z.sql.gz",
            headers={"Authorization": f"Bearer {API_TOKEN}"},
        )
    assert r.status_code == 303
    assert r.headers["location"].startswith("/login")


def _http_scope(app: FastAPI, path: str) -> dict[str, Any]:
    cookie = f"{SESSION_COOKIE}={app.state.sessions.create()}".encode()
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "method": "GET",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "scheme": "http",
        "headers": [(b"host", b"test"), (b"cookie", cookie)],
        "client": ("127.0.0.1", 1234),
        "server": ("test", 80),
    }


class _OkReader:
    size: int | None = 10

    def __init__(self, close_error: bool = False) -> None:
        self.closed = 0
        self.close_error = close_error

    async def chunks(self) -> AsyncIterator[bytes]:
        yield b"x" * 10

    async def aclose(self) -> None:
        self.closed += 1
        if self.close_error:
            raise StorageError("close failed: host secret.example")


class _OkStorage(FailingStorage):
    def __init__(self, reader: _OkReader) -> None:
        super().__init__("a")
        self.reader = reader

    async def open_reader(self, key: str) -> Any:
        return self.reader


PATH = "/jobs/j/backups/a/shop/shop-20261201T020000Z.sql.gz"


async def test_download_never_started_closes_and_audits(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    reader = _OkReader()
    storages: dict[str, Storage] = {"a": _OkStorage(reader)}
    app = create_app(config(tmp_path, ["a"]), storages=storages, start_background=False)
    caplog.set_level(logging.INFO)

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        raise OSError("client gone")

    async with app.router.lifespan_context(app):
        with pytest.raises(Exception):  # noqa: B017 - ClientDisconnect (starlette >= 0.4x)
            await app(_http_scope(app, PATH), receive, send)  # type: ignore[arg-type]
    assert reader.closed == 1
    audit = [x for x in caplog.records if x.getMessage() == "download"]
    assert [x.result for x in audit] == ["aborted"]  # type: ignore[attr-defined]


async def test_download_close_error_does_not_abort(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    reader = _OkReader(close_error=True)
    storages: dict[str, Storage] = {"a": _OkStorage(reader)}
    app = create_app(config(tmp_path, ["a"]), storages=storages, start_background=False)
    caplog.set_level(logging.INFO)
    async with app.router.lifespan_context(app), await make_client(app) as c:
        r = await c.get(PATH)
    assert r.status_code == 200
    assert r.content == b"x" * 10
    audit = [x for x in caplog.records if x.getMessage() == "download"]
    assert [x.result for x in audit] == ["ok"]  # type: ignore[attr-defined]
    assert "secret.example" not in caplog.text


def _put_databases(root: Path, count: int) -> list[str]:
    names = [f"db{i:03d}" for i in range(count)]
    for name in names:
        put(root, f"{name}/{name}-20261201T020000Z.sql.gz")
    return names


def _db_cards(html: str) -> list[str]:
    return re.findall(r'data-database="([^"]+)"', html)


async def test_backups_page_paginates_databases(
    client: httpx.AsyncClient, roots: dict[str, Path]
) -> None:
    names = _put_databases(roots["a"], 45)
    first = await client.get("/jobs/j/backups")
    assert _db_cards(first.text) == names[:PAGE_SIZE]
    assert 'href="?page=2"' in first.text
    assert 'aria-current="page"' in first.text
    second = await client.get("/jobs/j/backups?page=2")
    assert _db_cards(second.text) == names[PAGE_SIZE : 2 * PAGE_SIZE]
    assert 'href="?page=1"' in second.text and 'href="?page=3"' in second.text
    last = await client.get("/jobs/j/backups?page=3")
    assert _db_cards(last.text) == names[2 * PAGE_SIZE :]
    assert "41–45" in last.text and "45" in last.text


@pytest.mark.parametrize(
    ("page", "expected"), [("0", 1), ("-3", 1), ("abc", 1), ("", 1), ("99", 3)]
)
async def test_backups_page_clamps_invalid_page(
    client: httpx.AsyncClient, roots: dict[str, Path], page: str, expected: int
) -> None:
    names = _put_databases(roots["a"], 45)
    r = await client.get(f"/jobs/j/backups?page={page}")
    assert r.status_code == 200
    start = (expected - 1) * PAGE_SIZE
    assert _db_cards(r.text) == names[start : start + PAGE_SIZE]


async def test_backups_page_single_page_has_no_pagination(
    client: httpx.AsyncClient, roots: dict[str, Path]
) -> None:
    _put_databases(roots["a"], 3)
    r = await client.get("/jobs/j/backups")
    assert len(_db_cards(r.text)) == 3
    assert "pagination" not in r.text


async def test_backups_page_pagination_german(
    client: httpx.AsyncClient, roots: dict[str, Path]
) -> None:
    _put_databases(roots["a"], 25)
    r = await client.get("/jobs/j/backups?page=2&lang=de")
    assert "Datenbanken 21–25 von 25" in r.text
