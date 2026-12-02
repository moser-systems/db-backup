from __future__ import annotations

import asyncio
import json
import logging
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from db_backup import __main__ as cli
from db_backup.access import SESSION_COOKIE
from db_backup.app import create_app, make_job_runner
from db_backup.config import AppConfig, LocalTarget
from db_backup.naming import backup_key
from db_backup.storage.base import Storage, StoredObject
from db_backup.storage.local import LocalStorage
from tests.auth_helpers import AUTH, METRICS_TOKEN, TEST_HASH
from tests.fakes import FailingStorage, FakeDumper

POLL_TIMEOUT = 10.0


def config(tmp_path: Path, **server: Any) -> AppConfig:
    return AppConfig.model_validate(
        {
            "auth": AUTH,
            "server": {"cache_path": str(tmp_path / "cache" / "state.sqlite"), **server},
            "targets": {"nas": {"type": "local", "path": str(tmp_path / "nas")}},
            "servers": {"db1": {"type": "mariadb", "host": "h", "user": "u", "password": "p"}},
            "jobs": [
                {
                    "name": "j",
                    "server": "db1",
                    "databases": ["shop"],
                    "targets": ["nas"],
                    "compression": "none",
                }
            ],
        }
    )


def client_for(app: FastAPI) -> httpx.AsyncClient:
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
    c.cookies.set(SESSION_COOKIE, app.state.sessions.create())
    return c


METRICS_AUTH = {"Authorization": f"Bearer {METRICS_TOKEN}"}


async def wait_rebuilt(client: httpx.AsyncClient) -> dict[str, Any]:
    async with asyncio.timeout(POLL_TIMEOUT):
        while True:
            body: dict[str, Any] = (await client.get("/api/v1/status")).json()
            if not body["rebuilding"]:
                return body
            await asyncio.sleep(0.02)


async def test_lifespan_fresh_cache_triggers_rebuild(tmp_path: Path) -> None:
    cfg = config(tmp_path)
    ts = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=1)
    key = backup_key("j", "shop", ts, "sql")
    (tmp_path / "nas" / key).parent.mkdir(parents=True)
    (tmp_path / "nas" / key).write_bytes(b"x" * 42)

    app = create_app(cfg, dumper_factory=lambda s: FakeDumper(), start_background=True)
    async with app.router.lifespan_context(app), client_for(app) as client:
        body = await wait_rebuilt(client)
        assert [(e["database"], e["target"], e["status"]) for e in body["entries"]] == [
            ("shop", "nas", "ok")
        ]
        assert body["entries"][0]["size"] == 42
        assert body["last_reconcile_at"] is not None
        assert (await client.get("/healthz")).status_code == 200
        scheduler = app.state.scheduler
        task = app.state.reconciler_task
    assert not scheduler.is_alive()
    assert task.done()


class BlockingStorage:
    """Storage whose ``list()`` blocks until released."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.release = asyncio.Event()
        self.closed = False

    async def open_writer(self, key: str) -> Any:
        raise NotImplementedError

    async def list(self, prefix: str = "") -> list[StoredObject]:
        await self.release.wait()
        return []

    async def delete(self, key: str) -> None:
        return None

    async def close(self) -> None:
        self.closed = True


async def test_fresh_cache_is_rebuilding_before_serving(tmp_path: Path) -> None:
    storage = BlockingStorage("nas")
    storages: dict[str, Storage] = {"nas": storage}
    app = create_app(config(tmp_path), storages=storages, start_background=True)
    async with app.router.lifespan_context(app), client_for(app) as client:
        body = (await client.get("/api/v1/status")).json()
        assert body["rebuilding"] is True
        assert [e["status"] for e in body["entries"]] == ["unknown"]
        metrics = (await client.get("/metrics", headers=METRICS_AUTH)).text
        assert "dbbackup_cache_rebuilding 1.0" in metrics
        assert "dbbackup_last_success_timestamp_seconds{" not in metrics
        storage.release.set()
        body = await wait_rebuilt(client)
        # rebuilt, but the new job is still in its startup grace period
        assert [e["status"] for e in body["entries"]] == ["unknown"]
        app.state.state.started_at -= timedelta(days=30)  # grace over
        body = (await client.get("/api/v1/status")).json()
        assert [e["status"] for e in body["entries"]] == ["overdue"]


async def test_existing_cache_does_not_rebuild(tmp_path: Path) -> None:
    cfg = config(tmp_path)
    app = create_app(cfg, start_background=False)
    async with app.router.lifespan_context(app):
        pass  # creates a valid cache file
    storage = BlockingStorage("nas")  # would block forever if listed
    app = create_app(cfg, storages={"nas": storage}, start_background=True)
    async with app.router.lifespan_context(app), client_for(app) as client:
        body = (await client.get("/api/v1/status")).json()
        assert body["rebuilding"] is False
        assert [e["status"] for e in body["entries"]] == ["unknown"]  # startup grace
        app.state.state.started_at -= timedelta(days=30)
        body = (await client.get("/api/v1/status")).json()
        assert [e["status"] for e in body["entries"]] == ["overdue"]


async def test_shutdown_cancels_blocked_reconcile_and_closes(tmp_path: Path) -> None:
    storage = BlockingStorage("nas")
    app = create_app(config(tmp_path), storages={"nas": storage}, start_background=True)
    async with asyncio.timeout(5):
        async with app.router.lifespan_context(app):
            task = app.state.reconciler_task
            await asyncio.sleep(0.05)
            assert not task.done()
    assert task.cancelled()
    assert not app.state.scheduler.is_alive()
    # Storages passed in by the caller stay owned by the caller.
    assert storage.closed is False


async def test_built_storages_are_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    closed: list[str] = []

    async def close(self: LocalStorage) -> None:
        closed.append(self.name)

    monkeypatch.setattr(LocalStorage, "close", close)
    app = create_app(config(tmp_path), start_background=False)
    async with app.router.lifespan_context(app):
        assert set(app.state.storages) == {"nas"}
        assert app.state.reconciler_task is None
    assert closed == ["nas"]


async def test_job_runner_counts_each_run_once(tmp_path: Path) -> None:
    cfg = config(tmp_path)
    storages: dict[str, Storage] = {"nas": LocalStorage("nas", tmp_path / "nas")}
    app = create_app(cfg, storages=storages, start_background=False)
    async with app.router.lifespan_context(app), client_for(app) as client:
        run = make_job_runner(
            lambda s: FakeDumper("import sys; sys.stdout.write('dump')"),
            storages,
            app.state.state,
            app.state.cache,
            50,
        )
        await run(cfg.resolved_jobs()[0])
        text = (await client.get("/metrics", headers=METRICS_AUTH)).text
        assert 'dbbackup_runs_total{job="j",status="ok"} 1.0' in text
        body = (await client.get("/api/v1/status")).json()
        assert body["entries"][0]["status"] == "ok"


async def test_job_runner_uses_only_job_targets(tmp_path: Path) -> None:
    cfg = config(tmp_path)
    bad = FailingStorage("other")
    storages: dict[str, Storage] = {"nas": LocalStorage("nas", tmp_path / "nas"), "other": bad}
    app = create_app(cfg, storages=storages, start_background=False)
    async with app.router.lifespan_context(app):
        run = make_job_runner(
            lambda s: FakeDumper("print('x')"), storages, app.state.state, app.state.cache, 50
        )
        await run(cfg.resolved_jobs()[0])
    assert bad.writers == []


def _boom(server: Any) -> Any:
    raise RuntimeError("factory exploded: db-secret-host")


@pytest.mark.parametrize("case", ["factory_raises", "missing_storage"])
async def test_job_runner_setup_failure_is_recorded(tmp_path: Path, case: str) -> None:
    cfg = config(tmp_path)
    storages: dict[str, Storage] = {"nas": LocalStorage("nas", tmp_path / "nas")}
    app = create_app(cfg, storages=storages, start_background=False)
    async with app.router.lifespan_context(app), client_for(app) as client:
        if case == "factory_raises":
            run = make_job_runner(_boom, storages, app.state.state, app.state.cache, 50)
        else:
            run = make_job_runner(
                lambda s: FakeDumper("print('x')"), {}, app.state.state, app.state.cache, 50
            )
        await run(cfg.resolved_jobs()[0])  # must not raise
        body = (await client.get("/api/v1/status")).json()
        assert [(e["status"], e["error"]) for e in body["entries"]] == [("failed", "dump_failed")]
        text = (await client.get("/metrics", headers=METRICS_AUTH)).text
        assert 'dbbackup_runs_total{job="j",status="failed"} 1.0' in text
        status_text = (await client.get("/api/v1/status")).text
        assert "db-secret-host" not in status_text and "db-secret-host" not in text


async def test_storage_build_failure_closes_built_ones(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import db_backup.app as app_mod

    closed: list[str] = []

    class Closing:
        def __init__(self, name: str) -> None:
            self.name = name

        async def close(self) -> None:
            closed.append(self.name)

    def build(name: str, cfg: Any) -> Any:
        if name == "zz":
            raise RuntimeError("cannot build")
        return Closing(name)

    monkeypatch.setattr(app_mod, "build_storage", build)
    targets = {n: LocalTarget(type="local", path=tmp_path / n) for n in ("aa", "nas", "zz")}
    cfg = config(tmp_path).model_copy(update={"targets": targets})
    app = create_app(cfg, start_background=False)
    with pytest.raises(RuntimeError, match="cannot build"):
        async with app.router.lifespan_context(app):
            pass
    assert sorted(closed) == ["aa", "nas"]


# --- CLI ---------------------------------------------------------------------


def test_main_config_error_exits_2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DB_BACKUP_CONFIG", str(tmp_path / "missing.yaml"))
    with pytest.raises(SystemExit) as exc:
        cli.main()
    assert exc.value.code == 2
    assert "cannot read config" in capsys.readouterr().err


def test_main_runs_uvicorn(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    path = tmp_path / "config.yaml"
    path.write_text(
        "server:\n  listen: '127.0.0.1:9123'\n"
        f"  cache_path: {tmp_path / 'state.sqlite'}\n"
        f"auth:\n  password_hash: '{TEST_HASH}'\n"
        "targets:\n  nas: {type: local, path: /x}\n"
        "servers:\n  db1: {type: mariadb, host: h, user: u, password: p}\n"
        "jobs:\n  - {name: j, server: db1, databases: '*', targets: [nas]}\n"
    )
    monkeypatch.setenv("DB_BACKUP_CONFIG", str(path))
    calls: list[tuple[Any, dict[str, Any]]] = []
    monkeypatch.setattr(cli.uvicorn, "run", lambda app, **kw: calls.append((app, kw)))
    root = logging.getLogger()
    saved = (root.handlers[:], root.level)
    try:
        cli.main()
        assert any(isinstance(h.formatter, cli.JsonFormatter) for h in root.handlers)
    finally:
        root.handlers[:], _ = saved
        root.setLevel(saved[1])
    assert len(calls) == 1
    app, kw = calls[0]
    assert isinstance(app, FastAPI)
    assert kw == {"host": "127.0.0.1", "port": 9123, "log_config": None}


def test_json_formatter_includes_extra() -> None:
    record = logging.LogRecord(
        "db_backup.runner", logging.INFO, __file__, 1, "done %s", ("x",), None
    )
    record.job = "j"
    record.database = "shop"
    record.target = "nas"
    out = json.loads(cli.JsonFormatter().format(record))
    assert out["level"] == "INFO"
    assert out["logger"] == "db_backup.runner"
    assert out["message"] == "done x"
    assert out["job"] == "j" and out["database"] == "shop" and out["target"] == "nas"
    assert "timestamp" in out
    assert "args" not in out and "msg" not in out


def test_json_formatter_drops_uvicorn_color_message() -> None:
    record = logging.LogRecord("uvicorn.error", logging.INFO, __file__, 1, "started", (), None)
    record.color_message = "\x1b[36mstarted\x1b[0m"
    assert "color_message" not in json.loads(cli.JsonFormatter().format(record))


def test_json_formatter_exception() -> None:
    try:
        raise ValueError("boom")
    except ValueError:
        exc_info = sys.exc_info()
    record = logging.LogRecord("x", logging.ERROR, __file__, 1, "failed", (), exc_info)
    out = json.loads(cli.JsonFormatter().format(record))
    assert "ValueError: boom" in out["exc_info"]


def test_import_does_not_configure_logging() -> None:
    root = logging.getLogger()
    assert not any(isinstance(h.formatter, cli.JsonFormatter) for h in root.handlers)


async def test_job_runner_records_unexpected_run_job_exception(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import db_backup.app as app_mod

    async def boom(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("unexpected: db-secret-host")

    monkeypatch.setattr(app_mod, "run_job", boom)
    cfg = config(tmp_path)
    storages: dict[str, Storage] = {"nas": LocalStorage("nas", tmp_path / "nas")}
    app = create_app(cfg, storages=storages, start_background=False)
    async with app.router.lifespan_context(app), client_for(app) as client:
        run = make_job_runner(
            lambda s: FakeDumper(), storages, app.state.state, app.state.cache, 50
        )
        await run(cfg.resolved_jobs()[0])  # must not raise
        body = (await client.get("/api/v1/status")).json()
        assert [(e["status"], e["error"]) for e in body["entries"]] == [("failed", "dump_failed")]
        assert "db-secret-host" not in (await client.get("/api/v1/status")).text


async def test_job_runner_propagates_cancellation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import db_backup.app as app_mod

    async def cancelled(*args: Any, **kwargs: Any) -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr(app_mod, "run_job", cancelled)
    cfg = config(tmp_path)
    storages: dict[str, Storage] = {"nas": LocalStorage("nas", tmp_path / "nas")}
    app = create_app(cfg, storages=storages, start_background=False)
    async with app.router.lifespan_context(app):
        run = make_job_runner(
            lambda s: FakeDumper(), storages, app.state.state, app.state.cache, 50
        )
        with pytest.raises(asyncio.CancelledError):
            await run(cfg.resolved_jobs()[0])
        assert app.state.state.snapshot(datetime.now(UTC)).job_failures == {}


async def test_healthz_ok_with_no_jobs(tmp_path: Path) -> None:
    cfg = config(tmp_path).model_copy(update={"jobs": []})
    app = create_app(cfg, start_background=True)
    async with app.router.lifespan_context(app), client_for(app) as client:
        r = await client.get("/healthz")
        assert r.status_code == 200 and r.json() == {"status": "ok"}


async def test_job_runner_writes_history_file(tmp_path: Path) -> None:
    cfg = config(tmp_path)
    storages: dict[str, Storage] = {"nas": LocalStorage("nas", tmp_path / "nas")}
    app = create_app(cfg, storages=storages, start_background=False)
    async with app.router.lifespan_context(app):
        run = make_job_runner(
            lambda s: FakeDumper("print('x')"), storages, app.state.state, app.state.cache, 50
        )
        await run(cfg.resolved_jobs()[0])
    doc = json.loads((tmp_path / "nas" / "j" / "shop" / "history.json").read_bytes())
    assert [r["ok"] for r in doc["runs"]] == [True]


async def test_history_write_failure_keeps_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import db_backup.app as app_mod

    async def boom(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("history exploded: db-secret-host")

    monkeypatch.setattr(app_mod, "write_result_history", boom)
    cfg = config(tmp_path)
    storages: dict[str, Storage] = {"nas": LocalStorage("nas", tmp_path / "nas")}
    app = create_app(cfg, storages=storages, start_background=False)
    async with app.router.lifespan_context(app), client_for(app) as client:
        run = make_job_runner(
            lambda s: FakeDumper("print('x')"), storages, app.state.state, app.state.cache, 50
        )
        await run(cfg.resolved_jobs()[0])
        body = (await client.get("/api/v1/status")).json()
        assert body["entries"][0]["status"] == "ok"


def _seed_history(tmp_path: Path, started: datetime) -> None:
    from db_backup.history_store import HistoryRun, render_history

    nas = tmp_path / "nas"
    (nas / "j" / "shop").mkdir(parents=True)
    runs = [
        HistoryRun(
            started - timedelta(days=i),
            started - timedelta(days=i) + timedelta(seconds=5),
            True,
            5,
            None,
        )
        for i in range(3)
    ]
    (nas / "j" / "shop" / "history.json").write_bytes(render_history("j", "shop", "nas", runs, 50))
    key = backup_key("j", "shop", started.replace(microsecond=0), "sql")
    (nas / key).write_bytes(b"x" * 5)


async def test_fresh_start_imports_history(tmp_path: Path) -> None:
    started = datetime.now(UTC) - timedelta(hours=1)
    _seed_history(tmp_path, started)
    app = create_app(config(tmp_path), start_background=True)
    async with app.router.lifespan_context(app), client_for(app) as client:
        await wait_rebuilt(client)
        history = (await client.get("/api/v1/jobs/j")).json()["history"]
        assert len(history) == 3
        assert app.state.state.last_history_import is not None
        metrics = (await client.get("/metrics", headers=METRICS_AUTH)).text
        assert 'dbbackup_last_status{database="shop",job="j",target="nas"} 1.0' in metrics


async def test_rebuilding_metrics_have_no_zero_during_import(tmp_path: Path) -> None:
    started = datetime.now(UTC) - timedelta(hours=1)
    _seed_history(tmp_path, started)
    gate = ImportGate(LocalStorage("nas", tmp_path / "nas"))
    storages: dict[str, Storage] = {"nas": gate}  # type: ignore[dict-item]
    app = create_app(config(tmp_path), storages=storages, start_background=True)
    async with app.router.lifespan_context(app), client_for(app) as client:
        # The import is provably in progress: its listing is held by the gate.
        await asyncio.wait_for(gate.started.wait(), POLL_TIMEOUT)
        metrics = (await client.get("/metrics", headers=METRICS_AUTH)).text
        assert "dbbackup_cache_rebuilding 1.0" in metrics
        zero = [
            ln
            for ln in metrics.splitlines()
            if ln.startswith("dbbackup_last_") and ln.endswith(" 0.0")
        ]
        assert zero == []
        gate.release.set()
        await wait_rebuilt(client)
        metrics = (await client.get("/metrics", headers=METRICS_AUTH)).text
        assert "dbbackup_cache_rebuilding 0.0" in metrics
        assert 'dbbackup_last_status{database="shop",job="j",target="nas"} 1.0' in metrics


async def test_existing_cache_no_auto_import(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import db_backup.history_store as hs

    calls: list[object] = []

    async def spy(*args: Any, **kwargs: Any) -> Any:
        calls.append(args)
        raise AssertionError("history imported without a fresh cache")

    cfg = config(tmp_path, reconcile_interval=timedelta(milliseconds=20))
    app = create_app(cfg, start_background=False)
    async with app.router.lifespan_context(app):
        pass
    _seed_history(tmp_path, datetime.now(UTC) - timedelta(hours=1))
    monkeypatch.setattr(hs, "import_history", spy)
    app = create_app(cfg, start_background=True)
    async with app.router.lifespan_context(app), client_for(app) as client:
        # A periodic reconcile completed, so run_forever is past its start-up branch.
        async with asyncio.timeout(POLL_TIMEOUT):
            while (await client.get("/api/v1/status")).json()["last_reconcile_at"] is None:
                await asyncio.sleep(0.01)
        assert calls == []
        assert app.state.state.last_history_import is None
        assert (await client.get("/api/v1/jobs/j")).json()["history"] == []


class ImportGate:
    """Delegates to ``inner``; blocks prefixed listings (history import) until released."""

    def __init__(self, inner: Storage) -> None:
        self.inner = inner
        self.name = inner.name
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def list(self, prefix: str = "") -> list[StoredObject]:
        if prefix:
            self.started.set()
            await self.release.wait()
        return await self.inner.list(prefix)

    async def open_reader(self, key: str) -> Any:
        return await self.inner.open_reader(key)

    async def close(self) -> None:
        pass


async def test_shutdown_cancels_running_manual_import(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    _seed_history(tmp_path, datetime.now(UTC) - timedelta(hours=1))
    gate = ImportGate(LocalStorage("nas", tmp_path / "nas"))
    storages: dict[str, Storage] = {"nas": gate}  # type: ignore[dict-item]
    app = create_app(config(tmp_path), storages=storages, start_background=False)
    caplog.set_level(logging.DEBUG)
    async with app.router.lifespan_context(app):
        importer = app.state.importer
        assert importer.start() is True
        await asyncio.wait_for(gate.started.wait(), POLL_TIMEOUT)
        task = importer._task
    # Shutdown cancelled and awaited the import before the cache was closed.
    assert task.done() and task.cancelled()
    gate.release.set()
    await asyncio.sleep(0)
    assert not any("history import failed" in r.getMessage() for r in caplog.records)
    assert not any(r.levelno >= logging.ERROR for r in caplog.records)
