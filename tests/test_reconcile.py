from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from db_backup.cache import Cache
from db_backup.naming import backup_key
from db_backup.reconcile import Reconciler, reconcile
from db_backup.state import StateService
from db_backup.status import Status
from db_backup.storage.base import Storage, StoredObject
from db_backup.storage.local import LocalStorage
from tests.fakes import FIXED_NOW, GRACE_OVER, FailingListStorage, fixed_clock, make_job
from tests.test_state import result

TZ = ZoneInfo("Europe/Zurich")
T1 = FIXED_NOW - timedelta(days=2)
T2 = FIXED_NOW - timedelta(hours=1)


@pytest.fixture
async def cache(tmp_path: Path) -> AsyncIterator[Cache]:
    c, _ = await Cache.open(tmp_path / "state.sqlite", 10)
    yield c
    await c.close()


def put(root: Path, key: str, size: int = 10) -> Path:
    path = root / key
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"x" * size)
    return path


async def test_reconcile_restores_and_nulls(cache: Cache, tmp_path: Path) -> None:
    root = tmp_path / "nas"
    put(root, backup_key("j", "shop", T1, "sql.zst"), 11)
    t2_file = put(root, backup_key("j", "shop", T2, "sql.zst"), 22)
    put(root, "j/shop/x.partial", 99)
    put(root, backup_key("j", "shop", FIXED_NOW, "sql.zst") + ".partial", 99)
    put(root, "notes.txt", 5)
    put(root, backup_key("other", "shop", T2, "sql.zst"))  # job not configured
    storages: dict[str, Storage] = {"nas": LocalStorage("nas", root)}
    jobs = [make_job(name="j", targets=("nas",))]
    state = StateService(cache, jobs, TZ, clock=fixed_clock(), started_at=GRACE_OVER)

    scanned = await reconcile(jobs, storages, cache, clock=fixed_clock())
    assert scanned == {"nas"}
    assert await cache.get_meta("last_reconcile") == FIXED_NOW.isoformat()
    await state.load()
    snap = state.snapshot(FIXED_NOW)
    assert [(e.job, e.database, e.target) for e in snap.entries] == [("j", "shop", "nas")]
    assert snap.entries[0].last_success_at == T2
    assert snap.entries[0].size == 22
    assert snap.entries[0].status == Status.OK
    assert snap.last_reconcile_at == FIXED_NOW
    assert {r.job for r in await cache.states()} == {"j"}

    t2_file.unlink()
    await reconcile(jobs, storages, cache, clock=fixed_clock())
    await state.load()
    entry = state.snapshot(FIXED_NOW).entries[0]
    assert entry.last_success_at == T1
    assert entry.size == 11
    assert entry.status == Status.OVERDUE

    for p in root.rglob("*.sql.zst"):
        p.unlink()
    await reconcile(jobs, storages, cache, clock=fixed_clock())
    await state.load()
    entry = state.snapshot(FIXED_NOW).entries[0]
    assert entry.last_success_at is None
    assert entry.status == Status.OVERDUE


async def test_reconcile_ignores_target_not_in_job(cache: Cache, tmp_path: Path) -> None:
    root = tmp_path / "shared"
    put(root, backup_key("j", "shop", T2, "sql.zst"))
    jobs = [make_job(name="j", targets=("nas",)), make_job(name="k", targets=("shared",))]
    storages: dict[str, Storage] = {
        "nas": LocalStorage("nas", tmp_path / "nas"),
        "shared": LocalStorage("shared", root),
    }
    assert await reconcile(jobs, storages, cache, clock=fixed_clock()) == {"nas", "shared"}
    assert await cache.states() == []


async def test_reconcile_skips_failing_target(
    cache: Cache, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    root = tmp_path / "nas"
    put(root, backup_key("j", "shop", T2, "sql.zst"))
    await cache.record_result(result("j", "shop", "bad", ago=timedelta(days=1)))
    jobs = [make_job(name="j", targets=("nas", "bad"))]
    bad = FailingListStorage("bad")
    storages: dict[str, Storage] = {"nas": LocalStorage("nas", root), "bad": bad}

    with caplog.at_level(logging.WARNING):
        scanned = await reconcile(jobs, storages, cache, clock=fixed_clock())
    assert scanned == {"nas"}
    assert bad.list_calls == 1
    [rec] = [r for r in caplog.records if r.name == "db_backup.reconcile"]
    assert rec.target == "bad"  # type: ignore[attr-defined]
    rows = {(r.target): r for r in await cache.states()}
    assert rows["bad"].last_success_at == FIXED_NOW - timedelta(days=1)  # kept, not nulled
    assert rows["nas"].last_success_at == T2


async def test_reconcile_missing_storage_excluded(cache: Cache) -> None:
    jobs = [make_job(name="j", targets=("nas",))]
    assert await reconcile(jobs, {}, cache, clock=fixed_clock()) == set()


async def test_reconcile_protects_live_attempt(cache: Cache, tmp_path: Path) -> None:
    """A run recorded while the scan lists storage is not overwritten by the scan."""
    jobs = [make_job(name="j", targets=("nas",))]
    later = FIXED_NOW + timedelta(seconds=5)

    class RecordingDuringList:
        name = "nas"

        async def list(self, prefix: str = "") -> list[StoredObject]:
            await cache.record_result(result("j", "shop", "nas", ago=-timedelta(seconds=5)))
            return []

    await reconcile(jobs, {"nas": RecordingDuringList()}, cache, clock=fixed_clock())
    [row] = await cache.states()
    assert row.last_success_at == later


class BlockingStorage:
    def __init__(self, inner: Storage) -> None:
        self.name = inner.name
        self.inner = inner
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.calls = 0

    async def list(self, prefix: str = "") -> list[StoredObject]:
        self.calls += 1
        self.started.set()
        await self.release.wait()
        return await self.inner.list(prefix)


async def wait_for(cond: object, timeout: float = 2.0) -> None:
    async with asyncio.timeout(timeout):
        while not cond():  # type: ignore[operator]
            await asyncio.sleep(0.005)


async def test_reconciler_initial_toggles_rebuilding(cache: Cache, tmp_path: Path) -> None:
    root = tmp_path / "nas"
    put(root, backup_key("j", "shop", T2, "sql.zst"), 33)
    jobs = [make_job(name="j", targets=("nas",))]
    storage = BlockingStorage(LocalStorage("nas", root))
    state = StateService(cache, jobs, TZ, clock=fixed_clock())
    await state.load()
    reconciler = Reconciler(
        jobs, {"nas": storage}, cache, state, timedelta(hours=24), clock=fixed_clock()
    )
    task = asyncio.create_task(reconciler.run_forever(initial=True))
    try:
        await asyncio.wait_for(storage.started.wait(), 2)
        assert state.rebuilding is True
        assert state.snapshot(FIXED_NOW).entries[0].status == Status.UNKNOWN
        storage.release.set()
        await wait_for(lambda: state.snapshot(FIXED_NOW).last_reconcile_at is not None)
        assert state.rebuilding is False
        entry = state.snapshot(FIXED_NOW).entries[0]
        assert entry.status == Status.OK
        assert entry.last_success_at == T2
        assert entry.size == 33
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_reconciler_periodic_keeps_rebuilding_false(cache: Cache, tmp_path: Path) -> None:
    jobs = [make_job(name="j", targets=("nas",))]
    storage = BlockingStorage(LocalStorage("nas", tmp_path / "nas"))
    storage.release.set()
    state = StateService(cache, jobs, TZ, clock=fixed_clock())
    reconciler = Reconciler(
        jobs, {"nas": storage}, cache, state, timedelta(milliseconds=10), clock=fixed_clock()
    )
    task = asyncio.create_task(reconciler.run_forever(initial=False))
    try:
        await wait_for(lambda: storage.calls >= 2)
        assert state.rebuilding is False
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_reconciler_survives_errors(cache: Cache, tmp_path: Path) -> None:
    jobs = [make_job(name="j", targets=("nas",))]
    state = StateService(cache, jobs, TZ, clock=fixed_clock())
    calls = 0

    class Exploding:
        name = "nas"

        async def list(self, prefix: str = "") -> list[StoredObject]:
            return []

    async def boom(*args: object, **kwargs: object) -> None:
        nonlocal calls
        calls += 1
        raise RuntimeError("cache broken")

    cache.apply_reconcile = boom  # type: ignore[method-assign]
    reconciler = Reconciler(
        jobs, {"nas": Exploding()}, cache, state, timedelta(milliseconds=10), clock=fixed_clock()
    )
    task = asyncio.create_task(reconciler.run_forever(initial=True))
    try:
        await wait_for(lambda: calls >= 2)
        assert state.rebuilding is False
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_reconciler_initial_runs_importer_while_rebuilding(
    cache: Cache, tmp_path: Path
) -> None:
    jobs = [make_job(name="j", targets=("nas",))]
    state = StateService(cache, jobs, TZ, clock=fixed_clock())
    seen: list[bool] = []

    class Spy:
        async def run(self) -> None:
            seen.append(state.rebuilding)

    reconciler = Reconciler(
        jobs,
        {"nas": LocalStorage("nas", tmp_path / "nas")},
        cache,
        state,
        timedelta(hours=24),
        clock=fixed_clock(),
        importer=Spy(),  # type: ignore[arg-type]
    )
    task = asyncio.create_task(reconciler.run_forever(initial=True))
    try:
        await wait_for(lambda: seen)
        await wait_for(lambda: not state.rebuilding)
        assert seen == [True]
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


class ImportGateStorage:
    """Delegates to ``inner``; blocks the history import's ``list("<job>/")`` until released."""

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


async def test_reconciler_waits_for_running_manual_import(cache: Cache, tmp_path: Path) -> None:
    from db_backup.history_store import HistoryImporter, HistoryRun, render_history

    root = tmp_path / "nas"
    (root / "j" / "shop").mkdir(parents=True)
    run = HistoryRun(T1, T1 + timedelta(seconds=5), True, 10, None)
    (root / "j" / "shop" / "history.json").write_bytes(
        render_history("j", "shop", "nas", [run], 50)
    )
    jobs = [make_job(name="j", targets=("nas",))]
    state = StateService(cache, jobs, TZ, clock=fixed_clock())
    storage = ImportGateStorage(LocalStorage("nas", root))
    storages: dict[str, Storage] = {"nas": storage}  # type: ignore[dict-item]
    importer = HistoryImporter(jobs, storages, cache, state, clock=fixed_clock())
    results: list[object] = []
    called = asyncio.Event()
    orig_run = importer.run

    async def spy_run() -> Any:
        called.set()
        res = await orig_run()
        results.append(res)
        return res

    assert importer.start() is True  # manual import from the button
    await asyncio.wait_for(storage.started.wait(), 2)
    importer.run = spy_run  # type: ignore[method-assign]  # only the reconciler's call

    reconciler = Reconciler(
        jobs, storages, cache, state, timedelta(hours=24), clock=fixed_clock(), importer=importer
    )
    task = asyncio.create_task(reconciler.run_forever(initial=True))
    try:
        await asyncio.wait_for(called.wait(), 2)
        assert importer.start() is False  # still single-flight for the button
        storage.release.set()
        await wait_for(lambda: not state.rebuilding)
        # The reconciler awaited the in-flight import instead of returning at once.
        assert len(results) == 1 and results[0] is not None
        assert results[0].imported == 1  # type: ignore[attr-defined]
        assert state.last_history_import is not None
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await importer.stop()
