from __future__ import annotations

import asyncio
import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from db_backup.cache import Cache
from db_backup.history_store import (
    HISTORY_MAX_BYTES,
    HistoryFileError,
    HistoryImporter,
    HistoryRun,
    history_key,
    import_history,
    parse_history,
    render_history,
    write_history,
    write_result_history,
)
from db_backup.runner import DatabaseResult, TargetResult
from db_backup.state import StateService
from db_backup.status import ErrorCategory
from db_backup.storage.base import Storage, StoredObject
from db_backup.storage.local import LocalStorage
from tests.fakes import FIXED_NOW, FailingListStorage, FailingStorage, fixed_clock, make_job

T0 = datetime(2026, 12, 2, 2, 0, tzinfo=UTC)


def run_at(i: int, *, ok: bool = True, error: str | None = None) -> HistoryRun:
    start = T0 + timedelta(hours=i)
    return HistoryRun(start, start + timedelta(seconds=5), ok, 100 if ok else None, error)


def result_at(
    i: int,
    *,
    ok: bool = True,
    error: ErrorCategory | None = None,
    targets: tuple[str, ...] = ("nas",),
) -> DatabaseResult:
    start = T0 + timedelta(hours=i)
    return DatabaseResult(
        "j",
        "shop",
        start,
        start + timedelta(seconds=5),
        [TargetResult(t, ok, 100 if ok else None, "k" if ok else None, error) for t in targets],
    )


async def open_cache(tmp_path: Path) -> Cache:
    cache, _ = await Cache.open(tmp_path / "c.sqlite", 50)
    return cache


def read_file(root: Path) -> dict:
    return json.loads((root / "j" / "shop" / "history.json").read_bytes())


def test_history_key() -> None:
    assert history_key("j", "shop") == "j/shop/history.json"


def test_parse_render_roundtrip() -> None:
    runs = [run_at(2), run_at(1, ok=False, error="upload_failed"), run_at(0)]
    data = render_history("j", "shop", "nas", runs, 50)
    assert data.endswith(b"\n")
    doc = json.loads(data)
    assert list(doc) == ["format", "version", "job", "database", "target", "runs"]
    assert doc["format"] == "db-backup/history" and doc["version"] == 1
    assert doc["runs"][0]["started_at"] == "2026-12-02T04:00:00+00:00"
    assert doc["runs"][1]["error"] == "upload_failed" and doc["runs"][1]["size"] is None
    parsed, skipped = parse_history(data)
    assert parsed == runs and skipped == 0


def test_render_trims_and_sorts() -> None:
    runs = [run_at(i) for i in (1, 5, 3, 2, 4)] + [run_at(3, ok=False, error="timeout")]
    doc = json.loads(render_history("j", "shop", "nas", runs, 3))
    assert [r["started_at"] for r in doc["runs"]] == [
        run_at(i).started_at.isoformat() for i in (5, 4, 3)
    ]
    assert doc["runs"][2]["ok"] is False  # later in list wins on duplicate started_at


def test_render_is_compact() -> None:
    data = render_history("j", "shop", "nas", [run_at(0)], 50)
    assert b"\n" not in data[:-1] and b": " not in data and b", " not in data
    assert data.startswith(b'{"format":"db-backup/history","version":1,"job":"j"')


def test_parse_accepts_indented_file() -> None:
    doc = json.loads(render_history("j", "shop", "nas", [run_at(1), run_at(0)], 50))
    runs, skipped = parse_history(json.dumps(doc, indent=2).encode())
    assert runs == [run_at(1), run_at(0)] and skipped == 0


def test_render_never_exceeds_read_limit() -> None:
    runs = [run_at(i) for i in range(10000)]
    data = render_history("j", "shop", "nas", runs, 10000)
    assert len(data) <= HISTORY_MAX_BYTES
    parsed, skipped = parse_history(data)
    assert skipped == 0
    assert 0 < len(parsed) < 10000  # oldest dropped to fit
    assert parsed == [run_at(i) for i in range(9999, 9999 - len(parsed), -1)]
    # The newest run fills up to the limit: one more entry would not fit.
    assert len(data) > HISTORY_MAX_BYTES - 200


async def test_huge_keep_history_stays_writable(tmp_path: Path) -> None:
    cache = await open_cache(tmp_path)
    root = tmp_path / "nas"
    storage = LocalStorage("nas", root)
    (root / "j" / "shop").mkdir(parents=True)
    (root / "j" / "shop" / "history.json").write_bytes(
        render_history("j", "shop", "nas", [run_at(i) for i in range(10000)], 10000)
    )
    await write_history(storage, cache, result_at(10000), "nas", 10000)
    await write_history(storage, cache, result_at(10001), "nas", 10000)
    data = (root / "j" / "shop" / "history.json").read_bytes()
    assert len(data) <= HISTORY_MAX_BYTES
    runs, _ = parse_history(data)
    assert runs[0] == run_at(10001) and runs[1] == run_at(10000)
    await cache.close()


@pytest.mark.parametrize(
    "doc",
    [
        b"{not json",
        b"[]",
        json.dumps({"format": "other", "version": 1, "runs": []}).encode(),
        json.dumps({"format": "db-backup/history", "version": 2, "runs": []}).encode(),
        json.dumps({"format": "db-backup/history", "version": 1, "runs": {}}).encode(),
    ],
)
def test_parse_rejects_wrong_format_and_version(doc: bytes) -> None:
    with pytest.raises(HistoryFileError):
        parse_history(doc)


def test_parse_skips_unknown_error_category() -> None:
    good = {
        "started_at": "2026-12-02T02:00:00+01:00",
        "finished_at": "2026-12-02T02:01:00+01:00",
        "ok": False,
        "size": None,
        "error": "upload_failed",
    }
    bad_error = good | {"started_at": "2026-12-02T03:00:00+00:00", "error": "boom: host.example"}
    naive = good | {"started_at": "2026-12-02T04:00:00"}
    wrong_type = good | {"ok": "yes"}
    doc = {
        "format": "db-backup/history",
        "version": 1,
        "runs": [good, bad_error, naive, wrong_type, 5],
    }
    runs, skipped = parse_history(json.dumps(doc).encode())
    assert skipped == 4
    assert len(runs) == 1
    assert runs[0].started_at == datetime(2026, 12, 2, 1, 0, tzinfo=UTC)
    assert runs[0].started_at.utcoffset() == timedelta(0)


async def test_write_creates_file_seeded_from_cache(tmp_path: Path) -> None:
    cache = await open_cache(tmp_path)
    for i in range(3):
        await cache.record_result(result_at(i))
    storage = LocalStorage("nas", tmp_path / "nas")
    await write_history(storage, cache, result_at(2), "nas", 50)
    doc = read_file(tmp_path / "nas")
    assert [r["started_at"] for r in doc["runs"]] == [
        run_at(i).started_at.isoformat() for i in (2, 1, 0)
    ]
    assert doc["target"] == "nas" and doc["job"] == "j" and doc["database"] == "shop"
    await cache.close()


async def test_existing_file_not_reseeded(tmp_path: Path) -> None:
    cache = await open_cache(tmp_path)
    await cache.record_result(result_at(10))
    root = tmp_path / "nas"
    storage = LocalStorage("nas", root)
    old = render_history("j", "shop", "nas", [run_at(i) for i in range(4)], 50)
    (root / "j" / "shop").mkdir(parents=True)
    (root / "j" / "shop" / "history.json").write_bytes(old)
    await write_history(storage, cache, result_at(10), "nas", 50)
    doc = read_file(root)
    assert len(doc["runs"]) == 5
    assert doc["runs"][0]["started_at"] == run_at(10).started_at.isoformat()
    await cache.close()


async def test_write_trims_to_keep(tmp_path: Path) -> None:
    cache = await open_cache(tmp_path)
    root = tmp_path / "nas"
    storage = LocalStorage("nas", root)
    for i in range(5):
        await write_history(storage, cache, result_at(i), "nas", 3)
    doc = read_file(root)
    assert [r["started_at"] for r in doc["runs"]] == [
        run_at(i).started_at.isoformat() for i in (4, 3, 2)
    ]
    await cache.close()


async def test_broken_file_not_overwritten(tmp_path: Path) -> None:
    cache = await open_cache(tmp_path)
    root = tmp_path / "nas"
    (root / "j" / "shop").mkdir(parents=True)
    path = root / "j" / "shop" / "history.json"
    path.write_bytes(b"{not json")
    with pytest.raises(HistoryFileError):
        await write_history(LocalStorage("nas", root), cache, result_at(0), "nas", 50)
    assert path.read_bytes() == b"{not json"
    await cache.close()


async def test_unknown_version_not_overwritten(tmp_path: Path) -> None:
    cache = await open_cache(tmp_path)
    root = tmp_path / "nas"
    (root / "j" / "shop").mkdir(parents=True)
    path = root / "j" / "shop" / "history.json"
    content = json.dumps({"format": "db-backup/history", "version": 2, "runs": []}).encode()
    path.write_bytes(content)
    with pytest.raises(HistoryFileError):
        await write_history(LocalStorage("nas", root), cache, result_at(0), "nas", 50)
    assert path.read_bytes() == content
    await cache.close()


async def test_failed_target_still_written(tmp_path: Path) -> None:
    cache = await open_cache(tmp_path)
    res = result_at(0, ok=False, error=ErrorCategory.UPLOAD_FAILED)
    await cache.record_result(res)
    await write_history(LocalStorage("nas", tmp_path / "nas"), cache, res, "nas", 50)
    (entry,) = read_file(tmp_path / "nas")["runs"]
    assert entry["error"] == "upload_failed" and entry["size"] is None and entry["ok"] is False
    await cache.close()


async def test_write_result_history_never_raises(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    cache = await open_cache(tmp_path)
    res = result_at(0, targets=("bad", "nas"))
    await cache.record_result(res)
    storages: dict[str, Storage] = {
        "bad": FailingStorage("bad"),
        "nas": LocalStorage("nas", tmp_path / "nas"),
    }
    with caplog.at_level(logging.DEBUG):
        await write_result_history(res, storages, cache, 50)
    assert len(read_file(tmp_path / "nas")["runs"]) == 1
    errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert errors
    assert all("secret" not in r.getMessage() for r in errors)
    assert all(r.exc_info is None for r in errors)
    await cache.close()


async def test_partially_invalid_file_not_overwritten(tmp_path: Path) -> None:
    cache = await open_cache(tmp_path)
    root = tmp_path / "nas"
    (root / "j" / "shop").mkdir(parents=True)
    path = root / "j" / "shop" / "history.json"
    good = {
        "started_at": "2026-12-01T02:00:00+00:00",
        "finished_at": "2026-12-01T02:01:00+00:00",
        "ok": True,
        "size": 1,
        "error": None,
    }
    doc = {
        "format": "db-backup/history",
        "version": 1,
        "runs": [good, good | {"started_at": "2026-12-01T03:00:00+00:00", "error": "future_cat"}],
    }
    content = json.dumps(doc).encode()
    path.write_bytes(content)
    with pytest.raises(HistoryFileError):
        await write_history(LocalStorage("nas", root), cache, result_at(0), "nas", 50)
    assert path.read_bytes() == content
    await cache.close()


async def test_import_history_reads_all_job_targets(tmp_path: Path) -> None:
    root = tmp_path / "nas"
    for db in ("shop", "crm"):
        data = render_history("j", db, "other", [run_at(0), run_at(1)], 50)
        (root / "j" / db).mkdir(parents=True)
        (root / "j" / db / "history.json").write_bytes(data)
    (root / "j" / "shop" / "a.sql").write_bytes(b"x")
    (root / "j" / "shop" / "deep").mkdir()
    (root / "j" / "shop" / "deep" / "history.json").write_bytes(b"{}")
    cache = await open_cache(tmp_path)
    storage = LocalStorage("nas", root)
    jobs = [make_job(name="j", targets=("nas",))]
    res = await import_history(jobs, {"nas": storage}, cache)
    assert (res.imported, res.skipped_targets, res.skipped_files) == (4, [], 0)
    rows = await cache.history("j", 50)
    assert {(r.database, r.target) for r in rows} == {("shop", "nas"), ("crm", "nas")}
    await cache.close()


async def test_import_skips_unreachable_target(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    cache = await open_cache(tmp_path)
    await cache.record_result(result_at(0))
    jobs = [make_job(name="j", targets=("bad",))]
    with caplog.at_level(logging.DEBUG):
        res = await import_history(jobs, {"bad": FailingListStorage()}, cache)
    assert res.skipped_targets == ["bad"]
    assert res.imported == 0
    assert len(await cache.history("j", 10)) == 1
    assert "secret" not in "".join(
        r.getMessage() for r in caplog.records if r.levelno >= logging.INFO
    )
    await cache.close()


async def test_import_skips_broken_file(tmp_path: Path) -> None:
    root = tmp_path / "nas"
    (root / "j" / "bad").mkdir(parents=True)
    (root / "j" / "bad" / "history.json").write_bytes(b"not json")
    (root / "j" / "shop").mkdir(parents=True)
    (root / "j" / "shop" / "history.json").write_bytes(
        render_history("j", "shop", "nas", [run_at(0)], 5)
    )
    cache = await open_cache(tmp_path)
    jobs = [make_job(name="j", targets=("nas",))]
    res = await import_history(jobs, {"nas": LocalStorage("nas", root)}, cache)
    assert res.skipped_files == 1
    assert res.imported == 1
    assert res.skipped_targets == []
    await cache.close()


class SlowReadStorage:
    """Delegates to ``inner``; every ``open_reader`` first sleeps (``hang`` keys forever)."""

    def __init__(self, inner: Storage, delay: float, hang: frozenset[str] = frozenset()) -> None:
        self.inner = inner
        self.name = inner.name
        self.delay = delay
        self.hang = hang

    async def list(self, prefix: str = "") -> list[StoredObject]:
        return await self.inner.list(prefix)

    async def open_reader(self, key: str) -> Any:
        if key in self.hang:
            await asyncio.Event().wait()
        await asyncio.sleep(self.delay)
        return await self.inner.open_reader(key)


def _seed_dbs(root: Path, names: list[str]) -> None:
    for db in names:
        (root / "j" / db).mkdir(parents=True)
        (root / "j" / db / "history.json").write_bytes(
            render_history("j", db, "nas", [run_at(0)], 50)
        )


async def test_import_timeout_is_per_file_not_per_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import db_backup.history_store as hs

    # Old single budget (whole target) would be exceeded: 6 reads x 0.05 s > 0.1 s.
    monkeypatch.setattr(hs, "HISTORY_TIMEOUT", 0.1)
    monkeypatch.setattr(hs, "HISTORY_LIST_TIMEOUT", 0.1)
    monkeypatch.setattr(hs, "HISTORY_READ_TIMEOUT", 0.5)
    root = tmp_path / "nas"
    dbs = [f"db{i}" for i in range(6)]
    _seed_dbs(root, dbs)
    cache = await open_cache(tmp_path)
    storage = SlowReadStorage(LocalStorage("nas", root), 0.05)
    jobs = [make_job(name="j", targets=("nas",))]
    res = await import_history(jobs, {"nas": storage}, cache)  # type: ignore[dict-item]
    assert (res.imported, res.skipped_targets, res.skipped_files) == (6, [], 0)
    await cache.close()


async def test_import_hanging_file_skipped_others_imported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import db_backup.history_store as hs

    monkeypatch.setattr(hs, "HISTORY_TIMEOUT", 0.2)
    monkeypatch.setattr(hs, "HISTORY_LIST_TIMEOUT", 0.2)
    monkeypatch.setattr(hs, "HISTORY_READ_TIMEOUT", 0.1)
    root = tmp_path / "nas"
    _seed_dbs(root, ["a", "b", "c"])
    cache = await open_cache(tmp_path)
    storage = SlowReadStorage(LocalStorage("nas", root), 0, hang=frozenset({"j/a/history.json"}))
    jobs = [make_job(name="j", targets=("nas",))]
    res = await import_history(jobs, {"nas": storage}, cache)  # type: ignore[dict-item]
    assert (res.imported, res.skipped_targets, res.skipped_files) == (2, [], 1)
    assert {r.database for r in await cache.history("j", 50)} == {"b", "c"}
    await cache.close()


async def test_import_listing_timeout_skips_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import db_backup.history_store as hs

    monkeypatch.setattr(hs, "HISTORY_TIMEOUT", 0.05)
    monkeypatch.setattr(hs, "HISTORY_LIST_TIMEOUT", 0.05)
    cache = await open_cache(tmp_path)
    storage = GateStorage(LocalStorage("nas", tmp_path / "nas"))  # list never returns
    jobs = [make_job(name="j", targets=("nas",))]
    res = await import_history(jobs, {"nas": storage}, cache)  # type: ignore[dict-item]
    assert (res.imported, res.skipped_targets, res.skipped_files) == (0, ["nas"], 0)
    await cache.close()


class GateStorage:
    """Delegates to ``inner`` but blocks ``list`` until released."""

    def __init__(self, inner: Storage) -> None:
        self.inner = inner
        self.name = inner.name
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def list(self, prefix: str = "") -> list[StoredObject]:
        self.started.set()
        await self.release.wait()
        return await self.inner.list(prefix)


async def test_importer_single_flight(tmp_path: Path) -> None:
    cache = await open_cache(tmp_path)
    storage = GateStorage(LocalStorage("nas", tmp_path / "nas"))
    jobs = [make_job(name="j", targets=("nas",))]
    state = StateService(cache, jobs, ZoneInfo("UTC"))
    importer = HistoryImporter(jobs, {"nas": storage}, cache, state)  # type: ignore[dict-item]
    assert importer.start() is True
    await asyncio.wait_for(storage.started.wait(), 2)
    assert importer.running is True
    assert importer.start() is False
    # run() joins the running import instead of starting a second one.
    joined = asyncio.create_task(importer.run())
    await asyncio.sleep(0)
    assert not joined.done()
    first = importer._task
    storage.release.set()
    result = await asyncio.wait_for(joined, 2)
    assert result is not None and result.skipped_targets == []
    assert importer._task is first and importer.running is False
    assert importer.start() is True
    second = importer._task
    assert second is not None and second is not first
    await asyncio.wait_for(second, 2)  # never close the cache under a running import
    await cache.close()


async def test_importer_stop_cancels_running_import(tmp_path: Path) -> None:
    cache = await open_cache(tmp_path)
    storage = GateStorage(LocalStorage("nas", tmp_path / "nas"))
    jobs = [make_job(name="j", targets=("nas",))]
    state = StateService(cache, jobs, ZoneInfo("UTC"))
    importer = HistoryImporter(jobs, {"nas": storage}, cache, state)  # type: ignore[dict-item]
    await importer.stop()  # nothing running: no-op
    assert importer.start() is True
    await asyncio.wait_for(storage.started.wait(), 2)
    task = importer._task
    await importer.stop()
    assert task is not None and task.cancelled() and importer.running is False
    await cache.close()


async def test_importer_sets_meta_and_reloads(tmp_path: Path) -> None:
    cache = await open_cache(tmp_path)
    jobs = [make_job(name="j", targets=("nas",))]
    state = StateService(cache, jobs, ZoneInfo("UTC"))
    await state.load()
    assert state.last_history_import is None
    importer = HistoryImporter(
        jobs, {"nas": LocalStorage("nas", tmp_path / "nas")}, cache, state, clock=fixed_clock()
    )
    res = await importer.run()
    assert res is not None
    assert state.last_history_import == FIXED_NOW
    assert importer.running is False
    await cache.close()


async def test_import_logs_skipped_entries(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    root = tmp_path / "nas"
    (root / "j" / "shop").mkdir(parents=True)
    doc = json.loads(render_history("j", "shop", "nas", [run_at(0)], 5))
    doc["runs"].append({"started_at": "garbage"})
    (root / "j" / "shop" / "history.json").write_bytes(json.dumps(doc).encode())
    cache = await open_cache(tmp_path)
    jobs = [make_job(name="j", targets=("nas",))]
    with caplog.at_level(logging.WARNING):
        res = await import_history(jobs, {"nas": LocalStorage("nas", root)}, cache)
    assert res.imported == 1
    assert any("1 invalid entries skipped" in r.getMessage() for r in caplog.records)
    await cache.close()
