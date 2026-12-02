from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from db_backup.cache import Cache
from db_backup.history_store import (
    HistoryFileError,
    HistoryRun,
    history_key,
    parse_history,
    render_history,
    write_history,
    write_result_history,
)
from db_backup.runner import DatabaseResult, TargetResult
from db_backup.status import ErrorCategory
from db_backup.storage.base import Storage
from db_backup.storage.local import LocalStorage
from tests.fakes import FailingStorage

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
