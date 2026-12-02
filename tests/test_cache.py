from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path

from db_backup.cache import Cache, LatestBackup
from db_backup.history_store import HistoryRun
from db_backup.runner import DatabaseResult, TargetResult
from db_backup.status import ErrorCategory

T0 = datetime(2026, 1, 1, 2, 0, tzinfo=UTC)


def result(
    job: str = "j",
    db: str = "d",
    *,
    at: datetime = T0,
    ok: bool = True,
    targets: tuple[str, ...] = ("t1",),
    duration: int = 10,
) -> DatabaseResult:
    return DatabaseResult(
        job=job,
        database=db,
        started_at=at,
        finished_at=at + timedelta(seconds=duration),
        targets=[
            TargetResult(
                target=t,
                ok=ok,
                size=100 if ok else None,
                key=f"{job}/{db}/x" if ok else None,
                error=None if ok else ErrorCategory.DUMP_FAILED,
            )
            for t in targets
        ],
    )


async def test_fresh_on_missing(tmp_path: Path) -> None:
    path = tmp_path / "sub" / "state.sqlite"
    cache, fresh = await Cache.open(path, 5)
    assert fresh is True
    assert await cache.states() == []
    await cache.close()


async def test_reopen_keeps_data(tmp_path: Path) -> None:
    path = tmp_path / "state.sqlite"
    cache, _ = await Cache.open(path, 5)
    await cache.record_result(result())
    await cache.set_meta("k", "v")
    await cache.close()
    cache, fresh = await Cache.open(path, 5)
    assert fresh is False
    assert len(await cache.states()) == 1
    assert await cache.get_meta("k") == "v"
    assert await cache.get_meta("nope") is None
    await cache.close()


async def test_corrupt_file_resets(tmp_path: Path) -> None:
    path = tmp_path / "state.sqlite"
    path.write_bytes(b"this is not a sqlite database" * 100)
    cache, fresh = await Cache.open(path, 5)
    assert fresh is True
    assert await cache.states() == []
    await cache.close()


async def test_version_mismatch_resets(tmp_path: Path) -> None:
    path = tmp_path / "state.sqlite"
    cache, _ = await Cache.open(path, 5)
    await cache.record_result(result())
    await cache.set_meta("schema_version", "999")
    await cache.close()
    cache, fresh = await Cache.open(path, 5)
    assert fresh is True
    assert await cache.states() == []
    await cache.close()


async def test_history_pruned_to_keep(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "s.sqlite", 3)
    for i in range(6):
        await cache.record_result(result(at=T0 + timedelta(hours=i)))
    await cache.record_result(result(db="other"))
    hist = await cache.history("j", 100)
    assert len([r for r in hist if r.database == "d"]) == 3
    assert len([r for r in hist if r.database == "other"]) == 1
    d_rows = [r for r in hist if r.database == "d"]
    assert d_rows[0].started_at == T0 + timedelta(hours=5)  # newest first
    assert d_rows[0].started_at.tzinfo is not None
    assert len(await cache.history("j", 2)) == 2
    await cache.close()


async def test_failed_run_keeps_last_success(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "s.sqlite", 5)
    await cache.record_result(result())
    later = T0 + timedelta(days=1)
    await cache.record_result(result(at=later, ok=False))
    (row,) = await cache.states()
    assert row.last_success_at == T0
    assert row.last_size == 100
    assert row.last_attempt_at == later
    assert row.last_ok is False
    assert row.last_error == "dump_failed"
    hist = await cache.history("j", 10)
    assert [r.ok for r in hist] == [False, True]
    assert hist[0].error == "dump_failed" and hist[0].size is None
    await cache.close()


async def test_reconcile_nulls_deleted_backups_only_on_scanned_targets(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "s.sqlite", 5)
    await cache.record_result(result(db="a", targets=("t1", "t2")))
    await cache.record_result(result(db="b", targets=("t1", "t2")))
    newer = T0 + timedelta(days=3)
    await cache.apply_reconcile(
        [
            LatestBackup("j", "a", "t1", newer, 555),
            LatestBackup("j", "new", "t1", newer, 7),
        ],
        {"t1"},
        T0 + timedelta(days=10),
    )
    rows = {(r.database, r.target): r for r in await cache.states()}
    assert rows[("a", "t1")].last_success_at == newer
    assert rows[("a", "t1")].last_size == 555
    assert rows[("a", "t1")].last_ok is True  # attempt fields untouched
    assert rows[("a", "t1")].last_attempt_at == T0
    assert rows[("b", "t1")].last_success_at is None
    assert rows[("b", "t1")].last_size is None
    assert rows[("a", "t2")].last_success_at == T0
    assert rows[("b", "t2")].last_success_at == T0
    new = rows[("new", "t1")]
    assert new.last_success_at == newer and new.last_size == 7
    assert new.last_attempt_at is None and new.last_ok is None and new.last_error is None
    await cache.close()


async def test_job_failures(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "s.sqlite", 5)
    await cache.record_job_failure("j", "discovery_failed", T0)
    await cache.record_job_failure("j", "timeout", T0 + timedelta(hours=1))
    await cache.record_job_failure("k", "discovery_failed", T0)
    assert await cache.job_failures() == {
        "j": (T0 + timedelta(hours=1), "timeout"),
        "k": (T0, "discovery_failed"),
    }
    await cache.clear_job_failure("j")
    assert list(await cache.job_failures()) == ["k"]
    await cache.close()


async def test_latest_durations(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "s.sqlite", 5)
    await cache.record_result(result(at=T0, duration=10, targets=("t1", "t2")))
    await cache.record_result(result(at=T0 + timedelta(hours=1), duration=42))
    await cache.record_result(result(db="o", duration=5))
    assert await cache.latest_durations() == {("j", "d"): 42.0, ("j", "o"): 5.0}
    await cache.close()


async def test_reconcile_does_not_regress_live_result(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "s.sqlite", 5)
    await cache.record_result(result())
    await cache.apply_reconcile([], {"t1"}, T0 - timedelta(minutes=1))
    (row,) = await cache.states()
    assert row.last_success_at == T0 and row.last_size == 100
    await cache.apply_reconcile([], {"t1"}, T0 + timedelta(minutes=1))
    (row,) = await cache.states()
    assert row.last_success_at is None
    await cache.close()


async def test_concurrent_record_and_reconcile(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "s.sqlite", 100)
    scan = T0 - timedelta(hours=1)
    jobs = []
    for i in range(10):
        db = f"db{i}"
        jobs.append(cache.record_result(result(db=db, at=T0 + timedelta(minutes=i))))
        jobs.append(
            cache.apply_reconcile(
                [LatestBackup("j", db, "t1", T0 - timedelta(days=1), 1)], {"t1"}, scan
            )
        )
    await asyncio.gather(*jobs)
    assert len(await cache.history("j", 1000)) == 10
    rows = await cache.states()
    assert len(rows) == 10
    assert all(r.last_ok is True and r.last_success_at is not None for r in rows)
    await cache.close()


async def test_runs_for_newest_first_scoped(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "s.sqlite", 50)
    for i in range(4):
        await cache.record_result(result(at=T0 + timedelta(hours=i), targets=("t1", "t2")))
    await cache.record_result(result(db="other", at=T0 + timedelta(hours=9)))
    rows = await cache.runs_for("j", "d", "t1", 3)
    assert [r.started_at for r in rows] == [T0 + timedelta(hours=i) for i in (3, 2, 1)]
    assert {(r.job, r.database, r.target) for r in rows} == {("j", "d", "t1")}
    await cache.close()


def hrun(
    start: datetime, *, ok: bool = True, error: str | None = None, size: int | None = 7
) -> HistoryRun:
    return HistoryRun(start, start + timedelta(seconds=5), ok, size if ok else None, error)


async def test_import_runs_dedupes(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "c.sqlite", 10)
    runs = [hrun(T0 + timedelta(hours=i, microseconds=250000)) for i in range(3)]
    assert await cache.import_runs("j", "d", "t1", runs) == 3
    assert await cache.import_runs("j", "d", "t1", runs) == 0
    assert await cache.import_runs("j", "d", "t1", []) == 0
    got = await cache.history("j", 50)
    assert len(got) == 3
    assert {r.started_at for r in got} == {r.started_at for r in runs}
    await cache.close()


async def test_import_trims_to_keep_newest(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "c.sqlite", 2)
    runs = [hrun(T0 + timedelta(hours=i)) for i in range(4)]
    await cache.import_runs("j", "d", "t1", runs)
    got = await cache.runs_for("j", "d", "t1", 10)
    assert sorted(r.started_at for r in got) == [runs[2].started_at, runs[3].started_at]
    await cache.close()


async def test_import_does_not_override_newer_live_attempt(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "c.sqlite", 10)
    await cache.record_result(result(at=T0 + timedelta(hours=5), ok=True))
    await cache.import_runs("j", "d", "t1", [hrun(T0, ok=False, error="dump_failed")])
    (row,) = await cache.states()
    assert row.last_ok is True
    assert row.last_attempt_at == T0 + timedelta(hours=5)
    assert row.last_error is None
    await cache.close()


async def test_import_sets_failed_state_when_newest_failed(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "c.sqlite", 10)
    ok_run = hrun(T0)
    bad = hrun(T0 + timedelta(hours=1), ok=False, error="dump_failed")
    await cache.import_runs("j", "d", "t1", [ok_run, bad])
    (row,) = await cache.states()
    assert row.last_ok is False
    assert row.last_attempt_at == bad.started_at
    assert row.last_error == "dump_failed"
    assert row.last_success_at is None
    await cache.close()


async def test_import_newer_backup_beats_older_failure(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "c.sqlite", 10)
    success = T0
    await cache.apply_reconcile(
        [LatestBackup("j", "d", "t1", success, 9)], {"t1"}, T0 + timedelta(days=1)
    )
    bad = hrun(success - timedelta(hours=1, microseconds=-250000), ok=False, error="dump_failed")
    await cache.import_runs("j", "d", "t1", [bad])
    (row,) = await cache.states()
    assert row.last_ok is True
    assert row.last_attempt_at == success
    assert row.last_error is None
    assert row.last_success_at == success
    await cache.close()


async def test_import_same_run_second_precision(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "c.sqlite", 10)
    await cache.apply_reconcile(
        [LatestBackup("j", "d", "t1", T0, 9)], {"t1"}, T0 + timedelta(days=1)
    )
    await cache.import_runs("j", "d", "t1", [hrun(T0 + timedelta(microseconds=400000))])
    (row,) = await cache.states()
    assert row.last_ok is True
    assert row.last_error is None
    await cache.close()


def _ago(hours: int) -> datetime:
    return T0 + timedelta(days=1) - timedelta(hours=hours)


async def test_history_orders_by_started_at_after_multi_db_import(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "c.sqlite", 3)
    await cache.import_runs("j", "crm", "t1", [hrun(_ago(h)) for h in (10, 8, 6)])
    await cache.import_runs("j", "shop", "t1", [hrun(_ago(h)) for h in (9, 7, 5)])
    got = await cache.history("j", 3)
    assert [r.started_at for r in got] == [_ago(5), _ago(6), _ago(7)]
    await cache.close()


async def test_runs_for_newest_first_after_manual_import(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "c.sqlite", 10)
    await cache.record_result(result(at=_ago(6)))
    await cache.import_runs("j", "d", "t1", [hrun(_ago(7)), hrun(_ago(5))])
    got = await cache.runs_for("j", "d", "t1", 10)
    assert [r.started_at for r in got] == [_ago(5), _ago(6), _ago(7)]
    await cache.close()


async def test_live_trim_after_import_keeps_newest(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "c.sqlite", 2)
    await cache.record_result(result(at=_ago(6)))
    await cache.import_runs("j", "d", "t1", [hrun(_ago(7)), hrun(_ago(5))])
    await cache.record_result(result(at=_ago(1)))
    got = await cache.runs_for("j", "d", "t1", 10)
    assert [r.started_at for r in got] == [_ago(1), _ago(5)]
    await cache.close()


async def test_latest_durations_ignores_older_imported_runs(tmp_path: Path) -> None:
    cache, _ = await Cache.open(tmp_path / "c.sqlite", 10)
    await cache.record_result(result(at=_ago(2), duration=10))
    old = HistoryRun(_ago(9), _ago(9) + timedelta(seconds=99), True, 1, None)
    await cache.import_runs("j", "d", "t1", [old])
    assert (await cache.latest_durations())[("j", "d")] == 10
    await cache.close()
