from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from db_backup.cache import Cache
from db_backup.runner import DatabaseResult, TargetResult
from db_backup.state import StateService, StatusSnapshot
from db_backup.status import ErrorCategory, Status
from tests.fakes import FIXED_NOW, GRACE_OVER, fixed_clock, make_job

TZ = ZoneInfo("Europe/Zurich")
DAY = 24 * 3600.0


@pytest.fixture
async def cache(tmp_path: Path) -> AsyncIterator[Cache]:
    c, _ = await Cache.open(tmp_path / "state.sqlite", 10)
    yield c
    await c.close()


def result(
    job: str,
    db: str,
    target: str,
    *,
    ok: bool = True,
    ago: timedelta = timedelta(hours=1),
    duration: int = 30,
    error: ErrorCategory | None = None,
) -> DatabaseResult:
    started = FIXED_NOW - ago
    return DatabaseResult(
        job=job,
        database=db,
        started_at=started,
        finished_at=started + timedelta(seconds=duration),
        targets=[
            TargetResult(
                target=target,
                ok=ok,
                size=123 if ok else None,
                key=f"{job}/{db}/x" if ok else None,
                error=None if ok else (error or ErrorCategory.DUMP_FAILED),
            )
        ],
    )


def keys(snap: StatusSnapshot) -> list[tuple[str, str, str]]:
    return [(e.job, e.database, e.target) for e in snap.entries]


async def test_unknown_while_rebuilding(cache: Cache) -> None:
    state = StateService(cache, [make_job(name="j", targets=("nas",))], TZ, clock=fixed_clock())
    state.rebuilding = True
    await state.load()
    snap = state.snapshot(FIXED_NOW)
    assert snap.rebuilding is True
    assert [e.status for e in snap.entries] == [Status.UNKNOWN]
    assert snap.counts()[Status.UNKNOWN] == 1


async def test_never_succeeded_is_overdue(cache: Cache) -> None:  # Review Focus 1
    state = StateService(
        cache,
        [make_job(name="j", targets=("nas",))],
        TZ,
        clock=fixed_clock(),
        started_at=GRACE_OVER,
    )
    state.rebuilding = False
    await state.load()
    snap = state.snapshot(FIXED_NOW)
    [entry] = snap.entries
    assert (entry.job, entry.database, entry.target) == ("j", "shop", "nas")
    assert entry.status == Status.OVERDUE
    assert entry.last_success_at is None
    assert entry.expected_interval == DAY
    assert entry.next_run > FIXED_NOW
    assert snap.counts() == {
        Status.OK: 0,
        Status.OVERDUE: 1,
        Status.FAILED: 0,
        Status.UNKNOWN: 0,
    }


async def test_record_updates_snapshot_and_notifies(cache: Cache) -> None:
    state = StateService(cache, [make_job(name="j", targets=("nas",))], TZ, clock=fixed_clock())
    seen: list[DatabaseResult] = []
    state.subscribe(seen.append)
    await state.load()
    res = result("j", "shop", "nas")
    await state.record(res)
    assert seen == [res]
    [entry] = state.snapshot(FIXED_NOW).entries
    assert entry.status == Status.OK
    assert entry.last_success_at == FIXED_NOW - timedelta(hours=1)
    assert entry.size == 123
    assert state.last_durations()[("j", "shop")] == 30.0

    await state.record(result("j", "shop", "nas", ok=False, ago=timedelta(minutes=5)))
    [entry] = state.snapshot(FIXED_NOW).entries
    assert entry.status == Status.FAILED
    assert entry.error == "dump_failed"
    assert entry.last_success_at == FIXED_NOW - timedelta(hours=1)
    assert len(await state.history("j")) == 2


async def test_discovery_failure_marks_wildcard_job_failed(cache: Cache) -> None:
    job = make_job(name="w", databases="*", targets=("nas", "s3"))
    state = StateService(cache, [job], TZ, clock=fixed_clock(), started_at=GRACE_OVER)
    failures: list[tuple[str, ErrorCategory]] = []
    state.subscribe_job_failure(lambda j, e: failures.append((j, e)))
    await state.load()
    # no rows yet: "*" placeholders, overdue once not rebuilding
    snap = state.snapshot(FIXED_NOW)
    assert keys(snap) == [("w", "*", "nas"), ("w", "*", "s3")]
    assert {e.status for e in snap.entries} == {Status.OVERDUE}

    await state.record_job_failure("w", ErrorCategory.AUTH_FAILED, FIXED_NOW)
    assert failures == [("w", ErrorCategory.AUTH_FAILED)]
    snap = state.snapshot(FIXED_NOW)
    assert keys(snap) == [("w", "*", "nas"), ("w", "*", "s3")]
    for e in snap.entries:
        assert e.status == Status.FAILED
        assert e.error == "auth_failed"
        assert e.last_attempt_at == FIXED_NOW
    assert snap.job_failures == {"w": (FIXED_NOW, "auth_failed")}


async def test_job_failure_overrides_only_older_attempts(cache: Cache) -> None:
    job = make_job(name="w", databases="*", targets=("nas",))
    state = StateService(cache, [job], TZ, clock=fixed_clock())
    await state.record(result("w", "shop", "nas", ago=timedelta(hours=2)))
    failed_at = FIXED_NOW - timedelta(hours=1)
    await state.record_job_failure("w", ErrorCategory.CONNECTION_FAILED, failed_at)
    [entry] = state.snapshot(FIXED_NOW).entries  # rows exist: no placeholder
    assert entry.database == "shop"
    assert entry.status == Status.FAILED
    assert entry.error == "connection_failed"
    assert entry.last_success_at == FIXED_NOW - timedelta(hours=2)
    # a newer successful run wins over the older job failure
    await state.record(result("w", "shop", "nas", ago=timedelta(minutes=10)))
    [entry] = state.snapshot(FIXED_NOW).entries
    assert entry.status == Status.OK
    assert entry.error is None


async def test_job_failure_is_known_even_while_rebuilding(cache: Cache) -> None:
    state = StateService(cache, [make_job(name="w", databases="*", targets=("nas",))], TZ)
    state.rebuilding = True
    await state.record_job_failure("w", ErrorCategory.TIMEOUT, FIXED_NOW)
    [entry] = state.snapshot(FIXED_NOW).entries
    assert entry.status == Status.FAILED


async def test_removed_job_rows_hidden(cache: Cache) -> None:
    await cache.record_result(result("old", "shop", "nas"))
    await cache.record_result(result("j", "shop", "gone"))  # target no longer in job
    await cache.record_result(result("j", "dropped", "nas"))  # db no longer listed
    await cache.record_job_failure("old", "auth_failed", FIXED_NOW)
    state = StateService(cache, [make_job(name="j", targets=("nas",))], TZ, clock=fixed_clock())
    await state.load()
    snap = state.snapshot(FIXED_NOW)
    assert keys(snap) == [("j", "shop", "nas")]
    assert snap.job_failures == {}
    assert ("old", "shop") not in state.last_durations()


async def test_wildcard_rows_respect_excludes(cache: Cache) -> None:
    await cache.record_result(result("w", "mysql", "nas"))
    await cache.record_result(result("w", "tmp_x", "nas"))
    await cache.record_result(result("w", "shop", "nas"))
    job = make_job(name="w", databases="*", targets=("nas", "s3"))
    job = type(job)(**{**job.__dict__, "exclude": ("tmp_*",)})
    state = StateService(cache, [job], TZ, clock=fixed_clock())
    await state.load()
    # system db and excluded db hidden; s3 has no rows yet → "*" placeholder for s3
    assert keys(state.snapshot(FIXED_NOW)) == [("w", "*", "s3"), ("w", "shop", "nas")]


async def test_last_reconcile_loaded(cache: Cache) -> None:
    await cache.set_meta("last_reconcile", FIXED_NOW.isoformat())
    state = StateService(cache, [], TZ, clock=fixed_clock())
    await state.load()
    snap = state.snapshot(FIXED_NOW)
    assert snap.last_reconcile_at == FIXED_NOW
    assert snap.generated_at == FIXED_NOW
    assert snap.entries == []


# --- startup grace period (new jobs/targets don't alert before their first run) ---


async def test_new_entry_is_unknown_during_grace(cache: Cache) -> None:
    state = StateService(cache, [make_job(name="j", targets=("nas",))], TZ, clock=fixed_clock())
    await state.load()
    assert state.started_at == FIXED_NOW
    # just before 1.5 x interval (1 day) has passed since start: still in grace
    [entry] = state.snapshot(FIXED_NOW + timedelta(seconds=1.5 * DAY)).entries
    assert entry.status == Status.UNKNOWN and entry.last_success_at is None
    # afterwards: overdue (exported as 0)
    [entry] = state.snapshot(FIXED_NOW + timedelta(seconds=1.5 * DAY + 1)).entries
    assert entry.status == Status.OVERDUE


async def test_wildcard_placeholder_unknown_during_grace(cache: Cache) -> None:
    job = make_job(name="w", databases="*", targets=("nas",))
    state = StateService(cache, [job], TZ, clock=fixed_clock())
    await state.load()
    [entry] = state.snapshot(FIXED_NOW).entries
    assert (entry.database, entry.status) == ("*", Status.UNKNOWN)


@pytest.mark.parametrize("ok", [True, False])
async def test_attempt_ends_grace(cache: Cache, ok: bool) -> None:
    job = make_job(name="j", databases=("shop", "crm"), targets=("nas",))
    state = StateService(cache, [job], TZ, clock=fixed_clock())
    await state.record(result("j", "shop", "nas", ok=ok, ago=timedelta(minutes=-1)))
    snap = state.snapshot(FIXED_NOW + timedelta(minutes=2))
    by_db = {e.database: e.status for e in snap.entries}
    assert by_db == {"shop": Status.OK if ok else Status.FAILED, "crm": Status.UNKNOWN}


async def test_job_failure_alerts_during_grace(cache: Cache) -> None:
    job = make_job(name="w", databases="*", targets=("nas",))
    state = StateService(cache, [job], TZ, clock=fixed_clock())
    await state.record_job_failure("w", ErrorCategory.DISCOVERY_FAILED, FIXED_NOW)
    [entry] = state.snapshot(FIXED_NOW).entries
    assert entry.status == Status.FAILED
