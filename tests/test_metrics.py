from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from prometheus_client import generate_latest
from prometheus_client.utils import floatToGoString as go

from db_backup.cache import Cache
from db_backup.config import Job
from db_backup.metrics import Metrics
from db_backup.state import StateService
from db_backup.status import ErrorCategory
from tests.fakes import FIXED_NOW, GRACE_OVER, fixed_clock, make_job
from tests.test_state import result

TZ = ZoneInfo("Europe/Zurich")


@pytest.fixture
async def cache(tmp_path: Path) -> AsyncIterator[Cache]:
    c, _ = await Cache.open(tmp_path / "state.sqlite", 10)
    yield c
    await c.close()


async def make(cache: Cache, *jobs_: Job) -> tuple[StateService, Metrics]:
    jobs = list(jobs_) or [make_job(name="j", targets=("nas",))]
    state = StateService(cache, jobs, TZ, clock=fixed_clock(), started_at=GRACE_OVER)
    await state.load()
    return state, Metrics(state, "1.2.3")


def scrape(metrics: Metrics) -> str:
    return generate_latest(metrics.registry).decode()


async def test_unknown_while_rebuilding_and_not_exported(cache: Cache) -> None:
    state, metrics = await make(cache)
    state.rebuilding = True
    text = scrape(metrics)
    assert "dbbackup_last_success_timestamp_seconds{" not in text
    assert "dbbackup_last_status{" not in text
    assert "dbbackup_cache_rebuilding 1.0" in text


async def test_never_succeeded_exports_zero_and_overdue(cache: Cache) -> None:  # Review Focus 1
    state, metrics = await make(cache)
    state.rebuilding = False  # explicit db job, no runs
    text = scrape(metrics)
    assert (
        'dbbackup_last_success_timestamp_seconds{database="shop",job="j",target="nas"} 0.0' in text
    )
    assert "dbbackup_cache_rebuilding 0.0" in text
    snapshot = state.snapshot(FIXED_NOW)
    assert snapshot.entries[0].status == "overdue"


async def test_wildcard_discovery_failure_exports_zero_and_failed(cache: Cache) -> None:
    state, metrics = await make(cache, make_job(name="w", databases="*", targets=("nas",)))
    await state.record_job_failure("w", ErrorCategory.DISCOVERY_FAILED, FIXED_NOW)
    text = scrape(metrics)
    assert 'dbbackup_last_success_timestamp_seconds{database="*",job="w",target="nas"} 0.0' in text
    assert 'dbbackup_last_status{database="*",job="w",target="nas"} 0.0' in text
    assert 'dbbackup_runs_total{job="w",status="failed"} 1.0' in text


async def test_gauges_after_runs(cache: Cache) -> None:
    state, metrics = await make(cache)
    await state.record(result("j", "shop", "nas", ago=timedelta(hours=1), duration=42))
    text = scrape(metrics)
    ts = go((FIXED_NOW - timedelta(hours=1)).timestamp())
    lbl = '{database="shop",job="j",target="nas"}'
    assert f"dbbackup_last_success_timestamp_seconds{lbl} {ts}" in text
    assert f"dbbackup_last_attempt_timestamp_seconds{lbl} {ts}" in text
    assert f"dbbackup_last_status{lbl} 1.0" in text
    assert f"dbbackup_last_size_bytes{lbl} 123.0" in text
    assert 'dbbackup_last_duration_seconds{database="shop",job="j"} 42.0' in text
    assert 'dbbackup_expected_interval_seconds{job="j"} 86400.0' in text
    assert 'dbbackup_job_info{job="j",schedule="0 2 * * *",server="db1"} 1.0' in text
    assert 'dbbackup_build_info{version="1.2.3"} 1.0' in text
    assert 'dbbackup_runs_total{job="j",status="ok"} 1.0' in text
    assert 'dbbackup_runs_total{job="j",status="failed"} 0.0' in text

    await state.record(result("j", "shop", "nas", ok=False, ago=timedelta(minutes=1)))
    text = scrape(metrics)
    assert f"dbbackup_last_status{lbl} 0.0" in text
    assert f"dbbackup_last_success_timestamp_seconds{lbl} {ts}" in text
    assert 'dbbackup_runs_total{job="j",status="failed"} 1.0' in text


async def test_skipped_and_inc_run(cache: Cache) -> None:
    _, metrics = await make(cache)
    metrics.inc_skipped("j")
    metrics.inc_run("j", ok=False)
    text = scrape(metrics)
    assert 'dbbackup_skipped_runs_total{job="j"} 1.0' in text
    assert 'dbbackup_runs_total{job="j",status="failed"} 1.0' in text


async def test_removed_job_not_in_metrics(cache: Cache) -> None:
    await cache.record_result(result("old", "shop", "nas"))
    _, metrics = await make(cache)
    text = scrape(metrics)
    assert 'job="old"' not in text


async def test_last_reconcile_exported(cache: Cache) -> None:
    await cache.set_meta("last_reconcile", FIXED_NOW.isoformat())
    _, metrics = await make(cache)
    text = scrape(metrics)
    assert f"dbbackup_last_reconcile_timestamp_seconds {go(FIXED_NOW.timestamp())}" in text


async def test_no_secrets_or_hosts_in_metrics(cache: Cache) -> None:
    state, metrics = await make(cache)
    await state.record(result("j", "shop", "nas", ok=False, error=ErrorCategory.AUTH_FAILED))
    text = scrape(metrics)
    for needle in ("db.example", "bk", "pw", "auth_failed"):
        assert needle not in text


async def test_instances_have_separate_registries(cache: Cache) -> None:
    _, m1 = await make(cache)
    _, m2 = await make(cache)
    m1.inc_skipped("j")
    assert 'dbbackup_skipped_runs_total{job="j"} 0.0' in scrape(m2)


async def test_new_entry_not_exported_during_grace(cache: Cache) -> None:
    state = StateService(cache, [make_job(name="j", targets=("nas",))], TZ, clock=fixed_clock())
    await state.load()
    text = generate_latest(Metrics(state, "1.0").registry).decode()
    assert "dbbackup_last_success_timestamp_seconds{" not in text
