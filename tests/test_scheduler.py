from __future__ import annotations

import asyncio
from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from db_backup.config import Job
from db_backup.scheduler import Scheduler

ZURICH = ZoneInfo("Europe/Zurich")
MAX_ITER = 2000


class FakeTime:
    def __init__(self, start: datetime) -> None:
        self.now = start
        self.sleeps: list[float] = []

    def clock(self) -> datetime:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        if len(self.sleeps) > MAX_ITER:
            raise AssertionError("scheduler is spinning")
        self.now += timedelta(seconds=seconds)
        await asyncio.sleep(0)


def mkjob(name: str, schedule: str = "* * * * *") -> Job:
    return Job(
        name=name,
        server_name="s",
        server=None,  # type: ignore[arg-type]
        databases="*",
        exclude=(),
        schedule=schedule,
        targets=("t",),
        retention=None,  # type: ignore[arg-type]
        compression="none",
        timeout=timedelta(hours=1),
    )


async def settle(n: int = 20) -> None:
    for _ in range(n):
        await asyncio.sleep(0)


async def test_runs_at_cron_times() -> None:
    ft = FakeTime(datetime(2026, 12, 1, 0, 0, 30, tzinfo=UTC))
    runs: list[datetime] = []

    async def run(job: Job) -> None:
        runs.append(ft.now)

    s = Scheduler(
        [mkjob("j")],
        run,
        tz=ZoneInfo("UTC"),
        max_concurrent=2,
        on_skip=lambda n: None,
        clock=ft.clock,
        sleep=ft.sleep,
    )
    s.start()
    assert s.is_alive()
    await settle(30)
    await s.stop()
    assert len(runs) >= 3
    assert all(r.second == 0 for r in runs)
    assert not s.is_alive()


async def test_next_runs_reports_waiting_fire() -> None:
    ft = FakeTime(datetime(2026, 12, 1, 12, 0, tzinfo=UTC))

    async def blocked_sleep(seconds: float) -> None:
        await asyncio.Event().wait()

    async def run(job: Job) -> None:
        pass

    s = Scheduler(
        [mkjob("j", "0 2 * * *")],
        run,
        tz=ZURICH,
        max_concurrent=1,
        on_skip=lambda n: None,
        clock=ft.clock,
        sleep=blocked_sleep,
    )
    assert not s.is_alive()
    s.start()
    await settle()
    nr = s.next_runs()["j"]
    assert nr == datetime(2026, 12, 2, 2, 0, tzinfo=ZURICH)
    assert nr.tzinfo is not None
    await s.stop()


async def test_skips_while_running() -> None:
    ft = FakeTime(datetime(2026, 12, 1, 0, 0, 30, tzinfo=UTC))
    gate = asyncio.Event()
    started = 0
    skipped: list[str] = []

    async def run(job: Job) -> None:
        nonlocal started
        started += 1
        await gate.wait()

    s = Scheduler(
        [mkjob("j")],
        run,
        tz=ZoneInfo("UTC"),
        max_concurrent=2,
        on_skip=skipped.append,
        clock=ft.clock,
        sleep=ft.sleep,
    )
    s.start()
    await settle(30)
    assert started == 1
    assert skipped and set(skipped) == {"j"}
    assert s.running() == frozenset({"j"})
    gate.set()
    await settle()
    await s.stop()
    assert started >= 2  # a new run was accepted once the first finished
    assert s.running() == frozenset()


async def test_concurrency_limit() -> None:
    ft = FakeTime(datetime(2026, 12, 1, 0, 0, 30, tzinfo=UTC))
    gate = asyncio.Event()
    in_flight = 0
    peak = 0

    async def run(job: Job) -> None:
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        try:
            await gate.wait()
        finally:
            in_flight -= 1

    jobs = [mkjob(f"j{i}") for i in range(3)]
    s = Scheduler(
        jobs,
        run,
        tz=ZoneInfo("UTC"),
        max_concurrent=2,
        on_skip=lambda n: None,
        clock=ft.clock,
        sleep=ft.sleep,
    )
    s.start()
    await settle(40)
    assert peak == 2
    gate.set()
    await settle()
    await s.stop()


async def test_run_exception_keeps_loop_alive(caplog: Any) -> None:
    ft = FakeTime(datetime(2026, 12, 1, 0, 0, 30, tzinfo=UTC))
    calls = 0

    async def run(job: Job) -> None:
        nonlocal calls
        calls += 1
        raise RuntimeError("boom")

    s = Scheduler(
        [mkjob("j")],
        run,
        tz=ZoneInfo("UTC"),
        max_concurrent=1,
        on_skip=lambda n: None,
        clock=ft.clock,
        sleep=ft.sleep,
    )
    with caplog.at_level("ERROR"):
        s.start()
        await settle(40)
        assert s.is_alive()
        await s.stop()
    assert calls >= 2
    assert "boom" in caplog.text


async def test_stop_cancels_running() -> None:
    ft = FakeTime(datetime(2026, 12, 1, 0, 0, 30, tzinfo=UTC))
    cancelled = asyncio.Event()
    started = asyncio.Event()

    async def run(job: Job) -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    s = Scheduler(
        [mkjob("j")],
        run,
        tz=ZoneInfo("UTC"),
        max_concurrent=1,
        on_skip=lambda n: None,
        clock=ft.clock,
        sleep=ft.sleep,
    )
    s.start()
    await settle(20)
    assert started.is_set()
    await s.stop()
    assert cancelled.is_set()
    assert s.running() == frozenset()
    assert not s.is_alive()


async def _simulate(schedule: str, start: datetime, hours: int) -> tuple[FakeTime, list[datetime]]:
    ft = FakeTime(start)
    runs: list[datetime] = []

    async def run(job: Job) -> None:
        runs.append(ft.now)

    s = Scheduler(
        [mkjob("j", schedule)],
        run,
        tz=ZURICH,
        max_concurrent=1,
        on_skip=lambda n: None,
        clock=ft.clock,
        sleep=ft.sleep,
    )
    s.start()
    end = start + timedelta(hours=hours)
    for _ in range(MAX_ITER):
        if ft.now >= end:
            break
        await asyncio.sleep(0)
    await s.stop()
    assert ft.now >= end, "simulation did not progress"
    return ft, [r for r in runs if r <= end]


async def test_dst_fall_back_no_spin() -> None:
    start = datetime(2026, 10, 24, 12, 0, tzinfo=UTC)
    ft, runs = await _simulate("30 2 * * *", start, 48)
    assert all(x > 0 for x in ft.sleeps)
    assert len(ft.sleeps) < 20
    per_day = Counter(r.astimezone(ZURICH).date() for r in runs)
    assert per_day and max(per_day.values()) <= 2
    assert len(set(runs)) == len(runs)


async def test_dst_spring_forward_no_spin() -> None:
    start = datetime(2027, 3, 26, 12, 0, tzinfo=UTC)
    ft, runs = await _simulate("0 2 * * *", start, 48)
    assert all(x > 0 for x in ft.sleeps)
    assert len(ft.sleeps) < 20
    assert 1 <= len(runs) <= 2


async def test_on_skip_raising_keeps_loop_alive(caplog: Any) -> None:
    ft = FakeTime(datetime(2026, 12, 1, 0, 0, 30, tzinfo=UTC))
    gate = asyncio.Event()
    started = 0

    async def run(job: Job) -> None:
        nonlocal started
        started += 1
        await gate.wait()

    def bad_skip(name: str) -> None:
        raise RuntimeError("skipfail")

    s = Scheduler(
        [mkjob("j")],
        run,
        tz=ZoneInfo("UTC"),
        max_concurrent=1,
        on_skip=bad_skip,
        clock=ft.clock,
        sleep=ft.sleep,
    )
    with caplog.at_level("ERROR"):
        s.start()
        await settle(30)
        assert s.is_alive()
        gate.set()
        await settle(30)
        await s.stop()
    assert started >= 2
    assert "skipfail" in caplog.text


async def test_clock_raising_once_backs_off(caplog: Any) -> None:
    ft = FakeTime(datetime(2026, 12, 1, 0, 0, 30, tzinfo=UTC))
    calls = 0
    runs = 0

    def flaky_clock() -> datetime:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("clockfail")
        return ft.now

    async def run(job: Job) -> None:
        nonlocal runs
        runs += 1

    s = Scheduler(
        [mkjob("j")],
        run,
        tz=ZoneInfo("UTC"),
        max_concurrent=1,
        on_skip=lambda n: None,
        clock=flaky_clock,
        sleep=ft.sleep,
    )
    with caplog.at_level("ERROR"):
        s.start()
        await settle(30)
        assert s.is_alive()
        await s.stop()
    assert ft.sleeps[0] == 60.0
    assert runs >= 1
    assert "clockfail" in caplog.text


async def test_early_wake_runs_once_per_fire() -> None:
    ft = FakeTime(datetime(2026, 12, 1, 0, 0, 30, tzinfo=UTC))
    fires: list[datetime] = []
    n = 0

    async def early_sleep(seconds: float) -> None:
        nonlocal n
        n += 1
        await ft.sleep(seconds - (0.001 + (n % 100) * 0.001))

    async def run(job: Job) -> None:
        fires.append(ft.now)

    s = Scheduler(
        [mkjob("j")],
        run,
        tz=ZoneInfo("UTC"),
        max_concurrent=1,
        on_skip=lambda n: None,
        clock=ft.clock,
        sleep=early_sleep,
    )
    s.start()
    await settle(40)
    await s.stop()
    minutes = [f.replace(second=0, microsecond=0) for f in fires]
    assert len(minutes) >= 3
    assert len(set(minutes)) == len(minutes)


async def test_no_jobs_is_alive_after_start() -> None:
    async def run(job: Job) -> None:
        pass

    s = Scheduler([], run, tz=ZURICH, max_concurrent=1, on_skip=lambda n: None)
    assert not s.is_alive()
    s.start()
    assert s.is_alive()
    await s.stop()
    assert not s.is_alive()


def _manual_scheduler(
    run: Any, *, max_concurrent: int = 2, jobs: list[str] | None = None
) -> Scheduler:
    # A far-away schedule so only manual triggers run during the test.
    names = jobs or ["j"]
    return Scheduler(
        [mkjob(n, "0 0 1 1 *") for n in names],
        run,
        tz=ZURICH,
        max_concurrent=max_concurrent,
        on_skip=lambda name: None,
    )


async def test_trigger_runs_job_now() -> None:
    ran: list[str] = []

    async def run(job: Job) -> None:
        ran.append(job.name)

    s = _manual_scheduler(run)
    s.start()
    try:
        assert s.trigger("j") == "started"
        await settle()
        assert ran == ["j"]
        assert s.running() == frozenset()
    finally:
        await s.stop()


async def test_trigger_while_running_is_refused() -> None:
    gate = asyncio.Event()
    ran: list[str] = []

    async def run(job: Job) -> None:
        ran.append(job.name)
        await gate.wait()

    s = _manual_scheduler(run)
    s.start()
    try:
        assert s.trigger("j") == "started"
        await settle()
        assert s.running() == frozenset({"j"})
        assert s.trigger("j") == "running"
        gate.set()
        await settle()
        assert ran == ["j"]
    finally:
        await s.stop()


async def test_trigger_unknown_job() -> None:
    async def run(job: Job) -> None:
        pass

    s = _manual_scheduler(run)
    s.start()
    try:
        assert s.trigger("nope") == "unknown"
    finally:
        await s.stop()


async def test_trigger_respects_concurrency_limit() -> None:
    gate = asyncio.Event()
    active: list[str] = []
    peak = 0

    async def run(job: Job) -> None:
        nonlocal peak
        active.append(job.name)
        peak = max(peak, len(active))
        await gate.wait()
        active.remove(job.name)

    s = _manual_scheduler(run, max_concurrent=1, jobs=["a", "b"])
    s.start()
    try:
        assert s.trigger("a") == "started"
        assert s.trigger("b") == "started"
        await settle()
        assert peak == 1 and s.running() == frozenset({"a", "b"})  # b queued
        gate.set()
        await settle(50)
        assert peak == 1 and s.running() == frozenset()
    finally:
        await s.stop()


async def test_trigger_before_start_is_refused() -> None:
    async def run(job: Job) -> None:
        pass

    s = _manual_scheduler(run)
    assert s.trigger("j") == "unavailable"


async def test_stop_cancels_triggered_run() -> None:
    cancelled = asyncio.Event()

    async def run(job: Job) -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    s = _manual_scheduler(run)
    s.start()
    s.trigger("j")
    await settle()
    await s.stop()
    assert cancelled.is_set()
