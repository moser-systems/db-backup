from __future__ import annotations

import asyncio
import functools
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Literal
from zoneinfo import ZoneInfo

from db_backup.config import Job
from db_backup.runner import utcnow
from db_backup.schedule import next_run

logger = logging.getLogger(__name__)

_MAX_ADVANCE = 10
_ERROR_BACKOFF = 60.0

TriggerResult = Literal["started", "running", "unknown", "unavailable"]


class Scheduler:
    """One cron loop per job. No catch-up; overlapping triggers are skipped.

    All comparisons and sleep durations use UTC instants: aware datetimes sharing
    one ZoneInfo compare as wall-clock values (ignoring ``fold``), which is wrong
    across DST fall-back.
    """

    def __init__(
        self,
        jobs: list[Job],
        run: Callable[[Job], Awaitable[None]],
        *,
        tz: ZoneInfo,
        max_concurrent: int,
        on_skip: Callable[[str], None],
        clock: Callable[[], datetime] = utcnow,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._jobs = jobs
        self._run = run
        self._tz = tz
        self._max_concurrent = max_concurrent
        self._on_skip = on_skip
        self._clock = clock
        self._sleep = sleep
        self._semaphore: asyncio.Semaphore | None = None
        self._loops: list[asyncio.Task[None]] = []
        self._job_tasks: dict[str, asyncio.Task[None]] = {}
        self._next: dict[str, datetime] = {}
        self._started = False

    def start(self) -> None:
        if self._started:
            return
        self._started = True
        self._semaphore = asyncio.Semaphore(self._max_concurrent)
        self._loops = [
            asyncio.create_task(self._loop(job), name=f"scheduler:{job.name}") for job in self._jobs
        ]

    async def stop(self) -> None:
        tasks = [*self._loops, *self._job_tasks.values()]
        for t in tasks:
            t.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for res in results:
            if isinstance(res, Exception):
                logger.error("scheduler task failed during stop", exc_info=res)
        self._loops = []
        self._job_tasks.clear()
        self._next.clear()
        self._started = False

    def next_runs(self) -> dict[str, datetime]:
        return dict(self._next)

    def running(self) -> frozenset[str]:
        """Jobs with a spawned run task, including ones queued behind the semaphore.

        A second trigger of such a job is skipped.
        """
        return frozenset(self._job_tasks)

    def is_alive(self) -> bool:
        """Started and every job loop still running (trivially true with no jobs)."""
        return self._started and all(not t.done() for t in self._loops)

    def _compute_next(self, job: Job, now: datetime, last: datetime | None) -> datetime:
        """Next fire as a UTC instant strictly after ``now`` and ``last``."""
        floor = now if last is None else max(now, last)
        after = now
        nxt = next_run(job.schedule, after, self._tz).astimezone(UTC)
        for _ in range(_MAX_ADVANCE):
            if nxt > floor:
                return nxt
            after = max(after, nxt)
            nxt = next_run(job.schedule, after, self._tz).astimezone(UTC)
        return max(nxt, floor + timedelta(seconds=1))

    async def _loop(self, job: Job) -> None:
        last: datetime | None = None
        while True:
            try:
                now = self._clock().astimezone(UTC)
                nxt = self._compute_next(job, now, last)
                self._next[job.name] = nxt.astimezone(self._tz)
                await self._sleep((nxt - now).total_seconds())
                last = nxt
                if job.name in self._job_tasks:
                    logger.warning("job %s still running; skipping scheduled run", job.name)
                    self._on_skip(job.name)
                    continue
                self._spawn(job)
            except Exception:
                logger.exception("scheduler loop for job %s failed; retrying", job.name)
                await self._sleep(_ERROR_BACKOFF)

    def trigger(self, name: str) -> TriggerResult:
        """Run ``name`` now, outside its schedule, through the same path as a scheduled run.

        Shares the concurrency limit and the overlap rule: a job that is already running
        (or queued) is not started twice, and its next scheduled fire is skipped while the
        manual run is still going. The schedule itself is not shifted.
        """
        if not self._started:
            return "unavailable"
        job = next((j for j in self._jobs if j.name == name), None)
        if job is None:
            return "unknown"
        if name in self._job_tasks:
            return "running"
        self._spawn(job)
        return "started"

    def _spawn(self, job: Job) -> None:
        task = asyncio.create_task(self._run_job(job), name=f"job:{job.name}")
        self._job_tasks[job.name] = task
        task.add_done_callback(functools.partial(self._finished, job.name))

    def _finished(self, name: str, task: asyncio.Task[None]) -> None:
        if self._job_tasks.get(name) is task:
            del self._job_tasks[name]

    async def _run_job(self, job: Job) -> None:
        assert self._semaphore is not None
        try:
            async with self._semaphore:
                await self._run(job)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("job %s failed", job.name)
