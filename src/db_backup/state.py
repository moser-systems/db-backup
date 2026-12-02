"""StateService: records run results into the cache and derives the status view.

Invariants:
- A configured Job×DB×Target is never silently absent: explicit databases and, for
  ``"*"`` jobs, a ``"*"`` placeholder per target without rows always yield an entry.
- ``unknown`` only while nothing is known about the entry (no success, no attempt, no
  applicable job failure) and either a cache rebuild runs or the service is still in
  its startup grace period (``1.5 ×`` the job's expected interval since start), so a
  new job/target does not alert before its first scheduled run. Failures always count.
- A job-level failure (e.g. discovery) newer than an entry's last attempt marks it ``failed``.
- Only error categories are exposed, never raw error text.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from zoneinfo import ZoneInfo

from db_backup.cache import Cache, RunRow, StateRow
from db_backup.config import Job
from db_backup.dumpers.base import select_databases
from db_backup.runner import DatabaseResult, ResultRecorder, utcnow
from db_backup.schedule import expected_interval, next_run
from db_backup.status import OVERDUE_FACTOR, ErrorCategory, Status, classify

logger = logging.getLogger(__name__)

WILDCARD = "*"
LAST_RECONCILE_KEY = "last_reconcile"
LAST_HISTORY_IMPORT_KEY = "last_history_import"


@dataclass
class StatusEntry:
    job: str
    database: str
    target: str
    status: Status
    last_success_at: datetime | None
    last_attempt_at: datetime | None
    size: int | None
    error: str | None
    next_run: datetime
    expected_interval: float


@dataclass
class StatusSnapshot:
    generated_at: datetime
    rebuilding: bool
    last_reconcile_at: datetime | None
    entries: list[StatusEntry]
    job_failures: dict[str, tuple[datetime, str]]

    def counts(self) -> dict[Status, int]:
        out = dict.fromkeys(Status, 0)
        for e in self.entries:
            out[e.status] += 1
        return out


@dataclass(frozen=True)
class _View:
    """Immutable in-memory copy of the cache; swapped atomically by ``load()``."""

    rows: list[StateRow] = field(default_factory=list)
    job_failures: dict[str, tuple[datetime, str]] = field(default_factory=dict)
    durations: dict[tuple[str, str], float] = field(default_factory=dict)
    last_reconcile_at: datetime | None = None
    last_history_import: datetime | None = None


class StateService(ResultRecorder):
    """Implements ``ResultRecorder``; ``snapshot()`` is synchronous and cheap.

    ``expected_interval`` is computed once per job at construction (config is not
    hot-reloaded; the max gap over the next fire times is conservative enough).
    """

    def __init__(
        self,
        cache: Cache,
        jobs: list[Job],
        tz: ZoneInfo,
        *,
        clock: Callable[[], datetime] = utcnow,
        started_at: datetime | None = None,
    ) -> None:
        self._cache = cache
        self._jobs = {j.name: j for j in jobs}
        self._tz = tz
        self.clock = clock
        self.rebuilding = False
        self._view = _View()
        self._load_lock = asyncio.Lock()
        self._subscribers: list[Callable[[DatabaseResult], None]] = []
        self._failure_subscribers: list[Callable[[str, ErrorCategory], None]] = []
        now = clock()
        self.started_at = started_at if started_at is not None else now
        self._intervals = {j.name: expected_interval(j.schedule, tz, now) for j in jobs}

    @property
    def jobs(self) -> list[Job]:
        return list(self._jobs.values())

    @property
    def last_history_import(self) -> datetime | None:
        return self._view.last_history_import

    def expected_interval(self, job: str) -> float:
        return self._intervals[job]

    def subscribe(self, cb: Callable[[DatabaseResult], None]) -> None:
        self._subscribers.append(cb)

    def subscribe_job_failure(self, cb: Callable[[str, ErrorCategory], None]) -> None:
        self._failure_subscribers.append(cb)

    async def load(self) -> None:
        # Serialized so an older read can never overwrite a newer one.
        async with self._load_lock:
            rows = await self._cache.states()
            failures = await self._cache.job_failures()
            durations = await self._cache.latest_durations()
            raw = await self._cache.get_meta(LAST_RECONCILE_KEY)
            last = datetime.fromisoformat(raw) if raw else None
            raw_import = await self._cache.get_meta(LAST_HISTORY_IMPORT_KEY)
            last_import = datetime.fromisoformat(raw_import) if raw_import else None
            self._view = _View(rows, failures, durations, last, last_import)

    async def record(self, result: DatabaseResult) -> None:
        await self._cache.record_result(result)
        await self.load()
        for cb in self._subscribers:
            try:
                cb(result)
            except Exception:
                logger.exception("result subscriber failed", extra={"job": result.job})

    async def record_job_failure(self, job: str, error: ErrorCategory, at: datetime) -> None:
        await self._cache.record_job_failure(job, str(error), at)
        await self.load()
        for cb in self._failure_subscribers:
            try:
                cb(job, error)
            except Exception:
                logger.exception("job failure subscriber failed", extra={"job": job})

    async def history(self, job: str, limit: int = 50) -> list[RunRow]:
        return await self._cache.history(job, limit)

    def last_durations(self) -> dict[tuple[str, str], float]:
        """Duration of the latest run per configured (job, database)."""
        return {k: v for k, v in self._view.durations.items() if k[0] in self._jobs}

    def _visible_rows(self, job: Job, rows: list[StateRow]) -> list[StateRow]:
        rows = [r for r in rows if r.target in job.targets]
        if job.databases == WILDCARD:
            allowed = set(select_databases([r.database for r in rows], WILDCARD, job.exclude))
        else:
            allowed = set(select_databases([], job.databases, job.exclude))
        return [r for r in rows if r.database in allowed]

    def _keys(self, job: Job, rows: list[StateRow]) -> list[tuple[str, str]]:
        """(database, target) pairs shown for ``job``."""
        keys = {(r.database, r.target) for r in rows}
        if job.databases == WILDCARD:
            with_rows = {r.target for r in rows}
            keys |= {(WILDCARD, t) for t in job.targets if t not in with_rows}
        else:
            databases = select_databases([], job.databases, job.exclude)
            keys |= {(db, t) for db in databases for t in job.targets}
        return sorted(keys)

    def snapshot(self, now: datetime) -> StatusSnapshot:
        view = self._view
        rebuilding = self.rebuilding
        by_job: dict[str, list[StateRow]] = {}
        for r in view.rows:
            by_job.setdefault(r.job, []).append(r)
        failures = {k: v for k, v in view.job_failures.items() if k in self._jobs}

        entries: list[StatusEntry] = []
        for job in sorted(self._jobs.values(), key=lambda j: j.name):
            rows = self._visible_rows(job, by_job.get(job.name, []))
            row_map = {(r.database, r.target): r for r in rows}
            nxt = next_run(job.schedule, now, self._tz)
            interval = self._intervals[job.name]
            failure = failures.get(job.name)
            in_grace = (now - self.started_at).total_seconds() <= OVERDUE_FACTOR * interval
            for database, target in self._keys(job, rows):
                row = row_map.get((database, target))
                last_success = row.last_success_at if row else None
                last_attempt = row.last_attempt_at if row else None
                last_ok = row.last_ok if row else None
                error = row.last_error if row else None
                seen = last_attempt is not None or last_success is not None
                known = seen or not (rebuilding or in_grace)
                if failure is not None and (last_attempt is None or failure[0] > last_attempt):
                    last_attempt, last_ok, error, known = failure[0], False, failure[1], True
                status = classify(
                    last_success=last_success,
                    last_ok=last_ok,
                    expected_interval=interval,
                    now=now,
                    known=known,
                )
                entries.append(
                    StatusEntry(
                        job=job.name,
                        database=database,
                        target=target,
                        status=status,
                        last_success_at=last_success,
                        last_attempt_at=last_attempt,
                        size=row.last_size if row else None,
                        error=error,
                        next_run=nxt,
                        expected_interval=interval,
                    )
                )
        return StatusSnapshot(
            generated_at=now,
            rebuilding=rebuilding,
            last_reconcile_at=view.last_reconcile_at,
            entries=entries,
            job_failures=failures,
        )
