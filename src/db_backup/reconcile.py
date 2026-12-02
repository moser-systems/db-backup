"""Storage scan → cache. Storage is the source of truth.

Invariants:
- ``scan_started_at`` is taken before any listing; the cache protects rows with a live
  attempt at/after it.
- Only keys parsing to a configured job whose targets include the scanned target count
  (``.partial`` and foreign objects never count).
- A target whose listing fails is logged and excluded: its rows are kept, never nulled.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from db_backup.cache import Cache, LatestBackup
from db_backup.config import Job
from db_backup.naming import parse_backup_key
from db_backup.runner import utcnow
from db_backup.state import LAST_RECONCILE_KEY, StateService
from db_backup.storage.base import Storage

if TYPE_CHECKING:
    from db_backup.history_store import HistoryImporter

logger = logging.getLogger(__name__)


async def reconcile(
    jobs: list[Job],
    storages: Mapping[str, Storage],
    cache: Cache,
    *,
    clock: Callable[[], datetime] = utcnow,
) -> set[str]:
    """Scan every target used by a job; return the set of successfully scanned targets."""
    scan_started_at = clock()
    jobs_by_target: dict[str, set[str]] = {}
    for job in jobs:
        for target in job.targets:
            jobs_by_target.setdefault(target, set()).add(job.name)

    scanned: set[str] = set()
    newest: dict[tuple[str, str, str], LatestBackup] = {}
    for target in sorted(jobs_by_target):
        storage = storages.get(target)
        if storage is None:
            logger.error("reconcile: no storage configured", extra={"target": target})
            continue
        try:
            objects = await storage.list()
        except Exception as e:
            # message may contain hosts/paths: logs only
            logger.warning("reconcile: listing failed: %s", e, extra={"target": target})
            continue
        scanned.add(target)
        for obj in objects:
            ref = parse_backup_key(obj.key)
            if ref is None or ref.job not in jobs_by_target[target]:
                continue
            key = (ref.job, ref.database, target)
            current = newest.get(key)
            if current is None or ref.timestamp > current.timestamp:
                newest[key] = LatestBackup(ref.job, ref.database, target, ref.timestamp, obj.size)

    await cache.apply_reconcile(list(newest.values()), scanned, scan_started_at)
    await cache.set_meta(LAST_RECONCILE_KEY, clock().isoformat())
    logger.info("reconcile done", extra={"scanned": len(scanned), "targets": len(jobs_by_target)})
    return scanned


class Reconciler:
    def __init__(
        self,
        jobs: list[Job],
        storages: Mapping[str, Storage],
        cache: Cache,
        state: StateService,
        interval: timedelta,
        *,
        clock: Callable[[], datetime] = utcnow,
        importer: HistoryImporter | None = None,
    ) -> None:
        self._importer = importer
        self._jobs = jobs
        self._storages = storages
        self._cache = cache
        self._state = state
        self._interval = interval
        self._clock = clock

    async def _run_once(self) -> None:
        try:
            await reconcile(self._jobs, self._storages, self._cache, clock=self._clock)
        except Exception:
            logger.exception("reconcile failed")

    async def _reload(self) -> None:
        try:
            await self._state.load()
        except Exception:
            logger.exception("state reload after reconcile failed")

    async def run_forever(self, *, initial: bool) -> None:
        if initial:
            self._state.rebuilding = True
            try:
                await self._run_once()
                if self._importer is not None:
                    await self._importer.run()  # logs its own failures
                # Reload *before* clearing the flag so no scrape sees the pre-scan
                # view as "known" (would export 0 → false alarm).
                await self._reload()
            finally:
                # Even if the scan failed: an indefinitely "unknown" state would hide
                # missing backups; known-but-empty alerts instead.
                self._state.rebuilding = False
        while True:
            await asyncio.sleep(self._interval.total_seconds())
            await self._run_once()
            await self._reload()
