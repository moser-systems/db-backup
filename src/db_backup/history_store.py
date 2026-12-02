"""Per-target ``<job>/<database>/history.json`` written after each backup run.

The file survives cache loss (Task 9 imports it). Rules:
- The existing file is read from the store, never replaced by cache content.
- A missing file is seeded from the cache (which already holds the current run).
- A broken or unknown-version file is never overwritten.
- Only ``ErrorCategory`` values are stored; storage exception text never reaches
  ERROR/INFO logs (it may contain hosts or paths).
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from db_backup.cache import Cache, RunRow
from db_backup.config import Job
from db_backup.runner import DatabaseResult, TargetResult, utcnow
from db_backup.state import LAST_HISTORY_IMPORT_KEY, StateService
from db_backup.status import ErrorCategory
from db_backup.storage import Storage, StorageError, StorageNotFound, read_bytes
from db_backup.storage.base import Writer

logger = logging.getLogger(__name__)

HISTORY_FORMAT = "db-backup/history"
HISTORY_VERSION = 1
HISTORY_TIMEOUT = 30.0  # seconds per target
ABORT_TIMEOUT = 5.0
_VALID_ERRORS = frozenset(e.value for e in ErrorCategory)


class HistoryFileError(Exception):
    """The history file is of a foreign format, an unknown version or not valid JSON."""


class _ReadFailed(StorageError):
    """Reading the existing history file failed (not "missing")."""


@dataclass(frozen=True)
class HistoryRun:
    started_at: datetime
    finished_at: datetime
    ok: bool
    size: int | None
    error: str | None


def history_key(job: str, database: str) -> str:
    return f"{job}/{database}/history.json"


def _parse_ts(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("timestamp not a string")
    ts = datetime.fromisoformat(value)
    if ts.tzinfo is None:
        raise ValueError("naive timestamp")
    return ts.astimezone(UTC)


def _parse_run(entry: object) -> HistoryRun:
    if not isinstance(entry, dict):
        raise ValueError("entry not an object")
    ok, size, error = entry.get("ok"), entry.get("size"), entry.get("error")
    if not isinstance(ok, bool):
        raise ValueError("ok")
    if size is not None and (not isinstance(size, int) or isinstance(size, bool) or size < 0):
        raise ValueError("size")
    if error is not None and (not isinstance(error, str) or error not in _VALID_ERRORS):
        raise ValueError("error")
    return HistoryRun(
        _parse_ts(entry.get("started_at")), _parse_ts(entry.get("finished_at")), ok, size, error
    )


def parse_history(data: bytes) -> tuple[list[HistoryRun], int]:
    """Return ``(valid runs, skipped entry count)``; raise for an unusable file."""
    try:
        doc = json.loads(data)
    except ValueError as e:  # includes UnicodeDecodeError
        raise HistoryFileError("invalid JSON") from e
    if not isinstance(doc, dict) or doc.get("format") != HISTORY_FORMAT:
        raise HistoryFileError("wrong format")
    version = doc.get("version")
    if isinstance(version, bool) or version != HISTORY_VERSION:
        raise HistoryFileError("unknown version")
    raw = doc.get("runs")
    if not isinstance(raw, list):
        raise HistoryFileError("runs is not a list")
    runs: list[HistoryRun] = []
    skipped = 0
    for entry in raw:
        try:
            runs.append(_parse_run(entry))
        except ValueError, TypeError:
            skipped += 1
    return runs, skipped


def render_history(
    job: str, database: str, target: str, runs: list[HistoryRun], keep: int
) -> bytes:
    by_start: dict[datetime, HistoryRun] = {}
    for run in runs:
        by_start[run.started_at.astimezone(UTC)] = run  # later in list wins
    ordered = sorted(by_start.items(), key=lambda kv: kv[0], reverse=True)[:keep]
    doc: dict[str, Any] = {
        "format": HISTORY_FORMAT,
        "version": HISTORY_VERSION,
        "job": job,
        "database": database,
        "target": target,
        "runs": [
            {
                "started_at": started.isoformat(),
                "finished_at": r.finished_at.astimezone(UTC).isoformat(),
                "ok": r.ok,
                "size": r.size,
                "error": r.error,
            }
            for started, r in ordered
        ],
    }
    return (json.dumps(doc, indent=2, sort_keys=False) + "\n").encode("utf-8")


def _from_row(row: RunRow) -> HistoryRun:
    return HistoryRun(row.started_at, row.finished_at, row.ok, row.size, row.error)


def _current_run(result: DatabaseResult, tr: TargetResult) -> HistoryRun:
    return HistoryRun(
        result.started_at,
        result.finished_at,
        tr.ok,
        tr.size if tr.ok else None,
        tr.error.value if tr.error is not None else None,
    )


async def _bounded_abort(writer: Writer) -> None:
    try:
        await asyncio.wait_for(writer.abort(), ABORT_TIMEOUT)
    except Exception:
        logger.debug("history writer abort failed", exc_info=True)


async def write_history(
    storage: Storage, cache: Cache, result: DatabaseResult, target: str, keep: int
) -> None:
    """Merge this run into the store's history file. Raises; callers log."""
    tr = next(t for t in result.targets if t.target == target)
    key = history_key(result.job, result.database)
    try:
        try:
            raw = await read_bytes(storage, key)
        except StorageNotFound:
            raise
        except StorageError as e:
            raise _ReadFailed("history read failed") from e
        existing, skipped = parse_history(raw)
        if skipped:
            # Rewriting would silently delete these entries (e.g. after a rollback).
            raise HistoryFileError(f"{skipped} invalid entries")
    except StorageNotFound:
        rows = await cache.runs_for(result.job, result.database, target, keep)
        existing = [_from_row(r) for r in rows]
    runs = [*existing, _current_run(result, tr)]
    data = render_history(result.job, result.database, target, runs, keep)
    writer = await storage.open_writer(key)
    try:
        await writer.write(data)
        await writer.commit()
    except BaseException:
        await asyncio.shield(_bounded_abort(writer))
        raise


async def _write_one(
    storage: Storage, cache: Cache, result: DatabaseResult, target: str, keep: int
) -> None:
    log = {"job": result.job, "database": result.database, "target": target}
    try:
        async with asyncio.timeout(HISTORY_TIMEOUT):
            await write_history(storage, cache, result, target, keep)
    except TimeoutError:
        logger.error("history write failed: timeout", extra=log)
    except HistoryFileError as e:
        logger.error("history write failed: broken history file", extra=log)
        logger.debug("history file rejected: %s", e, extra=log)
    except _ReadFailed as e:
        logger.error("history write failed: history read failed", extra=log)
        logger.debug("history read error detail: %r", e.__cause__, extra=log)
    except Exception as e:
        logger.error("history write failed: store write failed", extra=log)
        logger.debug("history write error detail: %r", e, extra=log)


async def write_result_history(
    result: DatabaseResult,
    storages: Mapping[str, Storage],
    cache: Cache,
    keep: int,
) -> None:
    """Best-effort history write for every target of ``result``; never raises."""
    jobs = [
        _write_one(storages[t.target], cache, result, t.target, keep)
        for t in result.targets
        if t.target in storages
    ]
    try:
        await asyncio.gather(*jobs)
    except Exception:
        logger.error("history write failed", extra={"job": result.job, "database": result.database})


@dataclass
class ImportResult:
    imported: int
    skipped_targets: list[str]
    skipped_files: int


async def _import_target(
    job: Job, target: str, storage: Storage, cache: Cache, result: ImportResult
) -> None:
    """Import all history files of ``job`` on ``target``; raises on listing failure/timeout."""
    async with asyncio.timeout(HISTORY_TIMEOUT):
        objects = await storage.list(f"{job.name}/")
        keys = sorted(o.key for o in objects)
        for key in keys:
            parts = key.split("/")
            if len(parts) != 3 or parts[0] != job.name or parts[2] != "history.json":
                continue
            database = parts[1]
            log = {"job": job.name, "target": target, "database": database}
            try:
                runs, bad_entries = parse_history(await read_bytes(storage, key))
            except TimeoutError:
                raise
            except Exception:
                logger.warning("history import: file unreadable", extra=log)
                result.skipped_files += 1
                continue
            if bad_entries:
                logger.warning("history import: %d invalid entries skipped", bad_entries, extra=log)
            result.imported += await cache.import_runs(job.name, database, target, runs)


async def import_history(
    jobs: list[Job], storages: Mapping[str, Storage], cache: Cache
) -> ImportResult:
    """Read every ``<job>/<db>/history.json`` of every job target into the cache."""
    result = ImportResult(0, [], 0)
    skipped: set[str] = set()
    for job in jobs:
        for target in job.targets:
            storage = storages.get(target)
            if storage is None:
                skipped.add(target)
                continue
            try:
                await _import_target(job, target, storage, cache, result)
            except Exception as e:
                # TimeoutError is an Exception; storage text stays out of the log.
                logger.warning(
                    "history import: target skipped", extra={"job": job.name, "target": target}
                )
                logger.debug("history import error detail: %r", e, extra={"target": target})
                skipped.add(target)
    result.skipped_targets = sorted(skipped)
    logger.info(
        "history import done",
        extra={
            "imported": result.imported,
            "skipped_targets": len(result.skipped_targets),
            "skipped_files": result.skipped_files,
        },
    )
    return result


class HistoryImporter:
    """Single-flight import of store history into the cache."""

    def __init__(
        self,
        jobs: list[Job],
        storages: Mapping[str, Storage],
        cache: Cache,
        state: StateService,
        *,
        clock: Callable[[], datetime] = utcnow,
    ) -> None:
        self._jobs = jobs
        self._storages = storages
        self._cache = cache
        self._state = state
        self._clock = clock
        self._task: asyncio.Task[ImportResult | None] | None = None
        self.running = False

    async def run(self) -> ImportResult | None:
        if self.running:
            return None
        self.running = True
        try:
            result = await import_history(self._jobs, self._storages, self._cache)
            await self._cache.set_meta(LAST_HISTORY_IMPORT_KEY, self._clock().isoformat())
            await self._state.load()
            return result
        except Exception:
            logger.exception("history import failed")
            return None
        finally:
            self.running = False

    def start(self) -> bool:
        if self.running or (self._task is not None and not self._task.done()):
            return False
        self._task = asyncio.create_task(self.run(), name="history-import")
        return True
