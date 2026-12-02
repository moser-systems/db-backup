"""Backup runner: dump → compress → fan-out to targets, then retention.

Invariants:
- A target is ``ok`` only if the dump exited 0 *and* that target's writer committed.
- Anything else aborts the writer (no visible object) and records an ``ErrorCategory``.
- Retention runs only for targets that committed in this run. In ``run_job`` it runs
  after the result is recorded and outside the job deadline (bounded by
  ``RETENTION_TIMEOUT`` per database), so it can never turn a committed backup into
  ``timeout``.
- Raw stderr / storage error messages go to the log only, never into results.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal, Protocol, cast

from db_backup.compress import Compressor, make_compressor
from db_backup.config import Job
from db_backup.dumpers.base import (
    Dumper,
    DumpError,
    classify_stderr,
    is_valid_database_name,
    select_databases,
)
from db_backup.naming import backup_key, extension_for, parse_backup_key
from db_backup.status import ErrorCategory
from db_backup.storage.base import Storage, Writer

logger = logging.getLogger(__name__)

CHUNK_SIZE = 1024 * 1024
STDERR_TAIL = 64 * 1024
RETENTION_TIMEOUT = 300.0  # seconds per database (all its committed targets)


def utcnow() -> datetime:
    return datetime.now(UTC)


@dataclass
class TargetResult:
    target: str
    ok: bool
    size: int | None
    key: str | None
    error: ErrorCategory | None


@dataclass
class DatabaseResult:
    job: str
    database: str
    started_at: datetime
    finished_at: datetime
    targets: list[TargetResult]


class ResultRecorder(Protocol):
    async def record(self, result: DatabaseResult) -> None: ...

    async def record_job_failure(self, job: str, error: ErrorCategory, at: datetime) -> None: ...


class _TailBuffer:
    """Keeps only the last ``limit`` bytes written."""

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._buf = bytearray()

    def append(self, data: bytes) -> None:
        self._buf += data
        if len(self._buf) > self._limit:
            del self._buf[: len(self._buf) - self._limit]

    def text(self) -> str:
        return self._buf.decode(errors="replace")


async def _drain(stream: asyncio.StreamReader, tail: _TailBuffer) -> None:
    while chunk := await stream.read(CHUNK_SIZE):
        tail.append(chunk)


async def _abort(target: str, writer: Writer, log: dict[str, str]) -> None:
    try:
        await writer.abort()
    except Exception as e:
        logger.warning("abort failed: %s", e, extra=log | {"target": target})


async def _abort_all(writers: dict[str, Writer], log: dict[str, str]) -> None:
    live = dict(writers)
    writers.clear()
    if live:
        # Shielded so a second cancellation doesn't stop the cleanup halfway.
        await asyncio.shield(asyncio.gather(*(_abort(t, w, log) for t, w in live.items())))


async def _fan_out(
    data: bytes,
    writers: dict[str, Writer],
    errors: dict[str, ErrorCategory],
    log: dict[str, str],
) -> None:
    """Write ``data`` to all live writers; failed writers are aborted and dropped."""
    if not data or not writers:
        return
    items = list(writers.items())
    results = await asyncio.gather(*(w.write(data) for _, w in items), return_exceptions=True)
    for (target, writer), res in zip(items, results, strict=True):
        if res is None:
            continue
        if not isinstance(res, Exception):
            raise res
        logger.error("upload failed: %s", res, extra=log | {"target": target})
        del writers[target]
        errors[target] = ErrorCategory.UPLOAD_FAILED
        await _abort(target, writer, log)


async def _kill(proc: asyncio.subprocess.Process) -> None:
    if proc.returncode is None:
        try:
            proc.kill()
        except ProcessLookupError:
            pass
    await asyncio.shield(proc.wait())


async def _run_dump(
    argv: list[str],
    extra_env: dict[str, str],
    compressor: Compressor,
    writers: dict[str, Writer],
    errors: dict[str, ErrorCategory],
    log: dict[str, str],
) -> tuple[int, str] | None:
    """Stream the dump into all writers.

    Returns ``(returncode, stderr_tail)``, or ``None`` if every writer failed and the
    dump was killed early. Raises ``OSError`` if the process cannot be spawned. The
    process is always killed and reaped on any exception (including cancellation).
    """
    proc = await asyncio.create_subprocess_exec(
        *argv,
        env=os.environ | extra_env,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    assert proc.stdout is not None and proc.stderr is not None
    tail = _TailBuffer(STDERR_TAIL)
    drain = asyncio.create_task(_drain(proc.stderr, tail))
    try:
        while chunk := await proc.stdout.read(CHUNK_SIZE):
            await _fan_out(
                await asyncio.to_thread(compressor.compress, chunk), writers, errors, log
            )
            if not writers:
                logger.error("all targets failed; stopping dump", extra=log)
                await _kill(proc)
                return None
        await _fan_out(compressor.flush(), writers, errors, log)
        if not writers:
            await _kill(proc)
            return None
        rc = await proc.wait()
        await drain
        return rc, tail.text()
    except BaseException:
        await _kill(proc)
        raise
    finally:
        if not drain.done():
            drain.cancel()
            await asyncio.wait([drain])


async def backup_database(
    job: Job,
    database: str,
    dumper: Dumper,
    storages: Mapping[str, Storage],
    *,
    clock: Callable[[], datetime] = utcnow,
) -> DatabaseResult:
    """Dump ``database`` to all job targets, then apply retention on committed targets."""
    result = await _dump_database(job, database, dumper, storages, clock=clock)
    await _retain(job, result, storages)
    return result


async def _retain(job: Job, result: DatabaseResult, storages: Mapping[str, Storage]) -> None:
    """Best-effort, bounded retention for the targets that committed ``result``."""
    log = {"job": job.name, "database": result.database}
    try:
        async with asyncio.timeout(RETENTION_TIMEOUT):
            for t in result.targets:
                if not t.ok:
                    continue
                try:
                    deleted = await apply_retention(
                        storages[t.target], job.name, result.database, job.retention.keep_last
                    )
                except Exception as e:
                    logger.error("retention failed: %s", e, extra=log | {"target": t.target})
                else:
                    if deleted:
                        logger.info(
                            "retention deleted %s", deleted, extra=log | {"target": t.target}
                        )
    except TimeoutError:
        logger.error("retention failed: timed out after %ss", RETENTION_TIMEOUT, extra=log)


async def _dump_database(
    job: Job,
    database: str,
    dumper: Dumper,
    storages: Mapping[str, Storage],
    *,
    clock: Callable[[], datetime] = utcnow,
) -> DatabaseResult:
    started = clock()
    log = {"job": job.name, "database": database}
    if not is_valid_database_name(database):
        # Never hand it to the dump tool (option injection) or build a key from it.
        logger.error("invalid database name; not dumped", extra=log)
        targets = [
            TargetResult(t, False, None, None, ErrorCategory.DUMP_FAILED) for t in job.targets
        ]
        return DatabaseResult(job.name, database, started, clock(), targets)
    ext = extension_for(dumper.server_type, job.compression)
    key = backup_key(job.name, database, started, ext)
    kind = "none" if dumper.server_type == "postgresql" else job.compression
    compressor = make_compressor(cast(Literal["zstd", "gzip", "none"], kind))

    errors: dict[str, ErrorCategory] = {}
    writers: dict[str, Writer] = {}
    sizes: dict[str, int] = {}
    for target in job.targets:
        try:
            writers[target] = await storages[target].open_writer(key)
        except Exception as e:
            logger.error("cannot open writer: %s", e, extra=log | {"target": target})
            errors[target] = ErrorCategory.UPLOAD_FAILED
        except BaseException:
            await _abort_all(writers, log)
            raise

    try:
        if writers:
            argv, extra_env = dumper.dump_command(database)
            try:
                outcome = await _run_dump(argv, extra_env, compressor, writers, errors, log)
            except OSError as e:
                logger.error("cannot start dump: %s", e, extra=log)
                for target in writers:
                    errors[target] = ErrorCategory.DUMP_FAILED
                outcome = None
            if outcome is not None:
                rc, stderr = outcome
                if rc != 0:
                    category = classify_stderr(stderr)
                    logger.error(
                        "dump exited with %d (%s): %s", rc, category, stderr.strip(), extra=log
                    )
                    for target in writers:
                        errors[target] = category
                else:
                    if stderr.strip():
                        logger.warning("dump stderr: %s", stderr.strip(), extra=log)
                    await _commit_all(writers, sizes, errors, log)
    finally:
        # Anything still in `writers` was not committed: never leave it visible.
        await _abort_all(writers, log)

    results = [
        TargetResult(target, True, sizes[target], key, None)
        if target in sizes
        else TargetResult(target, False, None, None, errors.get(target, ErrorCategory.DUMP_FAILED))
        for target in job.targets
    ]
    return DatabaseResult(job.name, database, started, clock(), results)


async def _commit_all(
    writers: dict[str, Writer],
    sizes: dict[str, int],
    errors: dict[str, ErrorCategory],
    log: dict[str, str],
) -> None:
    items = list(writers.items())
    results = await asyncio.gather(*(w.commit() for _, w in items), return_exceptions=True)
    for (target, writer), res in zip(items, results, strict=True):
        del writers[target]
        if isinstance(res, int):
            sizes[target] = res
            continue
        if not isinstance(res, Exception):
            raise res
        logger.error("commit failed: %s", res, extra=log | {"target": target})
        errors[target] = ErrorCategory.UPLOAD_FAILED
        await _abort(target, writer, log)


async def apply_retention(storage: Storage, job: str, database: str, keep_last: int) -> list[str]:
    refs = [
        ref
        for obj in await storage.list(prefix=f"{job}/{database}/")
        if (ref := parse_backup_key(obj.key)) is not None
        and ref.job == job
        and ref.database == database
    ]
    refs.sort(key=lambda r: (r.timestamp, r.key), reverse=True)
    deleted: list[str] = []
    for ref in refs[max(keep_last, 1) :]:
        await storage.delete(ref.key)
        deleted.append(ref.key)
    return deleted


def _timed_out(job: Job, database: str, started: datetime, at: datetime) -> DatabaseResult:
    targets = [TargetResult(t, False, None, None, ErrorCategory.TIMEOUT) for t in job.targets]
    return DatabaseResult(job.name, database, started, at, targets)


async def run_job(
    job: Job,
    dumper: Dumper,
    storages: Mapping[str, Storage],
    recorder: ResultRecorder,
    *,
    clock: Callable[[], datetime] = utcnow,
    after: Callable[[DatabaseResult], Awaitable[None]] | None = None,
) -> None:
    """Back up every selected database of ``job`` sequentially, recording each result.

    One deadline (``job.timeout``) covers discovery and all dumps; recording and
    retention run outside it so a finished result is never lost to the timeout.
    """
    deadline = asyncio.get_running_loop().time() + job.timeout.total_seconds()
    log = {"job": job.name}
    available: list[str] = []
    try:
        if job.databases == "*":
            # Explicit lists need no discovery (the role may not reach the listing DB).
            async with asyncio.timeout_at(deadline):
                available = await dumper.list_databases()
    except DumpError as e:
        logger.error("discovery failed (%s): %s", e.category, e.detail.strip(), extra=log)
        await recorder.record_job_failure(job.name, e.category, clock())
        return
    except TimeoutError:
        logger.error("discovery timed out", extra=log)
        await recorder.record_job_failure(job.name, ErrorCategory.TIMEOUT, clock())
        return
    except Exception:
        # Unexpected bug (e.g. odd OSError): visible as a job failure, details in the log.
        logger.exception("discovery crashed", extra=log)
        await recorder.record_job_failure(job.name, ErrorCategory.DISCOVERY_FAILED, clock())
        return

    committed: list[DatabaseResult] = []
    recorded: list[DatabaseResult] = []
    for database in select_databases(available, job.databases, job.exclude):
        started = clock()
        try:
            async with asyncio.timeout_at(deadline):
                result = await _dump_database(job, database, dumper, storages, clock=clock)
        except TimeoutError:
            logger.error("job timed out", extra=log | {"database": database})
            timed_out = _timed_out(job, database, started, clock())
            await recorder.record(timed_out)
            recorded.append(timed_out)
            break
        except Exception:
            # Unexpected bug: record a failure rather than nothing, keep going.
            logger.exception("backup crashed", extra=log | {"database": database})
            targets = [
                TargetResult(t, False, None, None, ErrorCategory.DUMP_FAILED) for t in job.targets
            ]
            result = DatabaseResult(job.name, database, started, clock(), targets)
        await recorder.record(result)
        recorded.append(result)
        if any(t.ok for t in result.targets):
            committed.append(result)

    # Outside the deadline: retention can never turn a committed backup into `timeout`
    # nor starve the remaining databases.
    for result in committed:
        await _retain(job, result, storages)

    # Per-run hook (history file): never affects recorded state, never stops later results.
    if after is not None:
        for result in recorded:
            try:
                await after(result)
            except Exception:
                logger.error(
                    "after hook failed", extra=log | {"database": result.database}, exc_info=False
                )
