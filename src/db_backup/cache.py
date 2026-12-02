"""Disposable SQLite status cache. Storage is the source of truth."""

from __future__ import annotations

import asyncio
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import aiosqlite

from db_backup.runner import DatabaseResult

if TYPE_CHECKING:
    from db_backup.history_store import HistoryRun

SCHEMA_VERSION = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS state (
    job TEXT NOT NULL,
    database TEXT NOT NULL,
    target TEXT NOT NULL,
    last_success_at TEXT,
    last_attempt_at TEXT,
    last_ok INTEGER,
    last_size INTEGER,
    last_error TEXT,
    PRIMARY KEY (job, database, target)
);
CREATE TABLE IF NOT EXISTS runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job TEXT NOT NULL,
    database TEXT NOT NULL,
    target TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    ok INTEGER NOT NULL,
    size INTEGER,
    error TEXT
);
CREATE INDEX IF NOT EXISTS runs_by_key ON runs (job, database, target, id);
CREATE TABLE IF NOT EXISTS job_failures (
    job TEXT PRIMARY KEY,
    at TEXT NOT NULL,
    error TEXT NOT NULL
);
"""


@dataclass
class StateRow:
    job: str
    database: str
    target: str
    last_success_at: datetime | None
    last_attempt_at: datetime | None
    last_ok: bool | None
    last_size: int | None
    last_error: str | None


@dataclass
class RunRow:
    job: str
    database: str
    target: str
    started_at: datetime
    finished_at: datetime
    ok: bool
    size: int | None
    error: str | None


@dataclass(frozen=True)
class LatestBackup:
    job: str
    database: str
    target: str
    timestamp: datetime
    size: int


def _enc(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).isoformat()


def _dec(value: str | None) -> datetime | None:
    if value is None:
        return None
    return datetime.fromisoformat(value).astimezone(UTC)


def _dec_req(value: str) -> datetime:
    return datetime.fromisoformat(value).astimezone(UTC)


def _delete_files(path: Path) -> None:
    for suffix in ("", "-wal", "-shm"):
        Path(str(path) + suffix).unlink(missing_ok=True)


class Cache:
    def __init__(self, db: aiosqlite.Connection, history_keep: int) -> None:
        self._db = db
        self._history_keep = history_keep
        self._lock = asyncio.Lock()

    @classmethod
    async def open(cls, path: Path, history_keep: int) -> tuple[Cache, bool]:
        path.parent.mkdir(parents=True, exist_ok=True)
        fresh = not path.exists()
        if not fresh:
            fresh = not await cls._is_usable(path)
        if fresh:
            _delete_files(path)
        db = await aiosqlite.connect(path)
        try:
            await db.execute("PRAGMA journal_mode=WAL")
            await db.executescript(_SCHEMA)
            await db.execute(
                "INSERT OR IGNORE INTO meta (key, value) VALUES ('schema_version', ?)",
                (str(SCHEMA_VERSION),),
            )
            await db.commit()
        except BaseException:
            await db.close()
            raise
        return cls(db, history_keep), fresh

    @staticmethod
    async def _is_usable(path: Path) -> bool:
        """True if the file is a healthy cache of the current schema version."""
        db = await aiosqlite.connect(path)
        try:
            try:
                async with db.execute("PRAGMA quick_check") as cur:
                    row = await cur.fetchone()
                if row is None or row[0] != "ok":
                    return False
                async with db.execute("SELECT value FROM meta WHERE key = 'schema_version'") as cur:
                    row = await cur.fetchone()
            except sqlite3.DatabaseError:
                # includes "no such table: meta" (OperationalError)
                return False
            return row is not None and row[0] == str(SCHEMA_VERSION)
        finally:
            await db.close()

    async def close(self) -> None:
        await self._db.close()

    async def record_result(self, result: DatabaseResult) -> None:
        async with self._lock:
            try:
                await self._record_result(result)
            except BaseException:
                await self._db.rollback()
                raise

    async def _record_result(self, result: DatabaseResult) -> None:
        started = _enc(result.started_at)
        finished = _enc(result.finished_at)
        for t in result.targets:
            err = str(t.error) if t.error is not None else None
            await self._db.execute(
                "INSERT INTO runs (job, database, target, started_at, finished_at, ok, size, error)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (result.job, result.database, t.target, started, finished, int(t.ok), t.size, err),
            )
            if t.ok:
                await self._db.execute(
                    "INSERT INTO state (job, database, target, last_success_at, last_attempt_at,"
                    " last_ok, last_size, last_error) VALUES (?, ?, ?, ?, ?, 1, ?, NULL)"
                    " ON CONFLICT (job, database, target) DO UPDATE SET"
                    " last_success_at = excluded.last_success_at,"
                    " last_attempt_at = excluded.last_attempt_at, last_ok = 1,"
                    " last_size = excluded.last_size, last_error = NULL",
                    (result.job, result.database, t.target, started, started, t.size),
                )
            else:
                await self._db.execute(
                    "INSERT INTO state (job, database, target, last_attempt_at, last_ok,"
                    " last_error)"
                    " VALUES (?, ?, ?, ?, 0, ?)"
                    " ON CONFLICT (job, database, target) DO UPDATE SET"
                    " last_attempt_at = excluded.last_attempt_at, last_ok = 0,"
                    " last_error = excluded.last_error",
                    (result.job, result.database, t.target, started, err),
                )
            await self._db.execute(
                "DELETE FROM runs WHERE job = ? AND database = ? AND target = ? AND id NOT IN ("
                " SELECT id FROM runs WHERE job = ? AND database = ? AND target = ?"
                " ORDER BY started_at DESC, id DESC LIMIT ?)",
                (
                    result.job,
                    result.database,
                    t.target,
                    result.job,
                    result.database,
                    t.target,
                    self._history_keep,
                ),
            )
        await self._db.commit()

    async def record_job_failure(self, job: str, error: str, at: datetime) -> None:
        async with self._lock:
            await self._db.execute(
                "INSERT INTO job_failures (job, at, error) VALUES (?, ?, ?)"
                " ON CONFLICT (job) DO UPDATE SET at = excluded.at, error = excluded.error",
                (job, _enc(at), error),
            )
            await self._db.commit()

    async def clear_job_failure(self, job: str) -> None:
        async with self._lock:
            await self._db.execute("DELETE FROM job_failures WHERE job = ?", (job,))
            await self._db.commit()

    async def job_failures(self) -> dict[str, tuple[datetime, str]]:
        async with self._db.execute("SELECT job, at, error FROM job_failures") as cur:
            rows = await cur.fetchall()
        return {job: (_dec_req(at), error) for job, at, error in rows}

    async def apply_reconcile(
        self,
        latest: list[LatestBackup],
        scanned_targets: set[str],
        scan_started_at: datetime,
    ) -> None:
        """Apply a storage scan. Rows attempted at/after ``scan_started_at`` are left alone."""
        newest = {(b.job, b.database, b.target): b for b in latest if b.target in scanned_targets}
        cutoff = _enc(scan_started_at)
        async with self._lock:
            try:
                async with self._db.execute("SELECT job, database, target FROM state") as cur:
                    existing = {tuple(r) for r in await cur.fetchall()}
                for key in existing:
                    if key[2] not in scanned_targets:
                        continue
                    b = newest.get((key[0], key[1], key[2]))
                    await self._db.execute(
                        "UPDATE state SET last_success_at = ?, last_size = ?"
                        " WHERE job = ? AND database = ? AND target = ?"
                        " AND (last_attempt_at IS NULL OR last_attempt_at < ?)",
                        (_enc(b.timestamp) if b else None, b.size if b else None, *key, cutoff),
                    )
                for key, b in newest.items():
                    if key not in existing:
                        await self._db.execute(
                            "INSERT INTO state (job, database, target, last_success_at, last_size)"
                            " VALUES (?, ?, ?, ?, ?)"
                            " ON CONFLICT (job, database, target) DO UPDATE SET"
                            " last_success_at = excluded.last_success_at,"
                            " last_size = excluded.last_size"
                            " WHERE state.last_attempt_at IS NULL OR state.last_attempt_at < ?",
                            (*key, _enc(b.timestamp), b.size, cutoff),
                        )
                await self._db.commit()
            except BaseException:
                await self._db.rollback()
                raise

    async def import_runs(
        self, job: str, database: str, target: str, runs: list[HistoryRun]
    ) -> int:
        """Merge store history into the cache; return the number of inserted runs."""
        if not runs:
            return 0
        key = (job, database, target)
        ordered = sorted(runs, key=lambda r: r.started_at)
        newest = ordered[-1]
        async with self._lock:
            try:
                inserted = 0
                for r in ordered:
                    cur = await self._db.execute(
                        "INSERT INTO runs (job, database, target, started_at, finished_at, ok,"
                        " size, error) SELECT ?, ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS ("
                        " SELECT 1 FROM runs WHERE job = ? AND database = ? AND target = ?"
                        " AND started_at = ?)",
                        (
                            *key,
                            _enc(r.started_at),
                            _enc(r.finished_at),
                            int(r.ok),
                            r.size,
                            r.error,
                            *key,
                            _enc(r.started_at),
                        ),
                    )
                    inserted += cur.rowcount
                await self._db.execute(
                    "DELETE FROM runs WHERE job = ? AND database = ? AND target = ? AND id NOT IN ("
                    " SELECT id FROM runs WHERE job = ? AND database = ? AND target = ?"
                    " ORDER BY started_at DESC, id DESC LIMIT ?)",
                    (*key, *key, self._history_keep),
                )
                await self._apply_import_state(key, newest)
                await self._db.commit()
            except BaseException:
                await self._db.rollback()
                raise
        return inserted

    async def _apply_import_state(self, key: tuple[str, str, str], newest: HistoryRun) -> None:
        async with self._db.execute(
            "SELECT last_success_at, last_attempt_at FROM state"
            " WHERE job = ? AND database = ? AND target = ?",
            key,
        ) as cur:
            row = await cur.fetchone()
        success = _dec(row[0]) if row else None
        attempt = _dec(row[1]) if row else None
        if row is not None and attempt is not None and attempt >= newest.started_at:
            return
        if success is not None and success >= newest.started_at.replace(microsecond=0):
            at, ok, error = success, 1, None
        else:
            at, ok, error = newest.started_at, int(newest.ok), newest.error
        await self._db.execute(
            "INSERT INTO state (job, database, target, last_attempt_at, last_ok, last_error)"
            " VALUES (?, ?, ?, ?, ?, ?)"
            " ON CONFLICT (job, database, target) DO UPDATE SET"
            " last_attempt_at = excluded.last_attempt_at, last_ok = excluded.last_ok,"
            " last_error = excluded.last_error",
            (*key, _enc(at), ok, error),
        )

    async def states(self) -> list[StateRow]:
        async with self._db.execute(
            "SELECT job, database, target, last_success_at, last_attempt_at, last_ok,"
            " last_size, last_error FROM state ORDER BY job, database, target"
        ) as cur:
            rows = await cur.fetchall()
        return [
            StateRow(
                job=r[0],
                database=r[1],
                target=r[2],
                last_success_at=_dec(r[3]),
                last_attempt_at=_dec(r[4]),
                last_ok=None if r[5] is None else bool(r[5]),
                last_size=r[6],
                last_error=r[7],
            )
            for r in rows
        ]

    async def history(self, job: str, limit: int) -> list[RunRow]:
        async with self._db.execute(
            "SELECT job, database, target, started_at, finished_at, ok, size, error"
            " FROM runs WHERE job = ? ORDER BY started_at DESC, id DESC LIMIT ?",
            (job, limit),
        ) as cur:
            rows = await cur.fetchall()
        return [
            RunRow(
                job=r[0],
                database=r[1],
                target=r[2],
                started_at=_dec_req(r[3]),
                finished_at=_dec_req(r[4]),
                ok=bool(r[5]),
                size=r[6],
                error=r[7],
            )
            for r in rows
        ]

    async def runs_for(self, job: str, database: str, target: str, limit: int) -> list[RunRow]:
        async with self._db.execute(
            "SELECT job, database, target, started_at, finished_at, ok, size, error"
            " FROM runs WHERE job = ? AND database = ? AND target = ?"
            " ORDER BY started_at DESC, id DESC LIMIT ?",
            (job, database, target, limit),
        ) as cur:
            rows = await cur.fetchall()
        return [
            RunRow(
                job=r[0],
                database=r[1],
                target=r[2],
                started_at=_dec_req(r[3]),
                finished_at=_dec_req(r[4]),
                ok=bool(r[5]),
                size=r[6],
                error=r[7],
            )
            for r in rows
        ]

    async def latest_durations(self) -> dict[tuple[str, str], float]:
        async with self._db.execute(
            "SELECT job, database, started_at, finished_at FROM ("
            " SELECT job, database, started_at, finished_at, ROW_NUMBER() OVER ("
            "  PARTITION BY job, database ORDER BY started_at DESC, id DESC) AS rn"
            " FROM runs) WHERE rn = 1"
        ) as cur:
            rows = await cur.fetchall()
        return {
            (job, db): (_dec_req(fin) - _dec_req(start)).total_seconds()
            for job, db, start, fin in rows
        }

    async def get_meta(self, key: str) -> str | None:
        async with self._db.execute("SELECT value FROM meta WHERE key = ?", (key,)) as cur:
            row = await cur.fetchone()
        return None if row is None else str(row[0])

    async def set_meta(self, key: str, value: str) -> None:
        async with self._lock:
            await self._db.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?)"
                " ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                (key, value),
            )
            await self._db.commit()
