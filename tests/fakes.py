"""Reusable test doubles for runner/state/scheduler tests."""

from __future__ import annotations

import sys
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from db_backup.config import DbServer, Job, Retention
from db_backup.runner import DatabaseResult
from db_backup.status import ErrorCategory
from db_backup.storage.base import StorageError, StoredObject

FIXED_NOW = datetime(2026, 12, 1, 2, 0, 0, tzinfo=UTC)
# StateService ``started_at`` whose startup grace period is long over at FIXED_NOW.
GRACE_OVER = FIXED_NOW - timedelta(days=30)


def fixed_clock(now: datetime = FIXED_NOW) -> Any:
    return lambda: now


def make_job(
    *,
    name: str = "main",
    databases: Any = ("shop",),
    targets: Sequence[str] = ("a",),
    keep_last: int = 7,
    compression: str = "gzip",
    timeout: timedelta = timedelta(seconds=30),
    server_type: Literal["mariadb", "postgresql"] = "mariadb",
) -> Job:
    server = DbServer(type=server_type, host="db.example", user="bk", password="pw")  # type: ignore[arg-type]
    return Job(
        name=name,
        server_name="db1",
        server=server,
        databases=databases,
        exclude=(),
        schedule="0 2 * * *",
        targets=tuple(targets),
        retention=Retention(keep_last=keep_last),
        compression=compression,
        timeout=timeout,
    )


class FakeDumper:
    """Dumper whose dump command is ``python -c <script>``."""

    def __init__(
        self,
        script: str = "",
        *,
        server_type: str = "mariadb",
        databases: Sequence[str] = ("shop",),
        list_error: Exception | None = None,
        argv: list[str] | None = None,
    ) -> None:
        self.server_type = server_type
        self.script = script
        self.databases = list(databases)
        self.list_error = list_error
        self.argv = argv
        self.dumped: list[str] = []

    async def list_databases(self) -> list[str]:
        if self.list_error is not None:
            raise self.list_error
        return list(self.databases)

    def dump_command(self, database: str) -> tuple[list[str], dict[str, str]]:
        self.dumped.append(database)
        argv = self.argv if self.argv is not None else [sys.executable, "-c", self.script]
        return argv, {"FAKE_SECRET": "s3cret"}


class FailingWriter:
    def __init__(self, fail_on: str) -> None:
        self.fail_on = fail_on
        self.written = 0
        self.aborted = 0

    async def write(self, data: bytes) -> None:
        if self.fail_on == "write":
            raise StorageError("write failed: host secret.example:21")
        self.written += len(data)

    async def commit(self) -> int:
        if self.fail_on == "commit":
            raise StorageError("commit failed: /secret/path")
        return self.written

    async def abort(self) -> None:
        self.aborted += 1


class FailingStorage:
    """Storage whose writers fail on ``write`` (default), ``commit`` or at ``open``."""

    def __init__(self, name: str = "bad", fail_on: str = "write") -> None:
        self.name = name
        self.fail_on = fail_on
        self.writers: list[FailingWriter] = []
        self.deleted: list[str] = []

    async def open_writer(self, key: str) -> FailingWriter:
        if self.fail_on == "open":
            raise StorageError("open failed: bucket secret-bucket")
        w = FailingWriter(self.fail_on)
        self.writers.append(w)
        return w

    async def open_reader(self, key: str) -> Any:
        raise StorageError("open_reader failed: host secret.example")

    async def list(self, prefix: str = "") -> list[StoredObject]:
        return []

    async def delete(self, key: str) -> None:
        self.deleted.append(key)

    async def close(self) -> None:
        return None


class RecordingRecorder:
    def __init__(self) -> None:
        self.results: list[DatabaseResult] = []
        self.failures: list[tuple[str, ErrorCategory, datetime]] = []

    async def record(self, result: DatabaseResult) -> None:
        self.results.append(result)

    async def record_job_failure(self, job: str, error: ErrorCategory, at: datetime) -> None:
        self.failures.append((job, error, at))


class FailingListStorage(FailingStorage):
    """Storage whose ``list()`` fails (e.g. target unreachable during reconcile)."""

    def __init__(self, name: str = "bad") -> None:
        super().__init__(name)
        self.list_calls = 0

    async def list(self, prefix: str = "") -> list[StoredObject]:
        self.list_calls += 1
        raise StorageError("list failed: host secret.example /secret/path")
