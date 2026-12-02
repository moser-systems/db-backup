"""Stored backups: per-job listing page and streamed, audited downloads.

Downloads always need a session (the access middleware never accepts the API token
outside ``/api/v1/``). Object keys are rebuilt from validated path parameters and must
parse as a backup key of this job, so ``history.json``, ``.partial`` files and other
jobs' keys are never served.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import AsyncGenerator, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, PlainTextResponse, Response, StreamingResponse
from starlette.types import Receive, Scope, Send

from db_backup.config import Job
from db_backup.naming import BackupRef, parse_backup_key
from db_backup.state import StateService
from db_backup.storage import Reader, Storage, StorageError, StorageNotFound
from db_backup.web import _context, _render

router = APIRouter()
logger = logging.getLogger(__name__)
audit = logging.getLogger("db_backup.downloads")

LIST_TIMEOUT = 30.0
PAGE_SIZE = 20  # databases per backups page
_PLAIN_NAME = re.compile(r"[A-Za-z0-9._-]+")


@dataclass
class BackupRow:
    timestamp: datetime
    filename: str
    sizes: dict[str, int]


def _find_job(request: Request, name: str) -> Job | None:
    state: StateService = request.app.state.state
    return next((j for j in state.jobs if j.name == name), None)


async def _list_target(job: Job, target: str, storage: Storage) -> list[tuple[BackupRef, int]]:
    objects = await asyncio.wait_for(storage.list(f"{job.name}/"), LIST_TIMEOUT)
    found = []
    for obj in objects:
        ref = parse_backup_key(obj.key)
        if ref is not None and ref.job == job.name:
            found.append((ref, obj.size))
    return found


async def collect_backups(
    job: Job, storages: Mapping[str, Storage]
) -> tuple[dict[str, list[BackupRow]], list[str]]:
    """Group the job's stored backups by database; also return unreachable targets."""
    results = await asyncio.gather(
        *(_list_target(job, t, storages[t]) for t in job.targets), return_exceptions=True
    )
    rows: dict[tuple[str, datetime, str], BackupRow] = {}
    unreachable: list[str] = []
    for target, res in zip(job.targets, results, strict=True):
        if isinstance(res, BaseException):
            if not isinstance(res, Exception):
                raise res  # CancelledError etc.
            # Only the target name: storage messages may contain hosts or paths.
            logger.warning("listing backups failed", extra={"job": job.name, "target": target})
            unreachable.append(target)
            continue
        for ref, size in res:
            filename = ref.key.rsplit("/", 1)[1]
            row = rows.setdefault(
                (ref.database, ref.timestamp, filename), BackupRow(ref.timestamp, filename, {})
            )
            row.sizes[target] = size
    grouped: dict[str, list[BackupRow]] = {}
    for (database, _, _), row in sorted(rows.items(), key=lambda kv: kv[0][0]):
        grouped.setdefault(database, []).append(row)
    for lst in grouped.values():
        lst.sort(key=lambda r: (r.timestamp, r.filename), reverse=True)
    return grouped, unreachable


@router.get("/jobs/{name}/backups", response_class=HTMLResponse)
async def backups_page(name: str, request: Request) -> HTMLResponse:
    state: StateService = request.app.state.state
    now = state.clock()
    job = _find_job(request, name)
    if job is None:
        return _render(request, "404.html", _context(request, now), status_code=404)
    grouped, unreachable = await collect_backups(job, request.app.state.storages)
    total = len(grouped)
    pages = max(1, -(-total // PAGE_SIZE))
    page = min(_page_number(request.query_params.get("page")), pages)
    start = (page - 1) * PAGE_SIZE
    shown = dict(list(grouped.items())[start : start + PAGE_SIZE])
    ctx = _context(
        request,
        now,
        job=job,
        targets=list(job.targets),
        backups=shown,
        unreachable=unreachable,
        page=page,
        pages=pages,
        first=start + 1,
        last=start + len(shown),
        total=total,
    )
    return _render(request, "backups.html", ctx)


def _page_number(value: str | None) -> int:
    """``?page=`` as a positive int; anything else is page 1."""
    try:
        return max(1, int(value or "1"))
    except ValueError:
        return 1


def _unsafe_segment(value: str) -> bool:
    return "/" in value or "\\" in value or value in (".", "..")


def _disposition(filename: str) -> str:
    if _PLAIN_NAME.fullmatch(filename):
        return f'attachment; filename="{filename}"'
    fallback = re.sub(r"[^A-Za-z0-9._-]", "_", filename)
    return f"attachment; filename=\"{fallback}\"; filename*=UTF-8''{quote(filename, safe='')}"


class _Download:
    """One download's reader, outcome and audit record (written exactly once)."""

    def __init__(
        self, reader: Reader, *, job: str, database: str, target: str, filename: str, ip: str
    ) -> None:
        self.reader = reader
        self.job, self.database, self.target = job, database, target
        self.filename, self.ip = filename, ip
        self.result = "aborted"  # until the body finished; covers disconnects and never-started
        self._finished = False

    async def body(self) -> AsyncGenerator[bytes]:
        try:
            async for chunk in self.reader.chunks():
                yield chunk
            self.result = "ok"
        except Exception as e:
            self.result = "aborted" if isinstance(e, StorageError) else "error"
            # Only the target: storage messages may contain hosts or paths.
            logger.warning(
                "download failed mid-stream", extra={"job": self.job, "target": self.target}
            )
            # Generic and unchained: the server logs this traceback. Raising (instead of
            # ending cleanly) makes it abort the connection.
            raise RuntimeError("download aborted") from None

    async def finish(self) -> None:
        if self._finished:
            return
        self._finished = True
        try:
            await self.reader.aclose()
        except Exception:
            logger.warning("closing download reader failed", extra={"target": self.target})
        audit.info(
            "download",
            extra={
                "event": "download",
                "job": self.job,
                "database": self.database,
                "target": self.target,
                "file": self.filename,
                "size": self.reader.size,
                "client_ip": self.ip,
                "result": self.result,
            },
        )


class _DownloadResponse(StreamingResponse):
    """Closes the reader and audits even if the body generator never started."""

    def __init__(self, dl: _Download, **kwargs: Any) -> None:
        self._body_iter = dl.body()
        super().__init__(self._body_iter, **kwargs)
        self._dl = dl

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            try:
                await self._body_iter.aclose()
            finally:
                await self._dl.finish()


@router.get("/jobs/{name}/backups/{target}/{database}/{filename}", response_model=None)
async def download(
    name: str, target: str, database: str, filename: str, request: Request
) -> Response:
    def not_found() -> Response:
        ctx = _context(request, request.app.state.state.clock())
        return _render(request, "404.html", ctx, status_code=404)

    job = _find_job(request, name)
    if job is None or target not in job.targets or target not in request.app.state.storages:
        return not_found()
    if _unsafe_segment(database) or _unsafe_segment(filename):
        return not_found()
    ref = parse_backup_key(f"{name}/{database}/{filename}")
    if ref is None or ref.job != name or ref.database != database:
        return not_found()
    storage: Storage = request.app.state.storages[target]
    try:
        reader = await storage.open_reader(ref.key)
    except StorageNotFound:
        return not_found()
    except StorageError:
        logger.warning("download open failed", extra={"job": name, "target": target})
        return PlainTextResponse("Storage unavailable", status_code=502)
    headers = {"Content-Disposition": _disposition(filename)}
    if reader.size is not None:
        headers["Content-Length"] = str(reader.size)
    ip = request.client.host if request.client else "unknown"
    dl = _Download(reader, job=name, database=database, target=target, filename=filename, ip=ip)
    return _DownloadResponse(dl, media_type="application/octet-stream", headers=headers)
