"""Server-rendered, read-only status UI (Jinja2 + vendored Tabler).

Reuses the API's view models so UI and API always show the same data. Unknown
``?status=`` values are ignored (all entries are shown) instead of answering 422.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates

from db_backup import __version__
from db_backup.api import JobDetail, RunOut, StatusEntryOut, job_summary, status_response
from db_backup.config import AppConfig
from db_backup.scheduler import Scheduler
from db_backup.state import StateService
from db_backup.status import Status

PACKAGE_DIR = Path(__file__).parent
TEMPLATES_DIR = PACKAGE_DIR / "templates"
STATIC_DIR = PACKAGE_DIR / "static"

_SORT_ORDER = {Status.FAILED: 0, Status.OVERDUE: 1, Status.UNKNOWN: 2, Status.OK: 3}
_UNITS = ("B", "KiB", "MiB", "GiB", "TiB", "PiB")

router = APIRouter()


def relative(dt: datetime | None, now: datetime) -> str:
    """German relative time: "vor 2 h", "in 4 h", "nie" for None."""
    if dt is None:
        return "nie"
    seconds = int((now - dt).total_seconds())
    prefix = "vor" if seconds >= 0 else "in"
    seconds = abs(seconds)
    if seconds < 60:
        text = f"{seconds} s"
    elif seconds < 3600:
        text = f"{seconds // 60} min"
    elif seconds < 86400:
        text = f"{seconds // 3600} h"
    else:
        text = f"{seconds // 86400} d"
    return f"{prefix} {text}"


def filesize(n: int | None) -> str:
    """IEC size with one decimal ("1.2 GiB"); plain bytes below 1 KiB."""
    if n is None:
        return "–"
    size = float(n)
    for unit in _UNITS:
        if size < 1024 or unit == _UNITS[-1]:
            return f"{int(size)} B" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    raise AssertionError("unreachable")


def duration(seconds: float) -> str:
    s = round(seconds)
    if s < 60:
        return f"{s} s"
    if s < 3600:
        return f"{s // 60} min {s % 60} s"
    return f"{s // 3600} h {(s % 3600) // 60} min"


def make_templates() -> Jinja2Templates:
    templates = Jinja2Templates(directory=TEMPLATES_DIR)
    templates.env.filters["relative"] = relative
    templates.env.filters["filesize"] = filesize
    templates.env.filters["duration"] = duration
    return templates


templates = make_templates()


def _context(request: Request, now: datetime, **extra: Any) -> dict[str, Any]:
    config: AppConfig = request.app.state.config
    tz = ZoneInfo(config.server.timezone)

    def local(dt: datetime | None) -> str:
        return "" if dt is None else dt.astimezone(tz).strftime("%d.%m.%Y %H:%M:%S %Z")

    return {"version": __version__, "now": now, "local": local, **extra}


def _sorted(entries: list[StatusEntryOut]) -> list[StatusEntryOut]:
    return sorted(entries, key=lambda e: (_SORT_ORDER[e.status], e.job, e.database, e.target))


@router.get("/favicon.ico", include_in_schema=False)
async def favicon() -> RedirectResponse:
    """Browsers probe /favicon.ico regardless of the <link rel="icon">; serve the SVG logo."""
    return RedirectResponse("/static/logo.svg", status_code=308)


@router.get("/", response_class=HTMLResponse)
async def index(request: Request, status: str | None = None) -> HTMLResponse:
    state: StateService = request.app.state.state
    snap = status_response(state.snapshot(state.clock()))
    wanted = next((s for s in Status if s.value == status), None)
    entries = [e for e in snap.entries if wanted is None or e.status == wanted]
    ctx = _context(
        request,
        snap.generated_at,
        snap=snap,
        entries=_sorted(entries),
        active=wanted.value if wanted else None,
    )
    return templates.TemplateResponse(request, "index.html", ctx)


@router.get("/jobs/{name}", response_class=HTMLResponse)
async def job_page(name: str, request: Request) -> HTMLResponse:
    state: StateService = request.app.state.state
    job = next((j for j in state.jobs if j.name == name), None)
    if job is None:
        return HTMLResponse(
            "<!doctype html><html lang='de'><head><meta charset='utf-8'>"
            "<title>Nicht gefunden</title></head><body>"
            "<h1>404 – Job nicht gefunden</h1><p><a href='/'>Zur Übersicht</a></p>"
            "</body></html>",
            status_code=404,
        )
    config: AppConfig = request.app.state.config
    now = state.clock()
    scheduler: Scheduler = request.app.state.scheduler
    summary = job_summary(job, scheduler, tz=ZoneInfo(config.server.timezone), now=now)
    entries = [StatusEntryOut.of(e) for e in state.snapshot(now).entries if e.job == name]
    history = await state.history(name, config.server.history_keep)
    detail = JobDetail(
        **summary.model_dump(), entries=_sorted(entries), history=[RunOut.of(r) for r in history]
    )
    return templates.TemplateResponse(request, "job.html", _context(request, now, job=detail))
