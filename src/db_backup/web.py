"""Server-rendered, read-only status UI (Jinja2 + vendored Tabler).

Reuses the API's view models so UI and API always show the same data. Unknown
``?status=`` values are ignored (all entries are shown) instead of answering 422.
"""

from __future__ import annotations

from datetime import datetime
from functools import cache
from pathlib import Path
from typing import Any
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from markupsafe import Markup

from db_backup import __version__
from db_backup.access import SESSION_COOKIE
from db_backup.api import JobDetail, RunOut, StatusEntryOut, job_summary, status_response
from db_backup.auth import SessionStore
from db_backup.config import AppConfig
from db_backup.i18n import COOKIE, LANGS, Translator, negotiate
from db_backup.scheduler import Scheduler
from db_backup.state import StateService
from db_backup.status import Status

PACKAGE_DIR = Path(__file__).parent
TEMPLATES_DIR = PACKAGE_DIR / "templates"
STATIC_DIR = PACKAGE_DIR / "static"
ICONS_DIR = STATIC_DIR / "tabler-icons"

_SORT_ORDER = {Status.FAILED: 0, Status.OVERDUE: 1, Status.UNKNOWN: 2, Status.OK: 3}
_UNITS = ("B", "KiB", "MiB", "GiB", "TiB", "PiB")

_IMPORT_NOTICES = {"started", "running"}  # other ?import= values are ignored
_RUN_NOTICES = {"started", "running", "unavailable"}  # other ?run= values are ignored

router = APIRouter()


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


@cache
def _icon_svg(name: str) -> str:
    path = ICONS_DIR / f"{name}.svg"
    if not path.is_file():
        raise KeyError(f"icon {name!r} is not vendored (scripts/vendor_tabler_icons.sh)")
    return " ".join(path.read_text().split())  # one line, so it can sit inside inline markup


def icon(name: str, extra_class: str = "") -> Markup:
    """Inline Tabler icon (inherits the text colour, works offline and in dark mode)."""
    svg = _icon_svg(name)
    classes = f"icon icon-tabler {extra_class}".rstrip()
    svg = svg.replace('class="icon icon-tabler', f'aria-hidden="true" class="{classes}', 1)
    return Markup(svg)  # noqa: S704 - vendored SVG files, no user input


def make_templates() -> Jinja2Templates:
    templates = Jinja2Templates(directory=TEMPLATES_DIR)
    templates.env.filters["filesize"] = filesize
    templates.env.filters["duration"] = duration
    templates.env.globals["icon"] = icon
    return templates


templates = make_templates()


def _lang(request: Request) -> str:
    return negotiate(
        query=request.query_params.get("lang"),
        cookie=request.cookies.get(COOKIE),
        accept_language=request.headers.get("accept-language"),
    )


def _lang_url(request: Request, lang: str) -> str:
    """Current page's query string with ``lang`` replaced (keeps e.g. the status filter)."""
    params = [(k, v) for k, v in request.query_params.multi_items() if k != "lang"]
    return "?" + urlencode([*params, ("lang", lang)])


def _context(request: Request, now: datetime, **extra: Any) -> dict[str, Any]:
    config: AppConfig = request.app.state.config
    tz = ZoneInfo(config.server.timezone)
    tr = Translator(_lang(request))
    sessions: SessionStore = request.app.state.sessions
    signed_in = sessions.valid(request.cookies.get(SESSION_COOKIE))
    return {
        "user": config.auth.username if signed_in else None,
        "version": __version__,
        "now": now,
        "importing": bool(getattr(getattr(request.app.state, "importer", None), "running", False)),
        "nav": "overview",  # every UI page belongs to the overview menu entry
        "lang": tr.lang,
        "langs": LANGS,
        "lang_url": lambda lang: _lang_url(request, lang),
        "t": tr.t,
        "rel": tr.relative,
        "local": lambda dt: tr.local(dt, tz),
        **extra,
    }


def _render(
    request: Request, name: str, ctx: dict[str, Any], status_code: int = 200
) -> HTMLResponse:
    response = templates.TemplateResponse(request, name, ctx, status_code=status_code)
    chosen = request.query_params.get("lang")
    if chosen in LANGS:  # explicit switch: remember it
        response.set_cookie(COOKIE, chosen, max_age=365 * 86400, samesite="lax", httponly=True)
    return response


def _sorted(entries: list[StatusEntryOut]) -> list[StatusEntryOut]:
    return sorted(entries, key=lambda e: (_SORT_ORDER[e.status], e.job, e.database, e.target))


@router.get("/favicon.ico", include_in_schema=False)
async def favicon() -> RedirectResponse:
    """Browsers probe /favicon.ico regardless of the <link rel="icon">; serve the SVG logo."""
    return RedirectResponse("/static/logo.svg", status_code=308)


@router.get("/", response_class=HTMLResponse)
async def index(
    request: Request,
    status: str | None = None,
    import_: str | None = Query(default=None, alias="import"),
) -> HTMLResponse:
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
        last_import=state.last_history_import,
        import_notice=import_ if import_ in _IMPORT_NOTICES else None,
    )
    return _render(request, "index.html", ctx)


@router.get("/jobs/{name}", response_class=HTMLResponse)
async def job_page(name: str, request: Request, run: str | None = None) -> HTMLResponse:
    state: StateService = request.app.state.state
    job = next((j for j in state.jobs if j.name == name), None)
    now = state.clock()
    if job is None:
        return _render(request, "404.html", _context(request, now), status_code=404)
    config: AppConfig = request.app.state.config
    scheduler: Scheduler = request.app.state.scheduler
    summary = job_summary(job, scheduler, tz=ZoneInfo(config.server.timezone), now=now)
    entries = [StatusEntryOut.of(e) for e in state.snapshot(now).entries if e.job == name]
    history = await state.history(name, config.server.history_keep)
    detail = JobDetail(
        **summary.model_dump(), entries=_sorted(entries), history=[RunOut.of(r) for r in history]
    )
    notice = run if run in _RUN_NOTICES else None
    return _render(request, "job.html", _context(request, now, job=detail, run_notice=notice))
