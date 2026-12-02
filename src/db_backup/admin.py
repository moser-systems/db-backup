"""Admin actions (session required via ``AccessMiddleware``)."""

from __future__ import annotations

import logging
from urllib.parse import quote

from fastapi import APIRouter, Request
from fastapi.responses import RedirectResponse, Response

from db_backup.history_store import HistoryImporter
from db_backup.scheduler import Scheduler

logger = logging.getLogger(__name__)

router = APIRouter()


@router.post("/admin/import-history", include_in_schema=False)
async def import_history(request: Request) -> RedirectResponse:
    """Start a background import of the store history into the cache."""
    importer: HistoryImporter = request.app.state.importer
    outcome = "started" if importer.start() else "running"
    return RedirectResponse(f"/?import={outcome}", status_code=303)


@router.post("/jobs/{name}/run", include_in_schema=False)
async def run_job_now(name: str, request: Request) -> Response:
    """Start a backup run of ``name`` now (whole job, same path as a scheduled run)."""
    scheduler: Scheduler = request.app.state.scheduler
    outcome = scheduler.trigger(name)
    client_ip = request.client.host if request.client else "unknown"
    logger.info(
        "manual run requested",
        extra={"event": "manual_run", "job": name, "client_ip": client_ip, "result": outcome},
    )
    if outcome == "unknown":
        return Response("not found", status_code=404, media_type="text/plain")
    return RedirectResponse(f"/jobs/{quote(name, safe='')}?run={outcome}", status_code=303)
