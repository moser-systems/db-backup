"""Admin actions (session required via ``AccessMiddleware``)."""

from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import RedirectResponse

from db_backup.history_store import HistoryImporter

router = APIRouter(prefix="/admin")


@router.post("/import-history", include_in_schema=False)
async def import_history(request: Request) -> RedirectResponse:
    """Start a background import of the store history into the cache."""
    importer: HistoryImporter = request.app.state.importer
    outcome = "started" if importer.start() else "running"
    return RedirectResponse(f"/?import={outcome}", status_code=303)
