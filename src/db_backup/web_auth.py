"""Login and logout pages (form posts, session cookie)."""

from __future__ import annotations

import hmac
import logging
from datetime import datetime
from typing import Any
from urllib.parse import parse_qs

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse, Response

from db_backup.access import SESSION_COOKIE, safe_next
from db_backup.auth import LoginThrottle, SessionStore, verify_password
from db_backup.config import AppConfig
from db_backup.web import _context, _render

logger = logging.getLogger(__name__)
router = APIRouter()

MAX_BODY = 4096


class _BodyTooLarge(Exception):
    pass


async def _form(request: Request) -> dict[str, str]:
    """Parse a small urlencoded body without python-multipart."""
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > MAX_BODY:
            raise _BodyTooLarge
    parsed = parse_qs(body.decode("utf-8", errors="replace"), keep_blank_values=True)
    return {k: v[0] for k, v in parsed.items()}


def _login_page(
    request: Request, *, next_url: str, error: str | None = None, status_code: int = 200
) -> HTMLResponse:
    now: datetime = request.app.state.state.clock()
    ctx: dict[str, Any] = _context(request, now, next_url=next_url, error=error)
    return _render(request, "login.html", ctx, status_code=status_code)


def _cookie_flags(request: Request) -> dict[str, Any]:
    return {
        "path": "/",
        "httponly": True,
        "samesite": "strict",
        "secure": request.url.scheme == "https",
    }


@router.get("/login", response_class=HTMLResponse, include_in_schema=False)
async def login_page(request: Request, next: str | None = None) -> HTMLResponse:
    return _login_page(request, next_url=safe_next(next))


@router.post("/login", response_class=HTMLResponse, include_in_schema=False)
async def login(request: Request) -> Response:
    config: AppConfig = request.app.state.config
    sessions: SessionStore = request.app.state.sessions
    throttle: LoginThrottle = request.app.state.throttle
    ip = request.client.host if request.client else "unknown"
    try:
        data = await _form(request)
    except _BodyTooLarge:
        return PlainTextResponse("Request body too large", status_code=413)
    next_url = safe_next(data.get("next"))

    if throttle.blocked(ip):  # not counted, password not checked
        logger.warning("login blocked", extra={"client_ip": ip})
        return _login_page(request, next_url=next_url, error="login.throttled", status_code=429)

    username = data.get("username", "")
    # Always verify the password, so a wrong username takes as long as a wrong password.
    # Deliberately synchronous (no await between blocked() and failure()): an await here
    # would let a concurrent burst from one IP pass blocked() before any failure is
    # recorded, defeating the throttle, and would run many 16 MiB scrypt calls in
    # parallel threads (unbounded memory for unauthenticated requests).
    password_ok = verify_password(
        data.get("password", ""), config.auth.password_hash.get_secret_value()
    )
    user_ok = hmac.compare_digest(username.encode(), config.auth.username.encode())
    if not (password_ok and user_ok):
        throttle.failure(ip)
        logger.warning("login failed", extra={"client_ip": ip})
        return _login_page(request, next_url=next_url, error="login.invalid", status_code=401)

    throttle.success(ip)
    sessions.delete(request.cookies.get(SESSION_COOKIE))  # no session fixation
    response = RedirectResponse(next_url, status_code=303)
    response.set_cookie(SESSION_COOKIE, sessions.create(), **_cookie_flags(request))
    return response


@router.post("/logout", include_in_schema=False)
async def logout(request: Request) -> RedirectResponse:
    sessions: SessionStore = request.app.state.sessions
    sessions.delete(request.cookies.get(SESSION_COOKIE))
    response = RedirectResponse("/login", status_code=303)
    response.delete_cookie(SESSION_COOKIE, **_cookie_flags(request))
    return response
