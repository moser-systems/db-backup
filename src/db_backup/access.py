"""Deny-by-default access control (pure ASGI, never buffers response bodies)."""

from __future__ import annotations

import hmac
import logging
from typing import Any
from urllib.parse import quote, urlsplit

from pydantic import SecretStr
from starlette.requests import cookie_parser
from starlette.responses import JSONResponse, PlainTextResponse, RedirectResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from db_backup.auth import SessionStore
from db_backup.config import AuthSettings

logger = logging.getLogger(__name__)

SESSION_COOKIE = "db_backup_session"

_OPEN_EXACT = frozenset({"/healthz", "/favicon.ico", "/login"})
_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


def safe_next(value: str | None) -> str:
    """Return ``value`` if it is a local absolute path, else ``"/"``."""
    if not value or not value.startswith("/") or value.startswith("//"):
        return "/"
    if "\\" in value or any(ord(c) < 0x20 or ord(c) == 0x7F for c in value):
        return "/"
    return value


def _header(scope: Scope, name: bytes) -> str | None:
    for key, val in scope["headers"]:
        if key == name:
            return str(val.decode("latin-1"))
    return None


def _bearer_matches(scope: Scope, secret: SecretStr | None) -> bool:
    if secret is None:
        return False
    header = _header(scope, b"authorization")
    if header is None:
        return False
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or not token:
        return False
    return hmac.compare_digest(token.encode(), secret.get_secret_value().encode())


def _same_origin(scope: Scope) -> bool:
    origin = _header(scope, b"origin")
    if origin is None:
        return True
    host = _header(scope, b"host")
    netloc = urlsplit(origin).netloc if origin != "null" else ""
    return bool(host) and bool(netloc) and netloc.lower() == (host or "").lower()


class AccessMiddleware:
    def __init__(self, app: ASGIApp, *, auth: AuthSettings, sessions: SessionStore) -> None:
        self.app = app
        self.auth = auth
        self.sessions = sessions

    def _has_session(self, scope: Scope) -> bool:
        raw = _header(scope, b"cookie")
        if not raw:
            return False
        return self.sessions.valid(cookie_parser(raw).get(SESSION_COOKIE))

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            await self.app(scope, receive, send)
            return
        if scope["type"] != "http":
            # No websocket routes exist; deny rather than pass through unchecked.
            if scope["type"] == "websocket":
                await send({"type": "websocket.close", "code": 1008})
            return
        response = self._check(scope)
        if response is None:
            await self.app(scope, receive, send)
        else:
            await response(scope, receive, send)

    def _check(self, scope: Scope) -> Any:
        """Return a denial response, or None to let the request through."""
        if scope["method"] not in _SAFE_METHODS and not _same_origin(scope):
            origin = _header(scope, b"origin")
            host = _header(scope, b"host")
            # Usually a reverse proxy that does not forward the original Host header.
            logger.warning(
                "cross-origin request rejected: origin %r does not match host %r",
                origin,
                host,
                extra={"origin": origin, "host": host, "path": scope["path"]},
            )
            return PlainTextResponse("Forbidden", status_code=403)
        path: str = scope["path"]
        if path in _OPEN_EXACT or path.startswith("/static/"):
            return None
        if path == "/metrics":
            if (
                self.auth.metrics_token is None
                or self._has_session(scope)
                or _bearer_matches(scope, self.auth.metrics_token)
            ):
                return None
            return _unauthorized()
        if path == "/api/v1" or path.startswith("/api/v1/"):
            if self._has_session(scope) or _bearer_matches(scope, self.auth.api_token):
                return None
            return _unauthorized()
        if self._has_session(scope):
            return None
        target = path
        if scope.get("query_string"):
            target += "?" + scope["query_string"].decode("latin-1")
        return RedirectResponse(f"/login?next={quote(target, safe='')}", status_code=303)


def _unauthorized() -> JSONResponse:
    return JSONResponse(
        {"detail": "unauthorized"}, status_code=401, headers={"WWW-Authenticate": "Bearer"}
    )
