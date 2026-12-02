"""Admin password hashing (scrypt), in-memory sessions and login throttle."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import secrets
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

_N = 2**14
_R = 8
_P = 1
_DKLEN = 32
_SALT_LEN = 16
_MAXMEM = 64 * 1024 * 1024
_MIN_N = 2**14
_INVALID = "invalid password hash; generate one with: db-backup hash-password"


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _unb64(text: str) -> bytes:
    if not text:
        raise ValueError(_INVALID)
    try:
        return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    except (binascii.Error, ValueError) as e:
        raise ValueError(_INVALID) from e


def _parse(encoded: str) -> tuple[int, int, int, bytes, bytes]:
    parts = encoded.split(":")
    if len(parts) != 6 or parts[0] != "scrypt":
        raise ValueError(_INVALID)
    try:
        n, r, p = int(parts[1]), int(parts[2]), int(parts[3])
    except ValueError as e:
        raise ValueError(_INVALID) from e
    if n < _MIN_N or n & (n - 1) or r < 1 or p < 1:
        raise ValueError(_INVALID)
    return n, r, p, _unb64(parts[4]), _unb64(parts[5])


def _derive(password: str, salt: bytes, n: int, r: int, p: int, dklen: int) -> bytes:
    return hashlib.scrypt(
        password.encode("utf-8"), salt=salt, n=n, r=r, p=p, dklen=dklen, maxmem=_MAXMEM
    )


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(_SALT_LEN)
    digest = _derive(password, salt, _N, _R, _P, _DKLEN)
    return f"scrypt:{_N}:{_R}:{_P}:{_b64(salt)}:{_b64(digest)}"


def check_hash_format(encoded: str) -> None:
    _parse(encoded)


def verify_password(password: str, encoded: str) -> bool:
    try:
        n, r, p, salt, expected = _parse(encoded)
        actual = _derive(password, salt, n, r, p, len(expected))
    except ValueError:
        return False
    return hmac.compare_digest(actual, expected)


def _utcnow() -> datetime:
    return datetime.now(UTC)


class SessionStore:
    """In-memory sessions with an absolute TTL (lost on restart by design)."""

    def __init__(self, ttl: timedelta, clock: Callable[[], datetime] = _utcnow) -> None:
        self._ttl = ttl
        self._clock = clock
        self._expires: dict[str, datetime] = {}

    def _purge(self) -> None:
        now = self._clock()
        for sid in [k for k, exp in self._expires.items() if exp <= now]:
            del self._expires[sid]

    def create(self) -> str:
        self._purge()
        sid = secrets.token_urlsafe(32)
        self._expires[sid] = self._clock() + self._ttl
        return sid

    def valid(self, session_id: str | None) -> bool:
        self._purge()
        return session_id is not None and session_id in self._expires

    def delete(self, session_id: str | None) -> None:
        self._purge()
        if session_id is not None:
            self._expires.pop(session_id, None)


class LoginThrottle:
    """Blocks an IP after `limit` failures within `window`."""

    def __init__(
        self,
        limit: int = 5,
        window: timedelta = timedelta(minutes=15),
        clock: Callable[[], datetime] = _utcnow,
    ) -> None:
        self._limit = limit
        self._window = window
        self._clock = clock
        self._failures: dict[str, list[datetime]] = {}

    def _purge(self) -> None:
        cutoff = self._clock() - self._window
        for ip in list(self._failures):
            kept = [t for t in self._failures[ip] if t > cutoff]
            if kept:
                self._failures[ip] = kept
            else:
                del self._failures[ip]

    def blocked(self, ip: str) -> bool:
        self._purge()
        return len(self._failures.get(ip, ())) >= self._limit

    def failure(self, ip: str) -> None:
        self._purge()
        self._failures.setdefault(ip, []).append(self._clock())

    def success(self, ip: str) -> None:
        self._purge()
        self._failures.pop(ip, None)
