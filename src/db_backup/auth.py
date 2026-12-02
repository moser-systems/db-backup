"""Admin password hashing (scrypt, stdlib only)."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import secrets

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
