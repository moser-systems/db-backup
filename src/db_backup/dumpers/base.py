from __future__ import annotations

import asyncio
import os
import re
from collections.abc import Sequence
from fnmatch import fnmatchcase
from typing import Literal, Protocol

from db_backup.status import ErrorCategory

SYSTEM_DATABASES = frozenset(
    {"information_schema", "performance_schema", "mysql", "sys", "template0", "template1"}
)

_DISCOVERY_CATEGORIES = frozenset(
    {ErrorCategory.AUTH_FAILED, ErrorCategory.CONNECTION_FAILED, ErrorCategory.NOT_FOUND}
)

# Matched case-insensitively, in order; first hit wins.
_PATTERNS: tuple[tuple[ErrorCategory, re.Pattern[str]], ...] = (
    (
        ErrorCategory.AUTH_FAILED,
        re.compile(r"access denied|authentication failed|password authentication", re.I),
    ),
    (
        ErrorCategory.CONNECTION_FAILED,
        re.compile(
            r"can't connect|cannot connect|could not connect|could not translate host"
            r"|connection refused|connection timed out|unknown mysql server host"
            r"|lost connection|no route to host|name or service not known",
            re.I,
        ),
    ),
    (
        ErrorCategory.NOT_FOUND,
        re.compile(r"unknown database|database \"[^\"]*\" does not exist", re.I),
    ),
)


class DumpError(Exception):
    """Failure with a user-safe category. `detail` (raw stderr) is for logs only."""

    def __init__(self, category: ErrorCategory, detail: str = "") -> None:
        super().__init__(category.value)
        self.category = category
        self.detail = detail


class Dumper(Protocol):
    server_type: str

    async def list_databases(self) -> list[str]: ...

    def dump_command(self, database: str) -> tuple[list[str], dict[str, str]]: ...


_FORBIDDEN_IN_NAME = frozenset("/\x00\n\r")


def is_valid_database_name(name: str) -> bool:
    """Whether ``name`` is safe to hand to the dump tools and to use in an object key.

    Rejected: names starting with ``-`` (parsed as a dump-tool option), names with
    ``/`` (would create keys retention/reconcile cannot see), NUL/newlines, and
    empty/``.``/``..`` (invalid key segments). Shared by all engines.
    """
    if name in ("", ".", ".."):
        return False
    return not name.startswith("-") and not any(c in _FORBIDDEN_IN_NAME for c in name)


def classify_stderr(stderr: str) -> ErrorCategory:
    for category, pattern in _PATTERNS:
        if pattern.search(stderr):
            return category
    return ErrorCategory.DUMP_FAILED


def select_databases(
    available: list[str],
    spec: Literal["*"] | tuple[str, ...],
    exclude: tuple[str, ...],
) -> list[str]:
    def excluded(name: str) -> bool:
        return any(fnmatchcase(name, pattern) for pattern in exclude)

    if spec == "*":
        return sorted(d for d in available if d not in SYSTEM_DATABASES and not excluded(d))
    return [d for d in spec if not excluded(d)]


async def run_listing(argv: Sequence[str], env: dict[str, str]) -> list[str]:
    """Run a listing client (password only via env); one database name per stdout line."""
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            env=os.environ | env,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except (FileNotFoundError, PermissionError) as e:
        raise DumpError(ErrorCategory.DISCOVERY_FAILED, str(e)) from e
    try:
        stdout, stderr = await proc.communicate()
    except BaseException:
        # Cancelled (timeout/shutdown): don't leak the child or its pipe transports.
        if proc.returncode is None:
            proc.kill()
            await asyncio.shield(proc.wait())
        raise
    if proc.returncode != 0:
        text = stderr.decode(errors="replace")
        category = classify_stderr(text)
        if category not in _DISCOVERY_CATEGORIES:
            category = ErrorCategory.DISCOVERY_FAILED
        raise DumpError(category, text)
    # Lenient decode: an odd name must not crash discovery for the whole job.
    return [line for line in stdout.decode(errors="replace").splitlines() if line.strip()]
