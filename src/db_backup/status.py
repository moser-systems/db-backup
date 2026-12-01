from __future__ import annotations

from datetime import datetime
from enum import StrEnum

OVERDUE_FACTOR = 1.5


class ErrorCategory(StrEnum):
    AUTH_FAILED = "auth_failed"
    CONNECTION_FAILED = "connection_failed"
    NOT_FOUND = "not_found"
    DUMP_FAILED = "dump_failed"
    UPLOAD_FAILED = "upload_failed"
    TIMEOUT = "timeout"
    DISCOVERY_FAILED = "discovery_failed"


class Status(StrEnum):
    OK = "ok"
    OVERDUE = "overdue"
    FAILED = "failed"
    UNKNOWN = "unknown"


def classify(
    *,
    last_success: datetime | None,
    last_ok: bool | None,
    expected_interval: float,
    now: datetime,
    known: bool,
) -> Status:
    if not known:
        return Status.UNKNOWN
    if last_ok is False:
        return Status.FAILED
    if last_success is None:
        return Status.OVERDUE
    if (now - last_success).total_seconds() > OVERDUE_FACTOR * expected_interval:
        return Status.OVERDUE
    return Status.OK
