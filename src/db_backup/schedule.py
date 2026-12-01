from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

from croniter import croniter

_LOOKAHEAD = 10


def next_run(cron: str, after: datetime, tz: ZoneInfo) -> datetime:
    start = after.astimezone(tz)
    nxt: datetime = croniter(cron, start).get_next(datetime)
    return nxt.astimezone(tz)


def expected_interval(cron: str, tz: ZoneInfo, now: datetime) -> float:
    """Max gap in seconds over the next fire times (conservative)."""
    it = croniter(cron, now.astimezone(tz))
    times: list[datetime] = [it.get_next(datetime) for _ in range(_LOOKAHEAD + 1)]
    return max((b - a).total_seconds() for a, b in zip(times, times[1:], strict=False))
