from __future__ import annotations

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from db_backup.schedule import expected_interval, next_run

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def test_next_run_in_tz() -> None:
    tz = ZoneInfo("Europe/Zurich")
    nr = next_run("0 2 * * *", NOW, tz)
    assert nr.tzinfo is not None
    assert nr == datetime(2026, 12, 2, 2, 0, tzinfo=tz)


def test_expected_interval_every_6h() -> None:
    assert expected_interval("0 */6 * * *", ZoneInfo("UTC"), NOW) == 6 * 3600


def test_expected_interval_irregular_is_max() -> None:
    assert expected_interval("0 1,2 * * *", ZoneInfo("UTC"), NOW) == 23 * 3600


def test_dst_spring_forward_zurich() -> None:
    tz = ZoneInfo("Europe/Zurich")
    after = datetime(2027, 3, 27, 3, 0, tzinfo=tz)
    nr = next_run("0 2 * * *", after, tz)
    assert after < nr <= after + timedelta(days=2)
    assert 23 * 3600 <= expected_interval("0 2 * * *", tz, after) <= 25 * 3600
