from __future__ import annotations

from datetime import UTC, datetime, timedelta

from db_backup.status import ErrorCategory, Status, classify

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
IV = 3600.0


def _c(**kw: object) -> Status:
    args: dict[str, object] = {
        "last_success": NOW - timedelta(seconds=10),
        "last_ok": True,
        "expected_interval": IV,
        "now": NOW,
        "known": True,
    }
    args.update(kw)
    return classify(**args)  # type: ignore[arg-type]


def test_classify_matrix() -> None:
    assert _c(known=False, last_ok=False) == Status.UNKNOWN
    assert _c(last_ok=False) == Status.FAILED
    assert _c(last_success=None, last_ok=None) == Status.OVERDUE
    assert _c(last_success=NOW - timedelta(seconds=1.5 * IV)) == Status.OK
    assert _c(last_success=NOW - timedelta(seconds=1.5 * IV + 1)) == Status.OVERDUE
    assert _c(last_ok=None) == Status.OK


def test_strings() -> None:
    assert [s.value for s in Status] == ["ok", "overdue", "failed", "unknown"]
    assert {e.value for e in ErrorCategory} == {
        "auth_failed",
        "connection_failed",
        "not_found",
        "dump_failed",
        "upload_failed",
        "timeout",
        "discovery_failed",
    }
