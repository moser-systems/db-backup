import io
import sys
from datetime import UTC, datetime, timedelta

import pytest

from db_backup.__main__ import main
from db_backup.auth import (
    LoginThrottle,
    SessionStore,
    check_hash_format,
    hash_password,
    verify_password,
)


def test_hash_roundtrip() -> None:
    h = hash_password("s3cret")
    assert h.startswith("scrypt:16384:8:1:")
    assert verify_password("s3cret", h)
    assert not verify_password("wrong", h)
    assert hash_password("s3cret") != h


@pytest.mark.parametrize(
    "bad",
    ["", "change-me", "scrypt:16384:8:1:abc", "bcrypt:1:2:3:a:b", "scrypt:x:8:1:a:b"],
)
def test_check_hash_format_rejects(bad: str) -> None:
    with pytest.raises(ValueError, match="db-backup hash-password"):
        check_hash_format(bad)


def test_check_hash_format_accepts_generated() -> None:
    check_hash_format(hash_password("pw"))


def test_verify_malformed_is_false() -> None:
    assert verify_password("x", "garbage") is False


def test_cli_hash_password(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "stdin", io.StringIO("pw\n"))
    monkeypatch.setattr(sys, "argv", ["db-backup", "hash-password"])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 0
    out, err = capsys.readouterr()
    assert verify_password("pw", out.strip())
    assert "pw" not in err


def test_cli_empty_password_exits_2(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "stdin", io.StringIO("\n"))
    monkeypatch.setattr(sys, "argv", ["db-backup", "hash-password"])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    assert capsys.readouterr().out == ""


class FakeClock:
    def __init__(self) -> None:
        self.now = datetime(2026, 1, 1, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **kw: float) -> None:
        self.now += timedelta(**kw)


def test_session_create_valid_delete() -> None:
    store = SessionStore(timedelta(hours=1), clock=FakeClock())
    sid = store.create()
    assert len(sid) >= 43
    assert store.valid(sid)
    store.delete(sid)
    assert not store.valid(sid)
    store.delete(sid)
    store.delete(None)


def test_session_expires_after_ttl() -> None:
    clock = FakeClock()
    store = SessionStore(timedelta(minutes=10), clock=clock)
    sid = store.create()
    clock.advance(minutes=10, seconds=-1)
    assert store.valid(sid)
    clock.advance(seconds=1)
    assert not store.valid(sid)


def test_session_unknown_and_none_invalid() -> None:
    store = SessionStore(timedelta(hours=1), clock=FakeClock())
    assert not store.valid(None)
    assert not store.valid("nope")


def test_throttle_blocks_after_5_in_window() -> None:
    t = LoginThrottle(clock=FakeClock())
    for _ in range(4):
        t.failure("1.1.1.1")
    assert not t.blocked("1.1.1.1")
    t.failure("1.1.1.1")
    assert t.blocked("1.1.1.1")


def test_throttle_unblocks_when_oldest_leaves_window() -> None:
    clock = FakeClock()
    t = LoginThrottle(clock=clock)
    for _ in range(5):
        t.failure("ip")
        clock.advance(minutes=1)
    assert t.blocked("ip")
    clock.advance(minutes=10, seconds=-1)  # oldest at exactly 15 min - 1s
    assert t.blocked("ip")
    clock.advance(seconds=1)
    assert not t.blocked("ip")


def test_throttle_success_resets() -> None:
    t = LoginThrottle(clock=FakeClock())
    for _ in range(5):
        t.failure("ip")
    t.success("ip")
    assert not t.blocked("ip")


def test_throttle_per_ip() -> None:
    t = LoginThrottle(clock=FakeClock())
    for _ in range(5):
        t.failure("a")
    assert t.blocked("a")
    assert not t.blocked("b")
