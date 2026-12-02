import io
import sys

import pytest

from db_backup.__main__ import main
from db_backup.auth import check_hash_format, hash_password, verify_password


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
