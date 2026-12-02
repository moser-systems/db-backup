from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest

from db_backup.naming import BackupRef, backup_key, extension_for, parse_backup_key


@pytest.mark.parametrize("db", ["shop", "my-db", "a.b_c", "dätä", "x-20250101T000000Z"])
def test_key_roundtrip(db: str) -> None:
    ts = datetime(2026, 12, 1, 2, 0, tzinfo=UTC)
    key = backup_key("job1", db, ts, "sql.zst")
    assert key == f"job1/{db}/{db}-20261201T020000Z.sql.zst"
    assert parse_backup_key(key) == BackupRef("job1", db, ts, "sql.zst", key)


@pytest.mark.parametrize(
    "key",
    [
        "job1/shop/shop-20261201T020000Z.sql.zst.partial",
        "job1/shop/other-20261201T020000Z.sql",
        "job1/shop/readme.txt",
        "shop-20261201T020000Z.sql",
        "a/job1/shop/shop-20261201T020000Z.sql",
        "job1/shop/shop-20261301T020000Z.sql",
        "job1/shop/shop-20261201T020000Z.tar",
    ],
)
def test_parse_rejects_foreign(key: str) -> None:
    assert parse_backup_key(key) is None


def test_backup_key_converts_to_utc() -> None:
    ts = datetime(2026, 12, 1, 3, 0, tzinfo=timezone(timedelta(hours=1)))
    assert backup_key("j", "d", ts, "dump") == "j/d/d-20261201T020000Z.dump"


@pytest.mark.parametrize("ext", ["sql.zst", "sql.gz", "sql", "dump"])
def test_parse_known_exts(ext: str) -> None:
    key = f"j/d/d-20261201T020000Z.{ext}"
    ref = parse_backup_key(key)
    assert ref is not None
    assert ref.ext == ext


def test_extension_for() -> None:
    assert extension_for("mariadb", "gzip") == "sql.gz"
    assert extension_for("mariadb", "zstd") == "sql.zst"
    assert extension_for("mariadb", "none") == "sql"
    assert extension_for("postgresql", "zstd") == "dump"


def test_history_file_is_not_a_backup() -> None:
    assert parse_backup_key("j/history/history.json") is None
    assert parse_backup_key("j/shop/history.json") is None
