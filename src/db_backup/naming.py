from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

_TS_FORMAT = "%Y%m%dT%H%M%SZ"
_TS_LEN = 16
KNOWN_EXTS = frozenset({"sql.zst", "sql.gz", "sql", "dump"})
_MARIADB_EXTS = {"zstd": "sql.zst", "gzip": "sql.gz", "none": "sql"}


@dataclass(frozen=True)
class BackupRef:
    job: str
    database: str
    timestamp: datetime
    ext: str
    key: str


def extension_for(server_type: str, compression: str) -> str:
    if server_type == "postgresql":
        return "dump"
    return _MARIADB_EXTS[compression]


def backup_key(job: str, database: str, ts: datetime, ext: str) -> str:
    stamp = ts.astimezone(UTC).strftime(_TS_FORMAT)
    return f"{job}/{database}/{database}-{stamp}.{ext}"


def parse_backup_key(key: str) -> BackupRef | None:
    parts = key.split("/")
    if len(parts) != 3 or not all(parts):
        return None
    job, database, filename = parts
    prefix = f"{database}-"
    if not filename.startswith(prefix):
        return None
    rest = filename[len(prefix) :]
    if len(rest) <= _TS_LEN + 1 or rest[_TS_LEN] != ".":
        return None
    ext = rest[_TS_LEN + 1 :]
    if ext not in KNOWN_EXTS:
        return None
    try:
        ts = datetime.strptime(rest[:_TS_LEN], _TS_FORMAT).replace(tzinfo=UTC)
    except ValueError:
        return None
    return BackupRef(job, database, ts, ext, key)
