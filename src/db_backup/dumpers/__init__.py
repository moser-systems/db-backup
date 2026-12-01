from __future__ import annotations

from db_backup.config import DbServer
from db_backup.dumpers.base import (
    SYSTEM_DATABASES,
    Dumper,
    DumpError,
    classify_stderr,
    is_valid_database_name,
    select_databases,
)
from db_backup.dumpers.mariadb import MariaDbDumper
from db_backup.dumpers.postgresql import PostgresDumper

__all__ = [
    "SYSTEM_DATABASES",
    "DumpError",
    "Dumper",
    "MariaDbDumper",
    "PostgresDumper",
    "classify_stderr",
    "is_valid_database_name",
    "make_dumper",
    "select_databases",
]


def make_dumper(server: DbServer) -> Dumper:
    if server.type == "postgresql":
        return PostgresDumper(server)
    return MariaDbDumper(server)
