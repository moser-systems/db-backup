from __future__ import annotations

from db_backup.config import DbServer
from db_backup.dumpers.base import run_listing

_LIST_SQL = "SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate"


def _quote_conninfo(value: str) -> str:
    """Escape a value for a single-quoted libpq conninfo string."""
    return value.replace("\\", "\\\\").replace("'", "\\'")


class PostgresDumper:
    server_type = "postgresql"

    def __init__(self, server: DbServer) -> None:
        self._server = server

    def _connection_args(self) -> list[str]:
        args = [f"--host={self._server.host}", f"--username={self._server.user}", "--no-password"]
        if self._server.port is not None:
            args.append(f"--port={self._server.port}")
        return args

    def _env(self) -> dict[str, str]:
        return {"PGPASSWORD": self._server.password.get_secret_value()}

    async def list_databases(self) -> list[str]:
        argv = [
            "psql",
            *self._connection_args(),
            "--no-psqlrc",
            "-At",
            "-d",
            "postgres",
            "-c",
            _LIST_SQL,
        ]
        return await run_listing(argv, self._env())

    def dump_command(self, database: str) -> tuple[list[str], dict[str, str]]:
        # Always pass a quoted conninfo: a bare name containing "=" or starting with
        # "postgresql://" would itself be parsed as a conninfo and could override --host.
        dbname = f"--dbname=dbname='{_quote_conninfo(database)}'"
        argv = ["pg_dump", *self._connection_args(), "--format=custom", dbname]
        return argv, self._env()
