from __future__ import annotations

from db_backup.config import DbServer
from db_backup.dumpers.base import run_listing


class MariaDbDumper:
    server_type = "mariadb"

    def __init__(self, server: DbServer) -> None:
        self._server = server

    def _connection_args(self) -> list[str]:
        # --protocol=TCP: without it the client silently uses a unix socket for
        # host "localhost" and ignores --port.
        args = ["--protocol=TCP", f"--host={self._server.host}", f"--user={self._server.user}"]
        if self._server.port is not None:
            args.append(f"--port={self._server.port}")
        return args

    def _env(self) -> dict[str, str]:
        return {"MYSQL_PWD": self._server.password.get_secret_value()}

    async def list_databases(self) -> list[str]:
        argv = ["mariadb", *self._connection_args(), "-N", "-B", "-e", "SHOW DATABASES"]
        return await run_listing(argv, self._env())

    def dump_command(self, database: str) -> tuple[list[str], dict[str, str]]:
        argv = [
            "mariadb-dump",
            *self._connection_args(),
            "--single-transaction",
            "--routines",
            "--triggers",
            "--events",
            "--databases",
            database,
        ]
        return argv, self._env()
