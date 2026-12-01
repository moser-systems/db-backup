"""End-to-end probe: real dump via run_job → LocalStorage → restore → row count."""

import os
import shutil
import subprocess
from collections.abc import Iterator
from compression import zstd
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from db_backup.config import DbServer, Job, Retention
from db_backup.dumpers import MariaDbDumper, PostgresDumper
from db_backup.runner import run_job
from db_backup.storage.local import LocalStorage
from tests.fakes import RecordingRecorder

pytestmark = pytest.mark.integration

ROWS = 100


def _need(*binaries: str) -> None:
    if shutil.which("docker") is None:
        pytest.skip("docker not available")
    for b in binaries:
        if shutil.which(b) is None:
            pytest.skip(f"{b} not on PATH")


@pytest.fixture(scope="module")
def mariadb() -> Iterator[Any]:
    _need("mariadb", "mariadb-dump")
    from testcontainers.mysql import MySqlContainer

    try:
        c = MySqlContainer(
            "mariadb:11", username="bk", password="pw", root_password="rootpw", dbname="shop"
        )
        c.start()
    except Exception as e:
        pytest.skip(f"cannot start MariaDB container: {e}")
    try:
        yield c
    finally:
        c.stop()


@pytest.fixture(scope="module")
def postgres() -> Iterator[Any]:
    _need("psql", "pg_dump", "pg_restore")
    from testcontainers.postgres import PostgresContainer

    try:
        c = PostgresContainer("postgres:18", username="bk", password="pw", dbname="shop")
        c.start()
    except Exception as e:
        pytest.skip(f"cannot start Postgres container: {e}")
    try:
        yield c
    finally:
        c.stop()


def _server(c: Any, type_: str, port: int, user: str = "bk", password: str = "pw") -> DbServer:
    return DbServer(
        type=type_,  # type: ignore[arg-type]
        host=c.get_container_host_ip(),
        port=int(c.get_exposed_port(port)),
        user=user,
        password=password,  # type: ignore[arg-type]
    )


def _job(server: DbServer, compression: str) -> Job:
    return Job(
        name="probe",
        server_name="db",
        server=server,
        databases=("shop",),
        exclude=(),
        schedule="0 2 * * *",
        targets=("local",),
        retention=Retention(keep_last=3),
        compression=compression,
        timeout=timedelta(minutes=5),
    )


def _mariadb(s: DbServer, sql: str, stdin: bytes | None = None) -> str:
    argv = ["mariadb", "--protocol=TCP", f"--host={s.host}", f"--port={s.port}", f"--user={s.user}"]
    argv += ["-N", "-B", "-e", sql] if stdin is None else []
    env = os.environ | {"MYSQL_PWD": s.password.get_secret_value()}
    return subprocess.run(
        argv, env=env, input=stdin, capture_output=True, check=True
    ).stdout.decode()


def _pg_env(s: DbServer) -> dict[str, str]:
    return os.environ | {"PGPASSWORD": s.password.get_secret_value()}


def _pg_conn(s: DbServer) -> list[str]:
    return [f"--host={s.host}", f"--port={s.port}", f"--username={s.user}", "--no-password"]


def _psql(s: DbServer, db: str, sql: str) -> str:
    argv = ["psql", *_pg_conn(s), f"--dbname={db}", "-tA", "-v", "ON_ERROR_STOP=1", "-c", sql]
    return subprocess.run(argv, env=_pg_env(s), capture_output=True, check=True).stdout.decode()


async def _backup(job: Job, dumper: Any, root: Path) -> Path:
    recorder = RecordingRecorder()
    await run_job(job, dumper, {"local": LocalStorage("local", root)}, recorder)
    assert recorder.failures == []
    (result,) = recorder.results
    (target,) = result.targets
    assert target.ok and target.key is not None, target
    return root / target.key


async def test_mariadb_backup_restores(mariadb: Any, tmp_path: Path) -> None:
    root_srv = _server(mariadb, "mariadb", 3306, user="root", password="rootpw")
    _mariadb(root_srv, "CREATE TABLE shop.t (id int)")
    values = ",".join(f"({i})" for i in range(1, ROWS + 1))
    _mariadb(root_srv, f"INSERT INTO shop.t VALUES {values}")

    path = await _backup(
        _job(_server(mariadb, "mariadb", 3306), "zstd"),
        MariaDbDumper(_server(mariadb, "mariadb", 3306)),
        tmp_path,
    )
    assert path.name.endswith(".sql.zst")

    # Fresh database: drop it, then the dump (--databases) recreates it.
    _mariadb(root_srv, "DROP DATABASE shop")
    _mariadb(root_srv, "", stdin=zstd.decompress(path.read_bytes()))
    assert _mariadb(root_srv, "SELECT count(*) FROM shop.t").strip() == str(ROWS)


async def test_postgres_backup_restores(postgres: Any, tmp_path: Path) -> None:
    srv = _server(postgres, "postgresql", 5432)
    _psql(srv, "shop", "CREATE TABLE t (id int)")
    _psql(srv, "shop", f"INSERT INTO t SELECT generate_series(1, {ROWS})")

    path = await _backup(_job(srv, "zstd"), PostgresDumper(srv), tmp_path)
    assert path.name.endswith(".dump")

    _psql(srv, "postgres", "CREATE DATABASE restored")
    proc = subprocess.run(
        ["pg_restore", *_pg_conn(srv), "--dbname=restored", "--no-owner", str(path)],
        env=_pg_env(srv),
        capture_output=True,
    )
    assert proc.returncode == 0, proc.stderr.decode(errors="replace")
    assert _psql(srv, "restored", "SELECT count(*) FROM t").strip() == str(ROWS)
