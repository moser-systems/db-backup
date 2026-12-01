import shutil
from collections.abc import Iterator
from typing import Any

import pytest

from db_backup.config import DbServer
from db_backup.dumpers import DumpError, MariaDbDumper, PostgresDumper
from db_backup.status import ErrorCategory

pytestmark = pytest.mark.integration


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
        c = MySqlContainer("mariadb:11", username="bk", password="pw", dbname="shop")
        c.start()
    except Exception as e:
        pytest.skip(f"cannot start MariaDB container: {e}")
    try:
        yield c
    finally:
        c.stop()


@pytest.fixture(scope="module")
def postgres() -> Iterator[Any]:
    _need("psql", "pg_dump")
    from testcontainers.postgres import PostgresContainer

    try:
        c = PostgresContainer("postgres:16", username="bk", password="pw", dbname="shop")
        c.start()
    except Exception as e:
        pytest.skip(f"cannot start Postgres container: {e}")
    try:
        yield c
    finally:
        c.stop()


def _server(c: Any, type_: str, port_arg: int, password: str = "pw") -> DbServer:
    return DbServer(
        type=type_,  # type: ignore[arg-type]
        host=c.get_container_host_ip(),
        port=int(c.get_exposed_port(port_arg)),
        user="bk",
        password=password,  # type: ignore[arg-type]
    )


async def test_mariadb_list(mariadb: Any) -> None:
    dbs = await MariaDbDumper(_server(mariadb, "mariadb", 3306)).list_databases()
    assert "shop" in dbs and "information_schema" in dbs


async def test_mariadb_wrong_password(mariadb: Any) -> None:
    with pytest.raises(DumpError) as ei:
        await MariaDbDumper(_server(mariadb, "mariadb", 3306, "bad")).list_databases()
    assert ei.value.category == ErrorCategory.AUTH_FAILED


async def test_postgres_list(postgres: Any) -> None:
    dbs = await PostgresDumper(_server(postgres, "postgresql", 5432)).list_databases()
    assert "shop" in dbs and "template0" not in dbs and "template1" not in dbs


async def test_postgres_wrong_password(postgres: Any) -> None:
    with pytest.raises(DumpError) as ei:
        await PostgresDumper(_server(postgres, "postgresql", 5432, "bad")).list_databases()
    assert ei.value.category == ErrorCategory.AUTH_FAILED
