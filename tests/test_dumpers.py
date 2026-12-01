import asyncio
import os
import sys
from pathlib import Path
from typing import Any

import pytest

from db_backup.config import DbServer
from db_backup.dumpers import (
    SYSTEM_DATABASES,
    DumpError,
    MariaDbDumper,
    PostgresDumper,
    classify_stderr,
    make_dumper,
    select_databases,
)
from db_backup.dumpers.base import is_valid_database_name, run_listing
from db_backup.status import ErrorCategory


def server(**kw: Any) -> DbServer:
    base: dict[str, Any] = {
        "type": "mariadb",
        "host": "db.example",
        "port": None,
        "user": "bk",
        "password": "pw",
    }
    return DbServer(**(base | kw))


def test_mariadb_command_has_no_secret() -> None:
    argv, env = MariaDbDumper(server(password="pw")).dump_command("shop")
    assert argv[0] == "mariadb-dump" and "pw" not in " ".join(argv) and env["MYSQL_PWD"] == "pw"
    assert {"--single-transaction", "--routines", "--triggers", "--events"} <= set(argv)
    assert argv[-2:] == ["--databases", "shop"]
    assert "--host=db.example" in argv and "--user=bk" in argv
    assert not any(a.startswith("--port") for a in argv)


def test_mariadb_port() -> None:
    argv, _ = MariaDbDumper(server(port=3307)).dump_command("shop")
    assert "--port=3307" in argv


def test_pg_command() -> None:
    argv, env = PostgresDumper(server(type="postgresql", password="pw", port=5433)).dump_command(
        "shop"
    )
    assert argv[0] == "pg_dump" and "--format=custom" in argv and "--dbname=dbname='shop'" in argv
    assert "--no-password" in argv and "--port=5433" in argv
    assert env["PGPASSWORD"] == "pw" and "pw" not in " ".join(argv)


def test_make_dumper() -> None:
    assert isinstance(make_dumper(server()), MariaDbDumper)
    d = make_dumper(server(type="postgresql"))
    assert isinstance(d, PostgresDumper) and d.server_type == "postgresql"


def test_select_databases() -> None:
    assert select_databases(["mysql", "shop", "test_a", "crm"], "*", ("test_*",)) == [
        "crm",
        "shop",
    ]
    assert "sys" in SYSTEM_DATABASES


def test_select_explicit_keeps_order_and_system() -> None:
    assert select_databases(["a", "b"], ("z", "mysql", "a"), ("a",)) == ["z", "mysql"]


@pytest.mark.parametrize(
    "stderr, cat",
    [
        ("Access denied for user", "auth_failed"),
        ("password authentication failed for user", "auth_failed"),
        ("Can't connect to server", "connection_failed"),
        ("could not translate host name", "connection_failed"),
        ("Unknown database 'x'", "not_found"),
        ('database "x" does not exist', "not_found"),
        ("boom", "dump_failed"),
    ],
)
def test_classify_stderr(stderr: str, cat: str) -> None:
    assert classify_stderr(stderr) == cat


def _fake_exec(returncode: int, stdout: bytes, stderr: bytes) -> Any:
    class Proc:
        def __init__(self) -> None:
            self.returncode = returncode

        async def communicate(self) -> tuple[bytes, bytes]:
            return stdout, stderr

    calls: list[Any] = []

    async def fake(*argv: str, **kw: Any) -> Proc:
        calls.append((argv, kw))
        return Proc()

    fake.calls = calls  # type: ignore[attr-defined]
    return fake


async def test_list_databases_ok(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _fake_exec(0, b"shop\nmysql\n\ncrm\n", b"")
    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake)
    assert await MariaDbDumper(server()).list_databases() == ["shop", "mysql", "crm"]
    argv, kw = fake.calls[0]
    assert argv[0] == "mariadb" and "pw" not in " ".join(argv)
    assert kw["env"]["MYSQL_PWD"] == "pw"


async def test_pg_list_databases_argv(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _fake_exec(0, b"shop\n", b"")
    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake)
    await PostgresDumper(server(type="postgresql")).list_databases()
    argv, kw = fake.calls[0]
    assert argv[0] == "psql" and "--no-psqlrc" in argv and "--no-password" in argv
    assert kw["env"]["PGPASSWORD"] == "pw"


@pytest.mark.parametrize(
    "stderr, cat",
    [
        (b"Access denied for user 'bk'@'h'", ErrorCategory.AUTH_FAILED),
        (b"Can't connect to server on db.example", ErrorCategory.CONNECTION_FAILED),
        (b"weird", ErrorCategory.DISCOVERY_FAILED),
    ],
)
async def test_list_databases_errors(
    monkeypatch: pytest.MonkeyPatch, stderr: bytes, cat: ErrorCategory
) -> None:
    monkeypatch.setattr(asyncio, "create_subprocess_exec", _fake_exec(1, b"", stderr))
    with pytest.raises(DumpError) as ei:
        await MariaDbDumper(server()).list_databases()
    assert ei.value.category == cat
    assert "db.example" not in str(ei.value)


async def test_list_databases_missing_binary(monkeypatch: pytest.MonkeyPatch) -> None:
    async def boom(*a: Any, **k: Any) -> None:
        raise FileNotFoundError

    monkeypatch.setattr(asyncio, "create_subprocess_exec", boom)
    with pytest.raises(DumpError) as ei:
        await PostgresDumper(server(type="postgresql")).list_databases()
    assert ei.value.category == ErrorCategory.DISCOVERY_FAILED


async def test_run_listing_kills_child_on_cancel(tmp_path: Path) -> None:
    pidfile = tmp_path / "pid"
    code = f"import os,time; open({str(pidfile)!r},'w').write(str(os.getpid())); time.sleep(30)"
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.5):
            await run_listing([sys.executable, "-c", code], {})
    pid = int(pidfile.read_text())
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


# --- database-name injection (option / conninfo) ---------------------------------


@pytest.mark.parametrize(
    "name, quoted",
    [
        ("shop", "shop"),
        ("host=evil", "host=evil"),
        ("postgresql://evil/x", "postgresql://evil/x"),
        ("postgres://evil", "postgres://evil"),
        ("it's", "it\\'s"),
        ("back\\slash", "back\\\\slash"),
        ("a b' host=evil", "a b\\' host=evil"),
    ],
)
def test_pg_dbname_is_quoted_conninfo(name: str, quoted: str) -> None:
    argv, _ = PostgresDumper(server(type="postgresql")).dump_command(name)
    dbname = [a for a in argv if a.startswith("--dbname=")]
    assert dbname == [f"--dbname=dbname='{quoted}'"]
    assert "--host=db.example" in argv


@pytest.mark.parametrize(
    "name", ["-r", "--result-file=/tmp/x", "a/b", "a\nb", "a\x00b", "", ".", ".."]
)
def test_invalid_database_names_rejected(name: str) -> None:
    assert not is_valid_database_name(name)


@pytest.mark.parametrize("name", ["shop", "my-db", "my_db.v2", "datenbank-ü", "a=b", "x-"])
def test_valid_database_names(name: str) -> None:
    assert is_valid_database_name(name)


async def test_list_databases_tolerates_invalid_utf8(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(asyncio, "create_subprocess_exec", _fake_exec(0, b"shop\n\xff\xfe\n", b""))
    assert await MariaDbDumper(server()).list_databases() == ["shop", "��"]
