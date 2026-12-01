"""FTP storage against an in-process pyftpdlib server (no Docker)."""

import ssl
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from pyftpdlib.authorizers import DummyAuthorizer
from pyftpdlib.handlers import FTPHandler
from pyftpdlib.servers import FTPServer

from db_backup.config import FtpTarget
from db_backup.storage import build_storage
from db_backup.storage import ftp as ftp_module
from db_backup.storage.ftp import FtpStorage
from tests.storage import ftp_cases

USER = "backup"
PASSWORD = "pw-test"


@pytest.fixture(scope="module")
def ftp_server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[str, int, Path]]:
    home = tmp_path_factory.mktemp("ftp-home")
    authorizer = DummyAuthorizer()
    authorizer.add_user(USER, PASSWORD, str(home), perm="elradfmwMT")

    class Handler(FTPHandler):
        auth_failed_timeout = 0

    Handler.authorizer = authorizer
    server = FTPServer(("127.0.0.1", 0), Handler)
    host, port = server.address[:2]
    stop = threading.Event()

    def serve() -> None:
        while not stop.is_set():
            server.serve_forever(timeout=0.05, blocking=False)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield host, port, home
    finally:
        stop.set()
        thread.join(timeout=5)
        server.close_all()


@pytest.fixture
def cfg_factory(ftp_server: tuple[str, int, Path]) -> Callable[[str], FtpTarget]:
    host, port, _ = ftp_server

    def make(path: str) -> FtpTarget:
        return FtpTarget.model_validate(
            {"type": "ftp", "host": host, "port": port, "path": path, "user": USER,
             "password": PASSWORD}
        )  # fmt: skip

    return make


@pytest.mark.parametrize(
    "case",
    [
        ftp_cases.case_contract,
        ftp_cases.case_root_isolation,
        ftp_cases.case_list_ignores_partial_returns_foreign,
        ftp_cases.case_list_missing_root_is_empty,
        ftp_cases.case_commit_overwrites_existing,
        ftp_cases.case_delete_missing_is_ok_and_prunes_parents,
        ftp_cases.case_abort_removes_partial,
        ftp_cases.case_writer_refuses_reuse_after_commit,
        ftp_cases.case_failed_write_aborts_and_refuses_reuse,
        ftp_cases.case_failed_commit_aborts,
        ftp_cases.case_escaping_keys_rejected,
        ftp_cases.case_wrong_password_is_storage_error_without_secret,
        ftp_cases.case_connection_refused_is_storage_error,
    ],
    ids=lambda c: c.__name__.removeprefix("case_"),
)
async def test_ftp_local(case, cfg_factory):
    await case(cfg_factory)


def _tls_cfg() -> FtpTarget:
    return FtpTarget.model_validate(
        {"type": "ftp", "host": "ftp.example", "tls": True, "user": "u", "password": "p"}
    )


def _mock_client_class(monkeypatch) -> MagicMock:
    cls = MagicMock()
    client = MagicMock()
    for name in ("connect", "upgrade_to_tls", "login", "quit", "exists"):
        setattr(client, name, AsyncMock())
    client.exists.return_value = False
    cls.return_value = client
    monkeypatch.setattr(ftp_module.aioftp, "Client", cls)
    return cls


async def test_tls_true_upgrades_with_ssl_context(monkeypatch):
    cls = _mock_client_class(monkeypatch)
    assert await FtpStorage("ftp", _tls_cfg()).list() == []
    client = cls.return_value
    (ctx,) = client.upgrade_to_tls.call_args.args
    assert isinstance(ctx, ssl.SSLContext)
    # AUTH TLS must happen before the password is sent
    names = [c[0] for c in client.method_calls]
    assert names.index("upgrade_to_tls") < names.index("login")


async def test_tls_false_does_not_upgrade(monkeypatch):
    cls = _mock_client_class(monkeypatch)
    cfg = _tls_cfg().model_copy(update={"tls": False})
    await FtpStorage("ftp", cfg).list()
    cls.return_value.upgrade_to_tls.assert_not_called()


def test_build_storage_ftp():
    assert isinstance(build_storage("f", _tls_cfg()), FtpStorage)
