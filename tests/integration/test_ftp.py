import ftplib
import shutil
import time
from collections.abc import Callable, Iterator

import pytest

from db_backup.config import FtpTarget
from tests.storage import ftp_cases

pytestmark = pytest.mark.integration

USER = "backup"
PASSWORD = "backup-pw"
HOME = f"/ftp/{USER}"  # delfer/alpine-ftp-server default home
PASV_MIN = 21100
PASV_MAX = 21110


def _wait_for_login(host: str, port: int, timeout: float = 60.0) -> None:
    """vsftpd logs nothing useful on start; poll until a login succeeds."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            with ftplib.FTP() as ftp:
                ftp.connect(host, port, timeout=5)
                ftp.login(USER, PASSWORD)
                return
        except OSError, EOFError, ftplib.Error:  # EOFError: port open, vsftpd not up yet
            if time.monotonic() > deadline:
                raise
            time.sleep(1)


@pytest.fixture(scope="module")
def ftp_container() -> Iterator[tuple[str, int]]:
    if shutil.which("docker") is None:
        pytest.skip("docker not available")
    from testcontainers.core.container import DockerContainer

    try:
        container = (
            DockerContainer("delfer/alpine-ftp-server")
            .with_env("USERS", f"{USER}|{PASSWORD}")
            .with_env("MIN_PORT", str(PASV_MIN))
            .with_env("MAX_PORT", str(PASV_MAX))
            .with_env("ADDRESS", "127.0.0.1")
            .with_bind_ports(21, 2121)
        )
        for p in range(PASV_MIN, PASV_MAX + 1):
            container.with_bind_ports(p, p)
        container.start()
        _wait_for_login("127.0.0.1", 2121)
    except Exception as e:  # docker daemon unreachable / image unavailable
        pytest.skip(f"cannot start FTP container: {e!r}")
    try:
        yield "127.0.0.1", 2121
    finally:
        container.stop()


@pytest.fixture
def cfg_factory(ftp_container: tuple[str, int]) -> Callable[[str], FtpTarget]:
    host, port = ftp_container

    def make(path: str) -> FtpTarget:
        # The image does not chroot users: "/" is the container root (not writable), so every
        # test root lives below the user's home.
        return FtpTarget.model_validate(
            {"type": "ftp", "host": host, "port": port, "path": f"{HOME}{path}", "user": USER,
             "password": PASSWORD}
        )  # fmt: skip

    return make


async def test_ftp_contract(cfg_factory):
    await ftp_cases.case_contract(cfg_factory)


async def test_ftp_commit_overwrites_existing(cfg_factory):
    await ftp_cases.case_commit_overwrites_existing(cfg_factory)


async def test_ftp_abort_removes_partial(cfg_factory):
    await ftp_cases.case_abort_removes_partial(cfg_factory)


async def test_ftp_list_ignores_partial_returns_foreign(cfg_factory):
    await ftp_cases.case_list_ignores_partial_returns_foreign(cfg_factory)


async def test_ftp_prefix_contract(cfg_factory):
    await ftp_cases.case_prefix_contract(cfg_factory)
