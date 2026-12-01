import shutil
from collections.abc import Callable, Iterator

import pytest

from db_backup.config import FtpTarget
from tests.storage import ftp_cases

pytestmark = pytest.mark.integration

USER = "backup"
PASSWORD = "backup-pw"
PASV_MIN = 21100
PASV_MAX = 21110


@pytest.fixture(scope="module")
def ftp_container() -> Iterator[tuple[str, int]]:
    if shutil.which("docker") is None:
        pytest.skip("docker not available")
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.waiting_utils import wait_for_logs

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
        wait_for_logs(container, "passive_max_port", timeout=30)
    except Exception as e:  # docker daemon unreachable / image unavailable
        pytest.skip(f"cannot start FTP container: {e}")
    try:
        yield "127.0.0.1", 2121
    finally:
        container.stop()


@pytest.fixture
def cfg_factory(ftp_container: tuple[str, int]) -> Callable[[str], FtpTarget]:
    host, port = ftp_container

    def make(path: str) -> FtpTarget:
        return FtpTarget.model_validate(
            {"type": "ftp", "host": host, "port": port, "path": path, "user": USER,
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
