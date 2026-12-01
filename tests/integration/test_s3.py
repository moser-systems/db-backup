import asyncio
import shutil
from collections.abc import AsyncIterator, Callable, Iterator

import aioboto3
import pytest

from db_backup.config import S3Target
from tests.storage import s3_cases

pytestmark = pytest.mark.integration

BUCKET = "backups"


SEAWEEDFS_IMAGE = "chrislusf/seaweedfs:4.56"
ACCESS_KEY = "test-access"
SECRET_KEY = "test-secret"


def _endpoint(container: object) -> str:
    host = container.get_container_host_ip()  # type: ignore[attr-defined]
    port = container.get_exposed_port(8333)  # type: ignore[attr-defined]
    return f"http://{host}:{port}"


async def _wait_ready(endpoint: str, timeout: float = 60.0) -> None:
    """Poll until the S3 gateway answers (SeaweedFS starts master, volume, filer and s3)."""
    session = aioboto3.Session(
        aws_access_key_id=ACCESS_KEY, aws_secret_access_key=SECRET_KEY, region_name="us-east-1"
    )
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        try:
            async with session.client("s3", endpoint_url=endpoint) as c:
                await c.list_buckets()
                return
        except Exception:
            if asyncio.get_running_loop().time() > deadline:
                raise
            await asyncio.sleep(1)


@pytest.fixture(scope="module")
def s3_server() -> Iterator[str]:
    """S3-compatible server (SeaweedFS; the minio/minio image is no longer published)."""
    if shutil.which("docker") is None:
        pytest.skip("docker not available")
    from testcontainers.core.container import DockerContainer

    try:
        container = (
            DockerContainer(SEAWEEDFS_IMAGE)
            .with_command("server -s3 -dir=/data -ip.bind=0.0.0.0")
            .with_exposed_ports(8333)
        )
        container.start()
        endpoint = _endpoint(container)
        asyncio.run(_wait_ready(endpoint))
    except Exception as e:  # docker daemon unreachable / image unavailable
        pytest.skip(f"cannot start S3 container: {e!r}")
    try:
        yield endpoint
    finally:
        container.stop()


@pytest.fixture
async def s3_client(s3_server: str) -> AsyncIterator[object]:
    session = aioboto3.Session(
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name="us-east-1",
    )
    async with session.client("s3", endpoint_url=s3_server) as c:
        try:
            await c.create_bucket(Bucket=BUCKET)
        except c.exceptions.BucketAlreadyOwnedByYou, c.exceptions.BucketAlreadyExists:
            pass
        yield c


@pytest.fixture
def cfg_factory(s3_server: str, s3_client: object) -> Callable[[str], S3Target]:
    def make(prefix: str) -> S3Target:
        return S3Target.model_validate(
            {
                "type": "s3",
                "endpoint": s3_server,
                "bucket": BUCKET,
                "prefix": prefix,
                "access_key": ACCESS_KEY,
                "secret_key": SECRET_KEY,
            }
        )

    return make


async def test_s3_contract(cfg_factory):
    await s3_cases.case_contract(cfg_factory)


async def test_multipart_large_object(cfg_factory):
    await s3_cases.case_multipart_large_object(cfg_factory)


async def test_abort_leaves_no_upload(cfg_factory, s3_client):
    await s3_cases.case_abort_leaves_no_upload(cfg_factory, s3_client)


async def test_s3_prefix_contract(cfg_factory):
    await s3_cases.case_prefix_contract(cfg_factory)
