import shutil
from collections.abc import AsyncIterator, Callable, Iterator

import aioboto3
import pytest

from db_backup.config import S3Target
from tests.storage import s3_cases

pytestmark = pytest.mark.integration

BUCKET = "backups"


@pytest.fixture(scope="module")
def minio() -> Iterator[object]:
    if shutil.which("docker") is None:
        pytest.skip("docker not available")
    from testcontainers.minio import MinioContainer

    try:
        container = MinioContainer()
        container.start()
    except Exception as e:  # docker daemon unreachable
        pytest.skip(f"cannot start MinIO container: {e}")
    try:
        yield container
    finally:
        container.stop()


@pytest.fixture
async def s3_client(minio: object) -> AsyncIterator[object]:
    cfg = minio.get_config()  # type: ignore[attr-defined]
    session = aioboto3.Session(
        aws_access_key_id=cfg["access_key"],
        aws_secret_access_key=cfg["secret_key"],
        region_name="us-east-1",
    )
    async with session.client("s3", endpoint_url=f"http://{cfg['endpoint']}") as c:
        try:
            await c.create_bucket(Bucket=BUCKET)
        except c.exceptions.BucketAlreadyOwnedByYou:
            pass
        yield c


@pytest.fixture
def cfg_factory(minio: object, s3_client: object) -> Callable[[str], S3Target]:
    cfg = minio.get_config()  # type: ignore[attr-defined]

    def make(prefix: str) -> S3Target:
        return S3Target.model_validate(
            {
                "type": "s3",
                "endpoint": f"http://{cfg['endpoint']}",
                "bucket": BUCKET,
                "prefix": prefix,
                "access_key": cfg["access_key"],
                "secret_key": cfg["secret_key"],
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
