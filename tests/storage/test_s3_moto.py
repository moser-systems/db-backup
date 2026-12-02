import socket
from collections.abc import AsyncIterator, Callable, Iterator

import aioboto3
import pytest
from moto.server import ThreadedMotoServer

from db_backup.config import S3Target
from tests.storage import s3_cases

BUCKET = "test-bucket"


@pytest.fixture(scope="module")
def moto_endpoint() -> Iterator[str]:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=port, verbose=False)
    server.start()
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.stop()


@pytest.fixture
async def s3_client(moto_endpoint: str) -> AsyncIterator[object]:
    session = aioboto3.Session(
        aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1"
    )
    async with session.client("s3", endpoint_url=moto_endpoint) as c:
        try:
            await c.create_bucket(Bucket=BUCKET)
        except c.exceptions.BucketAlreadyOwnedByYou:
            pass
        yield c


@pytest.fixture
def cfg_factory(moto_endpoint: str, s3_client: object) -> Callable[[str], S3Target]:
    def make(prefix: str) -> S3Target:
        return S3Target.model_validate(
            {
                "type": "s3",
                "endpoint": moto_endpoint,
                "bucket": BUCKET,
                "prefix": prefix,
                "access_key": "test",
                "secret_key": "test",
            }
        )

    return make


async def test_moto_contract(cfg_factory):
    await s3_cases.case_contract(cfg_factory)


async def test_moto_prefix_contract(cfg_factory):
    await s3_cases.case_prefix_contract(cfg_factory)


async def test_moto_prefix_isolation(cfg_factory):
    await s3_cases.case_prefix_isolation(cfg_factory)


async def test_moto_multipart_large_object(cfg_factory):
    await s3_cases.case_multipart_large_object(cfg_factory)


async def test_moto_reads_use_large_chunks(cfg_factory):
    s = s3_cases.make_storage(cfg_factory, "rd/")
    data = bytes(range(256)) * (3 * 4096)  # 3 MiB
    w = await s.open_writer("j/db/rd.sql")
    await w.write(data)
    await w.commit()
    r = await s.open_reader("j/db/rd.sql")
    try:
        chunks = [c async for c in r.chunks()]
    finally:
        await r.aclose()
    assert b"".join(chunks) == data
    assert max(len(c) for c in chunks) > 64 * 1024
    await s.delete("j/db/rd.sql")


async def test_moto_abort_leaves_no_upload(cfg_factory, s3_client):
    await s3_cases.case_abort_leaves_no_upload(cfg_factory, s3_client)


async def test_moto_failed_write_aborts_and_refuses_reuse(cfg_factory, s3_client, monkeypatch):
    await s3_cases.case_failed_write_aborts_and_refuses_reuse(cfg_factory, s3_client, monkeypatch)


async def test_moto_failed_commit_aborts(cfg_factory, s3_client, monkeypatch):
    await s3_cases.case_failed_commit_aborts(cfg_factory, s3_client, monkeypatch)
