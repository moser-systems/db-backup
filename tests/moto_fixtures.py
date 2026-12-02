"""Shared moto S3 server fixtures (import into a test module to use them)."""

from __future__ import annotations

import socket
from collections.abc import AsyncIterator, Callable, Iterator

import aioboto3
import pytest
from moto.server import ThreadedMotoServer

from db_backup.config import S3Target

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
