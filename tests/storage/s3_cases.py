"""Test bodies shared by the moto and MinIO S3 tests."""

from contextlib import asynccontextmanager

import pytest
from botocore.exceptions import ClientError

from db_backup.storage.base import StorageError
from db_backup.storage.s3 import S3Storage
from tests.storage.contract import run_contract, run_prefix_contract

MiB = 1024 * 1024


def make_storage(cfg_factory, prefix: str = "prod/") -> S3Storage:
    return S3Storage("s3", cfg_factory(prefix))


async def case_contract(cfg_factory) -> None:
    await run_contract(make_storage(cfg_factory))


async def case_prefix_contract(cfg_factory) -> None:
    await run_prefix_contract(make_storage(cfg_factory, "pc/"))


async def case_prefix_isolation(cfg_factory) -> None:
    a = make_storage(cfg_factory, "a/")
    b = make_storage(cfg_factory, "b/")
    w = await a.open_writer("k/x.sql")
    await w.write(b"1")
    await w.commit()
    assert [o.key for o in await a.list()] == ["k/x.sql"]
    assert await b.list() == []
    await a.delete("k/x.sql")


async def case_multipart_large_object(cfg_factory) -> None:
    s = make_storage(cfg_factory, "big/")
    w = await s.open_writer("j/db/big.sql")
    for _ in range(12):
        await w.write(b"x" * MiB)
    assert await w.commit() == 12 * MiB
    objs = await s.list()
    assert [(o.key, o.size) for o in objs] == [("j/db/big.sql", 12 * MiB)]
    await s.delete("j/db/big.sql")


async def case_abort_leaves_no_upload(cfg_factory, client) -> None:
    s = make_storage(cfg_factory, "ab/")
    w = await s.open_writer("j/db/ab.sql")
    for _ in range(10):
        await w.write(b"y" * MiB)
    await w.abort()
    r = await client.list_multipart_uploads(Bucket=s.bucket)
    assert not r.get("Uploads")
    assert await s.list() == []


class _FailingClient:
    def __init__(self, real, method: str) -> None:
        self._real = real
        self._method = method

    def __getattr__(self, name):
        if name == self._method:

            async def boom(*a, **kw):
                method = self._method
                raise ClientError({"Error": {"Code": "InternalError", "Message": "forced"}}, method)

            return boom
        return getattr(self._real, name)


def _fail_method(storage: S3Storage, monkeypatch, method: str) -> None:
    real_client = storage.client

    @asynccontextmanager
    async def client():
        async with real_client() as c:
            yield _FailingClient(c, method)

    monkeypatch.setattr(storage, "client", client)


async def _assert_clean(s: S3Storage, client) -> None:
    r = await client.list_multipart_uploads(Bucket=s.bucket)
    assert not r.get("Uploads")
    assert await s.list() == []


async def case_failed_write_aborts_and_refuses_reuse(cfg_factory, client, monkeypatch) -> None:
    s = make_storage(cfg_factory, "fw/")
    w = await s.open_writer("j/db/fw.sql")
    await w.write(b"z" * 9 * MiB)  # first part uploaded, upload open
    r = await client.list_multipart_uploads(Bucket=s.bucket)
    assert r.get("Uploads")
    _fail_method(s, monkeypatch, "upload_part")
    with pytest.raises(StorageError):
        await w.write(b"z" * 9 * MiB)
    monkeypatch.undo()
    with pytest.raises(StorageError):
        await w.write(b"more")
    with pytest.raises(StorageError):
        await w.commit()
    await _assert_clean(s, client)


async def case_failed_commit_aborts(cfg_factory, client, monkeypatch) -> None:
    s = make_storage(cfg_factory, "fc/")
    w = await s.open_writer("j/db/fc.sql")
    await w.write(b"z" * 9 * MiB)
    _fail_method(s, monkeypatch, "complete_multipart_upload")
    with pytest.raises(StorageError):
        await w.commit()
    monkeypatch.undo()
    with pytest.raises(StorageError):
        await w.commit()
    await _assert_clean(s, client)
