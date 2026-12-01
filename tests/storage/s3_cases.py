"""Test bodies shared by the moto and MinIO S3 tests."""

from db_backup.storage.s3 import S3Storage
from tests.storage.contract import run_contract

MiB = 1024 * 1024


def make_storage(cfg_factory, prefix: str = "prod/") -> S3Storage:
    return S3Storage("s3", cfg_factory(prefix))


async def case_contract(cfg_factory) -> None:
    await run_contract(make_storage(cfg_factory))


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
