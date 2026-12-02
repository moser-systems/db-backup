import pytest

from db_backup.storage.base import (
    Storage,
    StorageError,
    StorageNotFound,
    StoredObject,
    read_bytes,
)


async def run_contract(s: Storage) -> None:
    w = await s.open_writer("j/db/db-20261201T020000Z.sql")
    await w.write(b"abc")
    await w.write(b"de")
    assert [o.key for o in await s.list()] == []  # not visible before commit
    assert await w.commit() == 5
    await _run_read_contract(s, "j/db/db-20261201T020000Z.sql")
    w2 = await s.open_writer("j/db/db-20261202T020000Z.sql")
    await w2.write(b"x")
    await w2.abort()
    assert await s.list() == [StoredObject("j/db/db-20261201T020000Z.sql", 5)]
    await s.delete("j/db/db-20261201T020000Z.sql")
    assert await s.list() == []


async def run_prefix_contract(s: Storage) -> None:
    """``list(prefix)`` returns only keys under that directory, still relative to root."""
    keys = [
        "j/db/db-20261201T020000Z.sql",
        "j/db/db-20261202T020000Z.sql",
        "j/db2/db2-20261201T020000Z.sql",
        "j/dbx.txt",
        "k/db/db-20261201T020000Z.sql",
    ]
    for key in keys:
        w = await s.open_writer(key)
        await w.write(b"1")
        await w.commit()
    pending = await s.open_writer("j/db/db-20261203T020000Z.sql")
    await pending.write(b"x")
    try:
        assert [o.key for o in await s.list(prefix="j/db/")] == keys[:2]
        assert [o.key for o in await s.list(prefix="j/")] == keys[:4]
        assert await s.list(prefix="nope/") == []
        assert await s.list(prefix="j/nope/") == []
        assert [o.key for o in await s.list(prefix="")] == keys
    finally:
        await pending.abort()
        for key in keys:
            await s.delete(key)
    assert await s.list() == []


async def _run_read_contract(s: Storage, key: str) -> None:
    r = await s.open_reader(key)
    assert r.size in (5, None)
    assert b"".join([c async for c in r.chunks()]) == b"abcde"
    await r.aclose()
    await r.aclose()

    # closing without iterating, and after abandoning mid-way, must be fine
    r = await s.open_reader(key)
    await r.aclose()
    r = await s.open_reader(key)
    async for _ in r.chunks():
        break
    await r.aclose()

    with pytest.raises(StorageNotFound):
        await s.open_reader("j/db/missing.sql")
    with pytest.raises(StorageError):
        await s.open_reader("../x")
    with pytest.raises(StorageError, match="too large"):
        await read_bytes(s, key, limit=3)
    assert await read_bytes(s, key) == b"abcde"
    # a failed/limited read must not break later use of the storage
    assert [o.key for o in await s.list()] == [key]
