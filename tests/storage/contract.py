from db_backup.storage.base import Storage, StoredObject


async def run_contract(s: Storage) -> None:
    w = await s.open_writer("j/db/db-20261201T020000Z.sql")
    await w.write(b"abc")
    await w.write(b"de")
    assert [o.key for o in await s.list()] == []  # not visible before commit
    assert await w.commit() == 5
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
