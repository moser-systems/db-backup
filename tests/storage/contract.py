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
