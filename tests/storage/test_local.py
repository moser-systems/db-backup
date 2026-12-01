import pytest

from db_backup.config import LocalTarget
from db_backup.storage import build_storage
from db_backup.storage.base import StorageError
from db_backup.storage.local import LocalStorage
from tests.storage.contract import run_contract, run_prefix_contract


async def test_local_contract(tmp_path):
    await run_contract(LocalStorage("nas", tmp_path))


async def test_local_prefix_contract(tmp_path):
    await run_prefix_contract(LocalStorage("nas", tmp_path))


@pytest.mark.parametrize("prefix", ["../", "/abs/", "j/../../", "j/db"])
async def test_local_invalid_prefix_rejected(tmp_path, prefix):
    with pytest.raises(StorageError):
        await LocalStorage("nas", tmp_path).list(prefix=prefix)


async def test_local_ignores_partial(tmp_path):
    (tmp_path / "j/db").mkdir(parents=True)
    (tmp_path / "j/db/db-20261201T020000Z.sql.partial").write_bytes(b"x")
    assert await LocalStorage("nas", tmp_path).list() == []


async def test_local_returns_foreign_files_sorted(tmp_path):
    (tmp_path / "j").mkdir()
    (tmp_path / "j/b.txt").write_bytes(b"12")
    (tmp_path / "notes.txt").write_bytes(b"1")
    (tmp_path / "a").mkdir()
    (tmp_path / "a/z").write_bytes(b"")
    assert [o.key for o in await LocalStorage("nas", tmp_path).list()] == [
        "a/z",
        "j/b.txt",
        "notes.txt",
    ]


async def test_list_missing_root_is_empty(tmp_path):
    assert await LocalStorage("nas", tmp_path / "nope").list() == []


async def test_delete_removes_empty_parents_but_not_root(tmp_path):
    s = LocalStorage("nas", tmp_path)
    w = await s.open_writer("j/db/x.sql")
    await w.write(b"1")
    await w.commit()
    await s.delete("j/db/x.sql")
    assert not (tmp_path / "j").exists()
    assert tmp_path.exists()


@pytest.mark.parametrize("key", ["../evil", "/abs/evil", "j/../../evil", ""])
async def test_escaping_keys_rejected(tmp_path, key):
    s = LocalStorage("nas", tmp_path / "root")
    with pytest.raises(StorageError):
        await s.open_writer(key)
    with pytest.raises(StorageError):
        await s.delete(key)


async def test_os_error_wrapped(tmp_path):
    (tmp_path / "f").write_bytes(b"")
    s = LocalStorage("nas", tmp_path)
    with pytest.raises(StorageError):
        await s.open_writer("f/sub/x.sql")


async def test_build_storage_local(tmp_path):
    s = build_storage("nas", LocalTarget(type="local", path=tmp_path))
    assert s.name == "nas"
    await run_contract(s)
