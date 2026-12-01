"""Test bodies shared by the in-process pyftpdlib test and the Docker FTP test.

``cfg_factory(path)`` returns an ``FtpTarget`` whose root is ``path`` on the server.
"""

from pathlib import PurePosixPath

import aioftp
import pytest
from pydantic import SecretStr

from db_backup.config import FtpTarget
from db_backup.storage.base import StorageError, StoredObject
from db_backup.storage.ftp import FtpStorage
from tests.storage.contract import run_contract, run_prefix_contract

KEY = "j/db/db-20261201T020000Z.sql"


def make_storage(cfg_factory, path: str = "/") -> FtpStorage:
    return FtpStorage("ftp", cfg_factory(path))


async def raw_names(cfg: FtpTarget) -> list[str]:
    """Every file below the target's root (incl. ``.partial``), bypassing FtpStorage.

    Uses ``cfg.path`` (not a literal path: the Docker server's roots live below the user's
    home) and no exists() (unreliable without MLST); a missing root lists as empty.
    """
    root = PurePosixPath(cfg.path)
    async with aioftp.Client.context(
        cfg.host, cfg.port, cfg.user, cfg.password.get_secret_value()
    ) as c:
        try:
            names = [
                p.relative_to(root).as_posix()
                async for p, info in c.list(root, recursive=True)
                if info["type"] == "file"
            ]
        except aioftp.StatusCodeError as e:
            if "550" not in {str(code) for code in e.received_codes}:
                raise
            return []
        return sorted(names)


async def case_contract(cfg_factory) -> None:
    await run_contract(make_storage(cfg_factory, "/contract"))


async def case_prefix_contract(cfg_factory) -> None:
    await run_prefix_contract(make_storage(cfg_factory, "/prefix"))


async def case_root_isolation(cfg_factory) -> None:
    a = make_storage(cfg_factory, "/iso-a")
    b = make_storage(cfg_factory, "/iso-b")
    w = await a.open_writer("k/x.sql")
    await w.write(b"1")
    await w.commit()
    assert [o.key for o in await a.list()] == ["k/x.sql"]
    assert await b.list() == []
    await a.delete("k/x.sql")


async def case_list_ignores_partial_returns_foreign(cfg_factory) -> None:
    s = make_storage(cfg_factory, "/foreign")
    for key, data in [("z/notes.txt", b"12"), ("a.txt", b"1")]:
        w = await s.open_writer(key)
        await w.write(data)
        await w.commit()
    pending = await s.open_writer("j/db/pending.sql")
    await pending.write(b"abc")
    assert await s.list() == [
        StoredObject("a.txt", 1),
        StoredObject("z/notes.txt", 2),
    ]
    await pending.abort()


async def case_list_missing_root_is_empty(cfg_factory) -> None:
    assert await make_storage(cfg_factory, "/does-not-exist").list() == []


async def case_commit_overwrites_existing(cfg_factory) -> None:
    s = make_storage(cfg_factory, "/overwrite")
    for data in (b"old-content", b"new"):
        w = await s.open_writer(KEY)
        await w.write(data)
        assert await w.commit() == len(data)
    assert await s.list() == [StoredObject(KEY, 3)]


async def case_delete_missing_is_ok_and_prunes_parents(cfg_factory) -> None:
    cfg = cfg_factory("/prune")
    s = FtpStorage("ftp", cfg)
    await s.delete("nothing/here.sql")
    w = await s.open_writer(KEY)
    await w.write(b"1")
    await w.commit()
    await s.delete(KEY)
    assert await raw_names(cfg) == []


async def case_abort_removes_partial(cfg_factory) -> None:
    cfg = cfg_factory("/abort")
    s = FtpStorage("ftp", cfg)
    w = await s.open_writer(KEY)
    await w.write(b"y" * 1000)
    assert await raw_names(cfg) == [KEY + ".partial"]
    await w.abort()
    assert await raw_names(cfg) == []
    await w.abort()  # idempotent
    with pytest.raises(StorageError):
        await w.write(b"more")
    with pytest.raises(StorageError):
        await w.commit()


async def case_writer_refuses_reuse_after_commit(cfg_factory) -> None:
    s = make_storage(cfg_factory, "/reuse")
    w = await s.open_writer(KEY)
    await w.write(b"abc")
    assert await w.commit() == 3
    with pytest.raises(StorageError):
        await w.write(b"x")
    with pytest.raises(StorageError):
        await w.commit()
    assert await s.list() == [StoredObject(KEY, 3)]


async def case_failed_write_aborts_and_refuses_reuse(cfg_factory) -> None:
    cfg = cfg_factory("/failwrite")
    s = FtpStorage("ftp", cfg)
    w = await s.open_writer(KEY)
    await w.write(b"a")

    async def boom(*_a, **_kw):
        raise ConnectionResetError("forced")

    w._stream.write = boom  # type: ignore[attr-defined]
    with pytest.raises(StorageError):
        await w.write(b"b")
    with pytest.raises(StorageError):
        await w.write(b"c")
    with pytest.raises(StorageError):
        await w.commit()
    assert await raw_names(cfg) == []


async def case_failed_commit_aborts(cfg_factory) -> None:
    cfg = cfg_factory("/failcommit")
    s = FtpStorage("ftp", cfg)
    w = await s.open_writer(KEY)
    await w.write(b"abc")

    async def boom(*_a, **_kw):
        raise OSError("forced")

    w._client.rename = boom  # type: ignore[attr-defined]
    with pytest.raises(StorageError):
        await w.commit()
    with pytest.raises(StorageError):
        await w.commit()
    assert await raw_names(cfg) == []


async def case_escaping_keys_rejected(cfg_factory) -> None:
    s = make_storage(cfg_factory, "/esc")
    for key in ["../evil", "/abs/evil", "j/../../evil", ""]:
        with pytest.raises(StorageError):
            await s.open_writer(key)
        with pytest.raises(StorageError):
            await s.delete(key)


async def case_wrong_password_is_storage_error_without_secret(cfg_factory) -> None:
    cfg = cfg_factory("/auth").model_copy(update={"password": SecretStr("s3cr3t-wrong")})
    s = FtpStorage("ftp", cfg)
    for call in (s.list(), s.open_writer(KEY), s.delete(KEY)):
        with pytest.raises(StorageError) as ei:
            await call
        assert "s3cr3t-wrong" not in str(ei.value)


async def case_connection_refused_is_storage_error(cfg_factory) -> None:
    cfg = cfg_factory("/x").model_copy(update={"port": 1})
    with pytest.raises(StorageError):
        await FtpStorage("ftp", cfg).list()
