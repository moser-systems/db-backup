"""FTP / explicit FTPS storage (streaming uploads via aioftp)."""

import ssl
from pathlib import PurePosixPath
from typing import Any

import aioftp

from db_backup.config import FtpTarget
from db_backup.storage.base import StorageError, StoredObject, Writer

PARTIAL = ".partial"

# aioftp errors, socket/SSL errors (OSError, TimeoutError) and truncated replies.
_ERRORS = (aioftp.AIOFTPException, OSError, EOFError)


class _FtpWriter:
    def __init__(self, storage: FtpStorage, client: Any, stream: Any, final: PurePosixPath) -> None:
        self._s = storage
        self._client = client
        self._stream = stream
        self._final = final
        self._partial = final.with_name(final.name + PARTIAL)
        self._size = 0
        self._done = False

    def _check_open(self) -> None:
        if self._done:
            raise StorageError("ftp writer is finished (committed, aborted or failed)")

    async def _cleanup(self) -> None:
        """Best-effort: drop the data stream and control connection, remove the partial.

        The old control connection may have an unread transfer reply pending, so the
        partial is removed over a fresh connection.
        """
        self._done = True
        try:
            self._stream.close()
        except Exception:  # noqa: BLE001 - cleanup must never mask the original error
            pass
        self._client.close()
        try:
            fresh = await self._s.connect()
        except Exception:  # noqa: BLE001
            return
        try:
            if await fresh.exists(self._partial):
                await fresh.remove_file(self._partial)
        except Exception:  # noqa: BLE001
            pass
        await self._s.disconnect(fresh)

    async def _fail(self, op: str, e: Exception) -> StorageError:
        await self._cleanup()
        return self._s.err(op, e)

    async def write(self, data: bytes) -> None:
        self._check_open()
        try:
            await self._stream.write(data)
        except _ERRORS as e:
            raise await self._fail("write", e) from e
        self._size += len(data)

    async def commit(self) -> int:
        self._check_open()
        try:
            await self._stream.finish()  # waits for the server's transfer-complete reply
            if await self._client.exists(self._final):
                await self._client.remove_file(self._final)
            await self._client.rename(self._partial, self._final)
        except _ERRORS as e:
            raise await self._fail("commit", e) from e
        self._done = True
        await self._s.disconnect(self._client)
        return self._size

    async def abort(self) -> None:
        if self._done:
            return
        await self._cleanup()


class FtpStorage:
    def __init__(self, name: str, cfg: FtpTarget) -> None:
        self.name = name
        self._cfg = cfg
        self._root = PurePosixPath(cfg.path or "/")

    def err(self, op: str, e: Exception) -> StorageError:
        msg = str(e).replace(self._cfg.password.get_secret_value(), "***")
        return StorageError(f"ftp {op} failed: {type(e).__name__}: {msg}")

    async def connect(self) -> Any:
        c = self._cfg
        client = aioftp.Client()
        try:
            await client.connect(c.host, c.port)
            if c.tls:  # explicit FTPS (AUTH TLS) before credentials are sent
                await client.upgrade_to_tls(ssl.create_default_context())
            await client.login(c.user, c.password.get_secret_value())
        except BaseException:
            client.close()
            raise
        return client

    async def disconnect(self, client: Any) -> None:
        try:
            await client.quit()
        except Exception:  # noqa: BLE001
            client.close()

    def _full(self, key: str) -> PurePosixPath:
        p = PurePosixPath(key)
        if not key or p.is_absolute() or ".." in p.parts:
            raise StorageError("invalid key")
        return self._root / p

    async def open_writer(self, key: str) -> Writer:
        final = self._full(key)
        partial = final.with_name(final.name + PARTIAL)
        try:
            client = await self.connect()
        except _ERRORS as e:
            raise self.err("connect", e) from e
        try:
            await client.make_directory(final.parent, parents=True)
            stream = await client.upload_stream(partial)
        except _ERRORS as e:
            await self.disconnect(client)
            raise self.err("open", e) from e
        return _FtpWriter(self, client, stream, final)

    async def list(self) -> list[StoredObject]:
        out: list[StoredObject] = []
        try:
            client = await self.connect()
        except _ERRORS as e:
            raise self.err("connect", e) from e
        try:
            if await client.exists(self._root):
                async for path, info in client.list(self._root, recursive=True):
                    if info.get("type") != "file" or path.name.endswith(PARTIAL):
                        continue
                    out.append(
                        StoredObject(path.relative_to(self._root).as_posix(), int(info["size"]))
                    )
        except _ERRORS as e:
            raise self.err("list", e) from e
        finally:
            await self.disconnect(client)
        return sorted(out, key=lambda o: o.key)

    async def delete(self, key: str) -> None:
        path = self._full(key)
        try:
            client = await self.connect()
        except _ERRORS as e:
            raise self.err("connect", e) from e
        try:
            if await client.exists(path):
                await client.remove_file(path)
            parent = path.parent
            while parent != self._root and self._root in parent.parents:
                try:
                    await client.remove_directory(parent)  # fails if not empty: stop
                except _ERRORS:
                    break
                parent = parent.parent
        except _ERRORS as e:
            raise self.err("delete", e) from e
        finally:
            await self.disconnect(client)

    async def close(self) -> None:
        return None
