"""FTP / explicit FTPS storage (streaming uploads via aioftp)."""

import ssl
from collections.abc import AsyncIterator
from pathlib import PurePosixPath
from typing import Any

import aioftp

from db_backup.config import FtpTarget
from db_backup.storage.base import (
    READ_CHUNK,
    Reader,
    StorageError,
    StorageNotFound,
    StoredObject,
    Writer,
    check_prefix,
)

PARTIAL = ".partial"

# aioftp errors, socket/SSL errors (OSError, TimeoutError) and truncated replies.
_ERRORS = (aioftp.AIOFTPException, OSError, EOFError)

# aioftp's exists() is unreliable on servers without MLST (e.g. vsftpd): it falls back to
# parsing a LIST of the parent. Directory creation and removal therefore never rely on it;
# a "550"/"521" reply is taken as "already exists" / "not there".
_GONE_OR_EXISTS = {"550", "521"}


def _is_550(e: aioftp.StatusCodeError) -> bool:
    return bool({str(c) for c in e.received_codes} & _GONE_OR_EXISTS)


async def _ensure_dir(client: Any, path: PurePosixPath) -> None:
    """``mkdir -p`` without exists(): MKD every component, tolerating "already exists".

    A directory that truly cannot be created surfaces when the upload into it fails.
    """
    current = PurePosixPath(path.anchor) if path.is_absolute() else PurePosixPath()
    for part in path.parts[1:] if path.is_absolute() else path.parts:
        current = current / part
        try:
            await client.command(f"MKD {current}", "257")
        except aioftp.StatusCodeError as e:
            if not _is_550(e):
                raise


async def _remove_if_present(client: Any, path: PurePosixPath) -> None:
    try:
        await client.remove_file(path)
    except aioftp.StatusCodeError as e:
        if not _is_550(e):
            raise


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
            await _remove_if_present(fresh, self._partial)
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
            await _remove_if_present(self._client, self._final)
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


class _FtpReader:
    def __init__(self, storage: FtpStorage, client: Any, stream: Any, size: int | None) -> None:
        self._s = storage
        self._client = client
        self._stream = stream
        self.size = size
        self._eof = False
        self._closed = False

    async def chunks(self) -> AsyncIterator[bytes]:
        try:
            async for block in self._stream.iter_by_block(READ_CHUNK):
                yield block
        except _ERRORS as e:
            raise self._s.err("read", e) from e
        self._eof = True

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._eof:
            try:
                await self._stream.finish()
            except _ERRORS:
                pass  # all data was already delivered
            await self._s.disconnect(self._client)
            return
        try:
            self._stream.close()
        except Exception:  # noqa: BLE001
            pass
        self._client.close()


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

    def _size(self, key: str, info: Any) -> int:
        """Size fact of a listing entry; a missing or invalid size is a StorageError."""
        try:
            size = int(info["size"])
        except (KeyError, ValueError, TypeError) as e:
            raise StorageError(f"ftp list failed: no usable size for {key!r}") from e
        if size < 0:
            raise StorageError(f"ftp list failed: no usable size for {key!r}")
        return size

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
            await _ensure_dir(client, final.parent)
            stream = await client.upload_stream(partial)
        except BaseException as e:
            client.close()  # never leak the connection, even when cancelled
            if isinstance(e, _ERRORS):
                raise self.err("open", e) from e
            raise
        return _FtpWriter(self, client, stream, final)

    async def open_reader(self, key: str) -> Reader:
        path = self._full(key)
        try:
            client = await self.connect()
        except _ERRORS as e:
            raise self.err("connect", e) from e
        try:
            size = await self._probe_size(client, path)
            stream = await client.download_stream(path)
        except BaseException as e:
            client.close()  # never leak the connection, even when cancelled
            if isinstance(e, aioftp.StatusCodeError) and _is_550(e):
                raise StorageNotFound("object not found") from e
            if isinstance(e, _ERRORS):
                raise self.err("open", e) from e
            raise
        return _FtpReader(self, client, stream, size)

    async def _probe_size(self, client: Any, path: PurePosixPath) -> int | None:
        """``SIZE`` the file: 550 means missing; servers without SIZE give ``None``."""
        await client.command("TYPE I", "200")
        try:
            _, info = await client.command(f"SIZE {path}", "213")
        except aioftp.StatusCodeError as e:
            if _is_550(e):
                raise
            return None  # SIZE unsupported (500/502...): the download itself will tell
        try:
            size = int(info[-1].strip())
        except ValueError, IndexError:
            return None
        return size if size >= 0 else None

    async def list(self, prefix: str = "") -> list[StoredObject]:
        check_prefix(prefix)
        base = self._root / prefix if prefix else self._root
        out: list[StoredObject] = []
        try:
            client = await self.connect()
        except _ERRORS as e:
            raise self.err("connect", e) from e
        try:
            # No exists() pre-check: it is wrong for "/" on servers without MLST.
            async for path, info in client.list(base, recursive=True):
                if info.get("type") != "file" or path.name.endswith(PARTIAL):
                    continue
                key = path.relative_to(self._root).as_posix()
                out.append(StoredObject(key, self._size(key, info)))
        except aioftp.StatusCodeError as e:
            # 550 before anything was listed means the directory does not exist yet.
            if out or "550" not in {str(c) for c in e.received_codes}:
                raise self.err("list", e) from e
            return []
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
            await _remove_if_present(client, path)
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
