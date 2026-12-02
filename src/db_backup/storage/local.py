"""Local filesystem storage."""

import asyncio
import os
from collections.abc import AsyncIterator
from pathlib import Path, PurePosixPath
from typing import BinaryIO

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


class _LocalWriter:
    def __init__(self, final: Path, fh: BinaryIO) -> None:
        self._final = final
        self._partial = final.with_name(final.name + PARTIAL)
        self._fh = fh
        self._size = 0
        self._done = False

    async def write(self, data: bytes) -> None:
        try:
            await asyncio.to_thread(self._fh.write, data)
        except OSError as e:
            raise StorageError(f"write failed: {e}") from e
        self._size += len(data)

    def _commit(self) -> None:
        self._fh.flush()
        os.fsync(self._fh.fileno())
        self._fh.close()
        os.replace(self._partial, self._final)

    async def commit(self) -> int:
        try:
            await asyncio.to_thread(self._commit)
        except OSError as e:
            raise StorageError(f"commit failed: {e}") from e
        self._done = True
        return self._size

    def _abort(self) -> None:
        self._fh.close()
        self._partial.unlink(missing_ok=True)

    async def abort(self) -> None:
        if self._done:
            return
        self._done = True
        try:
            await asyncio.to_thread(self._abort)
        except OSError as e:
            raise StorageError(f"abort failed: {e}") from e


class _LocalReader:
    def __init__(self, fh: BinaryIO, size: int) -> None:
        self._fh = fh
        self.size: int | None = size
        self._closed = False

    async def chunks(self) -> AsyncIterator[bytes]:
        while True:
            try:
                data = await asyncio.to_thread(self._fh.read, READ_CHUNK)
            except (OSError, ValueError) as e:
                raise StorageError(f"read failed: {e}") from e
            if not data:
                return
            yield data

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        await asyncio.to_thread(self._fh.close)


class LocalStorage:
    def __init__(self, name: str, root: Path) -> None:
        self.name = name
        self.root = root

    def _resolve(self, key: str) -> Path:
        p = PurePosixPath(key)
        if not key or p.is_absolute() or ".." in p.parts:
            raise StorageError("invalid key")
        path = (self.root / key).resolve()
        if not path.is_relative_to(self.root.resolve()):
            raise StorageError("invalid key")
        return self.root / key

    async def open_writer(self, key: str) -> Writer:
        final = self._resolve(key)
        partial = final.with_name(final.name + PARTIAL)

        def _open() -> BinaryIO:
            partial.parent.mkdir(parents=True, exist_ok=True)
            return partial.open("wb")

        try:
            fh = await asyncio.to_thread(_open)
        except OSError as e:
            raise StorageError(f"open failed: {e}") from e
        return _LocalWriter(final, fh)

    async def open_reader(self, key: str) -> Reader:
        path = self._resolve(key)

        def _open() -> _LocalReader:
            fh = path.open("rb")
            try:
                return _LocalReader(fh, os.fstat(fh.fileno()).st_size)
            except BaseException:
                fh.close()
                raise

        try:
            return await asyncio.to_thread(_open)
        except (FileNotFoundError, NotADirectoryError, IsADirectoryError) as e:
            raise StorageNotFound("object not found") from e
        except OSError as e:
            raise StorageError(f"open failed: {e}") from e

    def _list(self, prefix: str) -> list[StoredObject]:
        base = self.root / prefix if prefix else self.root
        if not base.is_dir():
            return []
        out = [
            StoredObject(p.relative_to(self.root).as_posix(), p.stat().st_size)
            for p in base.rglob("*")
            if p.is_file() and not p.name.endswith(PARTIAL)
        ]
        return sorted(out, key=lambda o: o.key)

    async def list(self, prefix: str = "") -> list[StoredObject]:
        check_prefix(prefix)
        try:
            return await asyncio.to_thread(self._list, prefix)
        except OSError as e:
            raise StorageError(f"list failed: {e}") from e

    def _delete(self, path: Path) -> None:
        path.unlink(missing_ok=True)
        parent = path.parent
        root = self.root.resolve()
        while parent.resolve() != root and parent.resolve().is_relative_to(root):
            try:
                parent.rmdir()
            except OSError:
                break
            parent = parent.parent

    async def delete(self, key: str) -> None:
        path = self._resolve(key)
        try:
            await asyncio.to_thread(self._delete, path)
        except OSError as e:
            raise StorageError(f"delete failed: {e}") from e

    async def close(self) -> None:
        return None
