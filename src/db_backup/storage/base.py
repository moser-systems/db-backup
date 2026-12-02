"""Storage protocol shared by all backup targets."""

from collections.abc import AsyncIterator, Awaitable
from dataclasses import dataclass
from typing import Protocol

READ_CHUNK = 1024 * 1024  # bytes per read chunk, shared by all backends


class StorageError(Exception):
    """A storage operation failed."""


class StorageNotFound(StorageError):
    """The requested object does not exist."""


def check_prefix(prefix: str) -> None:
    """Raise ``StorageError`` unless ``prefix`` is ``""`` or a safe ``dir/.../`` path."""
    if not prefix:
        return
    parts = prefix.split("/")
    if (
        not prefix.endswith("/")
        or prefix.startswith("/")
        or any(p in ("", ".", "..") for p in parts[:-1])
    ):
        raise StorageError("invalid prefix")


@dataclass(frozen=True)
class StoredObject:
    key: str
    size: int


class Writer(Protocol):
    async def write(self, data: bytes) -> None: ...

    async def commit(self) -> int:
        """Make the object visible; return bytes written."""
        ...

    async def abort(self) -> None: ...


class Reader(Protocol):
    size: int | None

    def chunks(self) -> AsyncIterator[bytes]:
        """The object's bytes; may be iterated once."""
        ...

    async def aclose(self) -> None:
        """Release the file/connection. Idempotent; safe if ``chunks()`` was not consumed."""
        ...


class Storage(Protocol):
    name: str

    async def open_writer(self, key: str) -> Writer: ...

    def open_reader(self, key: str) -> Awaitable[Reader]:
        """Open ``key`` for streaming reads.

        Missing object: ``StorageNotFound``; invalid key or other failure: ``StorageError``.
        The file/connection stays open until ``Reader.aclose()``.
        """
        ...

    async def list(self, prefix: str = "") -> list[StoredObject]:
        """All objects under ``prefix``, recursive, sorted by key, excluding ``.partial``.

        ``prefix`` is ``""`` (everything) or a relative directory ending in ``/``
        (e.g. ``"job/db/"``); returned keys stay relative to the target root.
        """
        ...

    async def delete(self, key: str) -> None: ...

    async def close(self) -> None: ...


async def read_bytes(storage: Storage, key: str, limit: int = 1024 * 1024) -> bytes:
    """Read a small object fully; ``StorageError`` if it exceeds ``limit`` bytes."""
    reader = await storage.open_reader(key)
    try:
        if reader.size is not None and reader.size > limit:
            raise StorageError("object too large")
        buf = bytearray()
        async for chunk in reader.chunks():
            buf += chunk
            if len(buf) > limit:
                raise StorageError("object too large")
        return bytes(buf)
    finally:
        await reader.aclose()
