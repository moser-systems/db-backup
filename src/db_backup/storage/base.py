"""Storage protocol shared by all backup targets."""

from dataclasses import dataclass
from typing import Protocol


class StorageError(Exception):
    """A storage operation failed."""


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


class Storage(Protocol):
    name: str

    async def open_writer(self, key: str) -> Writer: ...

    async def list(self) -> list[StoredObject]:
        """All objects, recursive, sorted by key, excluding ``.partial``."""
        ...

    async def delete(self, key: str) -> None: ...

    async def close(self) -> None: ...
