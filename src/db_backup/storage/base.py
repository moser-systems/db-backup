"""Storage protocol shared by all backup targets."""

from dataclasses import dataclass
from typing import Protocol


class StorageError(Exception):
    """A storage operation failed."""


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


class Storage(Protocol):
    name: str

    async def open_writer(self, key: str) -> Writer: ...

    async def list(self, prefix: str = "") -> list[StoredObject]:
        """All objects under ``prefix``, recursive, sorted by key, excluding ``.partial``.

        ``prefix`` is ``""`` (everything) or a relative directory ending in ``/``
        (e.g. ``"job/db/"``); returned keys stay relative to the target root.
        """
        ...

    async def delete(self, key: str) -> None: ...

    async def close(self) -> None: ...
