"""Storage backends."""

from db_backup.config import LocalTarget, TargetConfig
from db_backup.storage.base import Storage, StorageError, StoredObject, Writer
from db_backup.storage.local import LocalStorage

__all__ = ["Storage", "StorageError", "StoredObject", "Writer", "build_storage"]


def build_storage(name: str, cfg: TargetConfig) -> Storage:
    if isinstance(cfg, LocalTarget):
        return LocalStorage(name, cfg.path)
    raise NotImplementedError(f"storage type {cfg.type!r} is not implemented yet")
