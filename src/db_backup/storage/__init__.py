"""Storage backends."""

from db_backup.config import FtpTarget, LocalTarget, S3Target, TargetConfig
from db_backup.storage.base import Storage, StorageError, StoredObject, Writer
from db_backup.storage.ftp import FtpStorage
from db_backup.storage.local import LocalStorage
from db_backup.storage.s3 import S3Storage

__all__ = ["Storage", "StorageError", "StoredObject", "Writer", "build_storage"]


def build_storage(name: str, cfg: TargetConfig) -> Storage:
    if isinstance(cfg, LocalTarget):
        return LocalStorage(name, cfg.path)
    if isinstance(cfg, S3Target):
        return S3Storage(name, cfg)
    if isinstance(cfg, FtpTarget):
        return FtpStorage(name, cfg)
    raise NotImplementedError(f"storage type {cfg.type!r} is not implemented yet")
