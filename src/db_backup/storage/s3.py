"""S3-compatible object storage (multipart streaming uploads)."""

from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Any

import aioboto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from db_backup.config import S3Target
from db_backup.storage.base import (
    READ_CHUNK,
    Reader,
    StorageError,
    StorageNotFound,
    StoredObject,
    Writer,
    check_prefix,
)

PART_SIZE = 8 * 1024 * 1024
PARTIAL = ".partial"


def _err(op: str, e: Exception) -> StorageError:
    # Only the exception text; credentials never appear in botocore messages.
    return StorageError(f"s3 {op} failed: {e}")


class _S3Writer:
    def __init__(self, storage: S3Storage, key: str) -> None:
        self._s = storage
        self._key = key
        self._buf = bytearray()
        self._size = 0
        self._upload_id: str | None = None
        self._parts: list[dict[str, Any]] = []
        self._done = False

    async def _upload_part(self, c: Any, data: bytes) -> None:
        if self._upload_id is None:
            r = await c.create_multipart_upload(Bucket=self._s.bucket, Key=self._key)
            self._upload_id = r["UploadId"]
        number = len(self._parts) + 1
        r = await c.upload_part(
            Bucket=self._s.bucket,
            Key=self._key,
            UploadId=self._upload_id,
            PartNumber=number,
            Body=data,
        )
        self._parts.append({"ETag": r["ETag"], "PartNumber": number})

    def _check_open(self) -> None:
        if self._done:
            raise StorageError("s3 writer is finished (committed, aborted or failed)")

    async def _fail(self, op: str, e: Exception) -> StorageError:
        """Mark the writer dead, best-effort abort the upload, return the error to raise."""
        self._done = True
        self._buf = bytearray()
        await self._abort_upload()
        return _err(op, e)

    async def _abort_upload(self) -> None:
        if self._upload_id is None:
            return
        upload_id, self._upload_id = self._upload_id, None
        try:
            async with self._s.client() as c:
                await c.abort_multipart_upload(
                    Bucket=self._s.bucket, Key=self._key, UploadId=upload_id
                )
        except ClientError, BotoCoreError:
            pass

    async def write(self, data: bytes) -> None:
        self._check_open()
        self._buf += data
        self._size += len(data)
        if len(self._buf) < PART_SIZE:
            return
        try:
            async with self._s.client() as c:
                while len(self._buf) >= PART_SIZE:
                    part = bytes(self._buf[:PART_SIZE])
                    await self._upload_part(c, part)
                    del self._buf[:PART_SIZE]
        except (ClientError, BotoCoreError) as e:
            raise await self._fail("write", e) from e

    async def commit(self) -> int:
        self._check_open()
        try:
            async with self._s.client() as c:
                if self._upload_id is None:
                    await c.put_object(Bucket=self._s.bucket, Key=self._key, Body=bytes(self._buf))
                else:
                    if self._buf:
                        await self._upload_part(c, bytes(self._buf))
                    await c.complete_multipart_upload(
                        Bucket=self._s.bucket,
                        Key=self._key,
                        UploadId=self._upload_id,
                        MultipartUpload={"Parts": self._parts},
                    )
        except (ClientError, BotoCoreError) as e:
            raise await self._fail("commit", e) from e
        self._done = True
        self._buf = bytearray()
        self._upload_id = None
        return self._size

    async def abort(self) -> None:
        if self._done:
            return
        self._done = True
        self._buf = bytearray()
        if self._upload_id is None:
            return
        upload_id, self._upload_id = self._upload_id, None
        try:
            async with self._s.client() as c:
                await c.abort_multipart_upload(
                    Bucket=self._s.bucket, Key=self._key, UploadId=upload_id
                )
        except (ClientError, BotoCoreError) as e:
            raise _err("abort", e) from e


async def _close_body(body: Any) -> None:
    close = getattr(body, "close", None)
    if close is not None:
        res = close()
        if hasattr(res, "__await__"):
            await res


class _S3Reader:
    def __init__(self, stack: AsyncExitStack, body: Any, size: int | None) -> None:
        self._stack = stack
        self._body = body
        self.size = size
        self._closed = False

    async def chunks(self) -> AsyncIterator[bytes]:
        try:
            async for chunk in self._body.iter_chunks(READ_CHUNK):
                yield chunk
        except (ClientError, BotoCoreError) as e:
            raise _err("read", e) from e

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            await self._stack.aclose()
        except (ClientError, BotoCoreError) as e:
            raise _err("close", e) from e


class S3Storage:
    def __init__(self, name: str, cfg: S3Target) -> None:
        self.name = name
        self.bucket = cfg.bucket
        prefix = cfg.prefix
        self._prefix = prefix if not prefix or prefix.endswith("/") else prefix + "/"
        self._endpoint = cfg.endpoint
        self._region = cfg.region
        self._session = aioboto3.Session(
            aws_access_key_id=cfg.access_key.get_secret_value(),
            aws_secret_access_key=cfg.secret_key.get_secret_value(),
            region_name=cfg.region,
        )

    @asynccontextmanager
    async def client(self) -> AsyncIterator[Any]:
        async with self._session.client(
            "s3",
            endpoint_url=self._endpoint,
            config=Config(s3={"addressing_style": "path"}),
        ) as c:
            yield c

    def _full(self, key: str) -> str:
        if not key or key.startswith("/") or ".." in key.split("/"):
            raise StorageError("invalid key")
        return self._prefix + key

    async def open_writer(self, key: str) -> Writer:
        return _S3Writer(self, self._full(key))

    async def open_reader(self, key: str) -> Reader:
        full = self._full(key)
        stack = AsyncExitStack()
        try:
            c = await stack.enter_async_context(self.client())
            r = await c.get_object(Bucket=self.bucket, Key=full)
            body = r["Body"]
            stack.push_async_callback(_close_body, body)
            return _S3Reader(stack, body, r.get("ContentLength"))
        except BaseException as e:
            try:
                await stack.aclose()
            except Exception:  # noqa: BLE001 - never mask the original error
                pass
            if isinstance(e, ClientError):
                if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404", "NotFound"):
                    raise StorageNotFound("object not found") from e
                raise _err("open", e) from e
            if isinstance(e, BotoCoreError):
                raise _err("open", e) from e
            raise

    async def list(self, prefix: str = "") -> list[StoredObject]:
        check_prefix(prefix)
        out: list[StoredObject] = []
        try:
            async with self.client() as c:
                paginator = c.get_paginator("list_objects_v2")
                full = self._prefix + prefix
                async for page in paginator.paginate(Bucket=self.bucket, Prefix=full):
                    for obj in page.get("Contents", []):
                        k = obj["Key"][len(self._prefix) :]
                        if k and not k.endswith(PARTIAL):
                            out.append(StoredObject(k, obj["Size"]))
        except (ClientError, BotoCoreError) as e:
            raise _err("list", e) from e
        return sorted(out, key=lambda o: o.key)

    async def delete(self, key: str) -> None:
        full = self._full(key)
        try:
            async with self.client() as c:
                await c.delete_object(Bucket=self.bucket, Key=full)
        except (ClientError, BotoCoreError) as e:
            raise _err("delete", e) from e

    async def close(self) -> None:
        return None
