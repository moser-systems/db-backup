"""Streaming compressors for dump output."""

import zlib
from compression import zstd
from typing import Literal, Protocol


class Compressor(Protocol):
    def compress(self, data: bytes) -> bytes: ...

    def flush(self) -> bytes: ...


class _Zstd:
    def __init__(self) -> None:
        self._c = zstd.ZstdCompressor()

    def compress(self, data: bytes) -> bytes:
        return self._c.compress(data)

    def flush(self) -> bytes:
        return self._c.flush()


class _Gzip:
    def __init__(self) -> None:
        self._c = zlib.compressobj(wbits=31)

    def compress(self, data: bytes) -> bytes:
        return self._c.compress(data)

    def flush(self) -> bytes:
        return self._c.flush()


class _Identity:
    def compress(self, data: bytes) -> bytes:
        return data

    def flush(self) -> bytes:
        return b""


def make_compressor(kind: Literal["zstd", "gzip", "none"]) -> Compressor:
    if kind == "zstd":
        return _Zstd()
    if kind == "gzip":
        return _Gzip()
    return _Identity()
