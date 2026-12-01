import gzip
import os
from compression import zstd

import pytest

from db_backup.compress import make_compressor


@pytest.mark.parametrize(
    "kind, decompress", [("zstd", zstd.decompress), ("gzip", gzip.decompress), ("none", bytes)]
)
def test_streaming_roundtrip(kind, decompress):
    c = make_compressor(kind)
    data = os.urandom(3_000_000)
    out = b"".join(c.compress(data[i : i + 65536]) for i in range(0, len(data), 65536)) + c.flush()
    assert decompress(out) == data
