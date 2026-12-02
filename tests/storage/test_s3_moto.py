from tests.storage import s3_cases


async def test_moto_contract(cfg_factory):
    await s3_cases.case_contract(cfg_factory)


async def test_moto_prefix_contract(cfg_factory):
    await s3_cases.case_prefix_contract(cfg_factory)


async def test_moto_prefix_isolation(cfg_factory):
    await s3_cases.case_prefix_isolation(cfg_factory)


async def test_moto_multipart_large_object(cfg_factory):
    await s3_cases.case_multipart_large_object(cfg_factory)


async def test_moto_reads_use_large_chunks(cfg_factory):
    s = s3_cases.make_storage(cfg_factory, "rd/")
    data = bytes(range(256)) * (3 * 4096)  # 3 MiB
    w = await s.open_writer("j/db/rd.sql")
    await w.write(data)
    await w.commit()
    r = await s.open_reader("j/db/rd.sql")
    try:
        chunks = [c async for c in r.chunks()]
    finally:
        await r.aclose()
    assert b"".join(chunks) == data
    assert max(len(c) for c in chunks) > 64 * 1024
    await s.delete("j/db/rd.sql")


async def test_moto_abort_leaves_no_upload(cfg_factory, s3_client):
    await s3_cases.case_abort_leaves_no_upload(cfg_factory, s3_client)


async def test_moto_failed_write_aborts_and_refuses_reuse(cfg_factory, s3_client, monkeypatch):
    await s3_cases.case_failed_write_aborts_and_refuses_reuse(cfg_factory, s3_client, monkeypatch)


async def test_moto_failed_commit_aborts(cfg_factory, s3_client, monkeypatch):
    await s3_cases.case_failed_commit_aborts(cfg_factory, s3_client, monkeypatch)
