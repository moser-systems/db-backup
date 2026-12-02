import asyncio
import gzip
import os
import sys
import time
from datetime import timedelta
from pathlib import Path

from db_backup.dumpers.base import DumpError
from db_backup.naming import backup_key
from db_backup.runner import apply_retention, backup_database, run_job
from db_backup.status import ErrorCategory
from db_backup.storage.base import StorageError
from db_backup.storage.local import LocalStorage
from tests.fakes import (
    FIXED_NOW,
    FailingStorage,
    FakeDumper,
    RecordingRecorder,
    fixed_clock,
    make_job,
)

# ~3 MiB of output so the 1 MiB read loop runs several times.
PAYLOAD_SCRIPT = (
    "import sys\n"
    "for i in range(3 * 1024):\n"
    "    sys.stdout.buffer.write(b'%07d' % i + b'x' * 1017)\n"
)
PAYLOAD = b"".join(b"%07d" % i + b"x" * 1017 for i in range(3 * 1024))


def files(root: Path) -> set[str]:
    return {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}


def seed(root: Path, job: str, db: str, days_ago: int, ext: str = "sql.gz") -> str:
    key = backup_key(job, db, FIXED_NOW - timedelta(days=days_ago), ext)
    path = root / key
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"old")
    return key


async def test_success_writes_all_targets(tmp_path):
    storages = {"a": LocalStorage("a", tmp_path / "a"), "b": LocalStorage("b", tmp_path / "b")}
    job = make_job(targets=("a", "b"), compression="gzip")
    result = await backup_database(
        job, "shop", FakeDumper(PAYLOAD_SCRIPT), storages, clock=fixed_clock()
    )
    assert [t.target for t in result.targets] == ["a", "b"]
    assert all(t.ok and t.error is None for t in result.targets)
    for t in result.targets:
        assert t.key == "main/shop/shop-20261201T020000Z.sql.gz"
        path = tmp_path / t.target / t.key
        assert gzip.decompress(path.read_bytes()) == PAYLOAD
        assert t.size == path.stat().st_size
    assert result.job == "main" and result.database == "shop"
    assert result.started_at == FIXED_NOW == result.finished_at
    assert files(tmp_path / "a") == {"main/shop/shop-20261201T020000Z.sql.gz"}


async def test_nonzero_exit_leaves_nothing_and_keeps_old(tmp_path):
    root = tmp_path / "a"
    old = {seed(root, "main", "shop", d) for d in (1, 2, 3)}
    script = (
        "import sys\n"
        "sys.stdout.write('CREATE TABLE t (id int);\\n' * 1000)\n"
        "sys.stdout.flush()\n"
        "sys.stderr.write(\"ERROR 1045 (28000): Access denied for user 'bk'@'10.0.0.1'\\n\")\n"
        "sys.exit(1)\n"
    )
    job = make_job(keep_last=1)  # retention would delete 2 old ones if it ran
    result = await backup_database(
        job, "shop", FakeDumper(script), {"a": LocalStorage("a", root)}, clock=fixed_clock()
    )
    assert [(t.ok, t.error, t.size, t.key) for t in result.targets] == [
        (False, ErrorCategory.AUTH_FAILED, None, None)
    ]
    assert files(root) == old  # exactly the old keys, no .partial, no new key


async def test_one_target_fails_other_succeeds(tmp_path):
    bad = FailingStorage("bad")
    storages = {"bad": bad, "good": LocalStorage("good", tmp_path)}
    job = make_job(targets=("bad", "good"))
    result = await backup_database(
        job, "shop", FakeDumper(PAYLOAD_SCRIPT), storages, clock=fixed_clock()
    )
    assert [t.ok for t in result.targets] == [False, True]
    assert result.targets[0].error == ErrorCategory.UPLOAD_FAILED
    assert result.targets[0].key is None and result.targets[0].size is None
    assert bad.writers[0].aborted >= 1
    assert gzip.decompress((tmp_path / result.targets[1].key).read_bytes()) == PAYLOAD


async def test_timeout_kills_process(tmp_path):
    pidfile = tmp_path / "pid"
    script = (
        "import os, sys, time\n"
        f"open({str(pidfile)!r}, 'w').write(str(os.getpid()))\n"
        "sys.stdout.write('partial data\\n')\n"
        "sys.stdout.flush()\n"
        "time.sleep(10)\n"
    )
    root = tmp_path / "a"
    dumper = FakeDumper(script, databases=("shop", "other"))
    recorder = RecordingRecorder()
    job = make_job(databases="*", timeout=timedelta(seconds=0.5))
    t0 = time.monotonic()
    await run_job(job, dumper, {"a": LocalStorage("a", root)}, recorder, clock=fixed_clock())
    assert time.monotonic() - t0 < 5
    assert dumper.dumped == ["other"]  # sorted; second DB never started
    assert len(recorder.results) == 1
    result = recorder.results[0]
    assert result.database == "other"
    assert [(t.ok, t.error) for t in result.targets] == [(False, ErrorCategory.TIMEOUT)]
    pid = int(pidfile.read_text())
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        pass
    else:
        raise AssertionError("dump process still alive")
    assert files(root) == set()


async def test_retention_keeps_n_and_ignores_foreign(tmp_path):
    shop = [seed(tmp_path, "main", "shop", d) for d in (1, 2, 3, 4, 5)]
    shop_old = [seed(tmp_path, "main", "shop-old", d) for d in (10, 11)]
    partial = "main/shop/shop-20200101T000000Z.sql.gz.partial"
    (tmp_path / partial).write_bytes(b"x")
    (tmp_path / "main/shop/notes.txt").write_bytes(b"x")
    before = files(tmp_path)
    deleted = await apply_retention(LocalStorage("a", tmp_path), "main", "shop", 2)
    assert sorted(deleted) == sorted(shop[2:])
    assert files(tmp_path) == before - set(shop[2:])
    assert set(shop[:2]) | set(shop_old) | {partial, "main/shop/notes.txt"} == files(tmp_path)


async def test_discovery_failure_recorded(tmp_path):
    err = DumpError(ErrorCategory.AUTH_FAILED, "Access denied for user 'bk'@'db.example'")
    dumper = FakeDumper(list_error=err)
    recorder = RecordingRecorder()
    job = make_job(databases="*")
    await run_job(job, dumper, {"a": LocalStorage("a", tmp_path)}, recorder, clock=fixed_clock())
    assert recorder.failures == [("main", ErrorCategory.AUTH_FAILED, FIXED_NOW)]
    assert recorder.results == [] and dumper.dumped == []


async def test_postgres_output_not_recompressed(tmp_path):
    data = b"PGDMP\x01\x0e\x00" + bytes(range(256)) * 100
    script = f"import sys\nsys.stdout.buffer.write({data!r})\n"
    job = make_job(server_type="postgresql", compression="zstd")
    result = await backup_database(
        job,
        "shop",
        FakeDumper(script, server_type="postgresql"),
        {"a": LocalStorage("a", tmp_path)},
        clock=fixed_clock(),
    )
    (t,) = result.targets
    assert t.ok and t.key is not None and t.key.endswith(".dump")
    assert (tmp_path / t.key).read_bytes() == data and t.size == len(data)


# --- additional runner guarantees -------------------------------------------------


async def test_all_writers_failed_kills_dump_early(tmp_path):
    script = "import sys, time\nsys.stdout.write('x' * 100)\nsys.stdout.flush()\ntime.sleep(10)\n"
    a, b = FailingStorage("a"), FailingStorage("b", fail_on="open")
    job = make_job(targets=("a", "b"))
    t0 = time.monotonic()
    result = await backup_database(
        job, "shop", FakeDumper(script), {"a": a, "b": b}, clock=fixed_clock()
    )
    assert time.monotonic() - t0 < 5
    assert [(t.ok, t.error) for t in result.targets] == [
        (False, ErrorCategory.UPLOAD_FAILED),
        (False, ErrorCategory.UPLOAD_FAILED),
    ]
    assert a.writers[0].aborted >= 1


async def test_commit_failure_aborts_writer_and_skips_retention(tmp_path):
    bad = FailingStorage("bad", fail_on="commit")
    root = tmp_path / "good"
    old = [seed(root, "main", "shop", d) for d in (1, 2, 3)]
    storages = {"bad": bad, "good": LocalStorage("good", root)}
    job = make_job(targets=("bad", "good"), keep_last=2)
    result = await backup_database(
        job, "shop", FakeDumper("print('x')"), storages, clock=fixed_clock()
    )
    assert [(t.ok, t.error) for t in result.targets] == [
        (False, ErrorCategory.UPLOAD_FAILED),
        (True, None),
    ]
    assert bad.writers[0].aborted >= 1
    assert bad.deleted == []  # no retention on the failed target
    # retention ran on the good target: new backup + newest old one remain
    assert files(root) == {result.targets[1].key, old[0]}


async def test_retention_error_does_not_fail_backup(tmp_path):
    class NoDelete(LocalStorage):
        async def delete(self, key: str) -> None:
            raise StorageError("delete failed: /secret")

    seed(tmp_path, "main", "shop", 1)
    job = make_job(keep_last=1)
    result = await backup_database(
        job, "shop", FakeDumper("print('x')"), {"a": NoDelete("a", tmp_path)}, clock=fixed_clock()
    )
    assert [(t.ok, t.error) for t in result.targets] == [(True, None)]


async def test_missing_binary_is_dump_failed(tmp_path):
    dumper = FakeDumper(argv=[str(tmp_path / "no-such-binary")])
    result = await backup_database(
        make_job(), "shop", dumper, {"a": LocalStorage("a", tmp_path)}, clock=fixed_clock()
    )
    assert [(t.ok, t.error) for t in result.targets] == [(False, ErrorCategory.DUMP_FAILED)]
    assert files(tmp_path) == set()


async def test_run_job_records_each_database(tmp_path):
    dumper = FakeDumper("print('x')", databases=("b", "a", "mysql"))
    recorder = RecordingRecorder()
    job = make_job(databases="*")
    await run_job(job, dumper, {"a": LocalStorage("a", tmp_path)}, recorder, clock=fixed_clock())
    assert [r.database for r in recorder.results] == ["a", "b"]
    assert all(t.ok for r in recorder.results for t in r.targets)
    assert recorder.failures == []


async def test_invalid_database_name_recorded_as_dump_failed(tmp_path, caplog):
    dumper = FakeDumper("print('x')", databases=("--result-file=/tmp/x", "a/b", "shop"))
    recorder = RecordingRecorder()
    job = make_job(databases="*")
    await run_job(job, dumper, {"a": LocalStorage("a", tmp_path)}, recorder, clock=fixed_clock())
    assert dumper.dumped == ["shop"]  # never handed to the dump tool
    by_db = {r.database: [(t.ok, t.error) for t in r.targets] for r in recorder.results}
    assert by_db == {
        "--result-file=/tmp/x": [(False, ErrorCategory.DUMP_FAILED)],
        "a/b": [(False, ErrorCategory.DUMP_FAILED)],
        "shop": [(True, None)],
    }
    assert files(tmp_path) == {"main/shop/shop-20261201T020000Z.sql.gz"}
    assert "invalid database name" in caplog.text


async def test_backup_database_rejects_option_like_name(tmp_path):
    dumper = FakeDumper("print('x')")
    result = await backup_database(
        make_job(), "-r", dumper, {"a": LocalStorage("a", tmp_path)}, clock=fixed_clock()
    )
    assert [(t.ok, t.error) for t in result.targets] == [(False, ErrorCategory.DUMP_FAILED)]
    assert dumper.dumped == [] and files(tmp_path) == set()


async def test_explicit_list_skips_discovery(tmp_path):
    # A role limited by pg_hba to its own DBs cannot list on `postgres`.
    err = DumpError(ErrorCategory.AUTH_FAILED, "no pg_hba.conf entry for database postgres")
    dumper = FakeDumper("print('x')", list_error=err)
    recorder = RecordingRecorder()
    job = make_job(databases=("shop", "crm"))
    await run_job(job, dumper, {"a": LocalStorage("a", tmp_path)}, recorder, clock=fixed_clock())
    assert recorder.failures == []
    assert dumper.dumped == ["shop", "crm"]
    assert [r.database for r in recorder.results] == ["shop", "crm"]
    assert all(t.ok for r in recorder.results for t in r.targets)


class SlowListStorage(LocalStorage):
    """LocalStorage whose ``list()`` (retention) is slow; records the prefixes asked for."""

    def __init__(self, name, root, delay: float) -> None:
        super().__init__(name, root)
        self.delay = delay
        self.prefixes: list[str] = []

    async def list(self, prefix: str = ""):
        self.prefixes.append(prefix)
        await asyncio.sleep(self.delay)
        return await super().list(prefix)


async def test_retention_lists_only_the_database_prefix(tmp_path):
    storage = SlowListStorage("a", tmp_path, 0)
    seed(tmp_path, "main", "shop", 1)
    seed(tmp_path, "main", "shop", 2)
    seed(tmp_path, "main", "crm", 1)
    deleted = await apply_retention(storage, "main", "shop", 1)
    assert storage.prefixes == ["main/shop/"]
    assert len(deleted) == 1


async def test_slow_retention_does_not_turn_committed_into_timeout(tmp_path):
    storage = SlowListStorage("a", tmp_path, 0.4)
    recorder = RecordingRecorder()
    job = make_job(databases=("shop", "crm"), timeout=timedelta(seconds=0.3))
    await run_job(job, FakeDumper("print('x')"), {"a": storage}, recorder, clock=fixed_clock())
    assert [(r.database, [(t.ok, t.error) for t in r.targets]) for r in recorder.results] == [
        ("shop", [(True, None)]),
        ("crm", [(True, None)]),
    ]
    assert sorted(storage.prefixes) == ["main/crm/", "main/shop/"]  # retention still ran


async def test_retention_is_bounded(tmp_path, monkeypatch, caplog):
    import db_backup.runner as runner_mod

    monkeypatch.setattr(runner_mod, "RETENTION_TIMEOUT", 0.1)
    storage = SlowListStorage("a", tmp_path, 30)
    recorder = RecordingRecorder()
    t0 = time.monotonic()
    await run_job(
        make_job(), FakeDumper("print('x')"), {"a": storage}, recorder, clock=fixed_clock()
    )
    assert time.monotonic() - t0 < 5
    assert [[t.ok for t in r.targets] for r in recorder.results] == [[True]]
    assert "retention failed" in caplog.text


async def test_unexpected_discovery_exception_recorded(tmp_path, caplog):
    dumper = FakeDumper(list_error=RuntimeError("weird: db.example"))
    recorder = RecordingRecorder()
    job = make_job(databases="*")
    await run_job(job, dumper, {"a": LocalStorage("a", tmp_path)}, recorder, clock=fixed_clock())
    assert recorder.failures == [("main", ErrorCategory.DISCOVERY_FAILED, FIXED_NOW)]
    assert recorder.results == [] and dumper.dumped == []
    assert "discovery crashed" in caplog.text


class _CrmFails(FakeDumper):
    def dump_command(self, database):
        if database == "crm":
            return [sys.executable, "-c", "import sys; sys.exit(3)"], {}
        return super().dump_command(database)


async def test_runner_calls_after_for_all_results(tmp_path):
    order: list[str] = []

    class Store(LocalStorage):
        async def list(self, prefix=""):
            order.append("retain")
            return await super().list(prefix)

    seen: list[tuple[str, bool]] = []

    async def after(result):
        order.append("after")
        seen.append((result.database, result.targets[0].ok))

    recorder = RecordingRecorder()
    job = make_job(databases=("shop", "crm"))
    await run_job(
        job,
        _CrmFails("print('x')"),
        {"a": Store("a", tmp_path)},
        recorder,
        clock=fixed_clock(),
        after=after,
    )
    assert seen == [("shop", True), ("crm", False)]
    assert order.index("after") > order.index("retain")  # after the retention loop
    assert order.count("after") == 2


async def test_runner_after_receives_timed_out_result(tmp_path):
    seen = []

    async def after(result):
        seen.append(result)

    job = make_job(timeout=timedelta(seconds=0.3))
    await run_job(
        job,
        FakeDumper("import time; time.sleep(30)"),
        {"a": LocalStorage("a", tmp_path)},
        RecordingRecorder(),
        clock=fixed_clock(),
        after=after,
    )
    assert [[t.error for t in r.targets] for r in seen] == [[ErrorCategory.TIMEOUT]]


async def test_after_exception_does_not_change_results(tmp_path, caplog):
    calls = []

    async def after(result):
        calls.append(result.database)
        raise RuntimeError("boom")

    recorder = RecordingRecorder()
    job = make_job(databases=("shop", "crm"))
    await run_job(
        job,
        FakeDumper("print('x')"),
        {"a": LocalStorage("a", tmp_path)},
        recorder,
        clock=fixed_clock(),
        after=after,
    )
    assert calls == ["shop", "crm"]
    assert [[t.ok for t in r.targets] for r in recorder.results] == [[True], [True]]
    assert "history" in caplog.text or "after" in caplog.text
