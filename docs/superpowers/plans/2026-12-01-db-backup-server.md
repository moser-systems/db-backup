# db-backup Server Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A single long-running service that backs up MariaDB/PostgreSQL databases on cron schedules to S3/local/FTP, with retention, Prometheus metrics, a SQLite status cache, and a public read-only Tabler UI + JSON API.

**Architecture:** One asyncio process: FastAPI app whose lifespan starts a cron scheduler, a reconciler and the shared `StateService`. A job run spawns `mariadb-dump`/`pg_dump` as a subprocess and streams stdout → compressor → all target writers at once (no temp file). Results go to the SQLite cache (status + history) and an in-memory snapshot that feeds `/metrics`, `/api/v1/*` and the UI.

**Tech Stack:** Python ≥3.14, uv, FastAPI, uvicorn, pydantic v2, pydantic-settings, python-dotenv, PyYAML, croniter, aioboto3, aioftp, aiosqlite, prometheus-client, jinja2, stdlib `compression.zstd`/`zlib`; tests: pytest, pytest-asyncio, httpx, testcontainers, playwright.

**Spec:** `docs/superpowers/specs/2026-12-01-db-backup-server-design.md`

## Global Constraints

- `requires-python = ">=3.14"`; package `db_backup` under `src/`; console script `db-backup`.
- Secrets (`password`, `access_key`, `secret_key`) are `pydantic.SecretStr`; never in argv, logs, metric labels, API or UI. Passwords reach subprocesses only via env `MYSQL_PWD` / `PGPASSWORD`.
- UI/API never show hosts, ports, users, endpoints, buckets, paths or raw stderr. Only: job/database/target names, schedule, retention, times, sizes, error category.
- Error categories (exact strings): `auth_failed`, `connection_failed`, `not_found`, `dump_failed`, `upload_failed`, `timeout`, `discovery_failed`.
- Statuses (exact strings): `ok`, `overdue`, `failed`, `unknown`. Overdue = last success older than `1.5 ×` expected interval.
- Object key (relative to target root): `<job>/<database>/<database>-<YYYYMMDDTHHMMSSZ>.<ext>`; ext: mariadb `sql.zst` | `sql.gz` | `sql`, postgresql `dump`. In-flight uploads end in `.partial`.
- System DBs always excluded: `information_schema`, `performance_schema`, `mysql`, `sys`, `template0`, `template1`.
- Metric prefix `dbbackup_`; names exactly as in the spec table plus `dbbackup_cache_rebuilding`, `dbbackup_last_reconcile_timestamp_seconds`.
- Defaults: listen `0.0.0.0:8080`, `max_concurrent_jobs: 2`, `cache_path: /var/cache/db-backup/state.sqlite`, `reconcile_interval: 24h`, `history_keep: 50`, schedule `0 2 * * *`, compression `zstd`, timeout `2h`, `retention.keep_last: 7`. Config path env `DB_BACKUP_CONFIG` (default `/etc/db-backup/config.yaml`).
- No write endpoints (POST/PUT/PATCH/DELETE → 405). No catch-up of missed runs. Overlapping trigger of a running job is skipped.
- Tabler assets vendored under `src/db_backup/static/tabler/` (no CDN).
- Tests needing Docker are marked `@pytest.mark.integration`; `uv run pytest -m "not integration"` must pass without Docker.

## Review Focus

1. **A job that has never succeeded** (new job, discovery fails, every dump fails) must alert: once no rebuild is running, `last_success_timestamp_seconds` is exported as `0`, status `overdue`/`failed`, never silently absent. → Task 9.
2. **Database names with `-`, `_`, `.`, unicode** must round-trip through `backup_key`/`parse_backup_key` (parse splits on the *last* `-` before the timestamp). → Task 2.
3. **Leftover `.partial` files and foreign objects** in a target (crash, manual uploads) are ignored by retention and reconcile and never counted as backups. → Tasks 3, 7, 9.
4. **DST transitions** (`Europe/Zurich`, `0 2 * * *` on spring-forward day) must not crash or spin the scheduler; expected interval stays sane. → Task 2.
5. **Env values with `$`, `:`, `#`, quotes** are inserted verbatim (interpolation happens after YAML parsing, never re-parsed). → Task 1.

---

## File Structure

```
pyproject.toml
src/db_backup/
  __init__.py          # __version__
  __main__.py          # CLI: load config, run uvicorn
  config.py            # settings, YAML load, ${ENV} interpolation, models, resolved Job
  naming.py            # backup_key / parse_backup_key / extension_for
  schedule.py          # next_run / expected_interval
  status.py            # ErrorCategory, Status, classify()
  compress.py          # streaming compressors
  storage/{__init__,base,local,s3,ftp}.py
  dumpers/{__init__,base,mariadb,postgresql}.py
  runner.py            # backup_database / run_job / apply_retention
  cache.py             # SQLite cache
  state.py             # StateService (recorder + snapshot)
  reconcile.py         # storage scan → cache, background Reconciler
  metrics.py           # custom Prometheus collector
  scheduler.py         # cron loop
  api.py               # /api/v1, /healthz, /metrics
  web.py               # UI routes
  app.py               # create_app() + lifespan wiring
  templates/{base,index,job}.html
  static/tabler/       # vendored css/js + VERSION
scripts/vendor_tabler.sh
tests/ (mirrors modules; tests/integration/ for Docker tests; tests/storage/contract.py)
deploy/{Dockerfile,docker-compose.yml,config.example.yaml,.env.example,db-backup.nomad.hcl,prometheus/alerts.yml}
README.md
```

---

### Task 1: Project scaffold + config loading

**Files:**
- Create: `pyproject.toml`, `.gitignore`, `src/db_backup/__init__.py`, `src/db_backup/config.py`
- Test: `tests/test_config.py`, `tests/conftest.py`

**Interfaces:**
- Produces:
  - `class ConfigError(Exception)`
  - `parse_duration(value: str | int | timedelta) -> timedelta` — accepts `"90s"`, `"30m"`, `"2h"`, `"1d"`, int seconds.
  - Models (pydantic, `extra="forbid"`): `ServerSettings`, `Retention(keep_last: int ≥ 1)`, `Defaults`, `S3Target(type="s3", endpoint, bucket, prefix="", region="us-east-1", access_key: SecretStr, secret_key: SecretStr)`, `LocalTarget(type="local", path: Path)`, `FtpTarget(type="ftp", host, port=21, tls=False, path="/", user, password: SecretStr)`, `TargetConfig = Annotated[S3Target | LocalTarget | FtpTarget, Field(discriminator="type")]`, `DbServer(type: Literal["mariadb","postgresql"], host, port: int | None = None, user, password: SecretStr)`, `JobConfig(name, server, databases: Literal["*"] | list[str], exclude: list[str] = [], schedule: str | None, targets: list[str] (min 1), retention: Retention | None, compression: Literal["zstd","gzip","none"] | None, timeout: timedelta | None)`, `AppConfig(server, defaults, targets: dict[str, TargetConfig], servers: dict[str, DbServer], jobs: list[JobConfig])`.
  - `@dataclass(frozen=True) class Job: name: str; server_name: str; server: DbServer; databases: Literal["*"] | tuple[str, ...]; exclude: tuple[str, ...]; schedule: str; targets: tuple[str, ...]; retention: Retention; compression: str; timeout: timedelta`
  - `AppConfig.resolved_jobs() -> list[Job]` (defaults applied)
  - `load_config(path: Path, env: Mapping[str, str] | None = None) -> AppConfig` — `env=None` means `os.environ` overlaid on `dotenv_values(".env")` (os.environ wins).
  - `class Settings(BaseSettings)`: `config: Path = Path("/etc/db-backup/config.yaml")`, env prefix `DB_BACKUP_`, `env_file=".env"`.

- [ ] **Step 1: Init repo and project**

`git init`; `uv init --package --name db-backup --python 3.14`; add runtime deps (Tech Stack) and dev deps (`pytest pytest-asyncio httpx testcontainers[minio,mysql,postgres] playwright ruff mypy types-PyYAML`). pytest config: `asyncio_mode = "auto"`, marker `integration`. `.gitignore`: `.venv`, `.env`, `__pycache__`, `*.sqlite`.

- [ ] **Step 2: Write failing tests** in `tests/test_config.py`

```python
def test_interpolates_env_and_applies_defaults(tmp_path):
    cfg = load_config(write(tmp_path, MINIMAL_YAML), env={"PW": "s3cr$t:#'x"})
    job = cfg.resolved_jobs()[0]
    assert job.server.password.get_secret_value() == "s3cr$t:#'x"   # Review Focus 5
    assert job.schedule == "0 2 * * *" and job.compression == "zstd"
    assert job.timeout == timedelta(hours=2) and job.retention.keep_last == 7

def test_missing_env_vars_listed_together(tmp_path):
    with pytest.raises(ConfigError, match=r"A_PW.*B_PW"): load_config(write(tmp_path, TWO_SERVERS_YAML), env={})

@pytest.mark.parametrize("mutation, msg", [
    (unknown_server, "unknown server"), (unknown_target, "unknown target"),
    (bad_cron, "invalid schedule"), (duplicate_job, "duplicate job"),
    (bad_job_name("Prod/All"), "invalid job name"), (keep_last_zero, "keep_last"),
])
def test_validation_errors(tmp_path, mutation, msg): ...

def test_parse_duration():
    assert parse_duration("90s") == timedelta(seconds=90)
    assert parse_duration("24h") == timedelta(hours=24)
    with pytest.raises(ValueError): parse_duration("2 hours")
```

`MINIMAL_YAML`: one local target, one mariadb server with `password: ${PW}`, one job with only `name/server/databases/targets`. Helpers live in `tests/conftest.py`.

- [ ] **Step 3: Run** `uv run pytest tests/test_config.py -v` → FAIL (import error).

- [ ] **Step 4: Implement `config.py`**

Interpolation: `yaml.safe_load` first, then walk the tree replacing `\$\{([A-Z0-9_]+)\}` in string scalars; collect all missing names, raise one `ConfigError`. Job name regex `^[a-z0-9][a-z0-9_.-]*$`. Cron validation with `croniter.is_valid`. `timezone` validated via `zoneinfo.ZoneInfo`. Wrap `pydantic.ValidationError` in `ConfigError` with readable message.

- [ ] **Step 5: Run** tests → PASS; `uv run ruff check . && uv run mypy src` clean.

- [ ] **Step 6: Commit** `feat: project scaffold and config loading`

---

### Task 2: Naming, schedule math, status classification

**Files:**
- Create: `src/db_backup/naming.py`, `src/db_backup/schedule.py`, `src/db_backup/status.py`
- Test: `tests/test_naming.py`, `tests/test_schedule.py`, `tests/test_status.py`

**Interfaces:**
- Produces:
  - `extension_for(server_type: str, compression: str) -> str`
  - `backup_key(job: str, database: str, ts: datetime, ext: str) -> str` (ts converted to UTC)
  - `@dataclass(frozen=True) class BackupRef: job: str; database: str; timestamp: datetime; ext: str; key: str`
  - `parse_backup_key(key: str) -> BackupRef | None` — `None` for `.partial`, wrong depth, filename not starting with `<database>-`, bad timestamp, unknown ext.
  - `next_run(cron: str, after: datetime, tz: ZoneInfo) -> datetime` (aware, in tz)
  - `expected_interval(cron: str, tz: ZoneInfo, now: datetime) -> float` — **max** gap in seconds over the next 10 fire times (conservative → no false alarms for irregular crons).
  - `class ErrorCategory(StrEnum)` (values from Global Constraints), `class Status(StrEnum)`: `ok/overdue/failed/unknown`.
  - `classify(*, last_success: datetime | None, last_ok: bool | None, expected_interval: float, now: datetime, known: bool) -> Status` — order: `not known → unknown`; `last_ok is False → failed`; `last_success is None or age > 1.5*interval → overdue`; else `ok`.

- [ ] **Step 1: Write failing tests**

```python
@pytest.mark.parametrize("db", ["shop", "my-db", "a.b_c", "dätä", "x-20250101T000000Z"])
def test_key_roundtrip(db):                                  # Review Focus 2
    ts = datetime(2026, 12, 1, 2, 0, tzinfo=UTC)
    key = backup_key("job1", db, ts, "sql.zst")
    assert key == f"job1/{db}/{db}-20261201T020000Z.sql.zst"
    assert parse_backup_key(key) == BackupRef("job1", db, ts, "sql.zst", key)

@pytest.mark.parametrize("key", ["job1/shop/shop-20261201T020000Z.sql.zst.partial",
    "job1/shop/other-20261201T020000Z.sql", "job1/shop/readme.txt", "shop-20261201T020000Z.sql"])
def test_parse_rejects_foreign(key): assert parse_backup_key(key) is None   # Review Focus 3

def test_extension_for():
    assert extension_for("mariadb", "gzip") == "sql.gz"
    assert extension_for("postgresql", "zstd") == "dump"

def test_expected_interval_every_6h():
    assert expected_interval("0 */6 * * *", ZoneInfo("UTC"), NOW) == 6 * 3600

def test_dst_spring_forward_zurich():                        # Review Focus 4
    tz = ZoneInfo("Europe/Zurich")
    after = datetime(2027, 3, 27, 3, 0, tzinfo=tz)
    nr = next_run("0 2 * * *", after, tz)
    assert after < nr <= after + timedelta(days=2)
    assert 23 * 3600 <= expected_interval("0 2 * * *", tz, after) <= 25 * 3600

def test_classify_matrix(): ...  # one assert per branch incl. boundary age == 1.5*interval → ok
```

- [ ] **Step 2: Run** → FAIL. **Step 3: Implement** (croniter with tz-aware start). **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** `feat: naming, schedule and status helpers`

---

### Task 3: Compression, storage protocol, local storage

**Files:**
- Create: `src/db_backup/compress.py`, `src/db_backup/storage/{__init__,base,local}.py`
- Test: `tests/test_compress.py`, `tests/storage/contract.py`, `tests/storage/test_local.py`

**Interfaces:**
- Produces:
  - `class Compressor(Protocol): def compress(self, data: bytes) -> bytes; def flush(self) -> bytes`
  - `make_compressor(kind: Literal["zstd","gzip","none"]) -> Compressor` — zstd via stdlib `compression.zstd.ZstdCompressor`, gzip via `zlib.compressobj(wbits=31)`.
  - `@dataclass(frozen=True) class StoredObject: key: str; size: int`
  - `class Writer(Protocol): async def write(self, data: bytes) -> None; async def commit(self) -> int; async def abort(self) -> None` (`commit` returns bytes written)
  - `class Storage(Protocol): name: str; async def open_writer(self, key: str) -> Writer; async def list(self) -> list[StoredObject]; async def delete(self, key: str) -> None; async def close(self) -> None` — keys relative to target root; `list()` is recursive and excludes `.partial`.
  - `class StorageError(Exception)`
  - `LocalStorage(name: str, root: Path)`
  - `build_storage(name: str, cfg: TargetConfig) -> Storage` (S3/FTP branches added in Tasks 4/5)
  - `tests/storage/contract.py`: `async def run_contract(storage: Storage) -> None` reused by S3/FTP tests.

- [ ] **Step 1: Write failing tests**

```python
@pytest.mark.parametrize("kind, decompress", [("zstd", zstd.decompress), ("gzip", gzip.decompress), ("none", bytes)])
def test_streaming_roundtrip(kind, decompress):
    c = make_compressor(kind); data = os.urandom(3_000_000)
    out = b"".join(c.compress(data[i:i+65536]) for i in range(0, len(data), 65536)) + c.flush()
    assert decompress(out) == data

# contract.py
async def run_contract(s):
    w = await s.open_writer("j/db/db-20261201T020000Z.sql"); await w.write(b"abc"); await w.write(b"de")
    assert [o.key for o in await s.list()] == []              # not visible before commit
    assert await w.commit() == 5
    w2 = await s.open_writer("j/db/db-20261202T020000Z.sql"); await w2.write(b"x"); await w2.abort()
    assert await s.list() == [StoredObject("j/db/db-20261201T020000Z.sql", 5)]
    await s.delete("j/db/db-20261201T020000Z.sql"); assert await s.list() == []

async def test_local_contract(tmp_path): await run_contract(LocalStorage("nas", tmp_path))
async def test_local_ignores_partial(tmp_path):              # Review Focus 3
    (tmp_path / "j/db").mkdir(parents=True); (tmp_path / "j/db/db-20261201T020000Z.sql.partial").write_bytes(b"x")
    assert await LocalStorage("nas", tmp_path).list() == []
```

- [ ] **Step 2: Run** → FAIL. **Step 3: Implement** (local writer: open `<key>.partial`, writes via `asyncio.to_thread`, commit = flush+fsync+`os.replace`, abort = unlink; `delete` removes now-empty parent dirs). **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** `feat: streaming compression and local storage`

---

### Task 4: S3 storage

**Files:**
- Create: `src/db_backup/storage/s3.py`; Modify: `src/db_backup/storage/__init__.py`
- Test: `tests/integration/test_s3.py`

**Interfaces:**
- Consumes: `Storage`, `Writer`, `StoredObject`, `StorageError`, `S3Target`, `run_contract`.
- Produces: `S3Storage(name: str, cfg: S3Target)`; `build_storage` handles `type == "s3"`.

- [ ] **Step 1: Write failing test** (`@pytest.mark.integration`): MinIO testcontainer, create bucket, `await run_contract(S3Storage("s3", cfg_with_prefix("prod/")))`; plus `test_multipart_large_object` writing 12 MiB in 1 MiB chunks → listed size 12 MiB; plus `test_abort_leaves_no_upload` → `list_multipart_uploads` empty.
- [ ] **Step 2: Run** `uv run pytest tests/integration/test_s3.py -m integration -v` → FAIL.
- [ ] **Step 3: Implement.** Buffer to 8 MiB parts; first part triggers `create_multipart_upload`; commit with < 1 part buffered uses `put_object`; abort calls `abort_multipart_upload`. `list()` paginates `list_objects_v2` under `prefix`, strips prefix. Any botocore error → `StorageError`. Path-style addressing (MinIO).
- [ ] **Step 4: Run** → PASS. **Step 5: Commit** `feat: s3 storage`

---

### Task 5: FTP storage

**Files:**
- Create: `src/db_backup/storage/ftp.py`; Modify: `src/db_backup/storage/__init__.py`
- Test: `tests/integration/test_ftp.py`

**Interfaces:**
- Consumes: as Task 4 with `FtpTarget`.
- Produces: `FtpStorage(name: str, cfg: FtpTarget)`; `build_storage` handles `type == "ftp"`.

- [ ] **Step 1: Write failing test** (`integration`): FTP server container (e.g. `delfer/alpine-ftp-server`, passive ports mapped) → `run_contract`. TLS path covered only by unit test that `tls=True` passes an `ssl.SSLContext` to the client (explicit FTPS / AUTH TLS).
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** with `aioftp.Client`: one connection per writer/list/delete; writer uploads to `<path>/<key>.partial` via `upload_stream`, `make_directory` for parents, commit = `rename`; abort = remove partial (ignore errors). `list()` recursive (`client.list(path, recursive=True)`), size from stat info. Errors → `StorageError`.
- [ ] **Step 4: Run** → PASS. **Step 5: Commit** `feat: ftp storage`

---

### Task 6: Dumpers

**Files:**
- Create: `src/db_backup/dumpers/{__init__,base,mariadb,postgresql}.py`
- Test: `tests/test_dumpers.py`, `tests/integration/test_dumpers_live.py`

**Interfaces:**
- Consumes: `DbServer`, `ErrorCategory`.
- Produces:
  - `SYSTEM_DATABASES: frozenset[str]`
  - `class DumpError(Exception): category: ErrorCategory`
  - `class Dumper(Protocol): server_type: str; async def list_databases(self) -> list[str]; def dump_command(self, database: str) -> tuple[list[str], dict[str, str]]` (argv, extra env)
  - `MariaDbDumper(server: DbServer)`, `PostgresDumper(server: DbServer)`, `make_dumper(server: DbServer) -> Dumper`
  - `select_databases(available: list[str], spec: Literal["*"] | tuple[str, ...], exclude: tuple[str, ...]) -> list[str]` — `"*"`: available minus system minus `fnmatch` excludes, sorted; explicit list returned as given minus excludes.
  - `classify_stderr(stderr: str) -> ErrorCategory`

- [ ] **Step 1: Write failing unit tests**

```python
def test_mariadb_command_has_no_secret():
    argv, env = MariaDbDumper(server(password="pw")).dump_command("shop")
    assert argv[0] == "mariadb-dump" and "pw" not in " ".join(argv) and env["MYSQL_PWD"] == "pw"
    assert {"--single-transaction", "--routines", "--triggers", "--events"} <= set(argv)
    assert argv[-2:] == ["--databases", "shop"]

def test_pg_command(): argv, env = PostgresDumper(server(type="postgresql", password="pw")).dump_command("shop")
    # argv[0] == "pg_dump", "--format=custom" in argv, "--dbname=shop" in argv, env["PGPASSWORD"] == "pw"

def test_select_databases():
    assert select_databases(["mysql", "shop", "test_a", "crm"], "*", ("test_*",)) == ["crm", "shop"]

@pytest.mark.parametrize("stderr, cat", [
    ("Access denied for user", "auth_failed"), ('password authentication failed for user', "auth_failed"),
    ("Can't connect to server", "connection_failed"), ("could not translate host name", "connection_failed"),
    ("Unknown database 'x'", "not_found"), ('database "x" does not exist', "not_found"), ("boom", "dump_failed")])
def test_classify_stderr(stderr, cat): assert classify_stderr(stderr) == cat
```

- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement.** Listing via subprocess (no DB driver): MariaDB `mariadb -N -B -e "SHOW DATABASES"`; Postgres `psql -At -d postgres -c "SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate"`. Non-zero exit → `DumpError(classify_stderr(...))`, but discovery-time unknown errors map to `discovery_failed`. Port omitted from argv when `None`.
- [ ] **Step 4: Write integration test** (`integration`, MariaDB + Postgres testcontainers, skips if `mariadb-dump`/`pg_dump` not on PATH): `list_databases()` contains created `shop`, excludes system DBs; wrong password → `DumpError` with `auth_failed`.
- [ ] **Step 5: Run** both → PASS. **Step 6: Commit** `feat: mariadb and postgresql dumpers`

---

### Task 7: Runner (dump → compress → fan-out, retention)

**Files:**
- Create: `src/db_backup/runner.py`
- Test: `tests/test_runner.py`, `tests/integration/test_backup_restore.py`

**Interfaces:**
- Consumes: `Job`, `Dumper`, `select_databases`, `DumpError`, `classify_stderr`, `Storage`, `Writer`, `make_compressor`, `backup_key`, `extension_for`, `parse_backup_key`, `ErrorCategory`.
- Produces:
  - `@dataclass class TargetResult: target: str; ok: bool; size: int | None; key: str | None; error: ErrorCategory | None`
  - `@dataclass class DatabaseResult: job: str; database: str; started_at: datetime; finished_at: datetime; targets: list[TargetResult]`
  - `class ResultRecorder(Protocol): async def record(self, result: DatabaseResult) -> None; async def record_job_failure(self, job: str, error: ErrorCategory, at: datetime) -> None`
  - `async def backup_database(job: Job, database: str, dumper: Dumper, storages: Mapping[str, Storage], *, clock: Callable[[], datetime] = utcnow) -> DatabaseResult`
  - `async def apply_retention(storage: Storage, job: str, database: str, keep_last: int) -> list[str]` (returns deleted keys)
  - `async def run_job(job: Job, dumper: Dumper, storages: Mapping[str, Storage], recorder: ResultRecorder, *, clock=utcnow) -> None`

Algorithm for `backup_database` (the part the tests don't fully pin):
```
ext = extension_for(server_type, compression); key = backup_key(job, db, clock(), ext)
compressor = none if postgresql else make_compressor(job.compression)
writers = {t: await storages[t].open_writer(key)}   # open failure → that target upload_failed
proc = create_subprocess_exec(*argv, env=os.environ | extra_env, stdout=PIPE, stderr=PIPE)
stderr drained concurrently (bounded, last 64 KiB kept for classify + log)
loop read 1 MiB: chunk = compressor.compress(...); gather(w.write(chunk) for live writers)
  a writer raising → abort it, mark upload_failed, keep going with the rest
EOF → write compressor.flush(); rc = await proc.wait()
rc != 0 → abort all live writers; every target error = classify_stderr(stderr)
rc == 0 → commit each live writer (failure → upload_failed); ok targets → apply_retention
asyncio.CancelledError / timeout → kill proc, abort all writers, re-raise
```
`run_job`: `async with asyncio.timeout(job.timeout)`: discover (`DumpError` → `record_job_failure(job, discovery_failed|auth_failed|connection_failed)` and return), then each DB sequentially → `recorder.record(result)`. On timeout: the current DB is recorded with all targets `timeout`, remaining DBs are not started.
Retention: parse all keys of the storage, keep only `ref.job == job and ref.database == database`, sort by timestamp desc, delete beyond `max(keep_last, 1)`.

- [ ] **Step 1: Write failing tests** (fake dumper returning `[sys.executable, "-c", script]`, real `LocalStorage`, `FailingStorage` whose writer raises on write)

```python
async def test_success_writes_all_targets(tmp_path): # 2 local targets, gzip; file content gunzips to script output; both ok, sizes match
async def test_nonzero_exit_leaves_nothing_and_keeps_old(tmp_path):
    seed 3 old backups; script prints data then writes "Access denied" to stderr, exit 1
    → all targets ok=False, error="auth_failed"; storage has exactly the 3 old keys, no .partial
async def test_one_target_fails_other_succeeds(tmp_path): # FailingStorage + LocalStorage → [False, True], failing error "upload_failed"
async def test_timeout_kills_process(tmp_path):     # job.timeout=0.5s, script sleeps 10 → result error "timeout", proc gone, no files
async def test_retention_keeps_n_and_ignores_foreign(tmp_path):   # Review Focus 3
    seed 5 for db "shop", 2 for "shop-old", one ".partial", one "notes.txt"; keep_last=2
    → deletes 3 oldest "shop" only; everything else untouched
async def test_discovery_failure_recorded(tmp_path): # list_databases raises DumpError(auth_failed) → recorder.record_job_failure called once
async def test_postgres_output_not_recompressed(tmp_path): # server_type postgresql → bytes stored verbatim, key ends ".dump"
```

- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS.
- [ ] **Step 5: Integration restore probe** (`integration`): MariaDB + Postgres containers with table `t(id int)` rows 1..100 → `run_job` to `LocalStorage` → restore (`zstd -dc | mariadb`, `pg_restore --dbname`) into a fresh DB → `SELECT count(*) == 100`.
- [ ] **Step 6: Run** → PASS. **Step 7: Commit** `feat: backup runner with retention`

---

### Task 8: SQLite cache

**Files:**
- Create: `src/db_backup/cache.py`
- Test: `tests/test_cache.py`

**Interfaces:**
- Consumes: `DatabaseResult`, `ErrorCategory`.
- Produces:
  - `SCHEMA_VERSION = 1`
  - `@dataclass class StateRow: job: str; database: str; target: str; last_success_at: datetime | None; last_attempt_at: datetime | None; last_ok: bool | None; last_size: int | None; last_error: str | None`
  - `@dataclass class RunRow: job: str; database: str; target: str; started_at: datetime; finished_at: datetime; ok: bool; size: int | None; error: str | None`
  - `@dataclass(frozen=True) class LatestBackup: job: str; database: str; target: str; timestamp: datetime; size: int`
  - `class Cache`:
    - `@classmethod async def open(cls, path: Path, history_keep: int) -> tuple["Cache", bool]` — bool `fresh` = file missing, corrupt (`sqlite3.DatabaseError`) or schema_version ≠ `SCHEMA_VERSION` (file deleted and recreated). Creates parent dir. WAL mode.
    - `async def record_result(self, result: DatabaseResult) -> None` — per target: insert run, upsert state (`last_attempt_at`, `last_ok`, `last_error`; on ok also `last_success_at`, `last_size`), prune runs to `history_keep` per (job,database,target).
    - `async def record_job_failure(self, job: str, error: str, at: datetime) -> None` / `async def clear_job_failure(self, job: str) -> None` / `async def job_failures(self) -> dict[str, tuple[datetime, str]]`
    - `async def apply_reconcile(self, latest: list[LatestBackup], scanned_targets: set[str]) -> None` — for rows/combos in `scanned_targets`: set `last_success_at`/`last_size` to the scanned newest; rows with no scanned backup get `last_success_at = NULL`; other targets untouched; never touches `last_attempt_at/last_ok/last_error`.
    - `async def states(self) -> list[StateRow]`, `async def history(self, job: str, limit: int) -> list[RunRow]`
    - `async def get_meta(self, key: str) -> str | None`, `async def set_meta(self, key: str, value: str) -> None`, `async def close(self) -> None`

- [ ] **Step 1: Write failing tests**: `test_fresh_on_missing`, `test_reopen_keeps_data` (fresh False), `test_corrupt_file_resets` (write garbage bytes → fresh True, empty), `test_version_mismatch_resets`, `test_history_pruned_to_keep`, `test_failed_run_keeps_last_success`, `test_reconcile_nulls_deleted_backups_only_on_scanned_targets`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement** (`aiosqlite`, datetimes stored as ISO-8601 UTC text). **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** `feat: sqlite status cache`

---

### Task 9: StateService, metrics, reconcile

**Files:**
- Create: `src/db_backup/state.py`, `src/db_backup/metrics.py`, `src/db_backup/reconcile.py`
- Test: `tests/test_state.py`, `tests/test_metrics.py`, `tests/test_reconcile.py`

**Interfaces:**
- Consumes: `Cache`, `StateRow`, `LatestBackup`, `Job`, `Storage`, `parse_backup_key`, `classify`, `Status`, `next_run`, `expected_interval`, `ResultRecorder`.
- Produces:
  - `@dataclass class StatusEntry: job: str; database: str; target: str; status: Status; last_success_at: datetime | None; last_attempt_at: datetime | None; size: int | None; error: str | None; next_run: datetime; expected_interval: float`
  - `@dataclass class StatusSnapshot: generated_at: datetime; rebuilding: bool; last_reconcile_at: datetime | None; entries: list[StatusEntry]; job_failures: dict[str, tuple[datetime, str]]; def counts(self) -> dict[Status, int]`
  - `class StateService(ResultRecorder)`: `__init__(self, cache: Cache, jobs: list[Job], tz: ZoneInfo)`; `rebuilding: bool`; `async def load(self) -> None` (refresh in-memory rows from cache); `async def record(...)`, `async def record_job_failure(...)` (write cache, reload, bump counters); `def snapshot(self, now: datetime) -> StatusSnapshot`; `async def history(self, job: str, limit: int = 50) -> list[RunRow]`.
    - Entries = cache rows of configured jobs/targets ∪ (explicit databases × targets) ∪ for `"*"` jobs with no rows: `("*" × targets)` placeholder. Rows of removed jobs/targets are dropped.
    - `known = not self.rebuilding or row has last_attempt_at or last_success_at`. A job failure newer than an entry's last attempt makes that entry `failed` with the job's error.
  - `class Metrics`: `__init__(self, state: StateService, version: str)`; `registry: CollectorRegistry`; counters `runs_total{job,status}` (`status` ∈ `ok|failed`), `skipped_runs_total{job}`; `def inc_run(self, job: str, ok: bool)`, `def inc_skipped(self, job: str)`; custom collector emits gauges from `state.snapshot(now)` at scrape time: `last_success_timestamp_seconds` (omitted when status `unknown`; `0` when known but never succeeded), `last_attempt_timestamp_seconds`, `last_status`, `last_size_bytes`, `last_duration_seconds{job,database}`, `expected_interval_seconds{job}`, `job_info{job,server,schedule}`, `cache_rebuilding`, `last_reconcile_timestamp_seconds`, `build_info{version}`.
  - `async def reconcile(jobs: list[Job], storages: Mapping[str, Storage], cache: Cache) -> set[str]` — lists every target used by a job; targets whose `list()` raises are logged and **excluded** from `scanned_targets`; returns scanned set; sets meta `last_reconcile`.
  - `class Reconciler`: `__init__(self, jobs, storages, cache, state, interval: timedelta)`; `async def run_forever(self, *, initial: bool) -> None` — if `initial`: `state.rebuilding = True`, reconcile, `state.rebuilding = False`, `state.load()`; then sleep `interval` and repeat (rebuilding stays False for periodic runs).

  `StateService` needs `last_duration` per job/database: take `finished_at - started_at` of the latest run per (job, database) from cache history (add `Cache.latest_durations() -> dict[tuple[str, str], float]` here if needed).

- [ ] **Step 1: Write failing tests**

```python
async def test_unknown_while_rebuilding_and_not_exported(tmp_path):
    state.rebuilding = True; text = generate_latest(metrics.registry).decode()
    assert "dbbackup_last_success_timestamp_seconds{" not in text and "dbbackup_cache_rebuilding 1.0" in text

async def test_never_succeeded_exports_zero_and_overdue(tmp_path):        # Review Focus 1
    state.rebuilding = False  # explicit db job, no runs
    assert 'dbbackup_last_success_timestamp_seconds{database="shop",job="j",target="nas"} 0.0' in text
    assert snapshot.entries[0].status == "overdue"

async def test_discovery_failure_marks_wildcard_job_failed(tmp_path):  # "*" job, record_job_failure → placeholder entry "*" status failed, error "auth_failed"

async def test_removed_job_rows_hidden(tmp_path): # cache has rows for job "old", config doesn't → not in snapshot/metrics

async def test_reconcile_restores_and_nulls(tmp_path):
    local target with j/shop/shop-<t1>.sql.zst, j/shop/shop-<t2>.sql.zst, j/shop/x.partial, notes.txt
    → newest = t2; delete t2 file, reconcile again → last_success = t1

async def test_reconcile_skips_failing_target(tmp_path): # FailingListStorage keeps prior last_success

async def test_reconciler_initial_toggles_rebuilding(tmp_path): # rebuilding True during, False after, snapshot shows reconstructed data
```

- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** `feat: state service, prometheus metrics, reconcile`

---

### Task 10: Scheduler

**Files:**
- Create: `src/db_backup/scheduler.py`
- Test: `tests/test_scheduler.py`

**Interfaces:**
- Consumes: `Job`, `next_run`.
- Produces: `class Scheduler`: `__init__(self, jobs: list[Job], run: Callable[[Job], Awaitable[None]], *, tz: ZoneInfo, max_concurrent: int, on_skip: Callable[[str], None], clock: Callable[[], datetime] = utcnow, sleep: Callable[[float], Awaitable[None]] = asyncio.sleep)`; `def start(self) -> None`; `async def stop(self) -> None` (cancels loops and running jobs); `def next_runs(self) -> dict[str, datetime]`; `def running(self) -> frozenset[str]`; `def is_alive(self) -> bool` (all loop tasks alive).
  - One loop task per job: compute `next_run(after=clock())`, sleep until, then if job in `running` → `on_skip(job.name)` + log, else spawn task `async with semaphore: await run(job)`. Exceptions from `run` are logged, never kill the loop. No catch-up: after waking, the next fire is computed from `clock()`.

- [ ] **Step 1: Write failing tests** with a fake clock/sleep that advances time instantly: `test_runs_at_cron_times`, `test_skips_while_running` (run blocks on an Event; second fire → `on_skip("j")`), `test_concurrency_limit` (3 jobs, `max_concurrent=2` → max 2 in flight), `test_run_exception_keeps_loop_alive`, `test_stop_cancels_running`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** `feat: cron scheduler`

---

### Task 11: App wiring, read-only API, CLI

**Files:**
- Create: `src/db_backup/app.py`, `src/db_backup/api.py`, `src/db_backup/__main__.py`; Modify: `pyproject.toml` (script `db-backup = "db_backup.__main__:main"`)
- Test: `tests/test_api.py`, `tests/test_app.py`

**Interfaces:**
- Consumes: everything above.
- Produces:
  - `create_app(config: AppConfig, *, storages: Mapping[str, Storage] | None = None, dumper_factory: Callable[[DbServer], Dumper] = make_dumper, start_background: bool = True) -> FastAPI` — lifespan: open `Cache` → `StateService.load()` → `Metrics` → build storages → `Reconciler.run_forever(initial=fresh)` task → `Scheduler.start()` (run = `run_job` + `metrics.inc_run` per target result). Shutdown: stop scheduler, cancel reconciler, close storages + cache. Services stored on `app.state`.
  - API (pydantic response models, no host/user/endpoint fields):
    - `GET /api/v1/status` → `{generated_at, rebuilding, last_reconcile_at, counts: {ok, overdue, failed, unknown}, entries: [StatusEntry fields]}`
    - `GET /api/v1/jobs` → `[{name, server, server_type, schedule, databases, targets, retention: {keep_last}, compression, next_run, running}]` (`server` = config key name)
    - `GET /api/v1/jobs/{name}` → job object + `entries` + `history` (`RunRow` list, ≤ `history_keep`); 404 if unknown
    - `GET /healthz` → 200 `{"status":"ok"}` if `scheduler.is_alive()` else 503
    - `GET /metrics` → `generate_latest(metrics.registry)`, content type `CONTENT_TYPE_LATEST`
  - `main() -> None`: `Settings()` → `load_config` (on `ConfigError`: print message to stderr, exit 2) → JSON logging setup → `uvicorn.run(create_app(cfg), host, port)` from `server.listen`.

- [ ] **Step 1: Write failing tests** (`httpx.AsyncClient(transport=ASGITransport(app))`, `start_background=False`, cache in `tmp_path`, state pre-seeded via `StateService.record`)

```python
async def test_status_shape(client): r = await client.get("/api/v1/status"); assert r.status_code == 200 and set(r.json()["counts"]) == {"ok","overdue","failed","unknown"}
async def test_unknown_job_404(client): assert (await client.get("/api/v1/jobs/nope")).status_code == 404
@pytest.mark.parametrize("method", ["post", "put", "patch", "delete"])
async def test_no_write_methods(client, method): assert (await getattr(client, method)("/api/v1/jobs/j")).status_code == 405
async def test_no_secrets_or_hosts_leak(client, cfg):
    forbidden = {host, user, password, endpoint, bucket, ftp host, ftp user, local path...}  # collected from cfg
    for url in ["/api/v1/status", "/api/v1/jobs", "/api/v1/jobs/j", "/metrics", "/", "/jobs/j"]:
        body = (await client.get(url)).text
        assert not any(v in body for v in forbidden), url
async def test_healthz_503_when_scheduler_dead(client): ...
async def test_lifespan_fresh_cache_triggers_rebuild(tmp_path): # start_background=True, fake storage with one backup → eventually /api/v1/status shows ok entry, rebuilding False
```
(The `/` and `/jobs/j` URLs in the leak test start passing in Task 12; mark them `xfail(strict=True)` until then and remove the mark in Task 12.)

- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS (UI URLs xfail).
- [ ] **Step 5: Commit** `feat: app wiring, read-only api and cli`

---

### Task 12: Tabler Web UI

**Files:**
- Create: `scripts/vendor_tabler.sh`, `src/db_backup/static/tabler/{tabler.min.css,tabler.min.js,VERSION}`, `src/db_backup/web.py`, `src/db_backup/templates/{base,index,job}.html`; Modify: `src/db_backup/app.py` (mount `/static`, include web router)
- Test: `tests/test_web.py`, `tests/integration/test_ui_playwright.py`

**Interfaces:**
- Consumes: `StateService.snapshot`, `StateService.history`, `Scheduler.next_runs`, `Scheduler.running`, the job listing used by `/api/v1/jobs`.
- Produces: routes `GET /` (query `status: Status | None` filters entries), `GET /jobs/{name}` (404 page if unknown).

UI content (Tabler components, German labels):
- `base.html`: navbar "DB Backups", `<meta http-equiv="refresh" content="60">`, local CSS/JS, footer with version + "Stand: <generated_at>".
- `index.html`: if `rebuilding` → `alert alert-info` "Status wird ermittelt …". Four count cards (OK green, Überfällig yellow, Fehler red, Unbekannt secondary), each a link to `/?status=…`. Table columns: Job (link), Datenbank, Ziel, Letzter Erfolg (relative "vor 2 h" + `title` absolute local time; "nie" if none), Status (badge: ok=green "OK", overdue=yellow "Überfällig", failed=red "Fehler" + error category, unknown=secondary "Unbekannt"), Grösse (human, IEC), Nächster Lauf (relative). Sort: failed, overdue, unknown, ok, then job/db/target.
- `job.html`: card with schedule, targets, retention, compression, databases spec, running badge; entries table (same columns); history table (Start, Datenbank, Ziel, Dauer, Grösse, Ergebnis badge + category).
- Jinja filters in `web.py`: `relative(dt, now) -> str`, `filesize(n) -> str`; times rendered in `server.timezone`.

- [ ] **Step 1: Vendor Tabler**: `scripts/vendor_tabler.sh` fetches latest `@tabler/core` from the npm registry (`npm view @tabler/core version`, then `npm pack` → extract `dist/css/tabler.min.css`, `dist/js/tabler.min.js`) and writes the version to `VERSION`. Run it; commit the assets.
- [ ] **Step 2: Write failing tests**

```python
async def test_index_lists_entries_and_counts(client): # body contains "Fehler", entry job name, "auth_failed"; count card numbers match snapshot.counts()
async def test_filter_by_status(client): # /?status=failed → only failed rows (count <tr data-status=...>)
async def test_rebuild_banner(client, state): state.rebuilding = True → "Status wird ermittelt" in body
async def test_job_page_history(client): # /jobs/j shows history rows; /jobs/nope → 404
async def test_assets_local(client): # body has no "http" in <link>/<script> src; GET /static/tabler/tabler.min.css → 200
def test_relative_and_filesize(): relative(now - 2h, now) == "vor 2 h"; filesize(1_288_490_189) == "1.2 GiB"
```
Remove the `xfail` marks from the leak test in `tests/test_api.py`.

- [ ] **Step 3: Run** → FAIL. **Step 4: Implement.** **Step 5: Run** `uv run pytest -m "not integration"` → all PASS.
- [ ] **Step 6: Playwright smoke** (`integration`): start uvicorn on a free port with seeded cache → overview renders table, clicking the "Fehler" card filters, clicking a job opens the detail page. `uv run playwright install chromium` first.
- [ ] **Step 7: Commit** `feat: read-only tabler web ui`

---

### Task 13: Packaging, deploy examples, docs, end-to-end check

**Files:**
- Create: `deploy/Dockerfile`, `deploy/docker-compose.yml`, `deploy/config.example.yaml`, `deploy/.env.example`, `deploy/db-backup.nomad.hcl`, `deploy/prometheus/alerts.yml`, `README.md`
- Test: `tests/test_deploy_files.py`

**Interfaces:**
- Consumes: `load_config`, CLI `db-backup`.

- [ ] **Step 1: Write failing test**: `deploy/config.example.yaml` loads via `load_config` with every `${VAR}` from `deploy/.env.example`; `alerts.yml` is valid YAML containing the three alerts `DbBackupMissing`, `DbBackupFailed`, `DbBackupDown`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Write files:**
  - Dockerfile: `python:3.14-slim`; `ARG PG_MAJOR` (newest PGDG major at build time) → `postgresql-client-${PG_MAJOR}` from apt.postgresql.org; `mariadb-client`; `uv sync --frozen --no-dev`; non-root user; `VOLUME /var/cache/db-backup`; `EXPOSE 8080`; `HEALTHCHECK` on `/healthz`; `CMD ["db-backup"]`.
  - docker-compose: mariadb, postgres, minio (+ bucket init), ftp server, db-backup with the example config mounted and `.env`; cache on `tmpfs`.
  - Nomad: `service` job (not batch), config via `template` stanza, secrets via Nomad variables → env, cache in alloc dir, Prometheus scrape via service tags/Consul.
  - alerts.yml: `DbBackupMissing` = `time() - dbbackup_last_success_timestamp_seconds > on(job) group_left 1.5 * dbbackup_expected_interval_seconds` (for: 15m); `DbBackupFailed` = `dbbackup_last_status == 0`; `DbBackupDown` = `up{job="db-backup"} == 0` (for: 5m).
  - README: purpose, config reference (all keys + defaults), env/secrets, metrics list, UI/API, restore procedure for MariaDB (`zstd -dc file | mariadb dbname`) and Postgres (`pg_restore -d dbname file`), migration notes from minback-mariadb.
- [ ] **Step 4: Run** `uv run pytest -m "not integration"` and `uv run pytest -m integration` → PASS; `uv run ruff check . && uv run mypy src` clean.
- [ ] **Step 5: E2E manual verification** (spec "Verifikation"): `docker compose -f deploy/docker-compose.yml up --build` with jobs on `* * * * *`:
  - after ≤ 2 min: objects in MinIO, local volume and FTP; `/`, `/api/v1/status`, `/metrics` show `ok`.
  - restart container → status immediately present (cache on tmpfs survives restart but not recreate).
  - `docker compose up --force-recreate db-backup` (cache gone) → banner "Status wird ermittelt", `dbbackup_cache_rebuilding 1`, then reconstructed, no `last_success … 0` emitted in between.
  - delete newest object in MinIO, wait for reconcile (set `reconcile_interval: 1m` for the test) → UI shows previous timestamp.
  - set a wrong DB password → `last_status 0`, `auth_failed` in UI, old backups untouched.
- [ ] **Step 6: Commit** `feat: container image, deploy examples and docs`
