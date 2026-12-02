# Admin Login, Backup Download and Store History Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Put UI and API behind an admin login, let the admin download stored backups, and keep a
machine-readable run history in every target that is imported back into the cache.

**Architecture:** A deny-by-default ASGI middleware decides access per path (session cookie,
API bearer token, metrics bearer token, open whitelist). `Storage` gains `open_reader`; a
download router streams validated backup keys. A `history_store` module writes
`<job>/<db>/history.json` per target after each run (read-merge-write from the store, seeded from
the cache only when missing) and imports those files into the cache, automatically on a fresh
cache and on demand.

**Tech Stack:** Python 3.14, FastAPI/Starlette, aiosqlite, aioboto3, aioftp, Jinja2 + Tabler,
pytest/pytest-asyncio, stdlib `hashlib.scrypt`, `secrets`, `hmac`.

**Spec:** `docs/superpowers/specs/2026-12-02-admin-login-download-history-design.md`
(extends `docs/superpowers/specs/2026-12-01-db-backup-server-design.md`).

## Global Constraints

- No new runtime dependencies.
- `auth` section is required; missing/invalid `auth.password_hash` → `ConfigError` → exit code 2.
- Hash format `scrypt:<n>:<r>:<p>:<salt>:<hash>`, salt/hash base64url without padding;
  generation uses at least `n=2**14, r=8, p=1`.
- Token comparison with `hmac.compare_digest`; tokens (`api_token`, `metrics_token`) min. 16 chars.
- Session cookie `db_backup_session`: `HttpOnly`, `SameSite=Strict`, `Path=/`, `Secure` iff
  `request.url.scheme == "https"`; ID `secrets.token_urlsafe(32)`; in-memory only;
  `session_ttl` default `12h`, absolute.
- Login throttle: 5 failed attempts per client IP within 15 min → `POST /login` answers 429 until
  the oldest failure leaves the window.
- Open paths: `/healthz`, `/static/*`, `/favicon.ico`, `/login`. `/metrics` open unless
  `metrics_token` is set. `/api/v1/*`: session or `Bearer <api_token>`. Everything else: session.
- Downloads always require a session (never the API token).
- History file: `<job>/<database>/history.json`, `"format": "db-backup/history"`, `"version": 1`,
  at most `history_keep` runs, newest first; `error` only `ErrorCategory` values.
- History write and per-target listing timeouts: 30 s per target. Small-file read limit 1 MiB.
- `SCHEMA_VERSION` stays 1.
- UI/API/logs never show hosts, ports, users, endpoints, buckets, paths, passwords, tokens or
  session IDs. All new UI strings exist in `en` and `de`.
- Exactly one instance writes a store (documented assumption, no locking).
- Run `uv run ruff check . && uv run ruff format --check . && uv run mypy src` before each commit.

## Review Focus

1. **Multi-GB dump download:** must stream in chunks through the middleware, never buffered in
   memory → `test_download_streams_in_chunks` (Task 7).
2. **Route added later without auth:** a test enumerates `app.routes` and asserts every
   non-whitelisted path answers 401/303 without credentials (Task 4).
3. **Cache rebuilt while store history exists:** first write after a fresh cache must keep the
   store's older runs, not reseed from the (empty) cache → `test_existing_file_not_reseeded` (Task 8).
4. **Download of a key that only looks like a backup** (`.partial`, `history.json`, other job's
   key, `..`, encoded slashes) → 404 → `test_download_rejects` parametrized (Task 7).
5. **Stream failure mid-download** must not end as a clean, short response →
   `test_download_midstream_error_aborts` (Task 7).

---

## File Structure

| File | Responsibility |
|---|---|
| `src/db_backup/auth.py` (new) | `hash_password`, `verify_password`, `check_hash_format`, `SessionStore`, `LoginThrottle` |
| `src/db_backup/access.py` (new) | `AccessMiddleware` (deny by default), `safe_next` |
| `src/db_backup/web_auth.py` (new) | `GET/POST /login`, `POST /logout` |
| `src/db_backup/downloads.py` (new) | `/jobs/{name}/backups` page and download route |
| `src/db_backup/history_store.py` (new) | history file format, writer, importer, `HistoryImporter` |
| `src/db_backup/admin.py` (new) | `POST /admin/import-history` |
| `src/db_backup/config.py` | `AuthSettings`, `AppConfig.auth` |
| `src/db_backup/__main__.py` | `hash-password` subcommand |
| `src/db_backup/storage/{base,local,s3,ftp}.py` | `Reader`, `StorageNotFound`, `open_reader`, `read_bytes` |
| `src/db_backup/cache.py` | `runs_for`, `import_runs` |
| `src/db_backup/runner.py` | `run_job(..., after=...)` hook |
| `src/db_backup/reconcile.py` | initial import after reconcile |
| `src/db_backup/state.py` | `LAST_HISTORY_IMPORT_KEY`, `last_history_import` |
| `src/db_backup/app.py` | wiring |
| `src/db_backup/i18n.py`, `templates/*` | login page, user menu, backups page, banners |
| `tests/auth_helpers.py` (new) | test credentials, `login(client)` |

---

### Task 1: Password hashing and `hash-password` CLI

**Files:**
- Create: `src/db_backup/auth.py`, `tests/test_auth.py`
- Modify: `src/db_backup/__main__.py`

**Interfaces:**
- Produces: `hash_password(password: str) -> str`, `verify_password(password: str, encoded: str) -> bool`,
  `check_hash_format(encoded: str) -> None` (raises `ValueError("invalid password hash; generate one with: db-backup hash-password")`).

- [ ] **Step 1: Write failing tests** in `tests/test_auth.py`:
  - `test_hash_roundtrip`: `h = hash_password("s3cret")`; `h.startswith("scrypt:16384:8:1:")`; `verify_password("s3cret", h)`; `not verify_password("wrong", h)`; two hashes of the same password differ.
  - `test_check_hash_format` parametrized: `""`, `"change-me"`, `"scrypt:16384:8:1:abc"`, `"bcrypt:1:2:3:a:b"`, `"scrypt:x:8:1:a:b"` raise `ValueError`; a generated hash passes.
  - `test_verify_malformed_is_false`: `verify_password("x", "garbage") is False` (no exception).
  - `test_cli_hash_password(monkeypatch, capsys)`: stdin not a TTY, `sys.stdin` = `io.StringIO("pw\n")`, `sys.argv = ["db-backup", "hash-password"]`; `main()` raises `SystemExit(0)`; stdout line verifies against `"pw"`; `"pw"` not in stderr.
  - `test_cli_empty_password_exits_2`.
- [ ] **Step 2:** `uv run pytest tests/test_auth.py -v` → FAIL (module missing).
- [ ] **Step 3: Implement** in `auth.py` with `hashlib.scrypt(..., maxmem=64 * 1024 * 1024)`, salt 16 bytes, dklen 32, `hmac.compare_digest`. In `__main__.main()`: if `sys.argv[1:] == ["hash-password"]` → read password via `getpass.getpass()` twice (must match) when `sys.stdin.isatty()`, else one line from stdin (strip trailing newline); empty → message on stderr, exit 2; print hash, exit 0. Never accept the password as argument.
- [ ] **Step 4:** tests pass.
- [ ] **Step 5:** Commit `feat(auth): scrypt password hashing and hash-password command`.

### Task 2: `auth` config section

**Files:**
- Modify: `src/db_backup/config.py`, `tests/conftest.py`, `tests/test_api.py` (`make_config`), `tests/test_app.py`, `tests/test_config.py`, `tests/test_deploy_files.py`, `deploy/config.example.yaml`, `deploy/config.compose.yaml`, `deploy/.env.example`
- Create: `tests/auth_helpers.py`

**Interfaces:**
- Consumes: `check_hash_format`, `hash_password` (Task 1).
- Produces: `AuthSettings(username: str = "admin", password_hash: SecretStr, api_token: SecretStr | None = None, metrics_token: SecretStr | None = None, session_ttl: Duration = 12h)`; `AppConfig.auth: AuthSettings` (required).
  `tests/auth_helpers.py`: `TEST_USER = "admin"`, `TEST_PASSWORD`, `TEST_HASH` (computed once at import), `API_TOKEN`, `METRICS_TOKEN` (≥16 chars), `AUTH: dict[str, str]` (config dict incl. both tokens).

- [ ] **Step 1: Failing tests** in `tests/test_config.py`:
  - `test_auth_required`: config without `auth` → `ConfigError` mentioning `auth`.
  - `test_auth_invalid_hash`: `password_hash: change-me` → `ConfigError` containing `hash-password`.
  - `test_auth_short_token_rejected`: `api_token: short` → `ConfigError`.
  - `test_auth_defaults`: username `admin`, `session_ttl == timedelta(hours=12)`, tokens `None`.
  - `test_auth_secrets_not_in_repr`: `repr(cfg)` contains neither hash nor tokens.
  - `test_deploy_files`: both example configs load with `.env.example` values plus `DB_BACKUP_ADMIN_HASH=TEST_HASH` overridden (the shipped placeholder `change-me-run-db-backup-hash-password` must fail: `test_env_example_hash_placeholder_is_rejected`).
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3: Implement** `AuthSettings` (`_Model`, `username` non-empty, `password_hash` validated with `check_hash_format`, tokens `min_length=16` on the secret value). Add `auth:` to all test configs via `tests/auth_helpers.AUTH`, and to both deploy configs (`password_hash: ${DB_BACKUP_ADMIN_HASH}`; example config also shows `api_token`/`metrics_token` commented out). `.env.example`: `DB_BACKUP_ADMIN_HASH=change-me-run-db-backup-hash-password` with a comment how to generate.
- [ ] **Step 4:** `uv run pytest -m "not integration"` → all pass.
- [ ] **Step 5:** Commit `feat(config): required auth section`.

### Task 3: Sessions and login throttle

**Files:**
- Modify: `src/db_backup/auth.py`, `tests/test_auth.py`

**Interfaces:**
- Produces:
  - `SessionStore(ttl: timedelta, clock: Callable[[], datetime] = utcnow)`: `create() -> str`, `valid(session_id: str | None) -> bool`, `delete(session_id: str | None) -> None`.
  - `LoginThrottle(limit: int = 5, window: timedelta = timedelta(minutes=15), clock=utcnow)`: `blocked(ip: str) -> bool`, `failure(ip: str) -> None`, `success(ip: str) -> None` (clears that IP).

- [ ] **Step 1: Failing tests:** `test_session_create_valid_delete`, `test_session_expires_after_ttl` (fake clock: valid at ttl−1s, invalid at ttl), `test_session_unknown_and_none_invalid`, `test_throttle_blocks_after_5_in_window`, `test_throttle_unblocks_when_oldest_leaves_window`, `test_throttle_success_resets`, `test_throttle_per_ip`.
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3: Implement** with dicts; purge expired entries lazily on each call.
- [ ] **Step 4:** pass. **Step 5:** Commit `feat(auth): in-memory sessions and login throttle`.

### Task 4: Access middleware and token auth

**Files:**
- Create: `src/db_backup/access.py`, `tests/test_access.py`
- Modify: `src/db_backup/app.py`, `tests/test_api.py` (`client` fixture), `tests/test_web.py`, `tests/test_app.py`, `tests/auth_helpers.py`

**Interfaces:**
- Consumes: `SessionStore` (Task 3), `AuthSettings` (Task 2).
- Produces: `AccessMiddleware(app, *, auth: AuthSettings, sessions: SessionStore)` (pure ASGI or `BaseHTTPMiddleware`; must not buffer streaming responses → prefer pure ASGI); `SESSION_COOKIE = "db_backup_session"`; `safe_next(value: str | None) -> str` (returns value if it starts with exactly one `/`, contains no `\`, no scheme; else `"/"`). `app.state.sessions: SessionStore`, `app.state.throttle: LoginThrottle` set in `create_app` (not in lifespan, so tests can use them before startup).
  `tests/auth_helpers.login(client) -> None` (POSTs `/login`, asserts 303) — implemented in Task 5; until then the `client` fixture in `tests/test_api.py` sets a session directly: `client.cookies.set(SESSION_COOKIE, app.state.sessions.create())`.

- [ ] **Step 1: Failing tests** in `tests/test_access.py` (app from `tests.test_api` fixtures, but an unauthenticated client):
  - `test_open_paths`: `/healthz` 200, `/static/logo.svg` 200, `/favicon.ico` 308.
  - `test_metrics_token`: with `metrics_token` set: no header → 401, wrong token → 401, `Bearer METRICS_TOKEN` → 200, `Bearer API_TOKEN` → 401. Without `metrics_token` in config: no header → 200.
  - `test_api_requires_auth`: `/api/v1/status` no auth → 401 JSON `{"detail": "unauthorized"}` with `WWW-Authenticate: Bearer`; `Bearer API_TOKEN` → 200; `Bearer METRICS_TOKEN` → 401; valid session cookie → 200; expired session → 401.
  - `test_ui_redirects_to_login`: `/jobs/j?x=1` → 303, `Location: /login?next=%2Fjobs%2Fj%3Fx%3D1`; `/docs` and `/openapi.json` → 303.
  - `test_api_token_does_not_open_ui`: `/` with `Bearer API_TOKEN` → 303.
  - `test_every_route_protected` (Review Focus 2): iterate `app.routes`, take each path, replace `{param}` with `x`; for every path not in the whitelist (`/healthz`, `/static`, `/favicon.ico`, `/login`, `/metrics`) a GET without credentials returns 401 or 303.
  - `test_cross_origin_post_rejected`: authenticated POST to `/logout` with `Origin: http://evil.example` → 403; same-origin `Origin: http://test` → not 403.
  - `test_safe_next` parametrized: `"/jobs/j"`→same, `"//evil"`, `"/\\evil"`, `"https://evil"`, `None`, `""` → `"/"`.
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3: Implement** middleware: path classification as in Global Constraints; Origin check for every non-GET/HEAD request (if `Origin` present, its `host[:port]` must equal the `Host` header) → 403 plain text. Existing `test_no_write_methods` must keep answering 405 for an authenticated client. Update the `tests/test_api.py` `client` fixture to be authenticated (session cookie) so existing API/web tests stay green; `test_no_secrets_or_hosts_leak` keeps working.
- [ ] **Step 4:** `uv run pytest -m "not integration"` → pass.
- [ ] **Step 5:** Commit `feat(auth): deny-by-default access middleware with API and metrics tokens`.

### Task 5: Login/logout UI and user menu

**Files:**
- Create: `src/db_backup/web_auth.py`, `src/db_backup/templates/login.html`, `tests/test_web_auth.py`
- Modify: `src/db_backup/app.py`, `src/db_backup/templates/base.html`, `src/db_backup/i18n.py`, `tests/auth_helpers.py`, `tests/integration/test_ui_playwright.py`, `scripts/vendor_tabler_icons.sh` (+ vendored icons `user`, `logout`, `download`, `refresh` if used)

**Interfaces:**
- Consumes: `verify_password`, `SessionStore`, `LoginThrottle`, `safe_next`, `SESSION_COOKIE`.
- Produces: router `web_auth.router`; `tests/auth_helpers.login(client: httpx.AsyncClient) -> None`. Template context gains `user: str | None` (set when a session is valid) for every page.

- [ ] **Step 1: Failing tests** in `tests/test_web_auth.py`:
  - `test_login_page_renders` (en and `?lang=de`), no nav user menu shown.
  - `test_login_success_sets_cookie_and_redirects`: POST form `username`, `password`, `next=/jobs/j` → 303 to `/jobs/j`; `set-cookie` contains `db_backup_session=`, `HttpOnly`, `SameSite=strict`, `Path=/`, no `Secure` (http); follow-up `GET /` → 200 and shows `admin`.
  - `test_login_secure_cookie_on_https`: base_url `https://test` → cookie has `Secure`.
  - `test_login_wrong_password`: 401 page with error message, no cookie; log record `login failed` with `client_ip`, without the password.
  - `test_login_wrong_username` same as wrong password.
  - `test_login_open_redirect_blocked`: `next=//evil.example` → `Location: /`.
  - `test_login_throttled`: 5 failures → 6th attempt (even with correct password) 429.
  - `test_logout`: POST `/logout` → 303 `/login`, cookie cleared, old session id now invalid (GET `/` → 303).
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3: Implement** routes (form parsing via `request.form()`; `python-multipart` is already a FastAPI extra? — if `request.form()` needs it and it is missing, parse `application/x-www-form-urlencoded` with `urllib.parse.parse_qs` from `await request.body()` instead of adding a dependency). Client IP = `request.client.host`. Login page extends `base.html` (theme + language switchers stay). Navbar: user dropdown with username, "Logout" (POST form) — the import entry is added in Task 10. i18n keys `login.*`, `nav.logout`, `nav.user` in en/de.
- [ ] **Step 4:** unit tests pass; update Playwright test to log in first; `uv run pytest -m integration -k playwright` passes (needs Docker/browsers; if not available locally, note it for CI).
- [ ] **Step 5:** Commit `feat(ui): login page, logout and user menu`.

### Task 6: Storage read support

**Files:**
- Modify: `src/db_backup/storage/base.py`, `local.py`, `s3.py`, `ftp.py`, `src/db_backup/storage/__init__.py`, `tests/storage/contract.py`, `tests/storage/ftp_cases.py`, `tests/storage/s3_cases.py`, `tests/fakes.py`

**Interfaces:**
- Produces (in `storage/base.py`, re-exported from `storage/__init__.py`):
  - `class StorageNotFound(StorageError)`.
  - `class Reader(Protocol)`: `size: int | None`; `def chunks(self) -> AsyncIterator[bytes]`; `async def aclose(self) -> None` (idempotent).
  - `Storage.open_reader(self, key: str) -> Awaitable[Reader]` — validates the key like `open_writer`; missing object → `StorageNotFound`; other failures → `StorageError`. The connection/file stays open until `aclose()`.
  - `async def read_bytes(storage: Storage, key: str, limit: int = 1024 * 1024) -> bytes` — raises `StorageError("object too large")` when more than `limit` bytes arrive; always closes the reader.
  - `FailingStorage.open_reader` in `tests/fakes.py` raising `StorageError`.

- [ ] **Step 1: Failing tests** — extend `run_contract`: after commit, `r = await s.open_reader(key)`, joined `chunks()` == `b"abcde"`, `r.size in (5, None)` (FTP may be `None`), `aclose()` twice is fine; `open_reader("j/db/missing.sql")` raises `StorageNotFound`; `open_reader("../x")` raises `StorageError`; `read_bytes` with `limit=3` raises `StorageError`; `read_bytes` with default limit returns content. Runs for local, moto S3 and local FTP (pyftpdlib) via the existing case files.
- [ ] **Step 2:** run storage tests → FAIL.
- [ ] **Step 3: Implement**: local — open in thread, `os.fstat` size, read 1 MiB chunks via `asyncio.to_thread`, `FileNotFoundError` → `StorageNotFound`. S3 — enter `self.client()` in an `AsyncExitStack` held by the reader, `get_object`, `ClientError` code `NoSuchKey`/`404` → `StorageNotFound`, size `ContentLength`, `Body.iter_chunks()`. FTP — `connect()`, `client.download_stream(path)`, a 550 `StatusCodeError` → `StorageNotFound`, `stream.iter_by_block()`, `aclose` finishes/closes stream and disconnects, size `None`.
- [ ] **Step 4:** `uv run pytest tests/storage -v` pass (integration S3/FTP containers in CI).
- [ ] **Step 5:** Commit `feat(storage): streaming reads for local, S3 and FTP`.

### Task 7: Backups page and download

**Files:**
- Create: `src/db_backup/downloads.py`, `src/db_backup/templates/backups.html`, `tests/test_downloads.py`
- Modify: `src/db_backup/app.py`, `src/db_backup/templates/job.html` (link "Backups"), `src/db_backup/i18n.py`

**Interfaces:**
- Consumes: `Storage.open_reader`, `StorageNotFound`, `parse_backup_key`, `app.state.storages`, `app.state.state.jobs`.
- Produces: `GET /jobs/{name}/backups` (HTML), `GET /jobs/{name}/backups/{target}/{database}/{filename}` (stream). Dataclasses for the template: `BackupRow(timestamp: datetime, filename: str, sizes: dict[str, int])` grouped as `dict[str, list[BackupRow]]` (database → rows newest first), plus `unreachable: list[str]` (targets).

- [ ] **Step 1: Failing tests** (`tests/test_downloads.py`, app with real `LocalStorage` targets in `tmp_path`, authenticated client):
  - `test_backups_page_lists_per_database`: two DBs, one backup present on two targets → one row with two download links; newest first; `history.json`, `.partial` and foreign files not listed; another job's keys not listed.
  - `test_backups_page_unreachable_target`: one `FailingListStorage` → page 200, that target marked unreachable (i18n text), others listed, no exception text in HTML.
  - `test_download_ok`: body equals file bytes; `content-disposition: attachment; filename="shop-20261201T020000Z.sql.gz"`; `content-type: application/octet-stream`; `content-length` set; audit log record `event=download` with job, database, target, filename, size, client_ip, `result=ok`.
  - `test_download_rejects` (Review Focus 4) parametrized → 404: unknown job; target not in job; `filename` = `history.json`; `shop-20261201T020000Z.sql.gz.partial`; filename of DB `crm` under `/shop/`; `..%2F..%2Fetc%2Fpasswd`; unknown extension; missing object (`StorageNotFound`).
  - `test_download_storage_error_502`: `FailingStorage.open_reader` → 502.
  - `test_download_midstream_error_aborts` (Review Focus 5): reader yields one chunk then raises `StorageError` → the httpx request raises (incomplete body / `RemoteProtocolError`) or the received bytes are fewer than `content-length`; audit log `result=aborted`.
  - `test_download_streams_in_chunks` (Review Focus 1): 3 MiB file; call the ASGI app directly with an authenticated scope and count `http.response.body` messages → ≥ 3, concatenated body equals the file.
  - `test_download_requires_session`: `Bearer API_TOKEN` → 303 to login.
  - `test_backups_page_no_secrets`: reuse `forbidden_values` from `tests/test_api.py`.
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3: Implement**: listing with `asyncio.gather` over the job's targets, each `asyncio.wait_for(storage.list(f"{job}/"), 30)`; failures logged with target, rendered as unreachable. Download: key `f"{name}/{database}/{filename}"`; require job exists, `target in job.targets`, `ref := parse_backup_key(key)` with `ref.job == name and ref.database == database`; open reader **before** creating the `StreamingResponse` (404/502 decided before the first byte); the generator re-raises mid-stream errors so the server aborts the connection; audit log in the generator's `finally`.
- [ ] **Step 4:** pass. **Step 5:** Commit `feat(ui): list and download stored backups`.

### Task 8: History file writer

**Files:**
- Create: `src/db_backup/history_store.py`, `tests/test_history_store.py`
- Modify: `src/db_backup/cache.py`, `src/db_backup/runner.py`, `src/db_backup/app.py`, `tests/test_cache.py`, `tests/test_runner.py`, `tests/test_naming.py`

**Interfaces:**
- Consumes: `read_bytes`, `StorageNotFound`, `Storage.open_writer`, `DatabaseResult`, `ErrorCategory`, `RunRow`.
- Produces:
  - `history_key(job: str, database: str) -> str` → `f"{job}/{database}/history.json"`.
  - `@dataclass(frozen=True) HistoryRun(started_at: datetime, finished_at: datetime, ok: bool, size: int | None, error: str | None)`.
  - `class HistoryFileError(Exception)`.
  - `parse_history(data: bytes) -> tuple[list[HistoryRun], int]` — raises `HistoryFileError` for invalid JSON, wrong `format`, unknown `version`, `runs` not a list; returns valid runs and the count of skipped entries (bad timestamps, unknown error category, wrong types).
  - `render_history(job, database, target, runs: list[HistoryRun], keep: int) -> bytes` — dedupe by `started_at` (later in list wins), sort newest first, trim to `keep`, JSON with the spec's keys, UTC ISO timestamps.
  - `Cache.runs_for(job: str, database: str, target: str, limit: int) -> list[RunRow]` (newest first).
  - `async def write_history(storage: Storage, cache: Cache, result: DatabaseResult, target: str, keep: int) -> None` — may raise.
  - `async def write_result_history(result: DatabaseResult, storages: Mapping[str, Storage], cache: Cache, keep: int) -> None` — never raises; per target `asyncio.wait_for(..., 30)` in parallel; logs failures with job/database/target.
  - `run_job(..., after: Callable[[DatabaseResult], Awaitable[None]] | None = None)` — called once per recorded result (including timeout and crash results), after the retention loop, outside the deadline.

- [ ] **Step 1: Failing tests:**
  - `test_naming`: `parse_backup_key("j/history/history.json") is None` and `parse_backup_key("j/shop/history.json") is None`.
  - `test_parse_render_roundtrip`, `test_render_trims_and_sorts`, `test_parse_rejects_wrong_format_and_version`, `test_parse_skips_unknown_error_category`.
  - `test_write_creates_file_seeded_from_cache`: cache has 3 runs for (j, shop, nas) incl. the current one → file has 3 runs, current first.
  - `test_existing_file_not_reseeded` (Review Focus 3): file in store has 4 old runs, cache is empty except the current run → file has 5 runs.
  - `test_write_trims_to_keep`.
  - `test_broken_file_not_overwritten`: store holds `b"{not json"` → `write_history` raises/logs, file content unchanged.
  - `test_unknown_version_not_overwritten`.
  - `test_failed_target_still_written`: result with `ok=False, error=UPLOAD_FAILED` on target → entry written with `"error": "upload_failed"`, `size: null`.
  - `test_write_result_history_never_raises`: one `FailingStorage` and one `LocalStorage` → no exception, local file written, error logged.
  - `test_runner_calls_after_for_all_results` (in `test_runner.py`): two DBs, one fails → `after` called twice, after retention; timed-out DB also passed to `after`.
  - `test_history_write_failure_keeps_status` (in `test_app.py` or `test_runner.py`): `after` raising does not change recorded state.
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3: Implement**. `write_history`: try `read_bytes(storage, key)`; `StorageNotFound` → seed from `cache.runs_for(...)` (convert `RunRow` → `HistoryRun`); `HistoryFileError` or other `StorageError` → raise (caller logs, nothing written). Merge `existing + [current run]`, render, write via `open_writer`/`commit` (abort on error). In `app.make_job_runner` pass `after=lambda r: write_result_history(r, storages, cache, history_keep)`; `make_job_runner` gets `cache: Cache` and `history_keep: int` parameters.
- [ ] **Step 4:** pass. **Step 5:** Commit `feat(history): write per-target history.json after each run`.

### Task 9: History import into the cache

**Files:**
- Modify: `src/db_backup/history_store.py`, `src/db_backup/cache.py`, `src/db_backup/reconcile.py`, `src/db_backup/state.py`, `src/db_backup/app.py`, `tests/test_history_store.py`, `tests/test_cache.py`, `tests/test_reconcile.py`, `tests/test_app.py`

**Interfaces:**
- Consumes: Task 8 functions, `Reconciler`, `StateService.load`.
- Produces:
  - `Cache.import_runs(job: str, database: str, target: str, runs: list[HistoryRun]) -> int` — one transaction under the cache lock: insert runs not already present (`INSERT … SELECT … WHERE NOT EXISTS` on `job, database, target, started_at`), trim to `history_keep`, apply the state rule below; returns inserted count.
  - `@dataclass ImportResult(imported: int, skipped_targets: list[str], skipped_files: int)`.
  - `async def import_history(jobs: list[Job], storages: Mapping[str, Storage], cache: Cache) -> ImportResult`.
  - `class HistoryImporter(jobs, storages, cache, state, *, clock=utcnow)`: `running: bool`; `async def run() -> ImportResult | None` (None if already running); `def start() -> bool` (schedules `run()` as a task, False if running; keeps a reference to the task).
  - `state.LAST_HISTORY_IMPORT_KEY = "last_history_import"`; `StateService.last_history_import: datetime | None` (filled in `load()`).
  - `Reconciler(..., importer: HistoryImporter | None = None)`.

  State rule (per job × database × target, `newest` = imported run with the greatest `started_at`):
  ```
  row = state row (may be missing)
  if row is None or row.last_attempt_at is None or row.last_attempt_at < newest.started_at:
      if row and row.last_success_at and row.last_success_at >= newest.started_at.replace(microsecond=0):
          last_attempt_at = row.last_success_at; last_ok = 1; last_error = NULL
      else:
          last_attempt_at = newest.started_at; last_ok = newest.ok; last_error = newest.error
  # last_success_at / last_size untouched (reconcile owns them); insert row if missing
  ```

- [ ] **Step 1: Failing tests:**
  - `test_import_runs_dedupes`: importing the same runs twice → second call returns 0, `history()` has no duplicates.
  - `test_import_does_not_override_newer_live_attempt`.
  - `test_import_sets_failed_state_when_newest_failed`.
  - `test_import_newer_backup_beats_older_failure`: reconcile set `last_success_at = 02:00:00` (from file name), file's newest run is a failure at `01:00:00.250000` (the success entry was never written) → `last_ok` true, `last_attempt_at == 02:00:00`, status not `failed`.
  - `test_import_same_run_second_precision`: reconcile `last_success_at = 02:00:00`, file newest run `started_at = 02:00:00.400000, ok=True` → `last_ok` true (either branch), `last_error` NULL.
  - `test_import_history_reads_all_job_targets`: two targets, files under `j/shop/` and `j/crm/` → runs imported with the target they were read from (file's `target` field ignored).
  - `test_import_skips_unreachable_target`: `FailingListStorage` → listed in `skipped_targets`, its cache rows unchanged.
  - `test_import_skips_broken_file` → `skipped_files == 1`.
  - `test_importer_single_flight`: second `run()` while first blocked returns `None`; `start()` returns False.
  - `test_importer_sets_meta_and_reloads`: `state.last_history_import` set after `run()`.
  - `test_fresh_start_imports_history` (`test_app.py`): store contains backups + `history.json`, fresh cache, `start_background=True` → after rebuild, `/api/v1/jobs/j` history contains the imported runs; during rebuild `/metrics` exports no `0` for these entries.
  - `test_existing_cache_no_auto_import`: non-fresh cache → importer not run.
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3: Implement**; in `Reconciler.run_forever(initial=True)` call `await importer.run()` (exceptions logged) after `_run_once()` and before `_reload()`, still inside the `rebuilding` window. Wire `HistoryImporter` in `create_app` as `app.state.importer`.
- [ ] **Step 4:** pass. **Step 5:** Commit `feat(history): import store history into the cache on fresh start`.

### Task 10: Manual import button

**Files:**
- Create: `src/db_backup/admin.py`, `tests/test_admin.py`
- Modify: `src/db_backup/app.py`, `templates/base.html`, `templates/index.html`, `src/db_backup/i18n.py`

**Interfaces:**
- Consumes: `app.state.importer: HistoryImporter`, `StateService.last_history_import`.
- Produces: `POST /admin/import-history` → 303 to `/?import=started` or `/?import=running`.

- [ ] **Step 1: Failing tests:** `test_import_button_starts_import` (importer stub records call; redirect `/?import=started`; banner text en/de); `test_import_already_running` (`/?import=running`, message shown); `test_import_banner_while_running` (`importer.running = True` → overview shows "History import running"); `test_last_import_shown` (`last_history_import` rendered via `local()`); `test_import_requires_session` (`Bearer API_TOKEN` → 303 login); `test_import_get_not_allowed` (GET → 405 when authenticated); `test_manual_import_does_not_set_rebuilding`.
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3: Implement**; user dropdown gets "Load history from store" (POST form) above Logout.
- [ ] **Step 4:** pass. **Step 5:** Commit `feat(ui): manual history import`.

### Task 11: Docs, deploy files, changelog

**Files:**
- Modify: `README.md`, `CHANGELOG.md`, `docs/superpowers/specs/2026-12-01-db-backup-server-design.md`, `deploy/db-backup.nomad.hcl`, `deploy/prometheus/scrape.yml`, `deploy/docker-compose.yml` (if env needed), `tests/test_deploy_files.py`

- [ ] **Step 1: Failing test** `test_scrape_config_documents_bearer` : `scrape.yml` text contains `authorization:` and `credentials_file` (commented example is fine); `test_nomad_job_has_admin_hash`: `.hcl` contains `DB_BACKUP_ADMIN_HASH` and the single-instance note.
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3: Write**:
  - README: replace "The UI and API are public and read-only" with the access model; new sections "Authentication" (config table for `auth`, `db-backup hash-password`, Docker one-liner `docker run --rm -it ghcr.io/moser-systems/db-backup db-backup hash-password`, API token usage with curl, metrics token + scrape config), "Downloading backups", "History file" (format, location, import behaviour, broken file is never overwritten), single-instance requirement; route table gains `/login`, `/logout`, `/jobs/{name}/backups`, download route, `/admin/import-history`; Restore section mentions the download.
  - CHANGELOG `Unreleased`: **Breaking** login required, `auth` mandatory, API needs session/token, `/metrics` optional token; Added download, history file, import.
  - Base spec: mark "öffentlich", "kein Login", "keine schreibenden Endpoints" as superseded by the new spec (one line each with link).
  - Nomad: `DB_BACKUP_ADMIN_HASH` (+ optional tokens) from the Nomad variable; comment that only one allocation may run (no canary; `count = 1`).
  - scrape.yml: commented `authorization: { type: Bearer, credentials_file: /etc/prometheus/db-backup-token }`.
- [ ] **Step 4:** `uv run pytest -m "not integration"` and lint/mypy pass.
- [ ] **Step 5:** Commit `docs: authentication, downloads and history file`.

### Task 12: End-to-end integration

**Files:**
- Modify: `tests/integration/test_backup_restore.py` (or new `tests/integration/test_history_download.py`)

- [ ] **Step 1: Write test** (MariaDB + S3 via SeaweedFS + FTP, existing fixtures): run a backup job → `history.json` exists on every target with 1 run → stop app, delete cache file → start app → after rebuild the job history via `/api/v1/jobs/j` (Bearer API token) contains the run → log in, download the dump via the download route, restore into a scratch DB and compare table contents.
- [ ] **Step 2:** `uv run pytest -m integration -k history` → pass.
- [ ] **Step 3:** Commit `test: end-to-end history recovery and download restore`.
