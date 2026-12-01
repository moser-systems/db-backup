<p align="center">
  <img src="src/db_backup/static/logo.svg" alt="db-backup logo" width="128" height="128">
</p>

<h1 align="center">db-backup</h1>

<p align="center">
  Central backup server for MariaDB and PostgreSQL — scheduled, streamed, monitored.
</p>

<p align="center">
  <a href="https://github.com/moser-systems/db-backup/actions/workflows/ci.yml"><img src="https://github.com/moser-systems/db-backup/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/moser-systems/db-backup/actions/workflows/image.yml"><img src="https://github.com/moser-systems/db-backup/actions/workflows/image.yml/badge.svg?branch=main" alt="Container image"></a>
  <a href="https://github.com/moser-systems/db-backup/releases/latest"><img src="https://img.shields.io/github/v/release/moser-systems/db-backup" alt="Latest release"></a>
  <a href="https://github.com/moser-systems/db-backup/pkgs/container/db-backup"><img src="https://img.shields.io/badge/ghcr.io-moser--systems%2Fdb--backup-2496ED?logo=docker&amp;logoColor=white" alt="Container image on ghcr.io"></a>
  <img src="https://img.shields.io/badge/python-3.14%2B-3776AB?logo=python&amp;logoColor=white" alt="Python 3.14+">
  <a href="LICENSE"><img src="https://img.shields.io/github/license/moser-systems/db-backup" alt="License: Apache-2.0"></a>
</p>

One long-running service and one YAML file replace a cron job or Nomad batch job per database:
db-backup discovers databases, dumps them on a cron schedule, streams the (compressed) dump to one
or more targets (S3, local directory, FTP), applies retention, and exposes a read-only web UI, JSON
API and Prometheus metrics.

- Dumps are streamed and uploaded atomically (`.partial` suffix, renamed on success); a failed
  dump never deletes older backups.
- The backup targets are the source of truth. The status cache (SQLite) may live on ephemeral
  storage; if it is lost the server rebuilds it from the targets while backups keep running.
- The UI and API are public and read-only: they show job/database/target names, schedules,
  retention, times, sizes and an error category, never hosts, users, paths or secrets.

## Quick start

Run the published image with your config and secrets:

```sh
docker run -d --name db-backup -p 8080:8080 \
  -v "$PWD/config.yaml:/etc/db-backup/config.yaml:ro" \
  --env-file .env \
  ghcr.io/moser-systems/db-backup:0.2.0
```

Start from [`deploy/config.example.yaml`](deploy/config.example.yaml) and
[`deploy/.env.example`](deploy/.env.example).

Or try everything locally in a playground:

```sh
cp deploy/.env.example deploy/.env             # edit secrets
docker compose -f deploy/docker-compose.yml up --build
```

The compose file starts MariaDB, PostgreSQL, an S3 server (SeaweedFS), an FTP server and db-backup
with jobs that run every minute (`deploy/config.compose.yaml`). Open <http://localhost:8080>.

Without Docker: `uv sync && DB_BACKUP_CONFIG=config.yaml uv run db-backup` (requires
`mariadb-dump` and `pg_dump` for dumps, and `mariadb` and `psql` for database discovery, on
`PATH`).

## Configuration

The config path comes from `DB_BACKUP_CONFIG` (default `/etc/db-backup/config.yaml`); a `.env`
file in the working directory is also read. A realistic example is `deploy/config.example.yaml`.

Unknown keys are rejected. `${VAR}` placeholders in any string value are replaced by environment
variables after the YAML is parsed, so values may safely contain `$`, `:`, `#` or quotes. A
missing variable is a startup error. Durations use `90s`, `30m`, `2h`, `1d` (or integer seconds) and must be greater than zero.

### `server`

| Key | Default | Description |
|---|---|---|
| `listen` | `0.0.0.0:8080` | `host:port` or `[ipv6]:port` |
| `max_concurrent_jobs` | `2` | Jobs running in parallel (>= 1) |
| `cache_path` | `/var/cache/db-backup/state.sqlite` | SQLite status cache; may be on tmpfs |
| `reconcile_interval` | `24h` | How often the targets are rescanned |
| `history_keep` | `50` | Run history entries kept per job x database x target |
| `timezone` | `UTC` | IANA zone used to evaluate cron schedules |

### `defaults`

| Key | Default | Description |
|---|---|---|
| `schedule` | `0 2 * * *` | Cron expression |
| `compression` | `zstd` | `zstd`, `gzip` or `none` (PostgreSQL dumps use `pg_dump` custom format) |
| `timeout` | `2h` | One deadline per job run, covering discovery and all of its databases (dumped sequentially); the database being dumped when it expires is recorded as `timeout` and the remaining ones are skipped until the next run. Retention runs after the deadline-bound part |
| `retention.keep_last` | `7` | Backups kept per job x database x target (>= 1) |

### `targets` (map name -> target, discriminated by `type`)

| Type | Key | Default | Description |
|---|---|---|---|
| `s3` | `endpoint` | required | Endpoint URL |
| | `bucket` | required | |
| | `prefix` | `""` | Key prefix |
| | `region` | `us-east-1` | |
| | `access_key`, `secret_key` | required | Secrets |
| `local` | `path` | required | Directory |
| `ftp` | `host` | required | |
| | `port` | `21` | |
| | `tls` | `false` | FTPS |
| | `path` | `/` | Base directory |
| | `user` | required | |
| | `password` | required | Secret |

### `servers` (map name -> database server)

| Key | Default | Description |
|---|---|---|
| `type` | required | `mariadb` or `postgresql` |
| `host` | required | |
| `port` | engine default | `3306` / `5432` if omitted |
| `user` | required | |
| `password` | required | Secret; passed to the dump tools only via `MYSQL_PWD` / `PGPASSWORD` |

### `jobs` (list)

| Key | Default | Description |
|---|---|---|
| `name` | required | Matches `^[a-z0-9][a-z0-9_.-]*$`, unique |
| `server` | required | Name from `servers` |
| `databases` | required | `"*"` (discover all) or a non-empty list of names (no discovery query is run for a list) |
| `exclude` | `[]` | Names to skip (useful with `"*"`) |
| `targets` | required | Non-empty list of names from `targets` |
| `schedule` | `defaults.schedule` | Cron expression |
| `retention.keep_last` | `defaults.retention` | |
| `compression` | `defaults.compression` | |
| `timeout` | `defaults.timeout` | |

System databases are always excluded: `information_schema`, `performance_schema`, `mysql`, `sys`,
`template0`, `template1`. Database names that start with `-` or contain `/`, NUL or a
newline (and `.`/`..`) are never passed to the dump tools; they are reported as `dump_failed`. A scheduled run is skipped if the previous run of the same job is still
going; missed runs are not caught up.

With `databases: "*"`, a database that is dropped from the server keeps its status entry (fed by
the backups still in the target) and therefore keeps alerting as `overdue` once its last backup is
too old. Add it to `exclude` or delete its backups from the targets to make the alert go away.

### Secrets and environment

Secrets (`password`, `access_key`, `secret_key`) belong in environment variables referenced as
`${NAME}`; see `deploy/.env.example`. They are never logged, put on a command line, or shown in
the UI/API/metrics.

| Variable | Description |
|---|---|
| `DB_BACKUP_CONFIG` | Path to the YAML config (default `/etc/db-backup/config.yaml`) |

## Backup layout

Objects are stored relative to the target root as

```
<job>/<database>/<database>-<YYYYMMDDTHHMMSSZ>.<ext>
```

with `ext` = `sql.zst`, `sql.gz` or `sql` (MariaDB) and `dump` (PostgreSQL). In-flight uploads end
in `.partial`; these and foreign objects are ignored by retention and reconcile.

## Web UI and API

All endpoints are read-only (other methods return 405).

| Route | Description |
|---|---|
| `/` | Overview: counters, job x database x target table, status filter, auto-refresh |
| `/jobs/{name}` | Schedule, targets, retention and run history |
| `/api/v1/status` | Overall status and all entries |
| `/api/v1/jobs` | Job summaries |
| `/api/v1/jobs/{name}` | Job detail with entries and history (404 if unknown) |
| `/healthz` | `200 {"status":"ok"}`, or 503 if the scheduler is not alive |
| `/metrics` | Prometheus metrics |

The UI is available in English and German. The language comes from `?lang=en|de` (remembered
in a cookie), otherwise from the browser's `Accept-Language`, otherwise English. A switcher
offers System / Light / Dark mode; the default follows the operating system and the choice is
stored in the browser (`localStorage`).

Statuses: `ok`, `overdue` (last success older than 1.5 x the expected interval, or never
succeeded), `failed`, `unknown` (nothing known yet: shown while the cache is being rebuilt, and
during a startup grace period for entries with no success and no attempt; see below). Error categories: `auth_failed`,
`connection_failed`, `not_found`, `dump_failed`, `upload_failed`, `timeout`, `discovery_failed`.

## Metrics

| Metric | Labels | Meaning |
|---|---|---|
| `dbbackup_last_success_timestamp_seconds` | job, database, target | Start of the newest successful backup; `0` = never succeeded; not exported while status is `unknown` |
| `dbbackup_last_attempt_timestamp_seconds` | job, database, target | Start of the newest attempt |
| `dbbackup_last_status` | job, database, target | 1 = ok, 0 = last attempt failed |
| `dbbackup_last_size_bytes` | job, database, target | Size of the newest successful backup |
| `dbbackup_last_duration_seconds` | job, database | Duration of the latest run |
| `dbbackup_expected_interval_seconds` | job | Gap between runs derived from the cron schedule |
| `dbbackup_job_info` | job, server, schedule | Always 1 for configured jobs |
| `dbbackup_runs_total` | job, status | Runs by result (`ok` / `failed`) |
| `dbbackup_skipped_runs_total` | job | Triggers skipped because the job was still running |
| `dbbackup_cache_rebuilding` | | 1 while the cache is rebuilt from storage |
| `dbbackup_last_reconcile_timestamp_seconds` | | Last completed storage scan |
| `dbbackup_build_info` | version | Version |

**Startup grace period.** After the server starts, an entry that has neither a successful backup
nor any attempt (a new job, database or target) is `unknown` and its
`dbbackup_last_success_timestamp_seconds` is not exported until 1.5 x the job's expected interval
has passed since the start; afterwards it is `overdue` and exported as `0`, so a job that never
succeeds still alerts. The first attempt (successful or failed) ends the grace period for that
entry, and failures (including job-level failures such as `discovery_failed`) are reported
immediately.

Alert rules are in `deploy/prometheus/alerts.yml`: `DbBackupMissing` (no success within 1.5 x the
interval for 15 minutes), `DbBackupFailed` (last attempt failed) and `DbBackupDown` (scrape target
down for 5 minutes).

## Deployment

### Docker

`deploy/Dockerfile` builds a `python:3.14-slim` image with `mariadb-client` (Debian) and
`postgresql-client-${PG_MAJOR}` from the PGDG repository. `pg_dump` must be at least as new as the
PostgreSQL servers you back up; the default `PG_MAJOR=18` was the newest major at writing, bump it
with `--build-arg PG_MAJOR=<n>`.

```sh
docker build -f deploy/Dockerfile -t db-backup .
docker run -v ./config.yaml:/etc/db-backup/config.yaml:ro --env-file .env -p 8080:8080 db-backup
```

The image runs as non-root (uid 10001), exposes 8080, has a `/healthz` health check (it probes port 8080; adjust it if `server.listen` changes), and declares
`/var/cache/db-backup` as a volume (the cache; losing it is harmless). The Dockerfile and compose
file in this repository have not been built or run by CI yet.

### Nomad

`deploy/db-backup.nomad.hcl` is a `service` job: config rendered by a `template` stanza, secrets
from a Nomad variable into the environment, the cache in the allocation directory, and a service
registration with a `/healthz` check and tags for Prometheus discovery.

### Prometheus

Use the scrape config in `deploy/prometheus/scrape.yml` (static target plus a Consul discovery
variant) and load `deploy/prometheus/alerts.yml` as a rule file. The scrape job must be named
`db-backup` (so that `DbBackupDown` matches `up{job="db-backup"}`) and **must set
`honor_labels: true`**:

```yaml
scrape_configs:
  - job_name: db-backup
    honor_labels: true
    static_configs:
      - targets: ["db-backup:8080"]
```

Why: every db-backup series carries a `job` label holding the *backup* job name. With Prometheus'
default `honor_labels: false` that label is renamed to `exported_job` and all series get
`job="db-backup"`. `DbBackupMissing` joins on `job` (`on(job) group_left`), so with two or more
backup jobs the join finds duplicate series and the alert never fires, and the annotations show
`db-backup` instead of the job name. `up{job="db-backup"}` keeps working with `honor_labels: true`
because `up` is created from the target labels.

## Restore

List the objects in your target, download the one you need, then:

MariaDB (`sql.zst`; use `gzip -dc` for `sql.gz`, `cat` for `sql`). Dumps are made with
`mariadb-dump --databases`, so they contain `CREATE DATABASE IF NOT EXISTS` and `USE` and need no
database argument:

```sh
zstd -dc mydb-20261201T020000Z.sql.zst | mariadb
```

This recreates and fills the database under its original name. To restore under a different name,
rewrite the `CREATE DATABASE` / `USE` lines first (e.g. `sed` them to the new name) or restore into
a scratch server.

PostgreSQL (`dump`, custom format):

```sh
createdb mydb
pg_restore -d mydb mydb-20261201T020000Z.dump
```

Use `pg_restore --clean --if-exists -d mydb ...` to restore over an existing database.

## Migrating from minback-mariadb

[minback-mariadb](https://github.com/resmo/minback-mariadb) runs one cron/Nomad batch job per
database. With db-backup:

- One service plus one YAML file replace all of those jobs; each former job becomes an entry in
  `jobs` (or is covered by a single job).
- `databases: "*"` discovers databases at every run, so newly created databases are backed up
  automatically; use `exclude` to opt out.
- Instead of per-job environment variables, define `servers` and `targets` once and reference
  them by name; secrets come from `${ENV}` placeholders.
- Monitoring is built in: a status UI, an API and Prometheus metrics with ready-made alerts,
  including alerts for jobs that never succeeded.
- Old backups stay in place; point a `local`/`s3` target at the same location only if you adopt
  the object key layout above. Otherwise keep the old files until the new retention covers you.

## Development

```sh
uv sync
uv run pytest -m "not integration"   # unit tests
uv run pytest -m integration         # needs Docker (testcontainers)
uv run ruff check . && uv run mypy src
```

Record user-facing changes in [CHANGELOG.md](CHANGELOG.md) under `Unreleased`
([Keep a Changelog](https://keepachangelog.com/en/1.1.0/)). On release, rename that section to the
new version with its date, bump `version` in `pyproject.toml` and push a `vX.Y.Z` tag — the image
workflow then publishes `X.Y.Z` and `X.Y` image tags.

### CI and dependency updates

- `.github/workflows/ci.yml` runs lint (`ruff check`, `ruff format --check`), `mypy`, unit tests on
  Python 3.14 (required) and newer versions (informational), and the Docker-based integration tests
  (MariaDB, PostgreSQL, S3 via SeaweedFS, FTP, Playwright) on every push to `main` and every pull request.
- `.github/workflows/image.yml` builds `deploy/Dockerfile`, smoke-tests the image (client binaries
  present, missing config exits with code 2) and, on `main` and `v*` tags, pushes a multi-arch
  (`linux/amd64`, `linux/arm64`) image to `ghcr.io/<owner>/<repo>`. Pull requests only build.
- Dependencies are kept up to date by the [Renovate GitHub app](https://github.com/apps/renovate)
  (`renovate.json`): minor, patch and digest updates (Python packages via `uv.lock`, GitHub
  Actions, Docker images) are automerged once CI is green; major updates and Python
  interpreter/base-image bumps wait for review. Automerge requires "Allow auto-merge" in the
  repository settings and branch protection on `main` with the CI checks marked as required.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
