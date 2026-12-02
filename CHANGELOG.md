# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- "Run backup now" button on the job page (`POST /jobs/{name}/run`, session only): runs the whole
  job immediately through the scheduler, sharing `max_concurrent_jobs` and the overlap rule (a job
  that is already running is not started twice; its next scheduled fire is skipped while the manual
  run lasts). Each request is logged (`event=manual_run`).

### Changed

- The backups page (`/jobs/{name}/backups`) is paginated: 20 databases per page (`?page=N`).

## [0.4.0] - 2026-12-02

### Added

- `DB_BACKUP_ADMIN_PASSWORD`: set the admin password as a plain environment variable (hashed at
  startup) instead of `auth.password_hash`; the `auth` section is then optional. Setting both is a
  startup error.

## [0.3.0] - 2026-12-02

### Breaking

- Login is required: the web UI, downloads, `/docs` and `/openapi.json` need an admin session.
- The new `auth` config section is mandatory (`password_hash`; generate it with
  `db-backup hash-password`). Without a valid one the server exits with code 2.
- `/api/v1/*` needs a session or, if `auth.api_token` is set, a Bearer token.
- `/metrics` can be protected with the optional `auth.metrics_token`. If you set it, the
  Prometheus scrape config needs an `authorization` block (see `deploy/prometheus/scrape.yml`).
- Only one db-backup instance may write a given store (no canary or overlapping deployments).

### Added

- Footer link to the GitHub repository.
- Admin login with signed-in sessions (12h by default, in memory), login throttling and
  cross-origin POST rejection; `db-backup hash-password` command.
- Backup downloads: `/jobs/{name}/backups` lists the backups live from the targets, each backup
  can be streamed from there. Every download is audit-logged.
- Per-target `history.json` (`<job>/<database>/history.json`) written after each run, so the run
  history survives the loss of the cache.
- History import: automatic when the cache starts fresh, and manually via "Load history from
  store" in the user menu.

## [0.2.0] - 2026-12-01

### Added

- Web UI in English and German: language from `?lang=`, a remembered choice (cookie) or the
  browser's `Accept-Language`, English by default; EN/DE switcher in the navbar.
- Light and dark mode with a System / Light / Dark switcher; defaults to the system setting.
- Redesigned top menu: Overview, API docs and Metrics entries, theme and language dropdowns.
- Tabler icons (vendored SVGs, inlined) in the menu, status cards and job page.

### Changed

- The web UI defaults to English (previously German only).

## [0.1.1] - 2026-12-01

### Added

- Logo as favicon and in the web UI navbar; `/favicon.ico` redirects to it.

## [0.1.0] - 2026-12-01

### Added

- Central backup service for MariaDB and PostgreSQL: one long-running process replaces one
  cron/Nomad batch job per database.
- YAML configuration with `${VAR}` interpolation from the environment / `.env`; secrets never live
  in the YAML. Validated at startup (fail fast).
- Cron schedules per job (timezone aware, DST safe), no catch-up of missed runs, overlapping runs
  skipped, global concurrency limit.
- Database discovery with `databases: "*"` (system databases and `exclude` globs skipped), so new
  databases are backed up without a config change; explicit database lists skip discovery.
- Streaming dumps (`mariadb-dump`, `pg_dump --format=custom`) compressed with zstd or gzip and
  written to several targets in parallel: S3-compatible storage, local volume, FTP/FTPS.
- Atomic uploads (`.partial` + rename, S3 multipart complete) — incomplete dumps never count as
  backups.
- Per target retention (`keep_last`), only after a successful run and never below one backup.
- Disposable SQLite status cache with run history; rebuilt from the storage targets when missing,
  corrupt or outdated, and reconciled periodically.
- Prometheus metrics (`dbbackup_*`) including last success per job × database × target, expected
  interval, cache rebuild state; sample alert rules and scrape config (`honor_labels: true`).
- Startup grace period: jobs that have not run yet are reported `unknown` instead of alerting.
- Public read-only web UI (Tabler) with status overview, filters and per-job history, plus a
  read-only JSON API (`/api/v1/status`, `/api/v1/jobs`) and `/healthz`.
- JSON logging; credentials, hosts and paths are kept out of the UI, API and metric labels.
- Container image (Python 3.14 slim, MariaDB and PostgreSQL clients), docker-compose playground,
  Nomad service job example.
- GitHub Actions CI (lint, type check, unit and Docker-based integration tests), multi-arch
  container image published to `ghcr.io/moser-systems/db-backup`, Renovate for dependency updates.
- Licensed under the Apache License 2.0.

### Security

- Database names from discovery are validated and passed to `pg_dump` as a quoted conninfo value,
  so a crafted database name cannot redirect the connection or inject client options.

[Unreleased]: https://github.com/moser-systems/db-backup/compare/v0.4.0...HEAD
[0.4.0]: https://github.com/moser-systems/db-backup/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/moser-systems/db-backup/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/moser-systems/db-backup/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/moser-systems/db-backup/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/moser-systems/db-backup/releases/tag/v0.1.0
