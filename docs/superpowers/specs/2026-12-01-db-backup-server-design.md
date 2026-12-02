# SPEC: Zentraler DB-Backup-Server (`db-backup`)

## Context / Warum

Bisher: pro Datenbank ein eigener Cronjob / Nomad-Batch-Job mit `minback-mariadb`. Probleme:
- Jede neue Datenbank = neuer Job → umständlich, fehleranfällig.
- Ausbleibende Backups fallen nicht auf (ein Batch-Job, der nicht läuft, meldet nichts).

Ziel: **ein** dauerhaft laufender Dienst, der MariaDB- und PostgreSQL-Datenbanken auf mehreren Servern nach frei definierbaren Schedules sichert und über einen Prometheus-Endpoint so überwachbar ist, dass fehlende Backups mit **einer** generischen Alert-Regel erkannt werden.

## Ziele
- MariaDB und PostgreSQL, beliebig viele Server, beliebig viele DBs.
- Freie Schedules (Cron-Syntax) pro Job.
- DB-Discovery: `databases: "*"` sichert alle DBs eines Servers (minus System-DBs/Excludes) → neue DBs werden automatisch erfasst, ohne Config-Änderung.
- Backup-Ziele: S3-kompatibel (inkl. MinIO), lokales Volume, FTP (mit optionalem TLS). Ein Job kann mehrere Ziele haben.
- Retention durch den Server, einheitlich für alle Zielarten.
- Prometheus-Metriken, die „Backup fehlt/zu alt“ pro Job × DB × Ziel erkennbar machen.
- Config als YAML, Credentials ausschliesslich via Env-Vars / `.env`.
- Öffentliche, read-only Web-UI (Tabler, latest) mit Status aller Backup-Jobs + read-only JSON-API.
  > **Überholt:** UI und API sind nicht mehr öffentlich, sondern hinter Admin-Login (UI) bzw. Session/API-Token (API); siehe [Spec 2026-12-02](2026-12-02-admin-login-download-history-design.md).
- SQLite als flüchtiger Cache (Status + Lauf-Historie), jederzeit aus dem Storage rekonstruierbar.

## Non-Goals (v1)
- Kein Hot-Reload der Config (Neustart nach Änderung ist ok).
- Keine persistente State-DB: SQLite ist nur Cache, Storage bleibt Source of Truth.
- Kein automatischer Restore (Restore manuell, dokumentiert im README).
- Keine schreibenden Endpoints (kein manueller Trigger, kein Config-Management via API/UI), kein Login.
  > **Überholt:** „kein Login“ gilt nicht mehr (Admin-Login ist Pflicht); es gibt jetzt Downloads, `POST /login`, `/logout` und `/admin/import-history` sowie `history.json` auf den Targets; siehe [Spec 2026-12-02](2026-12-02-admin-login-download-history-design.md).
- Keine Verschlüsselung der Dumps in v1 (Kandidat für später, z. B. `age`).
- Kein HA / Multi-Instanz-Betrieb.

## Anti-Goals (wäre ein Fehlschlag, auch wenn es „funktioniert“)
- Ein fehlgeschlagener oder ausgebliebener Backup-Lauf, der im Monitoring nicht sichtbar wird.
- Ein halb geschriebener Dump, der als gültiges Backup zählt oder Retention auslöst.
- Retention, die alte Backups löscht, obwohl der neue Lauf fehlschlug.
- Credentials im YAML, in Logs, in Metrik-Labels oder in der öffentlichen UI/API.
- Falsch-Alarme oder falsches „OK“ nach Neustart, weil der Cache fehlt oder veraltet ist.

## Ansätze (betrachtet)
1. **Ein Prozess: FastAPI + eingebauter asyncio-Scheduler** — gewählt. Ein Container, eine Config, ein Metrics-Endpoint. Dumps als Subprozess, Stream → Kompression → Ziel.
2. FastAPI + Worker-Queue (Celery/Redis) — verworfen: zusätzliche Komponenten, kein Nutzen bei dieser Grösse.
3. Python-Scheduler + rclone als Storage-Layer — verworfen: externes Binary, unschärfere Fehler/Metriken pro Upload.

## Architektur

```
config.yaml + .env ──► Config-Loader (pydantic, ${ENV}-Interpolation, Validierung beim Start)
                              │
                     Scheduler (asyncio, Cron) ──► Semaphore (max_concurrent_jobs)
                              │
                         Job-Runner
              discover DBs → pro DB: dump-subprocess ─stdout─► compressor ─► Storage(s)
                              │                                             │
                     SQLite-Cache + Metrics ◄──────── Ergebnis ◄───────────┘
                              │          ▲
                              │          └── Reconciler (Storage-Scan: Start ohne Cache + periodisch)
            FastAPI: /  /jobs/{name} (Tabler-UI)  /api/v1/...  /metrics  /healthz
```

### Config (Beispiel)

```yaml
server:
  listen: "0.0.0.0:8080"
  timezone: "Europe/Zurich"
  max_concurrent_jobs: 2
  cache_path: /var/cache/db-backup/state.sqlite   # darf flüchtig sein
  reconcile_interval: 24h
  history_keep: 50                 # Läufe pro Job×DB×Ziel im Cache

defaults:
  schedule: "0 2 * * *"
  compression: zstd                # zstd | gzip | none
  timeout: 2h
  retention: { keep_last: 7 }

targets:
  s3-main:
    type: s3
    endpoint: https://minio.internal
    bucket: db-backups
    prefix: prod/
    region: us-east-1
    access_key: ${S3_ACCESS_KEY}
    secret_key: ${S3_SECRET_KEY}
  nas:
    type: local
    path: /backups
  ftp-offsite:
    type: ftp
    host: ftp.example.org
    port: 21
    tls: true
    path: /db-backups
    user: ${FTP_USER}
    password: ${FTP_PASSWORD}

servers:
  maria-prod-1:
    type: mariadb
    host: db1.internal
    port: 3306
    user: backup
    password: ${MARIA_PROD1_PASSWORD}
  pg-prod-1:
    type: postgresql
    host: pg1.internal
    port: 5432
    user: backup
    password: ${PG_PROD1_PASSWORD}

jobs:
  - name: maria-prod-1-all
    server: maria-prod-1
    databases: "*"
    exclude: [test_*]
    schedule: "0 */6 * * *"
    targets: [s3-main, ftp-offsite]
    retention: { keep_last: 28 }
  - name: pg-shop
    server: pg-prod-1
    databases: [shop, shop_audit]
    targets: [nas]
```

- `${VAR}`-Interpolation aus Env/`.env`; fehlende Variable → Startabbruch mit klarer Meldung.
- Komplette Validierung beim Start (unbekannte Server/Targets, ungültiges Cron, doppelte Jobnamen) → Fail fast.
- Pfad der Config über `DB_BACKUP_CONFIG` (Default `/etc/db-backup/config.yaml`).

### Backup-Ablauf pro Lauf
1. DBs ermitteln (Liste oder Discovery; System-DBs immer ausgeschlossen: `information_schema`, `performance_schema`, `mysql`, `sys`, `template0/1`).
2. Pro DB (sequenziell innerhalb eines Jobs): Dump-Subprozess starten, stdout → Kompression → parallel in alle Ziele des Jobs streamen (kein Zwischenfile).
   - MariaDB: `mariadb-dump --single-transaction --routines --triggers --events --databases <db>`
   - PostgreSQL: `pg_dump --format=custom <db>` (bereits komprimiert → keine Zusatzkompression)
   - Passwörter via Env (`MYSQL_PWD` / `PGPASSWORD`) an den Subprozess, nie via argv.
3. Atomarer Abschluss: lokal/FTP zuerst `*.partial`, dann Rename; S3 Multipart-Upload, Abschluss nur bei Erfolg (sonst Abort).
4. Erfolg = Exit-Code 0 **und** Upload komplett. Pro Ziel einzeln bewertet.
5. Retention pro Job × DB × Ziel **nur nach erfolgreichem Lauf** auf diesem Ziel; nie unter 1 Backup.
6. Timeout pro Job → Subprozess kill, Lauf = Fehler.

Dateinamen: `<prefix>/<job>/<database>/<database>-<YYYYMMDDTHHMMSSZ>.<sql.zst|sql.gz|sql|dump>`

### Scheduler
- Cron-Ausdrücke in konfigurierter Zeitzone.
- Kein Catch-up verpasster Läufe nach Neustart (Monitoring deckt das ab).
- Läuft ein Job noch, wird der nächste Trigger desselben Jobs übersprungen (+ Metrik/Log).

### Prometheus-Metriken (Prefix `dbbackup_`)
| Metrik | Labels | Zweck |
|---|---|---|
| `last_success_timestamp_seconds` | job, database, target | Kern-Alert |
| `last_attempt_timestamp_seconds` | job, database, target | |
| `last_status` (1=ok, 0=fail) | job, database, target | |
| `last_duration_seconds` | job, database | |
| `last_size_bytes` | job, database, target | Plausibilität (leerer Dump) |
| `runs_total` | job, status | |
| `expected_interval_seconds` | job | aus Cron abgeleitet |
| `job_info` | job, server, schedule | „Job existiert“ |
| `skipped_runs_total` | job | Überlappung |
| `build_info` | version | |

Metriken werden beim Start aus dem SQLite-Cache befüllt (siehe unten). Für Job×DB×Ziel-Kombinationen, deren Status noch unbekannt ist (Rebuild läuft), wird `last_success_timestamp_seconds` **nicht** exportiert, statt 0 → keine Falsch-Alarme; zusätzlich `dbbackup_cache_rebuilding` (0/1) und `dbbackup_last_reconcile_timestamp_seconds`.

### SQLite-Cache
- Datei unter `cache_path`, darf auf flüchtigem Speicher liegen (z. B. tmpfs / Nomad alloc dir).
- Inhalt: letzter Status pro Job×DB×Ziel (letzter Erfolg, letzter Versuch, Grösse, Fehlerkategorie) + Lauf-Historie (begrenzt auf `history_keep`).
- Keine Migrationen: Tabelle `meta(schema_version)`; fehlt die Datei, ist sie korrupt oder passt die Version nicht → löschen, neu anlegen, Rebuild.
- **Rebuild/Reconcile:** Hintergrund-Task listet alle Ziele, ermittelt pro Job×DB×Ziel das neueste Backup (Zeitstempel aus Dateiname, Grösse) und schreibt es in den Cache. Läuft beim Start ohne gültigen Cache sofort, sonst alle `reconcile_interval`. Server ist währenddessen voll verfügbar; Backups laufen normal weiter.
- Storage ist Source of Truth: bei Abweichung (z. B. manuell gelöschte Backups) gewinnt der Scan.
- Zugriff via `aiosqlite`, WAL-Modus; ein einziger Schreiber (der Server-Prozess).

Beispiel-Alert (wird mitgeliefert unter `deploy/prometheus/alerts.yml`):
```
time() - dbbackup_last_success_timestamp_seconds
  > on(job) group_left 1.5 * dbbackup_expected_interval_seconds
```
plus `up{job="db-backup"} == 0` und `dbbackup_last_status == 0`.

### Web-UI (public, read-only)
- Serverseitig gerendert: FastAPI + Jinja2 + Tabler (latest, **lokal vendored** unter `static/`, kein CDN).
- `/` Übersicht: Kopfzeile mit Zählern (ok / überfällig / Fehler / unbekannt), Tabelle Job × DB × Ziel mit letztem Erfolg (relativ + absolut), Status-Badge, Grösse, nächstem Lauf; Filter nach Status; Auto-Refresh (60 s).
- `/jobs/{name}`: Schedule, Ziele, Retention, Historie der letzten Läufe pro DB/Ziel.
- Banner „Status wird ermittelt“, solange ein Cache-Rebuild läuft.
- Status-Logik identisch zur Alert-Regel: *überfällig* = letzter Erfolg älter als 1.5 × erwartetes Intervall.
- Sichtbar: Job-, DB-, Zielnamen, Schedule, Zeiten, Grössen, Fehlerkategorie (`auth_failed`, `timeout`, `dump_failed`, `upload_failed`, …). **Nicht** sichtbar: Hosts, Ports, Benutzer, Bucket-/Pfad-Details, rohe stderr-Ausgabe (nur in Logs).

### API (read-only, JSON)
- `GET /api/v1/status` – Zusammenfassung + alle Job×DB×Ziel-Einträge (gleiche Daten wie UI)
- `GET /api/v1/jobs`, `GET /api/v1/jobs/{name}` – Config-Auszug (ohne Secrets/Hosts), nächster Lauf, Historie
- `GET /metrics` – Prometheus
- `GET /healthz` – Liveness (Scheduler läuft)
- OpenAPI-Docs unter `/docs`
- Keine schreibenden Endpoints.
  > **Überholt:** siehe [Spec 2026-12-02](2026-12-02-admin-login-download-history-design.md) (Login, Downloads, Import-Endpoint).

### Logging
Strukturierte JSON-Logs (stdout), pro Lauf mit job/database/target/duration/size; stderr der Dump-Tools wird geloggt (ohne Secrets).

## Technische Entscheide (meine Calls, korrigierbar)
- Python ≥ 3.14, Projekt mit `uv`, `ruff`, `mypy --strict`, `pytest`.
- `pydantic` + `pydantic-settings` (dotenv) für Config.
- Scheduler: eigener kleiner asyncio-Loop mit `croniter` (statt APScheduler) — schlank, gut testbar.
- Storage: `aioboto3` (S3), `aioftp` (FTP/FTPS), `aiofiles`/Thread für lokal; gemeinsames `Storage`-Protokoll (`open_writer`, `list`, `delete`).
- Kompression: `zstandard` / `gzip` im Stream.
- `prometheus-client`, `aiosqlite`, `jinja2`; Tabler-Assets vendored (Version in `static/tabler/VERSION`).
- Container: `python:3.14-slim` + `mariadb-client` + aktueller `postgresql-client` aus PGDG (pg_dump muss ≥ Server-Version sein!).
- Deploy-Beispiele: `docker-compose.yml` und Nomad-Service-Job.

## Projektstruktur (vorgeschlagen)
```
src/db_backup/
  main.py          # FastAPI app + lifespan (scheduler start/stop)
  config.py        # pydantic models, YAML + env interpolation
  scheduler.py
  runner.py        # job execution, retention
  dumpers/{base,mariadb,postgresql}.py
  storage/{base,s3,local,ftp}.py
  compression.py
  metrics.py
  cache.py         # SQLite cache, schema version, rebuild
  reconcile.py     # storage scan → cache
  api.py           # /api/v1 read-only
  web.py           # UI routes
  templates/  static/tabler/
tests/  (unit + integration via testcontainers: mariadb, postgres, minio, ftp)
deploy/ (Dockerfile, docker-compose.yml, nomad job, prometheus alerts)
docs/superpowers/specs/2026-12-01-db-backup-server-design.md
```

## Dem Builder überlassen
- Exakte Retry-Strategie (Default: keine Retries in v1, Fehler sichtbar via Metrik).
- Details Discovery-Query, Formatierung `/jobs`-Antwort, Chunk-Grössen.

## Nächste Schritte nach Freigabe
1. Spec nach `docs/superpowers/specs/2026-12-01-db-backup-server-design.md` schreiben (Verzeichnis ist noch kein Git-Repo → `git init` vorschlagen).
2. Implementierungsplan mit `superpowers:writing-plans` erstellen.

## Verifikation (Ende-zu-Ende)
- `uv run pytest` – Unit-Tests (Config-Validierung, Cron-Intervall, Retention-Logik, Atomarität bei Abbruch).
- Integrationstests mit testcontainers: MariaDB + Postgres → Backup auf MinIO, lokal, FTP; Restore-Probe (Dump wieder einspielen, Tabelleninhalt vergleichen).
- `docker compose up` mit Beispiel-Config und kurzem Schedule (`* * * * *`), prüfen: Dateien im Ziel, `/metrics` + UI + `/api/v1/status` zeigen Erfolg.
- Neustart mit Cache → Status sofort da; Neustart nach Löschen der SQLite → Banner „Status wird ermittelt“, danach Status aus Storage rekonstruiert, keine Falsch-Alarme dazwischen.
- Manuell gelöschtes Backup → nach Reconcile korrekt in UI/Metriken.
- UI/API-Antworten enthalten keine Hosts/Users/Secrets (Test, der Response-Bodies gegen Config-Werte prüft).
- UI-Smoke-Test mit Playwright (Übersicht rendert, Filter, Detailseite).
- Fehlerfall: falsches Passwort → `last_status 0`, keine Datei, keine Retention-Löschung.
