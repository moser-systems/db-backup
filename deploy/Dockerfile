# syntax=docker/dockerfile:1
# Build from the repository root:
#   docker build -f deploy/Dockerfile -t db-backup .

# ---- builder: resolve and install locked dependencies + the package into a venv ----
FROM python:3.14-slim AS builder
COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
COPY LICENSE ./
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

# ---- runtime ----
FROM python:3.14-slim

# Newest PGDG major at the time of writing. pg_dump must be >= the server major
# version you back up: bump this (--build-arg PG_MAJOR=19) when you upgrade servers.
ARG PG_MAJOR=18

# mariadb-client provides `mariadb` and `mariadb-dump`; postgresql-client-N provides pg_dump/psql.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl gnupg \
    && install -d /usr/share/postgresql-common/pgdg \
    && curl -fsSL -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc \
        https://www.postgresql.org/media/keys/ACCC4CF8.asc \
    && . /etc/os-release \
    && echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt ${VERSION_CODENAME}-pgdg main" \
        > /etc/apt/sources.list.d/pgdg.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends mariadb-client "postgresql-client-${PG_MAJOR}" \
    && apt-get purge -y --auto-remove curl gnupg \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd --system --gid 10001 dbbackup \
    && useradd --system --uid 10001 --gid dbbackup --no-create-home --shell /usr/sbin/nologin dbbackup \
    && install -d -o dbbackup -g dbbackup /var/cache/db-backup /var/backups/db-backup \
    && install -d /etc/db-backup

COPY --from=builder /app/.venv /app/.venv
ENV PATH="/app/.venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    DB_BACKUP_CONFIG=/etc/db-backup/config.yaml

USER dbbackup
WORKDIR /app
VOLUME /var/cache/db-backup
EXPOSE 8080

# No curl in the slim image: probe with python (assumes the default listen port 8080).
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["python", "-c", "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=4).status == 200 else 1)"]

CMD ["db-backup"]
