from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from db_backup.access import SESSION_COOKIE
from db_backup.app import create_app
from db_backup.config import AppConfig
from db_backup.state import StateService
from db_backup.status import ErrorCategory
from tests.auth_helpers import AUTH, METRICS_TOKEN
from tests.fakes import FakeDumper
from tests.test_state import result

SECRETS = {
    "db_host": "db-secret-host.internal",
    "db_user": "bk-user-xyz",
    "db_password": "db-pass-Q9z",
    "s3_endpoint": "https://s3-secret-endpoint.internal:34569",
    "s3_bucket": "bucket-secret-abc",
    "s3_prefix": "prefix-secret-def",
    "s3_access": "AKIA-SECRET-ACCESS",
    "s3_secret": "s3-secret-key-ghi",
    "ftp_host": "ftp-secret-host.internal",
    "ftp_user": "ftp-user-jkl",
    "ftp_password": "ftp-pass-mno",
    "ftp_path": "/ftp-secret-path-pqr",
}


def make_config(tmp_path: Path) -> AppConfig:
    return AppConfig.model_validate(
        {
            "auth": AUTH,
            "server": {"cache_path": str(tmp_path / "cache" / "state.sqlite"), "history_keep": 5},
            "targets": {
                "nas": {"type": "local", "path": str(tmp_path / "local-secret-path-stu")},
                "s3": {
                    "type": "s3",
                    "endpoint": SECRETS["s3_endpoint"],
                    "bucket": SECRETS["s3_bucket"],
                    "prefix": SECRETS["s3_prefix"],
                    "access_key": SECRETS["s3_access"],
                    "secret_key": SECRETS["s3_secret"],
                },
                "ftp": {
                    "type": "ftp",
                    "host": SECRETS["ftp_host"],
                    "port": 34567,
                    "path": SECRETS["ftp_path"],
                    "user": SECRETS["ftp_user"],
                    "password": SECRETS["ftp_password"],
                },
            },
            "servers": {
                "db1": {
                    "type": "mariadb",
                    "host": SECRETS["db_host"],
                    "port": 34568,
                    "user": SECRETS["db_user"],
                    "password": SECRETS["db_password"],
                }
            },
            "jobs": [
                {
                    "name": "j",
                    "server": "db1",
                    "databases": ["shop", "crm"],
                    "targets": ["nas", "s3", "ftp"],
                    "retention": {"keep_last": 3},
                }
            ],
        }
    )


def forbidden_values(cfg: AppConfig) -> set[str]:
    """Every host, user, password, endpoint, bucket, prefix and path in ``cfg``."""
    out: set[str] = {":34567", ":34568", ":34569"}  # ftp, db and s3 ports
    for srv in cfg.servers.values():
        out |= {srv.host, srv.user, srv.password.get_secret_value()}
        if srv.port is not None:
            out.add(f":{srv.port}")
    for tgt in cfg.targets.values():
        if tgt.type == "local":
            out.add(str(tgt.path))
        elif tgt.type == "s3":
            out |= {tgt.endpoint, tgt.bucket, tgt.prefix}
            out |= {tgt.access_key.get_secret_value(), tgt.secret_key.get_secret_value()}
        else:
            out |= {tgt.host, tgt.user, tgt.password.get_secret_value(), tgt.path}
            out.add(f":{tgt.port}")
    out.add(str(cfg.server.cache_path))
    assert set(SECRETS.values()) <= out
    return out


@pytest.fixture
def cfg(tmp_path: Path) -> AppConfig:
    return make_config(tmp_path)


@pytest.fixture
async def app(cfg: AppConfig) -> AsyncIterator[FastAPI]:
    app = create_app(cfg, dumper_factory=lambda s: FakeDumper(), start_background=False)
    async with app.router.lifespan_context(app):
        state: StateService = app.state.state
        await state.record(result("j", "shop", "nas"))
        await state.record(result("j", "crm", "s3", ok=False, error=ErrorCategory.AUTH_FAILED))
        await state.record_job_failure("j", ErrorCategory.CONNECTION_FAILED, state.clock())
        await state.record(result("j", "shop", "ftp"))
        yield app


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)
    headers = {"Authorization": f"Bearer {METRICS_TOKEN}"}  # only /metrics looks at it
    async with httpx.AsyncClient(transport=transport, base_url="http://test", headers=headers) as c:
        c.cookies.set(SESSION_COOKIE, app.state.sessions.create())
        yield c


async def test_status_shape(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/v1/status")
    assert r.status_code == 200
    body = r.json()
    assert set(body["counts"]) == {"ok", "overdue", "failed", "unknown"}
    assert set(body) == {"generated_at", "rebuilding", "last_reconcile_at", "counts", "entries"}
    assert body["rebuilding"] is False
    assert sum(body["counts"].values()) == len(body["entries"]) == 6
    keys = {(e["job"], e["database"], e["target"]) for e in body["entries"]}
    assert ("j", "crm", "s3") in keys
    entry = next(e for e in body["entries"] if (e["database"], e["target"]) == ("crm", "s3"))
    assert set(entry) == {
        "job",
        "database",
        "target",
        "status",
        "last_success_at",
        "last_attempt_at",
        "size",
        "error",
        "next_run",
        "expected_interval",
    }
    assert entry["status"] == "failed"
    assert entry["error"] in {e.value for e in ErrorCategory}


async def test_jobs_list(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/v1/jobs")
    assert r.status_code == 200
    jobs = r.json()
    assert len(jobs) == 1
    job = jobs[0]
    assert job == {
        "name": "j",
        "server": "db1",
        "server_type": "mariadb",
        "schedule": "0 2 * * *",
        "databases": ["shop", "crm"],
        "targets": ["nas", "s3", "ftp"],
        "retention": {"keep_last": 3},
        "compression": "zstd",
        "next_run": job["next_run"],
        "running": False,
    }
    assert job["next_run"] is not None


async def test_job_detail(client: httpx.AsyncClient, cfg: AppConfig) -> None:
    r = await client.get("/api/v1/jobs/j")
    assert r.status_code == 200
    body = r.json()
    assert body["name"] == "j" and body["server"] == "db1"
    assert len(body["entries"]) == 6
    assert all(e["job"] == "j" for e in body["entries"])
    hist = body["history"]
    assert 0 < len(hist) <= cfg.server.history_keep
    assert set(hist[0]) == {
        "job",
        "database",
        "target",
        "started_at",
        "finished_at",
        "ok",
        "size",
        "error",
    }
    assert {h["error"] for h in hist} <= {None, *(e.value for e in ErrorCategory)}


async def test_history_capped_at_history_keep(
    app: FastAPI, client: httpx.AsyncClient, cfg: AppConfig
) -> None:
    for _ in range(cfg.server.history_keep + 3):
        await app.state.state.record(result("j", "crm", "nas"))
    hist = (await client.get("/api/v1/jobs/j")).json()["history"]
    assert len(hist) == cfg.server.history_keep


async def test_unknown_job_404(client: httpx.AsyncClient) -> None:
    assert (await client.get("/api/v1/jobs/nope")).status_code == 404


@pytest.mark.parametrize("url", ["/api/v1/status", "/api/v1/jobs", "/api/v1/jobs/j", "/metrics"])
@pytest.mark.parametrize("method", ["post", "put", "patch", "delete"])
async def test_no_write_methods(client: httpx.AsyncClient, method: str, url: str) -> None:
    assert (await getattr(client, method)(url)).status_code == 405


@pytest.mark.parametrize(
    "url",
    [
        "/api/v1/status",
        "/api/v1/jobs",
        "/api/v1/jobs/j",
        "/metrics",
        "/",
        "/jobs/j",
    ],
)
async def test_no_secrets_or_hosts_leak(
    client: httpx.AsyncClient, cfg: AppConfig, url: str
) -> None:
    forbidden = forbidden_values(cfg)
    r = await client.get(url)
    assert r.status_code == 200, url
    leaked = [v for v in forbidden if v in r.text]
    assert not leaked, (url, leaked)


async def test_healthz_503_when_scheduler_dead(client: httpx.AsyncClient) -> None:
    # start_background=False: the scheduler was never started → not alive.
    r = await client.get("/healthz")
    assert r.status_code == 503


async def test_healthz_200_when_scheduler_alive(app: FastAPI, client: httpx.AsyncClient) -> None:
    class Alive:
        def is_alive(self) -> bool:
            return True

    real = app.state.scheduler
    app.state.scheduler = Alive()
    try:
        r = await client.get("/healthz")
    finally:
        app.state.scheduler = real
    assert r.status_code == 200 and r.json() == {"status": "ok"}


async def test_metrics_endpoint(client: httpx.AsyncClient) -> None:
    r = await client.get("/metrics")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/plain")
    text = r.text
    assert 'dbbackup_job_info{job="j",schedule="0 2 * * *",server="db1"} 1.0' in text
    assert 'dbbackup_runs_total{job="j",status="ok"}' in text
    assert "_created" not in text


async def test_openapi_docs_available(client: httpx.AsyncClient) -> None:
    assert (await client.get("/docs")).status_code == 200
    schema: dict[str, Any] = (await client.get("/openapi.json")).json()
    assert "/api/v1/status" in schema["paths"]
