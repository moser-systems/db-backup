"""Read-only JSON API, health check and Prometheus endpoint.

Response models carry only names, schedule, retention, times, sizes, statuses and
error categories — never hosts, ports, users, endpoints, buckets, paths or raw errors.
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal
from zoneinfo import ZoneInfo

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel

from db_backup.cache import RunRow
from db_backup.config import AppConfig, Job
from db_backup.metrics import Metrics
from db_backup.schedule import next_run
from db_backup.scheduler import Scheduler
from db_backup.state import StateService, StatusEntry, StatusSnapshot
from db_backup.status import Status

router = APIRouter()


class StatusEntryOut(BaseModel):
    job: str
    database: str
    target: str
    status: Status
    last_success_at: datetime | None
    last_attempt_at: datetime | None
    size: int | None
    error: str | None
    next_run: datetime
    expected_interval: float

    @classmethod
    def of(cls, e: StatusEntry) -> StatusEntryOut:
        return cls(
            job=e.job,
            database=e.database,
            target=e.target,
            status=e.status,
            last_success_at=e.last_success_at,
            last_attempt_at=e.last_attempt_at,
            size=e.size,
            error=e.error,
            next_run=e.next_run,
            expected_interval=e.expected_interval,
        )


class Counts(BaseModel):
    ok: int
    overdue: int
    failed: int
    unknown: int


class StatusResponse(BaseModel):
    generated_at: datetime
    rebuilding: bool
    last_reconcile_at: datetime | None
    counts: Counts
    entries: list[StatusEntryOut]


class RetentionOut(BaseModel):
    keep_last: int


class JobSummary(BaseModel):
    name: str
    server: str
    server_type: str
    schedule: str
    databases: Literal["*"] | list[str]
    targets: list[str]
    retention: RetentionOut
    compression: str
    next_run: datetime | None
    running: bool


class RunOut(BaseModel):
    job: str
    database: str
    target: str
    started_at: datetime
    finished_at: datetime
    ok: bool
    size: int | None
    error: str | None

    @classmethod
    def of(cls, r: RunRow) -> RunOut:
        return cls(
            job=r.job,
            database=r.database,
            target=r.target,
            started_at=r.started_at,
            finished_at=r.finished_at,
            ok=r.ok,
            size=r.size,
            error=r.error,
        )


class JobDetail(JobSummary):
    entries: list[StatusEntryOut]
    history: list[RunOut]


class Health(BaseModel):
    status: str


def job_summary(job: Job, scheduler: Scheduler, *, tz: ZoneInfo, now: datetime) -> JobSummary:
    """Public view of a job; ``server`` is the config key, never the host."""
    nxt = scheduler.next_runs().get(job.name) or next_run(job.schedule, now, tz)
    return JobSummary(
        name=job.name,
        server=job.server_name,
        server_type=job.server.type,
        schedule=job.schedule,
        databases=job.databases if job.databases == "*" else list(job.databases),
        targets=list(job.targets),
        retention=RetentionOut(keep_last=job.retention.keep_last),
        compression=job.compression,
        next_run=nxt,
        running=job.name in scheduler.running(),
    )


def status_response(snap: StatusSnapshot) -> StatusResponse:
    counts = snap.counts()
    return StatusResponse(
        generated_at=snap.generated_at,
        rebuilding=snap.rebuilding,
        last_reconcile_at=snap.last_reconcile_at,
        counts=Counts(
            ok=counts[Status.OK],
            overdue=counts[Status.OVERDUE],
            failed=counts[Status.FAILED],
            unknown=counts[Status.UNKNOWN],
        ),
        entries=[StatusEntryOut.of(e) for e in snap.entries],
    )


def _state(request: Request) -> StateService:
    state: StateService = request.app.state.state
    return state


def _tz(request: Request) -> ZoneInfo:
    config: AppConfig = request.app.state.config
    return ZoneInfo(config.server.timezone)


@router.get("/api/v1/status", response_model=StatusResponse)
async def get_status(request: Request) -> StatusResponse:
    state = _state(request)
    return status_response(state.snapshot(state.clock()))


@router.get("/api/v1/jobs", response_model=list[JobSummary])
async def list_jobs(request: Request) -> list[JobSummary]:
    state = _state(request)
    scheduler: Scheduler = request.app.state.scheduler
    now, tz = state.clock(), _tz(request)
    jobs = sorted(state.jobs, key=lambda j: j.name)
    return [job_summary(j, scheduler, tz=tz, now=now) for j in jobs]


@router.get("/api/v1/jobs/{name}", response_model=JobDetail)
async def get_job(name: str, request: Request) -> JobDetail:
    state = _state(request)
    job = next((j for j in state.jobs if j.name == name), None)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    config: AppConfig = request.app.state.config
    now = state.clock()
    summary = job_summary(job, request.app.state.scheduler, tz=_tz(request), now=now)
    entries = [StatusEntryOut.of(e) for e in state.snapshot(now).entries if e.job == name]
    history = await state.history(name, config.server.history_keep)
    return JobDetail(
        **summary.model_dump(), entries=entries, history=[RunOut.of(r) for r in history]
    )


@router.get("/healthz", response_model=Health, responses={503: {"model": Health}})
async def healthz(request: Request) -> JSONResponse:
    if request.app.state.scheduler.is_alive():
        return JSONResponse({"status": "ok"})
    return JSONResponse({"status": "unavailable"}, status_code=503)


@router.get("/metrics", response_class=Response)
async def metrics(request: Request) -> Response:
    m: Metrics = request.app.state.metrics
    return Response(generate_latest(m.registry), media_type=CONTENT_TYPE_LATEST)
