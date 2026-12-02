"""Application factory: wires cache, state, metrics, storages, reconciler and scheduler."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from zoneinfo import ZoneInfo

import prometheus_client
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from db_backup import __version__
from db_backup.access import AccessMiddleware
from db_backup.admin import router as admin_router
from db_backup.api import router as api_router
from db_backup.auth import LoginThrottle, SessionStore
from db_backup.cache import Cache
from db_backup.config import AppConfig, DbServer, Job
from db_backup.downloads import router as downloads_router
from db_backup.dumpers import Dumper, make_dumper
from db_backup.history_store import HistoryImporter, write_result_history
from db_backup.metrics import Metrics
from db_backup.reconcile import Reconciler
from db_backup.runner import ResultRecorder, run_job, utcnow
from db_backup.scheduler import Scheduler
from db_backup.state import StateService
from db_backup.status import ErrorCategory
from db_backup.storage import Storage, build_storage
from db_backup.web import STATIC_DIR
from db_backup.web import router as web_router
from db_backup.web_auth import router as web_auth_router

logger = logging.getLogger(__name__)

# No ``*_created`` series for our counters.
prometheus_client.disable_created_metrics()  # type: ignore[no-untyped-call]

DumperFactory = Callable[[DbServer], Dumper]


def make_job_runner(
    dumper_factory: DumperFactory,
    storages: Mapping[str, Storage],
    recorder: ResultRecorder,
    cache: Cache,
    history_keep: int,
) -> Callable[[Job], Awaitable[None]]:
    """Scheduler ``run`` callable. Run counting happens via the StateService subscription."""

    async def run(job: Job) -> None:
        try:
            targets = {t: storages[t] for t in job.targets}
            dumper = dumper_factory(job.server)
        except Exception:
            # Setup bug (missing storage, dumper construction): make it visible as a
            # job failure; details (may contain hosts) go to the log only.
            logger.exception("job setup failed", extra={"job": job.name})
            await recorder.record_job_failure(job.name, ErrorCategory.DUMP_FAILED, utcnow())
            return
        try:
            await run_job(
                job,
                dumper,
                targets,
                recorder,
                after=lambda r: write_result_history(r, targets, cache, history_keep),
            )
        except Exception:
            # Unexpected bug escaping run_job: never leave the UI showing "ok".
            # CancelledError (shutdown) is a BaseException and propagates.
            logger.exception("job run crashed", extra={"job": job.name})
            await recorder.record_job_failure(job.name, ErrorCategory.DUMP_FAILED, utcnow())

    return run


async def _close_storages(storages: Mapping[str, Storage]) -> None:
    for name, storage in storages.items():
        try:
            await storage.close()
        except Exception:
            logger.exception("closing storage failed", extra={"target": name})


async def _cancel(task: asyncio.Task[None]) -> None:
    task.cancel()
    (res,) = await asyncio.gather(task, return_exceptions=True)
    if isinstance(res, Exception):
        logger.error("background task failed", exc_info=res)


def create_app(
    config: AppConfig,
    *,
    storages: Mapping[str, Storage] | None = None,
    dumper_factory: DumperFactory = make_dumper,
    start_background: bool = True,
) -> FastAPI:
    """Build the app. Storages passed in stay owned by the caller (not closed here)."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        srv = config.server
        async with AsyncExitStack() as stack:  # callbacks run LIFO on shutdown
            cache, fresh = await Cache.open(srv.cache_path, srv.history_keep)
            stack.push_async_callback(cache.close)

            tz = ZoneInfo(srv.timezone)
            jobs = config.resolved_jobs()
            state = StateService(cache, jobs, tz)
            await state.load()
            metrics = Metrics(state, __version__)

            if storages is None:
                built: dict[str, Storage] = {}
                # Registered first so a failure midway closes the already-built ones.
                stack.push_async_callback(_close_storages, built)
                for name, target in config.targets.items():
                    built[name] = build_storage(name, target)
                active = built
            else:
                active = dict(storages)

            scheduler = Scheduler(
                jobs,
                make_job_runner(dumper_factory, active, state, cache, srv.history_keep),
                tz=tz,
                max_concurrent=srv.max_concurrent_jobs,
                on_skip=metrics.inc_skipped,
            )
            importer = HistoryImporter(jobs, active, cache, state)
            # Runs before the storages and the cache are closed.
            stack.push_async_callback(importer.stop)
            reconciler = Reconciler(
                jobs, active, cache, state, srv.reconcile_interval, importer=importer
            )

            app.state.config = config
            app.state.cache = cache
            app.state.state = state
            app.state.metrics = metrics
            app.state.storages = active
            app.state.scheduler = scheduler
            app.state.importer = importer
            app.state.reconciler_task = None

            if start_background:
                if fresh:
                    # Before serving: no scrape may treat the empty view as "known".
                    state.rebuilding = True
                task = asyncio.create_task(reconciler.run_forever(initial=fresh), name="reconciler")
                stack.push_async_callback(_cancel, task)
                app.state.reconciler_task = task
                scheduler.start()
            stack.push_async_callback(scheduler.stop)  # first on shutdown: cancels jobs

            logger.info(
                "db-backup started",
                extra={"version": __version__, "jobs": len(jobs), "fresh_cache": fresh},
            )
            yield
        logger.info("db-backup stopped")

    app = FastAPI(title="db-backup", version=__version__, lifespan=lifespan)
    app.include_router(api_router)
    app.include_router(web_router)
    app.include_router(downloads_router)
    app.include_router(web_auth_router)
    app.include_router(admin_router)
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
    # Set here, not in the lifespan: usable before startup (tests, middleware).
    app.state.sessions = SessionStore(config.auth.session_ttl)
    app.state.throttle = LoginThrottle()
    app.add_middleware(AccessMiddleware, auth=config.auth, sessions=app.state.sessions)
    return app
