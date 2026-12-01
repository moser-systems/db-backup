"""Prometheus metrics. Gauges are derived from ``StateService.snapshot`` at scrape time.

Labels only ever carry job/database/target/server names, schedule and version —
never hosts, users, paths or error text.
"""

from __future__ import annotations

from collections.abc import Iterable

from prometheus_client import CollectorRegistry, Counter
from prometheus_client.core import GaugeMetricFamily, Metric
from prometheus_client.registry import Collector

from db_backup.runner import DatabaseResult
from db_backup.state import StateService
from db_backup.status import ErrorCategory, Status

P = "dbbackup_"
_ENTRY_LABELS = ["job", "database", "target"]


class _StateCollector(Collector):
    def __init__(self, state: StateService, version: str) -> None:
        self._state = state
        self._version = version

    def describe(self) -> Iterable[Metric]:
        return []

    def collect(self) -> Iterable[Metric]:
        state = self._state
        snap = state.snapshot(state.clock())

        success = GaugeMetricFamily(
            P + "last_success_timestamp_seconds",
            "Start time of the newest successful backup (0 = never; absent = unknown).",
            labels=_ENTRY_LABELS,
        )
        attempt = GaugeMetricFamily(
            P + "last_attempt_timestamp_seconds",
            "Start time of the newest backup attempt.",
            labels=_ENTRY_LABELS,
        )
        last_status = GaugeMetricFamily(
            P + "last_status", "Last attempt result (1=ok, 0=fail).", labels=_ENTRY_LABELS
        )
        size = GaugeMetricFamily(
            P + "last_size_bytes", "Size of the newest successful backup.", labels=_ENTRY_LABELS
        )
        for e in snap.entries:
            labels = [e.job, e.database, e.target]
            if e.last_attempt_at is not None:
                attempt.add_metric(labels, e.last_attempt_at.timestamp())
            if e.status == Status.UNKNOWN:
                continue  # not exported while rebuilding: no false alarms
            ts = e.last_success_at.timestamp() if e.last_success_at else 0.0
            success.add_metric(labels, ts)
            if e.status == Status.FAILED:
                last_status.add_metric(labels, 0.0)
            elif e.last_attempt_at is not None or e.last_success_at is not None:
                last_status.add_metric(labels, 1.0)
            if e.size is not None:
                size.add_metric(labels, float(e.size))
        yield from (success, attempt, last_status, size)

        shown = {(e.job, e.database) for e in snap.entries}
        duration = GaugeMetricFamily(
            P + "last_duration_seconds",
            "Duration of the latest run per job and database.",
            labels=["job", "database"],
        )
        for key, secs in sorted(state.last_durations().items()):
            if key in shown:
                duration.add_metric(list(key), secs)
        yield duration

        interval = GaugeMetricFamily(
            P + "expected_interval_seconds",
            "Expected gap between runs, derived from the cron schedule.",
            labels=["job"],
        )
        info = GaugeMetricFamily(
            P + "job_info", "Configured job.", labels=["job", "server", "schedule"]
        )
        for job in sorted(state.jobs, key=lambda j: j.name):
            interval.add_metric([job.name], state.expected_interval(job.name))
            info.add_metric([job.name, job.server_name, job.schedule], 1.0)
        yield interval
        yield info

        yield GaugeMetricFamily(
            P + "cache_rebuilding",
            "1 while the status cache is rebuilt from storage.",
            value=1.0 if snap.rebuilding else 0.0,
        )
        if snap.last_reconcile_at is not None:
            yield GaugeMetricFamily(
                P + "last_reconcile_timestamp_seconds",
                "Time of the last completed storage reconcile.",
                value=snap.last_reconcile_at.timestamp(),
            )
        build = GaugeMetricFamily(P + "build_info", "Build information.", labels=["version"])
        build.add_metric([self._version], 1.0)
        yield build


class Metrics:
    def __init__(self, state: StateService, version: str) -> None:
        self.registry = CollectorRegistry()
        self._runs = Counter(
            P + "runs",
            "Backup runs per job and target result.",
            ["job", "status"],
            registry=self.registry,
        )
        self._skipped = Counter(
            P + "skipped_runs",
            "Scheduled runs skipped because the job was still running.",
            ["job"],
            registry=self.registry,
        )
        for job in state.jobs:
            self._runs.labels(job.name, "ok")
            self._runs.labels(job.name, "failed")
            self._skipped.labels(job.name)
        self.registry.register(_StateCollector(state, version))
        state.subscribe(self._on_result)
        state.subscribe_job_failure(self._on_job_failure)

    def inc_run(self, job: str, ok: bool) -> None:
        self._runs.labels(job, "ok" if ok else "failed").inc()

    def inc_skipped(self, job: str) -> None:
        self._skipped.labels(job).inc()

    def _on_result(self, result: DatabaseResult) -> None:
        for t in result.targets:
            self.inc_run(result.job, t.ok)

    def _on_job_failure(self, job: str, error: ErrorCategory) -> None:
        self.inc_run(job, False)
