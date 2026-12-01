"""Sanity checks for the shipped deploy examples."""

from __future__ import annotations

from pathlib import Path

import yaml
from dotenv import dotenv_values

from db_backup.config import load_config

DEPLOY = Path(__file__).resolve().parent.parent / "deploy"


def test_example_config_loads_with_env_example() -> None:
    env = {k: v for k, v in dotenv_values(DEPLOY / ".env.example").items() if v is not None}
    cfg = load_config(DEPLOY / "config.example.yaml", env)
    assert cfg.jobs
    assert cfg.resolved_jobs()


def test_alerts_yaml_has_the_three_alerts() -> None:
    doc = yaml.safe_load((DEPLOY / "prometheus" / "alerts.yml").read_text())
    rules = {r["alert"]: r for g in doc["groups"] for r in g["rules"]}
    assert {"DbBackupMissing", "DbBackupFailed", "DbBackupDown"} <= set(rules)
    assert "dbbackup_expected_interval_seconds" in rules["DbBackupMissing"]["expr"]
    assert rules["DbBackupFailed"]["expr"].strip() == "dbbackup_last_status == 0"
    assert 'up{job="db-backup"} == 0' in rules["DbBackupDown"]["expr"]


def test_deploy_files_exist() -> None:
    for name in ("Dockerfile", "docker-compose.yml", "db-backup.nomad.hcl"):
        assert (DEPLOY / name).is_file()
    assert (DEPLOY.parent / "README.md").is_file()


def test_compose_config_loads() -> None:
    env = {k: v for k, v in dotenv_values(DEPLOY / ".env.example").items() if v is not None}
    assert load_config(DEPLOY / "config.compose.yaml", env).resolved_jobs()


def test_scrape_config_honors_labels() -> None:
    # Our series carry a `job` label; without honor_labels Prometheus renames it to
    # `exported_job` and DbBackupMissing's `on(job)` match breaks.
    doc = yaml.safe_load((DEPLOY / "prometheus" / "scrape.yml").read_text())
    [cfg] = doc["scrape_configs"]
    assert cfg["job_name"] == "db-backup"
    assert cfg["honor_labels"] is True
    assert cfg["metrics_path"] == "/metrics"
