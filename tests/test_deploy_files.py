"""Sanity checks for the shipped deploy examples."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from dotenv import dotenv_values

from db_backup.config import ConfigError, load_config
from tests.auth_helpers import TEST_HASH

DEPLOY = Path(__file__).resolve().parent.parent / "deploy"


def _env() -> dict[str, str]:
    env = {k: v for k, v in dotenv_values(DEPLOY / ".env.example").items() if v is not None}
    env["DB_BACKUP_ADMIN_HASH"] = TEST_HASH
    return env


def test_env_example_hash_placeholder_is_rejected() -> None:
    env = _env()
    env["DB_BACKUP_ADMIN_HASH"] = (
        dotenv_values(DEPLOY / ".env.example")["DB_BACKUP_ADMIN_HASH"] or ""
    )
    assert env["DB_BACKUP_ADMIN_HASH"] == "change-me-run-db-backup-hash-password"
    for name in ("config.example.yaml", "config.compose.yaml"):
        with pytest.raises(ConfigError, match="hash-password"):
            load_config(DEPLOY / name, env)


def test_example_config_loads_with_env_example() -> None:
    env = _env()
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
    env = _env()
    assert load_config(DEPLOY / "config.compose.yaml", env).resolved_jobs()


def test_nomad_job_has_admin_hash() -> None:
    text = (DEPLOY / "db-backup.nomad.hcl").read_text()
    assert "password_hash: $${DB_BACKUP_ADMIN_HASH}" in text
    assert "DB_BACKUP_ADMIN_HASH={{ .admin_hash }}" in text
    assert "Only ONE db-backup instance may write a store" in text
    assert "canary" in text


def test_scrape_config_documents_bearer() -> None:
    text = (DEPLOY / "prometheus" / "scrape.yml").read_text()
    assert "authorization:" in text
    assert "credentials_file" in text


def test_scrape_config_honors_labels() -> None:
    # Our series carry a `job` label; without honor_labels Prometheus renames it to
    # `exported_job` and DbBackupMissing's `on(job)` match breaks.
    doc = yaml.safe_load((DEPLOY / "prometheus" / "scrape.yml").read_text())
    [cfg] = doc["scrape_configs"]
    assert cfg["job_name"] == "db-backup"
    assert cfg["honor_labels"] is True
    assert cfg["metrics_path"] == "/metrics"
