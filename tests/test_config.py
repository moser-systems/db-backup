from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from db_backup.auth import verify_password
from db_backup.config import ConfigError, Settings, load_config, parse_duration
from tests.auth_helpers import API_TOKEN, METRICS_TOKEN, TEST_HASH
from tests.conftest import (
    MINIMAL_YAML,
    TWO_SERVERS_YAML,
    Mutation,
    bad_cron,
    bad_job_name,
    duplicate_job,
    keep_last_zero,
    unknown_server,
    unknown_target,
    write,
    write_mutated,
)


def test_interpolates_env_and_applies_defaults(tmp_path: Path) -> None:
    cfg = load_config(write(tmp_path, MINIMAL_YAML), env={"PW": "s3cr$t:#'x"})
    job = cfg.resolved_jobs()[0]
    assert job.server.password.get_secret_value() == "s3cr$t:#'x"
    assert job.schedule == "0 2 * * *" and job.compression == "zstd"
    assert job.timeout == timedelta(hours=2) and job.retention.keep_last == 7
    assert job.server_name == "db1" and job.databases == "*" and job.targets == ("local1",)
    assert cfg.server.listen == "0.0.0.0:8080"
    assert cfg.server.host == "0.0.0.0" and cfg.server.port == 8080
    assert cfg.server.reconcile_interval == timedelta(hours=24)


def test_env_value_with_yaml_syntax_not_reparsed(tmp_path: Path) -> None:
    cfg = load_config(write(tmp_path, MINIMAL_YAML), env={"PW": "{a: b}\n- x"})
    assert cfg.servers["db1"].password.get_secret_value() == "{a: b}\n- x"


def test_missing_env_vars_listed_together(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match=r"A_PW.*B_PW"):
        load_config(write(tmp_path, TWO_SERVERS_YAML), env={})


@pytest.mark.parametrize(
    ("mutation", "msg"),
    [
        (unknown_server, "unknown server"),
        (unknown_target, "unknown target"),
        (bad_cron, "invalid schedule"),
        (duplicate_job, "duplicate job"),
        (bad_job_name("Prod/All"), "invalid job name"),
        (keep_last_zero, "keep_last"),
    ],
)
def test_validation_errors(tmp_path: Path, mutation, msg: str) -> None:  # type: ignore[no-untyped-def]
    path = write_mutated(tmp_path, mutation)
    with pytest.raises(ConfigError, match=msg):
        load_config(path, env={"PW": "x"})


def test_job_overrides_and_invalid_timezone(tmp_path: Path) -> None:
    text = MINIMAL_YAML.replace(
        'databases: "*"', "databases: [a]\n    timeout: 30m\n    compression: gzip"
    )
    job = load_config(write(tmp_path, text), env={"PW": "x"}).resolved_jobs()[0]
    assert job.timeout == timedelta(minutes=30) and job.compression == "gzip"
    assert job.databases == ("a",)
    with pytest.raises(ConfigError, match="timezone"):
        text = "server:\n  timezone: Mars/Base\n" + MINIMAL_YAML
        load_config(write(tmp_path, text), env={"PW": "x"})


def test_unknown_key_rejected(tmp_path: Path) -> None:
    with pytest.raises(ConfigError):
        load_config(write(tmp_path, MINIMAL_YAML + "bogus: 1\n"), env={"PW": "x"})


def test_parse_duration() -> None:
    assert parse_duration("90s") == timedelta(seconds=90)
    assert parse_duration("30m") == timedelta(minutes=30)
    assert parse_duration("24h") == timedelta(hours=24)
    assert parse_duration("1d") == timedelta(days=1)
    assert parse_duration(60) == timedelta(seconds=60)
    with pytest.raises(ValueError):
        parse_duration("2 hours")


def test_settings_default_path(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DB_BACKUP_CONFIG", raising=False)
    assert Settings(_env_file=None).config == Path("/etc/db-backup/config.yaml")
    monkeypatch.setenv("DB_BACKUP_CONFIG", "/x/c.yaml")
    assert Settings(_env_file=None).config == Path("/x/c.yaml")


@pytest.mark.parametrize("bad", ["1.5", "[1, 2]", "{a: 1}", "true"])
def test_non_str_int_duration_is_config_error(tmp_path: Path, bad: str) -> None:
    text = MINIMAL_YAML.replace('databases: "*"', f'databases: "*"\n    timeout: {bad}')
    with pytest.raises(ConfigError, match="invalid duration"):
        load_config(write(tmp_path, text), env={"PW": "x"})


def listen_yaml(listen: str) -> str:
    return f'server:\n  listen: "{listen}"\n' + MINIMAL_YAML


@pytest.mark.parametrize(
    ("listen", "host", "port"),
    [("0.0.0.0:8080", "0.0.0.0", 8080), ("[::]:9000", "::", 9000), ("localhost:1", "localhost", 1)],
)
def test_listen_valid(tmp_path: Path, listen: str, host: str, port: int) -> None:
    cfg = load_config(write(tmp_path, listen_yaml(listen)), env={"PW": "x"})
    assert (cfg.server.listen, cfg.server.host, cfg.server.port) == (listen, host, port)


@pytest.mark.parametrize(
    "listen",
    ["8080", "host:0", "host:abc", "host:65536", ":8080", "[]:8080", "[::1]8080", "::1:80"],
)
def test_listen_invalid(tmp_path: Path, listen: str) -> None:
    with pytest.raises(ConfigError, match="server.listen"):
        load_config(write(tmp_path, listen_yaml(listen)), env={"PW": "x"})


def test_host_port_keys_rejected(tmp_path: Path) -> None:
    text = "server:\n  host: 0.0.0.0\n  port: 8080\n" + MINIMAL_YAML
    with pytest.raises(ConfigError, match="server.host"):
        load_config(write(tmp_path, text), env={"PW": "x"})


@pytest.mark.parametrize("bad", ["0", "0s", "-5", "0h", "-1"])
def test_zero_or_negative_job_timeout_rejected(tmp_path: Path, bad: str) -> None:
    text = MINIMAL_YAML.replace('databases: "*"', f'databases: "*"\n    timeout: {bad}')
    with pytest.raises(ConfigError, match="must be > 0"):
        load_config(write(tmp_path, text), env={"PW": "x"})


@pytest.mark.parametrize("bad", ["0s", "0", "-60"])
def test_zero_reconcile_interval_and_default_timeout_rejected(tmp_path: Path, bad: str) -> None:
    for text in (
        f"server:\n  reconcile_interval: {bad}\n" + MINIMAL_YAML,
        f"defaults:\n  timeout: {bad}\n" + MINIMAL_YAML,
    ):
        with pytest.raises(ConfigError, match="must be > 0"):
            load_config(write(tmp_path, text), env={"PW": "x"})


def test_parse_duration_rejects_non_positive() -> None:
    for bad in (0, -1, "0s", timedelta(0), timedelta(seconds=-1)):
        with pytest.raises(ValueError, match="must be > 0"):
            parse_duration(bad)


def test_empty_explicit_database_list_rejected(tmp_path: Path) -> None:
    text = MINIMAL_YAML.replace('databases: "*"', "databases: []")
    with pytest.raises(ConfigError, match="databases"):
        load_config(write(tmp_path, text), env={"PW": "x"})


def _auth(**changes: object) -> Mutation:
    def mutate(d: dict[str, Any]) -> None:
        d["auth"].update(changes)

    return mutate


def _drop_auth(d: dict[str, Any]) -> None:
    del d["auth"]


def _env() -> dict[str, str]:
    return {"PW": "x"}


def test_auth_required(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="auth"):
        load_config(write_mutated(tmp_path, _drop_auth), env=_env())


def test_auth_invalid_hash(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="hash-password"):
        load_config(write_mutated(tmp_path, _auth(password_hash="change-me")), env=_env())


def test_auth_short_token_rejected(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="api_token"):
        load_config(write_mutated(tmp_path, _auth(api_token="short")), env=_env())
    with pytest.raises(ConfigError, match="metrics_token"):
        load_config(write_mutated(tmp_path, _auth(metrics_token="short")), env=_env())


def test_auth_defaults(tmp_path: Path) -> None:
    def mutate(d: dict[str, Any]) -> None:
        d["auth"] = {"password_hash": TEST_HASH}

    cfg = load_config(write_mutated(tmp_path, mutate), env=_env())
    assert cfg.auth.username == "admin"
    assert cfg.auth.session_ttl == timedelta(hours=12)
    assert cfg.auth.api_token is None and cfg.auth.metrics_token is None


def test_auth_secrets_not_in_repr(tmp_path: Path) -> None:
    cfg = load_config(write(tmp_path, MINIMAL_YAML), env=_env())
    assert cfg.auth.api_token is not None
    assert cfg.auth.api_token.get_secret_value() == API_TOKEN
    shown = repr(cfg) + str(cfg)
    for secret in (TEST_HASH, API_TOKEN, METRICS_TOKEN):
        assert secret not in shown


def _drop_hash(d: dict[str, Any]) -> None:
    del d["auth"]["password_hash"]


def test_admin_password_env_without_auth_section(tmp_path: Path) -> None:
    env = _env() | {"DB_BACKUP_ADMIN_PASSWORD": "s3cret-pw"}
    cfg = load_config(write_mutated(tmp_path, _drop_auth), env=env)
    assert cfg.auth.username == "admin"
    assert verify_password("s3cret-pw", cfg.auth.password_hash.get_secret_value())
    assert "s3cret-pw" not in repr(cfg) + str(cfg)


def test_admin_password_env_with_auth_section_without_hash(tmp_path: Path) -> None:
    env = _env() | {"DB_BACKUP_ADMIN_PASSWORD": "s3cret-pw"}
    cfg = load_config(write_mutated(tmp_path, _drop_hash), env=env)
    assert verify_password("s3cret-pw", cfg.auth.password_hash.get_secret_value())
    assert cfg.auth.api_token is not None  # rest of the auth section is kept


def test_admin_password_env_and_hash_is_error(tmp_path: Path) -> None:
    env = _env() | {"DB_BACKUP_ADMIN_PASSWORD": "s3cret-pw"}
    with pytest.raises(ConfigError, match="DB_BACKUP_ADMIN_PASSWORD.*auth.password_hash"):
        load_config(write(tmp_path, MINIMAL_YAML), env=env)


def test_admin_password_env_empty_is_error(tmp_path: Path) -> None:
    env = _env() | {"DB_BACKUP_ADMIN_PASSWORD": ""}
    with pytest.raises(ConfigError, match="DB_BACKUP_ADMIN_PASSWORD"):
        load_config(write_mutated(tmp_path, _drop_auth), env=env)


@pytest.mark.parametrize("mutation", [_drop_auth, _drop_hash])
def test_no_password_at_all_names_both_options(tmp_path: Path, mutation: Mutation) -> None:
    with pytest.raises(ConfigError, match="DB_BACKUP_ADMIN_PASSWORD.*auth.password_hash"):
        load_config(write_mutated(tmp_path, mutation), env=_env())


def test_admin_password_env_with_empty_auth_key(tmp_path: Path) -> None:
    def mutate(d: dict[str, Any]) -> None:
        d["auth"] = None

    env = _env() | {"DB_BACKUP_ADMIN_PASSWORD": "s3cret-pw"}
    cfg = load_config(write_mutated(tmp_path, mutate), env=env)
    assert verify_password("s3cret-pw", cfg.auth.password_hash.get_secret_value())
