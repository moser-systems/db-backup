"""Configuration: YAML loading, ${ENV} interpolation, validation and resolved jobs."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Any, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from croniter import croniter
from dotenv import dotenv_values
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict

from db_backup.auth import check_hash_format, hash_password

DEFAULT_SCHEDULE = "0 2 * * *"
ADMIN_PASSWORD_ENV = "DB_BACKUP_ADMIN_PASSWORD"
JOB_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]*$")
_ENV_RE = re.compile(r"\$\{([A-Z0-9_]+)\}")
_DURATION_RE = re.compile(r"^(\d+)([smhd])$")
_UNITS = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}


class ConfigError(Exception):
    """Raised for any problem loading or validating the configuration."""


def parse_duration(value: object) -> timedelta:
    """Parse ``90s``/``30m``/``2h``/``1d``, int seconds or a timedelta; must be > 0."""
    if isinstance(value, timedelta):
        result = value
    elif isinstance(value, bool):
        raise ValueError(f"invalid duration: {value!r}")
    elif isinstance(value, int):
        result = timedelta(seconds=value)
    elif isinstance(value, str):
        match = _DURATION_RE.match(value.strip())
        if not match:
            raise ValueError(f"invalid duration: {value!r} (use e.g. 90s, 30m, 2h, 1d)")
        result = timedelta(**{_UNITS[match.group(2)]: int(match.group(1))})
    else:
        raise ValueError(f"invalid duration: {value!r}")
    if result <= timedelta(0):
        raise ValueError(f"invalid duration: {value!r} (must be > 0)")
    return result


Duration = Annotated[timedelta, BeforeValidator(parse_duration)]


def _check_schedule(value: str) -> str:
    if not croniter.is_valid(value):
        raise ValueError(f"invalid schedule: {value!r}")
    return value


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


_LISTEN_RE = re.compile(r"^(?:\[(?P<v6>[^\[\]]+)\]|(?P<host>[^:\[\]]+)):(?P<port>\d{1,5})$")


def parse_listen(value: str) -> tuple[str, int]:
    """Split ``host:port`` / ``[ipv6]:port`` into (host, port); port must be 1-65535."""
    match = _LISTEN_RE.match(value)
    if not match:
        raise ValueError(f"invalid listen address: {value!r} (use host:port or [ipv6]:port)")
    port = int(match.group("port"))
    if not 1 <= port <= 65535:
        raise ValueError(f"invalid listen port: {value!r} (must be 1-65535)")
    return match.group("v6") or match.group("host"), port


class ServerSettings(_Model):
    listen: str = "0.0.0.0:8080"  # listen on all interfaces by design
    max_concurrent_jobs: int = Field(default=2, ge=1)
    cache_path: Path = Path("/var/cache/db-backup/state.sqlite")
    reconcile_interval: Duration = timedelta(hours=24)
    history_keep: int = Field(default=50, ge=1)
    timezone: str = "UTC"

    @field_validator("listen")
    @classmethod
    def _listen(cls, v: str) -> str:
        parse_listen(v)
        return v

    @property
    def host(self) -> str:
        return parse_listen(self.listen)[0]

    @property
    def port(self) -> int:
        return parse_listen(self.listen)[1]

    @field_validator("timezone")
    @classmethod
    def _tz(cls, v: str) -> str:
        try:
            ZoneInfo(v)
        except (ZoneInfoNotFoundError, ValueError, OSError) as exc:
            raise ValueError(f"invalid timezone: {v!r}") from exc
        return v


class AuthSettings(_Model):
    username: str = Field(default="admin", min_length=1)
    password_hash: SecretStr
    api_token: SecretStr | None = None
    metrics_token: SecretStr | None = None
    session_ttl: Duration = timedelta(hours=12)

    @field_validator("password_hash")
    @classmethod
    def _hash(cls, v: SecretStr) -> SecretStr:
        check_hash_format(v.get_secret_value())
        return v

    @field_validator("api_token", "metrics_token")
    @classmethod
    def _token(cls, v: SecretStr | None) -> SecretStr | None:
        if v is not None and len(v.get_secret_value()) < 16:
            raise ValueError("token must be at least 16 characters")
        return v


class Retention(_Model):
    keep_last: int = Field(ge=1)


class Defaults(_Model):
    schedule: str = DEFAULT_SCHEDULE
    retention: Retention = Retention(keep_last=7)
    compression: Literal["zstd", "gzip", "none"] = "zstd"
    timeout: Duration = timedelta(hours=2)

    @field_validator("schedule")
    @classmethod
    def _schedule(cls, v: str) -> str:
        return _check_schedule(v)


class S3Target(_Model):
    type: Literal["s3"]
    endpoint: str
    bucket: str
    prefix: str = ""
    region: str = "us-east-1"
    access_key: SecretStr
    secret_key: SecretStr


class LocalTarget(_Model):
    type: Literal["local"]
    path: Path


class FtpTarget(_Model):
    type: Literal["ftp"]
    host: str
    port: int = 21
    tls: bool = False
    path: str = "/"
    user: str
    password: SecretStr


TargetConfig = Annotated[S3Target | LocalTarget | FtpTarget, Field(discriminator="type")]


class DbServer(_Model):
    type: Literal["mariadb", "postgresql"]
    host: str
    port: int | None = None
    user: str
    password: SecretStr


class JobConfig(_Model):
    name: str
    server: str
    databases: Literal["*"] | Annotated[list[str], Field(min_length=1)]
    exclude: list[str] = Field(default_factory=list)
    schedule: str | None = None
    targets: list[str] = Field(min_length=1)
    retention: Retention | None = None
    compression: Literal["zstd", "gzip", "none"] | None = None
    timeout: Duration | None = None

    @field_validator("name")
    @classmethod
    def _name(cls, v: str) -> str:
        if not JOB_NAME_RE.match(v):
            raise ValueError(f"invalid job name: {v!r} (must match {JOB_NAME_RE.pattern})")
        return v

    @field_validator("schedule")
    @classmethod
    def _schedule(cls, v: str | None) -> str | None:
        return None if v is None else _check_schedule(v)


@dataclass(frozen=True)
class Job:
    name: str
    server_name: str
    server: DbServer
    databases: Literal["*"] | tuple[str, ...]
    exclude: tuple[str, ...]
    schedule: str
    targets: tuple[str, ...]
    retention: Retention
    compression: str
    timeout: timedelta


class AppConfig(_Model):
    server: ServerSettings = Field(default_factory=ServerSettings)
    auth: AuthSettings
    defaults: Defaults = Field(default_factory=Defaults)
    targets: dict[str, TargetConfig] = Field(default_factory=dict)
    servers: dict[str, DbServer] = Field(default_factory=dict)
    jobs: list[JobConfig] = Field(default_factory=list)

    @model_validator(mode="after")
    def _cross_check(self) -> AppConfig:
        seen: set[str] = set()
        for job in self.jobs:
            if job.name in seen:
                raise ValueError(f"duplicate job name: {job.name!r}")
            seen.add(job.name)
            if job.server not in self.servers:
                raise ValueError(f"job {job.name!r}: unknown server {job.server!r}")
            for target in job.targets:
                if target not in self.targets:
                    raise ValueError(f"job {job.name!r}: unknown target {target!r}")
        return self

    def resolved_jobs(self) -> list[Job]:
        d = self.defaults
        return [
            Job(
                name=j.name,
                server_name=j.server,
                server=self.servers[j.server],
                databases=j.databases if j.databases == "*" else tuple(j.databases),
                exclude=tuple(j.exclude),
                schedule=j.schedule or d.schedule,
                targets=tuple(j.targets),
                retention=j.retention or d.retention,
                compression=j.compression or d.compression,
                timeout=j.timeout if j.timeout is not None else d.timeout,
            )
            for j in self.jobs
        ]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="DB_BACKUP_", env_file=".env", extra="ignore")

    config: Path = Path("/etc/db-backup/config.yaml")


def _interpolate(node: Any, env: Mapping[str, str], missing: list[str]) -> Any:
    if isinstance(node, str):

        def repl(m: re.Match[str]) -> str:
            name = m.group(1)
            if name not in env:
                if name not in missing:
                    missing.append(name)
                return m.group(0)
            return env[name]

        return _ENV_RE.sub(repl, node)
    if isinstance(node, list):
        return [_interpolate(x, env, missing) for x in node]
    if isinstance(node, dict):
        return {k: _interpolate(v, env, missing) for k, v in node.items()}
    return node


def _format_errors(exc: ValidationError) -> str:
    lines = []
    for err in exc.errors():
        loc = ".".join(str(p) for p in err["loc"])
        msg = err["msg"].removeprefix("Value error, ")
        lines.append(f"{loc}: {msg}" if loc else msg)
    return "invalid configuration:\n" + "\n".join(lines)


def _apply_admin_password(data: dict[str, Any], env: Mapping[str, str]) -> None:
    """Exactly one of ``DB_BACKUP_ADMIN_PASSWORD`` (hashed here) or ``auth.password_hash``."""
    auth = data.get("auth")
    if auth is None:
        auth = {}
    if not isinstance(auth, dict):
        return  # let validation report the wrong type
    password = env.get(ADMIN_PASSWORD_ENV)
    has_hash = auth.get("password_hash") is not None
    if password is not None:
        if has_hash:
            raise ConfigError(f"set either {ADMIN_PASSWORD_ENV} or auth.password_hash, not both")
        if not password:
            raise ConfigError(f"{ADMIN_PASSWORD_ENV} must not be empty")
        data["auth"] = {**auth, "password_hash": hash_password(password)}
    elif not has_hash:
        raise ConfigError(
            f"admin password missing: set {ADMIN_PASSWORD_ENV} or auth.password_hash"
            " (generate one with: db-backup hash-password)"
        )


def load_config(path: Path, env: Mapping[str, str] | None = None) -> AppConfig:
    if env is None:
        env = {**{k: v for k, v in dotenv_values(".env").items() if v is not None}, **os.environ}
    try:
        raw = yaml.safe_load(Path(path).read_text())
    except OSError as exc:
        raise ConfigError(f"cannot read config {path}: {exc.strerror}") from exc
    except yaml.YAMLError as exc:
        raise ConfigError(f"invalid YAML in {path}: {exc}") from exc
    if raw is None:
        raw = {}
    if not isinstance(raw, dict):
        raise ConfigError("config root must be a mapping")
    missing: list[str] = []
    data = _interpolate(raw, env, missing)
    if missing:
        raise ConfigError("missing environment variables: " + ", ".join(missing))
    _apply_admin_password(data, env)
    try:
        return AppConfig.model_validate(data)
    except ValidationError as exc:
        raise ConfigError(_format_errors(exc)) from exc
