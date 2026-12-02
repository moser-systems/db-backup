from __future__ import annotations

import copy
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml

from tests.auth_helpers import AUTH

pytest_plugins = ["tests.moto_fixtures"]

MINIMAL_YAML = """
targets:
  local1:
    type: local
    path: /tmp/backups
servers:
  db1:
    type: mariadb
    host: db.example
    user: backup
    password: ${PW}
jobs:
  - name: main
    server: db1
    databases: "*"
    targets: [local1]
""" + yaml.safe_dump({"auth": AUTH})

TWO_SERVERS_YAML = """
targets:
  local1:
    type: local
    path: /tmp/backups
servers:
  a:
    type: mariadb
    host: a.example
    user: u
    password: ${A_PW}
  b:
    type: postgresql
    host: b.example
    user: u
    password: ${B_PW}
jobs:
  - name: ja
    server: a
    databases: "*"
    targets: [local1]
""" + yaml.safe_dump({"auth": AUTH})

Mutation = Callable[[dict[str, Any]], None]


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "config.yaml"
    path.write_text(text)
    return path


def write_mutated(tmp_path: Path, mutation: Mutation) -> Path:
    data = yaml.safe_load(MINIMAL_YAML)
    data = copy.deepcopy(data)
    mutation(data)
    return write(tmp_path, yaml.safe_dump(data))


def unknown_server(d: dict[str, Any]) -> None:
    d["jobs"][0]["server"] = "nope"


def unknown_target(d: dict[str, Any]) -> None:
    d["jobs"][0]["targets"] = ["nope"]


def bad_cron(d: dict[str, Any]) -> None:
    d["jobs"][0]["schedule"] = "not a cron"


def duplicate_job(d: dict[str, Any]) -> None:
    d["jobs"].append(copy.deepcopy(d["jobs"][0]))


def bad_job_name(name: str) -> Mutation:
    def mutate(d: dict[str, Any]) -> None:
        d["jobs"][0]["name"] = name

    return mutate


def keep_last_zero(d: dict[str, Any]) -> None:
    d["jobs"][0]["retention"] = {"keep_last": 0}


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[None]) -> Any:
    """With DB_BACKUP_REQUIRE_INTEGRATION=1 (CI), a skipped integration test is a failure.

    Integration fixtures skip when Docker, an image or a client binary is unavailable, which is
    right on a laptop but would let CI go green without testing anything.
    """
    outcome = yield
    report = outcome.get_result()
    if (
        report.skipped
        and os.environ.get("DB_BACKUP_REQUIRE_INTEGRATION") == "1"
        and item.get_closest_marker("integration") is not None
    ):
        report.outcome = "failed"
        report.longrepr = (
            f"integration test skipped but DB_BACKUP_REQUIRE_INTEGRATION=1: {report.longrepr}"
        )
