from __future__ import annotations

import copy
from collections.abc import Callable
from pathlib import Path
from typing import Any

import yaml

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
"""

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
"""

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
