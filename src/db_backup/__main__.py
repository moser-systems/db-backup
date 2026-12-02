"""CLI entry point: load config, set up JSON logging, run uvicorn."""

from __future__ import annotations

import getpass
import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any

import uvicorn

from db_backup.app import create_app
from db_backup.auth import hash_password
from db_backup.config import ConfigError, Settings, load_config

_STANDARD_ATTRS = frozenset(
    vars(logging.LogRecord("", 0, "", 0, "", (), None)).keys()
    | {"message", "asctime", "taskName", "color_message"}  # color_message: uvicorn ANSI copy
)


class JsonFormatter(logging.Formatter):
    """One JSON object per line: timestamp, level, logger, message and ``extra`` fields."""

    def format(self, record: logging.LogRecord) -> str:
        out: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key, value in vars(record).items():
            if key not in _STANDARD_ATTRS and not key.startswith("_"):
                out[key] = value
        if record.exc_info:
            out["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str, ensure_ascii=False)


def setup_logging(level: int = logging.INFO) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)


def _hash_password_command() -> None:
    """Read a password from a TTY prompt or stdin, print its hash. Never from argv."""
    if sys.stdin.isatty():
        password = getpass.getpass("Password: ")
        if getpass.getpass("Repeat password: ") != password:
            print("db-backup: passwords do not match", file=sys.stderr)
            sys.exit(2)
    else:
        password = sys.stdin.readline().rstrip("\r\n")
    if not password:
        print("db-backup: password must not be empty", file=sys.stderr)
        sys.exit(2)
    print(hash_password(password))
    sys.exit(0)


def main() -> None:
    if sys.argv[1:] == ["hash-password"]:
        _hash_password_command()
    settings = Settings()
    try:
        cfg = load_config(settings.config)
    except ConfigError as e:
        print(f"db-backup: {e}", file=sys.stderr)
        sys.exit(2)
    setup_logging()
    uvicorn.run(create_app(cfg), host=cfg.server.host, port=cfg.server.port, log_config=None)


if __name__ == "__main__":
    main()
