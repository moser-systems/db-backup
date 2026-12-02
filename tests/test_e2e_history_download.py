"""End to end: run -> history.json on every target -> cache loss -> rebuild -> download."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx

from db_backup.app import create_app, make_job_runner
from db_backup.config import AppConfig, S3Target
from db_backup.history_store import history_key, parse_history
from db_backup.storage import read_bytes
from db_backup.storage.base import Storage
from db_backup.storage.local import LocalStorage
from db_backup.storage.s3 import S3Storage
from tests.auth_helpers import API_TOKEN, AUTH, login
from tests.fakes import FakeDumper

PAYLOAD = b"-- dump\nCREATE TABLE t (id int);\n\x00\xff" * 50
SCRIPT = f"import sys; sys.stdout.buffer.write({PAYLOAD!r})"
TARGETS = ("nas", "s3")


def make_cfg(tmp_path: Path, s3: S3Target) -> AppConfig:
    return AppConfig.model_validate(
        {
            "auth": AUTH,
            "server": {"cache_path": str(tmp_path / "cache" / "state.sqlite")},
            "targets": {
                "nas": {"type": "local", "path": str(tmp_path / "nas")},
                "s3": s3.model_dump(mode="json")
                | {
                    "access_key": "test",
                    "secret_key": "test",
                },
            },
            "servers": {"db1": {"type": "mariadb", "host": "h", "user": "u", "password": "p"}},
            "jobs": [
                {
                    "name": "j",
                    "server": "db1",
                    "databases": ["shop"],
                    "targets": list(TARGETS),
                    "compression": "none",
                }
            ],
        }
    )


async def wait_rebuilt(app: Any) -> None:
    async with asyncio.timeout(10):
        while app.state.state.rebuilding:
            await asyncio.sleep(0.02)


async def test_history_survives_cache_loss_and_download(
    tmp_path: Path,
    cfg_factory: Callable[[str], S3Target],
) -> None:
    s3_cfg = cfg_factory("e2e")
    cfg = make_cfg(tmp_path, s3_cfg)
    s3 = S3Storage("s3", cfg.targets["s3"])  # type: ignore[arg-type]
    storages: dict[str, Storage] = {"nas": LocalStorage("nas", tmp_path / "nas"), "s3": s3}
    key = history_key("j", "shop")

    def dumper(_: Any) -> FakeDumper:
        return FakeDumper(SCRIPT)

    try:
        app = create_app(cfg, storages=storages, dumper_factory=dumper, start_background=True)
        async with app.router.lifespan_context(app):
            await wait_rebuilt(app)
            run = make_job_runner(dumper, storages, app.state.state, app.state.cache, 50)
            await run(cfg.resolved_jobs()[0])
        for name in TARGETS:
            runs, skipped = parse_history(await read_bytes(storages[name], key))
            assert (len(runs), skipped) == (1, 0), name

        (tmp_path / "cache" / "state.sqlite").unlink()

        app2 = create_app(cfg, storages=storages, dumper_factory=dumper, start_background=True)
        async with app2.router.lifespan_context(app2):
            await wait_rebuilt(app2)
            transport = httpx.ASGITransport(app=app2)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
                r = await c.get("/api/v1/jobs/j", headers={"Authorization": f"Bearer {API_TOKEN}"})
                assert r.status_code == 200, r.text
                history = r.json()["history"]
                assert sorted(h["target"] for h in history) == sorted(TARGETS), history
                assert all(h["ok"] for h in history), history

                await login(c)
                for name in TARGETS:
                    objs = [
                        o for o in await storages[name].list("j/shop/") if "history" not in o.key
                    ]
                    assert len(objs) == 1
                    fn = objs[0].key.rsplit("/", 1)[1]
                    d = await c.get(f"/jobs/j/backups/{name}/shop/{fn}")
                    assert d.status_code == 200, (name, d.status_code)
                    assert d.content == PAYLOAD, name
    finally:
        for s in storages.values():
            await s.close()
