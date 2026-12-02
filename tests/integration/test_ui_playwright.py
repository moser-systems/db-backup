"""Browser smoke test of the status UI (skips without playwright/chromium)."""

from __future__ import annotations

import asyncio
import socket
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
import uvicorn

from db_backup.app import create_app
from db_backup.status import ErrorCategory
from tests.auth_helpers import TEST_PASSWORD, TEST_USER
from tests.fakes import FakeDumper
from tests.test_api import make_config
from tests.test_state import result

pytestmark = pytest.mark.integration


@pytest.fixture
def base_url(tmp_path: Path) -> Iterator[str]:
    app = create_app(
        make_config(tmp_path), dumper_factory=lambda s: FakeDumper(), start_background=False
    )
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=lambda: loop.run_until_complete(server.serve()), daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started and time.monotonic() < deadline:
        time.sleep(0.05)
    assert server.started
    # Seed through the running app's own state, on its event loop.
    state = app.state.state

    async def seed() -> None:
        await state.record(result("j", "shop", "nas"))
        await state.record(result("j", "crm", "s3", ok=False, error=ErrorCategory.AUTH_FAILED))

    fut = asyncio.run_coroutine_threadsafe(seed(), loop)
    fut.result(10)
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(10)


def test_overview_filter_and_detail(base_url: str) -> None:
    sync_api = pytest.importorskip("playwright.sync_api")
    with sync_api.sync_playwright() as p:
        try:
            browser = p.chromium.launch()
        except Exception as exc:
            pytest.skip(f"chromium not installed: {exc}")
        try:
            page = browser.new_page()
            page.goto(base_url + "/")
            page.wait_for_url("**/login?next=%2F")
            page.fill("input[name=username]", TEST_USER)
            page.fill("input[name=password]", TEST_PASSWORD)
            page.click("button[type=submit]")
            page.wait_for_url(base_url + "/")
            assert page.locator("tr[data-status]").count() >= 2
            page.click("a[href='/?status=failed']")
            page.wait_for_url("**/?status=failed")
            statuses = page.locator("tr[data-status]").evaluate_all(
                "els => els.map(e => e.dataset.status)"
            )
            assert statuses and set(statuses) == {"failed"}
            page.click("tr[data-status] a[href^='/jobs/']")
            page.wait_for_url("**/jobs/j")
            assert page.locator("tr.history-row").count() >= 1
        finally:
            browser.close()
