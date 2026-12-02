"""Shared admin credentials for tests."""

from __future__ import annotations

import httpx

from db_backup.auth import hash_password

TEST_USER = "admin"
TEST_PASSWORD = "correct horse battery staple"
TEST_HASH = hash_password(TEST_PASSWORD)  # computed once; scrypt is deliberately slow
API_TOKEN = "api-token-0123456789abcdef"
METRICS_TOKEN = "metrics-token-0123456789"

AUTH: dict[str, str] = {
    "username": TEST_USER,
    "password_hash": TEST_HASH,
    "api_token": API_TOKEN,
    "metrics_token": METRICS_TOKEN,
}


async def login(client: httpx.AsyncClient) -> None:
    """Log in through the real form; the client keeps the session cookie."""
    r = await client.post("/login", data={"username": TEST_USER, "password": TEST_PASSWORD})
    assert r.status_code == 303, r.status_code
