"""Shared admin credentials for tests."""

from __future__ import annotations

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
