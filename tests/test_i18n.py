from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from db_backup.i18n import DEFAULT_LANG, LANGS, MESSAGES, Translator, negotiate

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def test_catalogs_have_identical_keys() -> None:
    assert LANGS == ("en", "de")
    assert DEFAULT_LANG == "en"
    assert set(MESSAGES["en"]) == set(MESSAGES["de"])


@pytest.mark.parametrize(
    "query, cookie, accept, expected",
    [
        (None, None, None, "en"),
        ("de", None, None, "de"),
        ("de", "en", "en", "de"),  # explicit choice wins
        ("xx", "de", None, "de"),  # unsupported query ignored
        (None, "de", "en", "de"),  # remembered choice beats the browser
        (None, "xx", "de", "de"),
        (None, None, "de-CH,de;q=0.9,en;q=0.8", "de"),
        (None, None, "fr-FR,de;q=0.5,en;q=0.7", "en"),  # q-values respected
        (None, None, "fr, it", "en"),
        (None, None, "*", "en"),
        (None, None, "de;q=0,en", "en"),  # q=0 means "not acceptable"
        (None, None, ";;garbage,,de;q=abc", "de"),  # malformed q -> 1.0
    ],
)
def test_negotiate(query, cookie, accept, expected) -> None:
    assert negotiate(query=query, cookie=cookie, accept_language=accept) == expected


def test_relative_english_and_german() -> None:
    en, de = Translator("en"), Translator("de")
    assert en.relative(NOW - timedelta(hours=2), NOW) == "2 h ago"
    assert en.relative(NOW + timedelta(hours=4), NOW) == "in 4 h"
    assert en.relative(None, NOW) == "never"
    assert de.relative(NOW - timedelta(hours=2), NOW) == "vor 2 h"
    assert de.relative(NOW - timedelta(minutes=5), NOW) == "vor 5 min"
    assert de.relative(NOW - timedelta(days=3), NOW) == "vor 3 d"
    assert de.relative(NOW + timedelta(hours=4), NOW) == "in 4 h"
    assert de.relative(None, NOW) == "nie"


def test_translate_and_format() -> None:
    assert Translator("en").t("status.failed") == "Failed"
    assert Translator("de").t("status.failed") == "Fehler"
    assert Translator("de").t("job.keep_last", n=7) == "letzte 7"
    assert Translator("en").t("job.keep_last", n=7) == "last 7"
    # Unknown keys fall back to the key itself instead of crashing a page render.
    assert Translator("de").t("no.such.key") == "no.such.key"


def test_local_datetime_format() -> None:
    from zoneinfo import ZoneInfo

    tz = ZoneInfo("Europe/Zurich")
    assert Translator("de").local(NOW, tz) == "01.12.2026 13:00:00 CET"
    assert Translator("en").local(NOW, tz) == "2026-12-01 13:00:00 CET"
    assert Translator("en").local(None, tz) == ""
