"""UI translations (English, German) and language negotiation.

The language is chosen from, in order: ``?lang=`` query parameter, the ``lang`` cookie
(remembered choice), the browser's ``Accept-Language`` header, then English.
"""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

LANGS = ("en", "de")
DEFAULT_LANG = "en"
COOKIE = "lang"

MESSAGES: dict[str, dict[str, str]] = {
    "en": {
        "app.title": "DB Backups",
        "app.as_of": "As of",
        "app.language": "Language",
        "nav.overview": "Overview",
        "nav.api": "API",
        "nav.metrics": "Metrics",
        "nav.toggle": "Toggle navigation",
        "nav.user": "Account",
        "nav.logout": "Log out",
        "nav.import_history": "Load history from store",
        "login.title": "Sign in",
        "login.username": "Username",
        "login.password": "Password",
        "login.submit": "Sign in",
        "login.invalid": "Invalid username or password.",
        "login.throttled": "Too many failed attempts. Try again later.",
        "theme.label": "Theme",
        "theme.system": "System",
        "theme.light": "Light",
        "theme.dark": "Dark",
        "status.ok": "OK",
        "status.overdue": "Overdue",
        "status.failed": "Failed",
        "status.unknown": "Unknown",
        "index.rebuilding": "Determining status …",
        "index.import_running": "History import running …",
        "index.import_started": "History import started.",
        "index.import_already": "A history import is already running.",
        "common.close": "Close",
        "index.last_import": "Last history import",
        "index.backups": "Backups",
        "index.filter": "Filter",
        "index.reset_filter": "Reset filter",
        "table.job": "Job",
        "table.database": "Database",
        "table.target": "Target",
        "table.last_success": "Last success",
        "table.status": "Status",
        "table.size": "Size",
        "table.next_run": "Next run",
        "table.empty": "No entries.",
        "job.running": "Running",
        "job.run_now": "Run backup now",
        "job.run_started": "Backup run started.",
        "job.run_running": "A run of this job is already running.",
        "job.run_unavailable": "The run could not be started (scheduler not running).",
        "job.schedule": "Schedule",
        "job.next_run": "Next run",
        "job.server": "Server",
        "job.databases": "Databases",
        "job.all": "all",
        "job.targets": "Targets",
        "job.retention": "Retention",
        "job.keep_last": "last {n}",
        "job.compression": "Compression",
        "job.status": "Status",
        "job.history": "History",
        "history.start": "Start",
        "history.duration": "Duration",
        "history.result": "Result",
        "history.empty": "No runs yet.",
        "backups.title": "Backups",
        "backups.link": "Backups",
        "backups.empty": "No backups stored.",
        "backups.unreachable": "Target unreachable: {targets}",
        "backups.download": "Download",
        "backups.time": "Time",
        "backups.file": "File",
        "backups.page_info": "Databases {first}–{last} of {total}",
        "pagination.prev": "Previous",
        "pagination.next": "Next",
        "notfound.title": "Not found",
        "notfound.job": "Job not found",
        "notfound.back": "Back to overview",
        "time.never": "never",
        "time.ago": "{t} ago",
        "time.in": "in {t}",
    },
    "de": {
        "app.title": "DB Backups",
        "app.as_of": "Stand",
        "app.language": "Sprache",
        "nav.overview": "Übersicht",
        "nav.api": "API",
        "nav.metrics": "Metriken",
        "nav.toggle": "Navigation umschalten",
        "nav.user": "Konto",
        "nav.logout": "Abmelden",
        "nav.import_history": "Historie aus Speicher laden",
        "login.title": "Anmelden",
        "login.username": "Benutzername",
        "login.password": "Passwort",
        "login.submit": "Anmelden",
        "login.invalid": "Benutzername oder Passwort ungültig.",
        "login.throttled": "Zu viele fehlgeschlagene Versuche. Bitte später erneut versuchen.",
        "theme.label": "Darstellung",
        "theme.system": "System",
        "theme.light": "Hell",
        "theme.dark": "Dunkel",
        "status.ok": "OK",
        "status.overdue": "Überfällig",
        "status.failed": "Fehler",
        "status.unknown": "Unbekannt",
        "index.rebuilding": "Status wird ermittelt …",
        "index.import_running": "Historie-Import läuft …",
        "index.import_started": "Historie-Import gestartet.",
        "index.import_already": "Ein Historie-Import läuft bereits.",
        "common.close": "Schliessen",
        "index.last_import": "Letzter Historie-Import",
        "index.backups": "Backups",
        "index.filter": "Filter",
        "index.reset_filter": "Filter zurücksetzen",
        "table.job": "Job",
        "table.database": "Datenbank",
        "table.target": "Ziel",
        "table.last_success": "Letzter Erfolg",
        "table.status": "Status",
        "table.size": "Grösse",
        "table.next_run": "Nächster Lauf",
        "table.empty": "Keine Einträge.",
        "job.running": "Läuft",
        "job.run_now": "Backup jetzt starten",
        "job.run_started": "Backup-Lauf gestartet.",
        "job.run_running": "Ein Lauf dieses Jobs läuft bereits.",
        "job.run_unavailable": "Der Lauf konnte nicht gestartet werden (Scheduler läuft nicht).",
        "job.schedule": "Zeitplan",
        "job.next_run": "Nächster Lauf",
        "job.server": "Server",
        "job.databases": "Datenbanken",
        "job.all": "alle",
        "job.targets": "Ziele",
        "job.retention": "Aufbewahrung",
        "job.keep_last": "letzte {n}",
        "job.compression": "Kompression",
        "job.status": "Status",
        "job.history": "Historie",
        "history.start": "Start",
        "history.duration": "Dauer",
        "history.result": "Ergebnis",
        "history.empty": "Noch keine Läufe.",
        "backups.title": "Backups",
        "backups.link": "Backups",
        "backups.empty": "Keine Backups gespeichert.",
        "backups.unreachable": "Ziel nicht erreichbar: {targets}",
        "backups.download": "Herunterladen",
        "backups.time": "Zeit",
        "backups.file": "Datei",
        "backups.page_info": "Datenbanken {first}–{last} von {total}",
        "pagination.prev": "Zurück",
        "pagination.next": "Weiter",
        "notfound.title": "Nicht gefunden",
        "notfound.job": "Job nicht gefunden",
        "notfound.back": "Zur Übersicht",
        "time.never": "nie",
        "time.ago": "vor {t}",
        "time.in": "in {t}",
    },
}

_DATETIME_FORMAT = {"en": "%Y-%m-%d %H:%M:%S %Z", "de": "%d.%m.%Y %H:%M:%S %Z"}


def _parse_accept_language(header: str) -> list[str]:
    """Primary language tags ordered by q-value (q=0 dropped, malformed q treated as 1)."""
    ranked: list[tuple[float, int, str]] = []
    for index, part in enumerate(header.split(",")):
        tag, *params = (p.strip() for p in part.split(";"))
        if not tag:
            continue
        q = 1.0
        for param in params:
            if param.startswith("q="):
                try:
                    q = float(param[2:])
                except ValueError:
                    q = 1.0
        if q > 0:
            ranked.append((-q, index, tag.split("-")[0].lower()))
    return [tag for _, _, tag in sorted(ranked)]


def negotiate(*, query: str | None, cookie: str | None, accept_language: str | None) -> str:
    for candidate in (query, cookie):
        if candidate in LANGS:
            return candidate
    for tag in _parse_accept_language(accept_language or ""):
        if tag in LANGS:
            return tag
    return DEFAULT_LANG


class Translator:
    def __init__(self, lang: str) -> None:
        self.lang = lang if lang in LANGS else DEFAULT_LANG
        self._messages = MESSAGES[self.lang]

    def t(self, key: str, **params: object) -> str:
        text = self._messages.get(key, key)
        return text.format(**params) if params else text

    def relative(self, dt: datetime | None, now: datetime) -> str:
        """Relative time: "2 h ago" / "vor 2 h", "in 4 h", "never" / "nie" for None."""
        if dt is None:
            return self.t("time.never")
        seconds = int((now - dt).total_seconds())
        amount = abs(seconds)
        if amount < 60:
            text = f"{amount} s"
        elif amount < 3600:
            text = f"{amount // 60} min"
        elif amount < 86400:
            text = f"{amount // 3600} h"
        else:
            text = f"{amount // 86400} d"
        return self.t("time.ago" if seconds >= 0 else "time.in", t=text)

    def local(self, dt: datetime | None, tz: ZoneInfo) -> str:
        return "" if dt is None else dt.astimezone(tz).strftime(_DATETIME_FORMAT[self.lang])
