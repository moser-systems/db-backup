# SPEC: Admin-Login, Backup-Download und Lauf-Historie im Store

Erweitert [2026-12-01-db-backup-server-design.md](2026-12-01-db-backup-server-design.md). Wo sich
die beiden widersprechen, gilt dieses Dokument.

## Context / Warum

Zwei Lücken im Betrieb:

1. **Historie geht mit dem Cache verloren.** Der SQLite-Cache darf auf flüchtigem Speicher liegen.
   Fehlt er, baut der Reconciler den *letzten Erfolg* pro Job × DB × Ziel aus dem Storage neu auf,
   aber die Lauf-Historie (`runs`, inkl. Fehlversuche, Dauer) ist weg. Sie soll aus dem Store
   wiederhergestellt werden: automatisch beim Start mit leerem Cache und zusätzlich auf Knopfdruck.
2. **Restore braucht heute direkten Zugriff aufs Ziel** (S3-Client, FTP, Volume). Ein Admin soll
   vergangene Backups über das Web-UI herunterladen können.

Ein Download liefert komplette Datenbank-Dumps aus und der Import-Knopf ist ein schreibender
Endpoint. Beides verträgt sich nicht mit dem bisherigen Prinzip „öffentlich, read-only, kein
Login“. **Das öffentliche Prinzip wird gestrichen**: UI und API stehen künftig hinter einem
Admin-Login.

## Ziele

- Ein Admin-Login schützt UI und API. Standardmässig ist alles gesperrt, explizit offen sind nur
  `/healthz`, `/static/*` und die Login-Seite selbst sowie `/metrics` mit eigenem, optionalem Token.
- Nach jedem Lauf wird pro Job × DB × Ziel ein maschinenlesbares Historie-File in den Store
  geschrieben.
- Startet der Cache leer, wird die Historie aus diesen Files automatisch in den Cache importiert.
  Ein Admin-Knopf löst den Import zusätzlich manuell aus.
- Ein Admin kann jedes im Store liegende Backup eines konfigurierten Jobs über das UI
  herunterladen.

## Non-Goals

- Mehrere Benutzer, Rollen, SSO/OIDC. Es gibt genau einen Admin.
- Persistente Sessions: Nach einem Neustart muss man sich neu einloggen.
- Restore über das UI, Löschen von Backups über das UI.
- ~~Manueller Job-Trigger~~ — überholt: "Backup jetzt starten" auf der Job-Seite (`POST /jobs/{name}/run`)
  startet den ganzen Job über den Scheduler (gleiches Concurrency-Limit, kein Doppelstart).
- Fehler auf Job-Ebene (`discovery_failed`, Setup-Fehler) im Historie-File. Sie treten beim
  nächsten Lauf erneut auf.
- Import von Historie-Files von Jobs oder Zielen, die nicht (mehr) konfiguriert sind.

Die übrigen Non-Goals des Basis-Specs bleiben bestehen, ausser „keine schreibenden Endpoints,
kein Login“.

## Anti-Goals (wäre ein Fehlschlag, auch wenn es „funktioniert“)

- Ein Endpoint, der Dumps, Historie oder Status ohne Login ausliefert, weil er beim Schützen
  vergessen wurde. Deshalb gilt „standardmässig gesperrt“ statt eines Schutzes pro Route.
- Ein Download-Endpoint, über den man beliebige Keys/Pfade im Ziel lesen kann (Path Traversal,
  fremde Objekte, `.partial`).
- Das Schreiben des Historie-Files macht ein erfolgreiches Backup zu einem Fehler oder verzögert
  es unbegrenzt.
- Ein leerer Cache überschreibt eine vorhandene Historie im Store mit einer verkürzten Liste.
- Ein Import erzeugt doppelte Läufe oder überschreibt neuere Live-Daten mit älteren aus dem Store.
- Ein Import oder Download sorgt für Falsch-Alarme oder ein falsches „OK“ in den Metriken.
- Passwort, Token oder Session-ID landen in Logs, Metriken, UI oder auf der Kommandozeile.
- Ein bestehendes Setup, das `/metrics` scrapt, bricht beim Update stumm. Ohne konfiguriertes
  Token bleibt `/metrics` offen.

## Ansätze (betrachtet)

**Login-Umfang**
1. **Alles hinter Login, Ausnahmen explizit (gewählt).** UI und API sind gesperrt, offen sind nur
   `/healthz` (Docker-/Nomad-Checks), `/static/*`, `/login` und `/metrics` (eigenes Token). Es gibt
   eine Regel statt eines Flickenteppichs, neue Routes sind automatisch geschützt, und
   Infrastruktur-Namen sind nicht mehr öffentlich. Das ist ein Breaking Change für API-Nutzer.
2. Login nur für Download und Import: Für Prometheus und Clients ändert sich nichts, aber jede neue
   Route muss bewusst geschützt werden. Verworfen.
3. Schutz nur über einen Reverse-Proxy (oauth2-proxy, Traefik Forward Auth): wenig Code, aber ob
   die Dumps geschützt sind, hängt allein am Deployment. Verworfen.

**Historie-Wiederherstellung**
- Ein Historie-File pro Job × DB × Ziel im Store, nach jedem Lauf neu geschrieben (Vorschlag des
  Users). Ein zentrales File pro Ziel wurde verworfen, weil parallele Jobs dann ins selbe File
  schreiben würden. Die Historie nur aus den Backup-Dateinamen abzuleiten wurde ebenfalls
  verworfen, weil Fehlversuche und Dauer darin fehlen.
- Import automatisch bei leerem Cache, Knopf zusätzlich (Entscheid des Users).

**Download**
- Stream durch den Server (gewählt), keine Presigned URLs: Das funktioniert für alle drei
  Zielarten gleich, der Client braucht keinen Zugang zum Ziel, und Endpoints/Buckets bleiben
  verborgen.

## Design

### 1. Authentifizierung

**Config** (neuer Abschnitt, unbekannte Keys weiterhin verboten):

```yaml
auth:
  username: admin                         # Default "admin"
  password_hash: ${DB_BACKUP_ADMIN_HASH}  # required
  api_token: ${DB_BACKUP_API_TOKEN}       # optional; Bearer-Token für /api/v1/*
  metrics_token: ${DB_BACKUP_METRICS_TOKEN}  # optional; fehlt es, ist /metrics offen
  session_ttl: 12h                        # Default 12h, absolute Lebensdauer
```

- `auth` ist **Pflicht**. Ohne `auth.password_hash` startet der Server nicht (Exit-Code 2 wie bei
  anderen Config-Fehlern), damit niemand aus Versehen ein offenes UI mit Download betreibt.
- **Passwort-Hash:** `scrypt` aus der Standardbibliothek (`hashlib.scrypt`), keine neue
  Abhängigkeit. Format `scrypt:<n>:<r>:<p>:<salt>:<hash>` (Salt und Hash base64url ohne Padding;
  `:` statt `$`, weil docker compose `$` in `.env`-Dateien als Variable interpretiert). Erzeugen mit dem neuen
  Unterbefehl `db-backup hash-password`, der das Passwort ohne Echo von stdin liest
  (`getpass`) und nie als Argument entgegennimmt. Ungültiges Hash-Format ist ein Config-Fehler.
- Tokens werden mit `hmac.compare_digest` verglichen, das Passwort über den scrypt-Vergleich.

**Sessions (UI):**
- `GET /login` zeigt ein Formular (Tabler, en/de, Theme-Switcher wie bisher). `POST /login`
  prüft die Zugangsdaten. Bei Erfolg wird eine zufällige Session-ID (`secrets.token_urlsafe(32)`)
  erzeugt und **nur im Prozessspeicher** gehalten (Dict ID → Ablaufzeit). Damit braucht es kein
  Signing-Secret, und ein Neustart meldet alle ab.
- Cookie `db_backup_session`: `HttpOnly`, `SameSite=Strict`, `Path=/`, `Secure`, wenn die Anfrage
  über HTTPS kam (Schema bzw. `X-Forwarded-Proto` nur über uvicorns `--proxy-headers`/
  `forwarded_allow_ips`, siehe „Dem Builder überlassen“).
- `POST /logout` löscht die Session. Im Top-Menü stehen Logout und der Benutzername.
- Nach dem Login wird auf das ursprüngliche Ziel umgeleitet (`?next=`). Erlaubt sind nur
  relative Pfade, die mit genau einem `/` beginnen, damit es keinen Open Redirect gibt.
- **Brute-Force-Bremse:** Fehlgeschlagene Logins werden mit Quell-IP geloggt (ohne Passwort).
  Nach 5 Fehlversuchen derselben IP innerhalb von 15 Minuten antwortet `POST /login` für den Rest
  des Fensters mit 429. Der Zähler liegt im Speicher.
- **CSRF:** Zustandsändernde Requests (`POST /login`, `/logout`, Import) sind POST-Formulare.
  `SameSite=Strict` plus eine Prüfung des `Origin`-Headers (falls vorhanden muss er zum
  `Host` passen) genügen; ein CSRF-Token ist nicht nötig.

**Zugriffsregel (Middleware, „standardmässig gesperrt“):**

| Pfad | Zugriff |
|---|---|
| `/healthz` | offen |
| `/static/*`, `/favicon.ico` | offen |
| `/login` (GET, POST) | offen |
| `/metrics` | offen, wenn `metrics_token` fehlt, sonst nur mit `Authorization: Bearer <metrics_token>` (401 sonst) |
| `/api/v1/*` | gültige Session **oder** `Authorization: Bearer <api_token>` (falls gesetzt); sonst `401` JSON |
| alles andere (UI, Downloads, Import, `/docs`, `/openapi.json`) | gültige Session; sonst Redirect `303` auf `/login?next=…` |

- Das `metrics_token` gilt nur für `/metrics`, das `api_token` nur für `/api/v1/*`. Ein Token, das
  Prometheus kennt, öffnet also keine Dumps.
- Der Download steht **nicht** unter `/api/v1/*` und braucht immer eine Session (siehe 3). Ein
  geleaktes API-Token liefert damit Status, aber keine Dumps. Das ist meine Wahl; braucht es
  später skriptbare Downloads, kommt ein eigenes Token dafür.
- Bisherige 405 für andere Methoden bleiben bestehen, ausser für die neuen POST-Routes.

**Metrics / Prometheus:** Die README und `deploy/prometheus/scrape.yml` zeigen
`authorization: { type: Bearer, credentials_file: … }`. Alert-Regeln bleiben unverändert.
Docker-`HEALTHCHECK` und der Nomad-Check nutzen weiterhin `/healthz`.

### 2. Storage: Lesen

Das `Storage`-Protokoll bekommt:

```python
async def open_reader(self, key: str) -> Reader: ...
# Reader: async iterator über bytes-Chunks + aclose(); size: int | None
```

- Implementiert für S3 (`get_object`, Body-Stream), lokal (Datei in Chunks via Thread) und FTP
  (`aioftp` Download-Stream).
- Der Key wird wie bei `open_writer` validiert (kein `..`, kein absoluter Pfad, Prefix-Regeln).
  Ein fehlendes Objekt ergibt einen eigenen Fehler `NotFound(StorageError)`.
- Kleine Dateien (Historie) liest ein Helfer `read_bytes(storage, key, limit)` mit Grössenlimit
  (1 MiB), damit ein manipuliertes File keinen Speicher frisst.

### 3. Download

**UI:** Neue Seite `/jobs/{name}/backups`, verlinkt von der Job-Seite. Sie listet die Ziele des
Jobs **live** (`storage.list("<job>/")`). Dadurch ist die Liste auch direkt nach einem
Cache-Verlust vollständig, und die Job-Seite bleibt schnell, weil sie selbst nichts aus dem Store
lädt.

- Gruppierung pro DB, neueste zuerst: Zeitpunkt, Grösse und pro Ziel, auf dem das Backup liegt,
  ein Download-Button. Ein Backup gilt als dasselbe, wenn Job, DB und Zeitstempel gleich sind.
- Ein Ziel, dessen Listing fehlschlägt, wird als „nicht erreichbar“ angezeigt (ohne Fehlertext,
  der kommt nur ins Log). Die anderen Ziele werden trotzdem gelistet. Alle Ziele werden parallel
  gelistet, jedes mit eigenem Timeout (30 s).
- Gelistet werden nur Keys, die `parse_backup_key` als Backup **dieses** Jobs erkennt und die auf
  einem Ziel liegen, das zu diesem Job gehört.

**Route:** `GET /jobs/{name}/backups/{target}/{database}/{filename}`

- Der Server baut daraus den Key `<name>/<database>/<filename>` und akzeptiert ihn nur, wenn
  - der Job existiert und `target` in seinen Zielen steht,
  - `parse_backup_key(key)` ein Ergebnis mit `job == name` und `database == database` liefert.

  Sonst gibt es 404. Es wird nie ein Key aus freien Teilen ohne diese Prüfung gelesen.
- Antwort: `StreamingResponse` mit `Content-Type: application/octet-stream`,
  `Content-Disposition: attachment; filename="<filename>"` und `Content-Length`, wenn bekannt.
  Es gibt keinen Zwischenspeicher auf Disk.
- Fehlt das Objekt, kommt 404. Andere Storage-Fehler vor dem ersten Byte ergeben 502. Bricht der
  Stream mittendrin ab, wird die Verbindung abgebrochen, damit der Client keinen abgeschnittenen
  Dump für vollständig hält. Der Fehler wird geloggt.
- **Audit-Log:** jeder Download mit `event=download`, Job, DB, Ziel, Dateiname, Grösse,
  Quell-IP, Ergebnis (ok/abgebrochen/Fehler). Es gibt keine Metrik dafür.
- Downloads zählen nicht zu `max_concurrent_jobs` und blockieren keine Backups. Mehrere parallele
  Downloads sind erlaubt.

### 4. Historie-File im Store

**Ort:** pro Ziel `<job>/<database>/history.json`. `parse_backup_key` erkennt es nicht als
Backup (Dateiname beginnt nicht mit `<database>-`), Retention und Reconcile ignorieren es
deshalb wie bisher. Das ist mit einem Test abgesichert, auch für eine DB namens `history`.

**Format:**

```json
{
  "format": "db-backup/history",
  "version": 1,
  "job": "nightly",
  "database": "shop",
  "target": "s3",
  "runs": [
    {"started_at": "2026-12-02T02:00:00+00:00", "finished_at": "2026-12-02T02:03:12+00:00",
     "ok": true, "size": 123456789, "error": null}
  ]
}
```

- Das Beispiel ist zur Lesbarkeit eingerückt; geschrieben wird kompaktes JSON (gleiche
  Schlüsselreihenfolge, abschliessender Zeilenumbruch). Eingerückte Files werden weiterhin gelesen.
- `runs` ist nach `started_at` absteigend sortiert und hat höchstens `history_keep` Einträge.
  Das File ist nie grösser als das Leselimit (1 MiB): Passen `history_keep` Läufe nicht hinein,
  werden die ältesten weggelassen, sonst wäre das File danach nicht mehr lesbar.
- `error` ist ausschliesslich eine Fehlerkategorie aus `ErrorCategory`, nie Rohtext, Hosts oder
  Pfade. Für `size` gilt dasselbe wie im Cache (nur bei Erfolg gesetzt).
- `target` steht im File, ist aber nur informativ. Beim Import zählt das Ziel, aus dem gelesen
  wurde, damit ein kopiertes File keine Daten einem falschen Ziel zuordnet.

**Schreiben (pro Lauf, pro Ziel des `DatabaseResult`):**

1. Nach Commit und Retention, ausserhalb der Job-Deadline (wie die Retention), best-effort mit
   eigenem Timeout (30 s pro Ziel, alle Ziele einer DB parallel).
2. Das bestehende `history.json` wird **aus dem Store gelesen** (nicht aus dem Cache), der neue
   Lauf vorne angefügt, auf `history_keep` gekürzt und über `open_writer` atomar geschrieben
   (`.partial` → umbenennen). Weil aus dem Store gelesen wird, kann ein leerer Cache die Historie
   nie verkürzen.
3. Fehlt das File, wird es neu angelegt und dabei mit den Läufen dieses Job × DB × Ziel aus dem
   Cache vorbefüllt. So geht beim Update auf diese Version bzw. nach manuellem Löschen des Files
   keine Historie verloren, die der Cache noch kennt. Das widerspricht nicht Punkt 2: Ein
   bestehendes File wird nie durch den Cache ersetzt. (Mein Call, nach Builder-Review.)
   Ist das File unlesbar, kaputt oder von einer unbekannten
   `version`, wird es **nicht** überschrieben: Fehler loggen, diesen Lauf nicht schreiben. Ein
   kaputtes File muss man bewusst löschen. Das ist meine Wahl, damit ein Bug in einer neuen
   Version keine Historie vernichtet.
4. Geschrieben wird für **jeden** Ziel-Eintrag des Ergebnisses, auch bei einem Fehlschlag auf
   diesem Ziel. Ist das Ziel selbst kaputt, scheitert das Schreiben meist auch. Das wird geloggt,
   und der Eintrag fehlt dann im Store. Diese Lücke ist bewusst akzeptiert.
5. Ein Fehler beim Schreiben ändert weder Status, Metriken noch Cache-Historie des Laufs.
6. Läufe mit `timeout` werden genauso geschrieben (sie haben ein `DatabaseResult` pro Ziel).

Gleichzeitige Schreiber pro File gibt es nicht: Derselbe Job läuft nie zweimal parallel, und Job
× DB × Ziel ist eindeutig.

**Betriebsannahme (Entscheid des Users):** Es schreibt immer genau eine db-backup-Instanz in
denselben Store. Ein Schutz gegen parallele Instanzen (bedingtes Schreiben, ETags) wird nicht
gebaut. README und Nomad-Job halten die Annahme fest: kein Canary, kein Rolling-Deploy, bei dem
die neue Instanz vor dem Stopp der alten startet, keine zweite Umgebung auf demselben
Bucket/Pfad.

### 5. Import aus dem Store

**Ablauf** (eine Funktion `import_history(jobs, storages, cache)`):

1. Für jeden konfigurierten Job, jedes seiner Ziele und jede DB, die in diesem Ziel unter
   `<job>/` vorkommt (aus dem Listing, nicht aus dem Cache): `history.json` mit Grössenlimit
   lesen und validieren. Kaputte Files, falsche `version` oder Einträge mit unbekannter
   Fehlerkategorie werden übersprungen und geloggt. Timeouts: das Listing pro Job × Ziel hat
   eigene 30 s (scheitert es, wird das Ziel übersprungen), jedes `history.json` eigene 30 s
   (scheitert das Lesen, wird nur dieses File übersprungen), nicht ein Budget für das ganze Ziel.
2. Läufe in `runs` einfügen, dedupliziert über `(job, database, target, started_at)` per
   `INSERT … WHERE NOT EXISTS` (Import und Lauf-Aufzeichnung laufen unter dem bestehenden
   Cache-Lock). Danach pro Schlüssel wie bisher auf `history_keep` kürzen.
3. `state` ergänzen: Für Job × DB × Ziel wird der neueste importierte Lauf als
   `last_attempt_at` / `last_ok` / `last_error` übernommen, **nur wenn** `last_attempt_at` im
   Cache leer oder älter ist. **Ausnahme gegen Falsch-Alarme:** Ist das vom Reconcile gefundene
   `last_success_at` gleich oder neuer als der Start dieses Laufs, auf die Sekunde gekürzt (der
   Reconcile kennt nur die Sekunde aus dem Dateinamen), (z. B. weil das Schreiben der Historie
   nach einem erfolgreichen Backup scheiterte), gilt der letzte Versuch als erfolgreich:
   `last_attempt_at = last_success_at`, `last_ok = 1`, `last_error = NULL`. (Mein Call, nach
   Builder-Review.) `last_success_at` und `last_size` setzt weiterhin der Reconcile
   aus den Backup-Dateien (Storage-Wahrheit); der Import fasst sie nicht an.
4. Ziele, deren Listing fehlschlägt, werden übersprungen. Ihre Daten im Cache bleiben unverändert.
5. Danach `state.load()`, damit UI und Metriken den importierten Stand zeigen.

**Auslöser:**
- **Automatisch:** Ist der Cache beim Start frisch (`fresh`), läuft der Import im Reconciler
  direkt nach dem initialen Reconcile und vor dem Zurücksetzen von `rebuilding`. Während
  „Status wird ermittelt“ bleibt das Banner sichtbar, und die Metriken verhalten sich wie beim
  heutigen Rebuild (keine `0`-Exporte für unbekannte Einträge).
- **Knopf:** Auf der Übersicht (Admin-Bereich im Top-Menü, nicht pro Job) gibt es
  „Historie aus Store laden“, `POST /admin/import-history`. Der Import läuft als
  Hintergrund-Task, die Antwort ist ein Redirect zurück mit Hinweis „Import gestartet“. Läuft
  bereits ein Import (automatisch oder manuell), wird kein zweiter gestartet, sondern
  „läuft bereits“ angezeigt. Ein Banner zeigt den laufenden Import an. Das Ende (Anzahl
  importierter Läufe, übersprungene Ziele) wird geloggt und als Zeitstempel in `meta`
  (`last_history_import`) abgelegt, die Übersicht zeigt ihn an.
- Ein manueller Import setzt `rebuilding` **nicht**: Der Status ist zu diesem Zeitpunkt
  bekannt, und der Import kann ihn nur ergänzen.

**Schema:** `SCHEMA_VERSION` bleibt 1: Die Deduplizierung braucht keinen neuen Index, und ein
Versionssprung würde beim Update jeden bestehenden Cache verwerfen, bevor es im Store
Historie-Files gibt, also die gesamte Historie einmalig löschen. (Mein Call, nach
Builder-Review.)

### 6. UI / API / Doku-Anpassungen

- Top-Menü: Benutzername, Logout, „Historie aus Store laden“. Die Job-Seite bekommt einen Link
  „Backups“ (`/jobs/{name}/backups`). Alle neuen Texte gibt es auf Englisch und Deutsch.
- API: keine neuen Endpoints. Bestehende verlangen Session oder `api_token`. OpenAPI-Docs
  (`/docs`) sind nur mit Session erreichbar.
- Spec-Anpassung im Basis-Dokument: „öffentlich“ bei Web-UI/API, „kein Login“ und „keine
  schreibenden Endpoints“ in den Non-Goals werden auf dieses Dokument verwiesen.
- README: Abschnitte „Authentication“, „Download“, „History file“. Die Aussage „The UI and API
  are public and read-only“ wird ersetzt, `/metrics`-Scrape-Config mit Token,
  `deploy/.env.example`, `config.example.yaml`, `config.compose.yaml` und der Nomad-Job
  bekommen `auth`.
- CHANGELOG: Breaking Change (Login erforderlich, `auth` ist Pflicht, API braucht Token).

## Dem Builder überlassen

- Chunk-Grössen beim Streamen, exakte scrypt-Parameter (mindestens `n=2**14, r=8, p=1`).
- Wie das Schema bzw. der Host für `Secure`-Cookies hinter einem Proxy ermittelt wird
  (uvicorn `proxy_headers`, eventuell neue Option `server.trusted_proxies`). Ohne Proxy-Header
  gilt das Schema der Anfrage.
- Layout der Backups-Seite und der Login-Seite im bestehenden Tabler-Stil.
- Ob der Import parallel über Ziele läuft.

## Verifikation

- **Unit:** Zugriffsmatrix (jede Route × keine Auth / Session / API-Token / Metrics-Token /
  abgelaufene Session); ein Test, der alle registrierten Routes durchgeht und sicherstellt, dass
  ausser der Whitelist keine ohne Auth antwortet. Dazu Hash-Format und `hash-password`,
  Open-Redirect-Schutz für `next`, Rate-Limit, Origin-Prüfung.
- **Download:** Path-Traversal- und Fremd-Key-Versuche ergeben 404; `.partial` und
  `history.json` sind nicht herunterladbar; ein Abbruch mitten im Stream führt zu einem
  Verbindungsabbruch statt eines sauberen Endes.
- **Historie:** Vorbefüllung eines fehlenden Files aus dem Cache, Merge mit bestehendem File, Kürzung auf `history_keep`, leerer Cache verkürzt die
  Store-Historie nicht, kaputtes File wird nicht überschrieben, Schreibfehler ändert den Status
  nicht, eine DB namens `history` funktioniert.
- **Import:** Deduplizierung, kein Überschreiben neuerer Live-Daten, neuerer Erfolg aus dem
  Reconcile schlägt älteren Fehlschlag aus der Historie, übersprungenes Ziel lässt
  den Cache unverändert, keine `0`-Exporte während des automatischen Imports.
- **Integration** (testcontainers, S3/lokal/FTP): Backup → `history.json` vorhanden → Cache
  löschen → Neustart → Historie auf der Job-Seite wieder da; Download eines Dumps und
  erfolgreicher Restore daraus; Playwright: Login, Logout, Redirect auf `next`.
