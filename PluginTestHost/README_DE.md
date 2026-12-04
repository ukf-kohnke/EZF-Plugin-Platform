# EZF Plugin Test Host

[English documentation](README.md) · [Platform-Übersicht](../README_DE.md)

`ezf-plugin-test-host` testet ein ABI-V2-Plugin ohne `BackendSrv` zu starten. Er verwendet dieselbe
`PluginHostInstance`-, `PluginExecutionCore`- und (im Process-Modus) `PluginWorker`-/`PluginIpc`-
Implementierung wie das Backend. Eine Suite lädt eine ausgewählte Plugin-Bibliothek, führt
Szenarien sequenziell aus, protokolliert Host- und Datenbankdiagnosen, benachrichtigt bei Bedarf
Sessions und behandelt den abschließenden Unload als Lifecycle-Test. Datenbankzugriffe können
entweder deterministisch mit Mock-Fixtures erfolgen oder an ein explizit ausgewähltes reales
DataSource-Plugin (z. B. das bereitgestellte `MolgenDB`-Plugin) weitergeleitet werden.

## Bauen

Aus dem Root des Platform-Workspaces:

```bash
cargo build -p PluginTestHost -p PluginWorker
cargo test -p PluginTestHost
```

Das Worker-Binary wird neben `ezf-plugin-test-host` gesucht. Bei einem abweichenden Ort kann
`EZF_PLUGIN_WORKER_PATH` auf den absoluten Pfad zu `ezf-plugin-worker` zeigen.

## Plugin inspizieren und einzelnen Request ausführen

```bash
cargo run -p PluginTestHost -- inspect ./target/debug/libmy_plugin.so
cargo run -p PluginTestHost -- call ./target/debug/libmy_plugin.so \
  --request PluginTestHost/examples/request.json --executor in-process
```

Alle CLI-Ausgaben sind JSON. `--output report.json` schreibt denselben JSON-Report zusätzlich in
eine Datei.

## Process-Modus

```bash
cargo build -p PluginTestHost -p PluginWorker
# Nur lokale Entwicklung, wenn kein erzwungenes Sandbox-Profil konfiguriert ist:
EZF_PLUGIN_ALLOW_UNCONFINED=1 cargo run -p PluginTestHost -- test \
  ./target/debug/libmy_plugin.so \
  --scenario PluginTestHost/examples/scenario.json \
  --executor process --output target/plugin-test-report.json
```

Der Testhost deaktiviert Sandbox-Prüfungen niemals implizit. Unter Linux ist für eine erzwungene
Ausführung ein geeignetes `EZF_PLUGIN_SANDBOX_PROFILE` (oder `EZF_PLUGIN_SANDBOX_PROFILES`) zu
konfigurieren. Alternativ kann `EZF_PLUGIN_ALLOW_UNCONFINED=1` ausdrücklich für Entwicklung und
Tests gesetzt werden. Der aktuelle Process-Executor verwendet ausschließlich Unix-Domain-Sockets.
Ein unconfined Worker ist nicht durch eine OS-Sandbox isoliert.

Für die Größe des Process-Worker-Pools stehen zwei CLI-Optionen zur Verfügung:

- `--process-workers <n>`: Mindestanzahl unabhängiger Worker-Prozesse je Plugin (1–16, Standard `1`).
- `--max-process-workers <n>`: Obergrenze für automatisches Scale-up (mindestens die konfigurierte
  Mindestanzahl, höchstens 16). Ohne diese Option bleibt der Pool auf seiner Mindestgröße.

Jeder Prozess besitzt eine eigene Plugin-Instanz. Requests derselben nichtleeren Session-ID werden
bis zum erfolgreichen Session-Close an denselben Prozess geleitet. Ein Worker verarbeitet jeweils
eine Top-Level-IPC-Operation; parallele Plugin-Aufrufe erfordern mehrere Prozesse. Ein laufender
Request wird bei einem Worker-Ausfall nicht auf einen anderen Prozess wiederholt.

## Szenarioformat

Eine Testsuite ist ein einzelnes JSON-Dokument mit folgenden Top-Level-Feldern:

- `name`: optionales Label für den Report.
- `executor`: `in_process` oder `process`; CLI `--executor` überschreibt den Wert.
- `timeouts`: optionale `call_ms`, `unload_ms` und `lifecycle_ms`; CLI-Timeout-Flags überschreiben
  diese Werte.
- `principal`: Standard-Session-/Benutzerkontext für Requests ohne request-spezifischen `principal`.
- `database`: Datenbankmodus und im Mock-Modus deterministische Datenbank-Fixtures. Ohne `mode` oder
  mit `"mode": "mock"` werden Fixtures verwendet. `"mode": "live"` leitet Datenbank-Requests an
  ein reales DataSource-Plugin weiter.
- `tests`: nichtleere, geordnete Liste von Testfällen.
- `expect_unload_success`: erwartetes Ergebnis des abschließenden Unload (Standard `true`).

Beispiel:

```json
{
  "name": "domain plugin",
  "executor": "process",
  "timeouts": { "call_ms": 750, "unload_ms": 3000, "lifecycle_ms": 500 },
  "principal": {
    "user_id": "test-42", "username": "tester", "given_name": "Test",
    "family_name": "User", "groups": ["plugin-test"], "session_id": "session-42"
  },
  "database": {
    "default_query": { "rows": [] },
    "default_execute_rows_affected": 1,
    "rules": [
      {
        "operation": "query",
        "statement_contains": "FROM patients",
        "response": {
          "result": "query",
          "rows": [{ "columns": [
            { "name": "id", "value": { "type": "i32", "value": 42 } }
          ] }]
        }
      },
      {
        "operation": "execute",
        "statement_contains": "FORCE_TEST_DB_ERROR",
        "error": { "kind": "query", "message": "intentional failure" }
      }
    ]
  },
  "tests": [
    {
      "name": "list endpoint",
      "request": {
        "endpoint_id": "list_patients", "method": "GET", "path": "/patients"
      },
      "expect": { "status": 200, "database_call_count": 1 }
    },
    {
      "name": "bad request returns expected validation error",
      "request": {
        "endpoint_id": "list_patients", "method": "GET", "path": "/patients?limit=bad"
      },
      "expect": { "status": 400, "error_contains": "invalid" }
    },
    {
      "name": "notify plugin about session closure",
      "session_closed": true,
      "session_id": "session-42",
      "expect": { "session_close_success": true }
    }
  ],
  "expect_unload_success": true
}
```

Ein Testfall kann enthalten:

- `request`: Endpoint-Request in der Phase-1-Form (`endpoint_id`, `method`, `path`, optional
  `base_path`, `raw_query`, `content_type`, JSON-`body` und `principal`).
- `session_closed: true` (alternativ `notify_session_closed`), um den Session-Close-Callback des
  Plugins aufzurufen. `session_id` wird explizit angegeben oder aus dem Request-/Suite-Principal
  übernommen.
- `expect`: optionale Assertions `status`, `body_equals`, `error_contains`,
  `session_close_success`, `health_state` und `database_call_count`.

Ein Request-Timeout ist ein testbares Ergebnis und nicht automatisch ein CLI-Fehler. Mit `status`
und/oder `error_contains` lässt sich der erwartete Timeout prüfen. Der Report enthält vor dem Unload
den Health-Snapshot einschließlich aktiver und zeitüberschrittener Aufrufe.

## Kontrollierte Datenbank-Mocks

`database` unterstützt die folgenden Felder. Eine externe Fixture-Datei kann mit
`--database-fixtures <file>` angegeben werden; beim `test`-Befehl ersetzt sie die im Szenario
definierten Mock-Fixtures.


- `default_query`: ein `DatabaseContracts::ResultSet` (Standard: leere Rows).
- `default_execute_rows_affected`: Standardanzahl betroffener Zeilen (Standard `1`).
- `default_error`: optionaler Fehler `{ "kind": "query", "message": "..." }`, der zurückgegeben
  wird, wenn keine Regel greift.
- `rules`: geordnete Regeln. Jede Regel muss eine Match-Bedingung (`operation`,
  `statement_contains` oder `call_number`) und genau eines der Felder `response` oder `error`
  enthalten. SQL-Substring-Matches sind case-sensitive, Operationsnamen werden case-insensitive
  verglichen. `call_number` ist 1-basiert und zählt über die gesamte aktuelle Suite. Responses
  folgen dem serialisierten `DatabaseResponse`-Vertrag, beispielsweise
  `{ "result": "query", "rows": [] }` oder `{ "result": "execute", "rows_affected": 2 }`.

Der Database-ABI-V2-Callback besitzt keinen eigenen User-Data-Parameter pro Callback. Deshalb hält
diese CLI genau einen explizit konfigurierten Mock-Zustand pro Testhost-Prozess und führt eine Suite
sequenziell gegen ein Plugin aus. Dieser Zustand ist weder global für `PluginHost` noch für
`BackendSrv`; jeder CLI-Aufruf ist ein eigener Prozess.

## Live-SQL-Server-/MolgenDB-Modus

Um dieselbe SQL-Server-Konfiguration wie ein laufendes Backend zu verwenden, lädt der Testhost das
bereitgestellte `MolgenDB`-DataSource-Plugin separat. Shared Library, `config.json` und `database.ini`
müssen im selben Deployment-Verzeichnis liegen. Das Szenario enthält keine Zugangsdaten oder
Connection Strings; der Pfad zur DataSource-Bibliothek wird explizit angegeben:

```json
"database": { "mode": "live" }
```

Beispiel für ein macOS-Debug-Deployment:

```bash
cargo build -p PluginTestHost -p PluginWorker
EZF_PLUGIN_ALLOW_UNCONFINED=1 cargo run -p PluginTestHost -- test \
  ./deployment/debug/plugins/libVariantFilter.dylib \
  --scenario PluginTestHost/examples/scenario-variantfilter-live-db-smoke.json \
  --database-plugin ./deployment/debug/plugins/database/MolgenDB/libMolgenDB.dylib \
  --executor process \
  --output target/variantfilter-live-db-report.json
```

`EZF_PLUGIN_ALLOW_UNCONFINED=1` nur für lokale Entwicklung verwenden, wenn kein erzwungenes
Sandbox-Profil eingerichtet ist. Bei aktivem Profil die Variable weglassen. Bibliotheksnamen und
Endungen an das tatsächlich verwendete Betriebssystem und Deployment anpassen. `--database-plugin`
muss auf die bereitgestellte Bibliothek zeigen, nicht lediglich auf `target/debug/libMolgenDB.dylib`,
sofern das Build-Ausgabeverzeichnis nicht ebenfalls die passenden `config.json`- und
`database.ini`-Dateien enthält.

Der Testhost führt einen Readiness-Probeaufruf (`SELECT 1`) aus und leitet die Datenbank-Requests des
Domain-Plugins über den bestehenden ABI-V2-Pfad an das DataSource-Plugin weiter. Nach der Testsuite
entlädt er die DataSource. Dabei wird ein **eigener Connection-Pool** verwendet; der Testhost teilt
nicht die aktive SQL-Verbindung oder den Pool eines bereits laufenden Backends. Es wird nur dieselbe
SQL-Server-/Datenbankkonfiguration angesprochen.

`database.mode = "live"` kann nicht mit `--database-fixtures` oder Mock-Fixture-Regeln kombiniert
werden. Die Endpoint-ID von VariantFilter lautet `load-snv-data`; der tatsächliche HTTP-Aufruf ist
jedoch `POST /loadSnvData` (nicht `/load-snv-data`). Der Request-Body benötigt eine oder mehrere
eindeutige Patienten-UUIDs:

```json
{
  "endpoint_id": "load-snv-data",
  "method": "POST",
  "path": "/loadSnvData",
  "body": { "patient_ids": ["REPLACE-WITH-A-REAL-PATIENT-UUID"] }
}
```

Zwei einsatzbereite Szenarien sind enthalten:

- `examples/scenario-variantfilter-live-db-smoke.json` verwendet eine gültig formatierte Beispiel-UUID
  und prüft, dass ein Live-SQL-Request ausgeführt wird und der Endpoint HTTP 200 liefert. Wenn für
  diese UUID keine Analyse vorhanden ist, kann `status: "not_loaded"` zurückkommen. Das Szenario
  dient daher als Verbindungs-/Query-Smoke-Test, ohne eine bekannte Patienten-ID vorauszusetzen.
- `examples/scenario-variantfilter-load-snv-data.json` prüft den strengeren Live-Datenpfad: Es lädt
  den Patienten, führt danach `POST /filterSnvData` mit diesem Patienten als `index_uuid` aus und
  ruft in derselben Session `GET /getSnvTable` auf. Damit wird geprüft, dass eine Tabellenseite
  zurückgegeben wird. Ersetze die Beispiel-UUID in beiden Request-Bodies durch eine reale Patienten-ID
  aus der Testdatenbank, deren ausgewählte Analyse SNV-Varianten enthält; andernfalls kann das
  Filterergebnis leer sein.

Mögliche IDs lassen sich mit `examples/variantfilter-find-patient-with-snvs.sql` ermitteln. Die
SQL-Abfrage spiegelt die aktuelle Analyseauswahl von VariantFilter (`TOP (1) ... ORDER BY a.id`).
Nur mit einer geeigneten Testdatenbank ausführen. Obwohl der Endpoint eine Read-Abfrage sendet,
legt er das geladene Ergebnis bis zum Session-Close/Unload im In-Memory-Session-Cache des Plugins ab.

## Maschinenlesbare Reports und Exit-Codes

Der `test`-Befehl gibt immer einen JSON-Report (`schema_version: 1`) mit Suite-Konfiguration, Setup,
Assertions je Testfall, Datenbank-Requests/-Ergebnissen, Runtime-Health, Unload-Ergebnis und
Zusammenfassung aus. `--output <path>` schreibt dasselbe JSON-Dokument in eine Datei.

- `0`: Alle Testfälle und der abschließende Lifecycle-Check waren erfolgreich.
- `1`: Mindestens eine Test-Assertion oder Lifecycle-Erwartung ist fehlgeschlagen.
- `2`: Ungültige CLI-/Konfigurationseingabe oder Setup-Fehler bei `inspect`/`call`.

Für automatisierte Tests ist der JSON-Report die stabile Ergebnisschnittstelle; normale stdout-
Diagnosemeldungen sind nicht als Maschinenformat gedacht.
