# EZF Plugin Platform

[English documentation](README.md) · [Plugin-SDK](Plugin-SDK/README_DE.md) · [Plugin Test Host](PluginTestHost/README_DE.md) · [Plugin Worker](PluginWorker/README_DE.md)

`EZF-Plugin-Platform` ist der wiederverwendbare Rust-Workspace zum Hosten, Ausführen und Testen von EZF-Plugins. Er enthält die Plugin-Runtime, den ABI-Ausführungskern, das IPC-Protokoll für Prozess-Worker, das Worker-Binary, den eigenständigen Testhost und gemeinsam verwendete Filterverträge. Er ist nicht das EZF-Anwendungsbackend: HTTP-Routing, Authentifizierung, Anwendungskonfiguration, Deployment-Struktur und fachliche Use Cases liegen in der konsumierenden Anwendung und ihren Plugins.

Das verschachtelte Git-Submodul `Plugin-SDK` ist ein eigenständiger Cargo-Workspace und besitzt eigene `README.md`- und `README_DE.md`-Dateien. Diese Dokumentation beschreibt die Plattform um das SDK herum; sie ersetzt oder dupliziert bewusst nicht die SDK-Dokumentation.

## Aktueller Quellstand

| Merkmal | Aktueller Quellstand |
|---|---|
| Platform-Workspace-Version | `1.0.19` |
| Rust-Edition | `2024` |
| Cargo-Resolver | `2` |
| Plugin-ABI | ABI V2 (`InstantiateV2`, ABI-Version `2`) |
| Logischer Plugin-Vertrag | SDK-Vertrag `12`; der Host akzeptiert Manifest-Verträge `8..=12` (Beschreibung v9, Endpoint-Autorisierung v10, eingeschränkte Autorisierung v11, Fehler-Displayhandling v12) |
| Host/Worker-IPC | Protokoll `1.0` |
| Standardexecutor | `InProcess` |
| Worker-Paket / Binary | `PluginWorker` `1.0.5` / `ezf-plugin-worker` |
| Testhost-Paket / Binary | `PluginTestHost` / `ezf-plugin-test-host` |
| Verschachtelter SDK-Workspace | Version `1.0.8` |

Platform-Paketversion, SDK-Paketversion, Manifest-Vertragsversion und binäre ABI-Version beschreiben unterschiedliche Kompatibilitätsgrenzen. Sie dürfen nicht als eine gemeinsame Versionsnummer behandelt werden. Die Vertragskompatibilität berücksichtigt optionale Features: Plugin-Beschreibungen benötigen Vertrag 9, Endpoint-Autorisierungsmetadaten Vertrag 10, eingeschränkte Autorisierungsmetadaten Vertrag 11 und das Fehler-Displayhandling Vertrag 12.

## Workspace-Komponenten

Die folgenden Crates sind Mitglieder des Root-`Cargo.toml`. `Plugin-SDK` ist ausdrücklich ausgeschlossen und wird als eigener Workspace gebaut und getestet.

| Crate | Paketversion | Verantwortung |
|---|---:|---|
| `PluginHost` | `1.0.19` | Explizite Host-Instanz, Plugin-Katalog/-Registry, Endpoint-Index, Ladepolitik, Lifecycle, Health, DataSource-Auswahl und Executor-Auswahl. |
| `PluginExecutionCore` | `1.0.19` | Gemeinsames Laden nativer Bibliotheken und ABI-V2-Aufrufe, ABI-Layoutprüfungen sowie Besitz und Freigabe von Response-Puffern. |
| `PluginIpc` | `1.0.19` | Versionierte IPC-Nachrichten, begrenztes Frame-Encoding/-Decoding, Request-Korrelation und Capability-Protokolltypen. Startet keine Prozesse und lädt keine Plugins. |
| `PluginWorker` | `1.0.5` | Prozess `ezf-plugin-worker`, der eine Plugin-Bibliothek lädt/aufruft und Host-vermittelte Capabilities bereitstellt. |
| `PluginTestHost` | `1.0.19` | CLI `ezf-plugin-test-host` zum Inspizieren, Aufrufen und szenariobasierten Testen eines Plugins ohne `BackendSrv`. |
| `FilterContracts` | `1.0.19` | Gemeinsame, datenbankunabhängige Filter-, Sortier-, Spalten- und Paginierungsstrukturen. |

### Grenzen der Komponenten

- **`PluginHost`** besitzt eine `PluginHostInstance`. Die Instanz kapselt Plugin-Root, Executor-Auswahl, Runtime-Limits, DataSource-Auswahl, Database-Capability-Callback, Katalog und Lifecycle-Zustand. Separate Instanzen teilen weder eine globale Registry noch einen globalen Datenbank-Callback.
  Logging ist eine separate Grenze: ABI V2 übergibt dem Logger-Callback keinen Host-Kontext, und der SDK-Logger ist je geladener Plugin-Image global. Der Host verwendet deshalb für alle Instanzen denselben stabilen Callback und leitet Plugin-Logs an den Anwendungslogger weiter. Getrennte Log-Sinks pro Host benötigen eine spätere ABI-Erweiterung mit explizitem Callback-Kontext.
- **`PluginExecutionCore`** ist die gemeinsame ABI-V2-Ausführungsschicht für dynamische Bibliotheken im In-Process-Host und im Worker. Sie hält die Bibliothek über die Plugin-Lebensdauer geladen und behandelt plugin-eigene Response-Puffer gemäß ABI-Vertrag.
- **`PluginIpc`** definiert das Worker-Drahtprotokoll. Aktuell ist dies Version `1.0`; der feste Header ist 36 Byte groß, der Control-Bereich ist standardmäßig auf 1 MiB und der Payload-Bereich auf 64 MiB begrenzt.
- **`PluginWorker`** läuft im Process-Modus außerhalb des Backend-Prozesses. Er lädt Plugins über `PluginExecutionCore` und vermittelt Datenbank-/Log-Aufrufe über IPC. Er stellt keine HTTP-Routen bereit und besitzt nicht den Plugin-Katalog des Hosts.
- **`PluginTestHost`** verwendet denselben Host-/Runtime-Pfad über eine CLI. Datenbankzugriffe können deterministisch mit Fixtures simuliert oder über ein separat geladenes reales `DataSource`-Plugin ausgeführt werden.
- **`FilterContracts`** ist ein neutrales Filter-/Query-Modell für Domain-Komponenten. Es gehört nicht zum `Plugin-SDK` und definiert weder Plugin-ABI noch Database-Capability-Vertrag.

## Runtime und Ausführungsmodi

Konsumierende Anwendungen erstellen eine `PluginHostConfig` und übergeben sie an `PluginHostInstance::new`. Die Host-Bibliothek liest bewusst weder Deployment-Umgebungsvariablen noch anwendungsspezifische Konfiguration. Die Anwendungskomposition (oder ein CLI-Adapter wie `PluginTestHost`) übersetzt ihre Einstellungen in die typisierte Host-Konfiguration.

`PluginHostConfig` enthält Plugin-Root, `PluginRuntimeConfig`, Executor-Auswahl (`InProcess` oder `Process`) und `ProcessExecutorConfig`.

| Modus | Ausführung | Aktuelle Einschränkungen |
|---|---|---|
| `InProcess` | Plugin-Bibliothek wird im Host-Prozess über `PluginExecutionCore` geladen und aufgerufen. | Plugin-Aufrufe können innerhalb der Worker- und Admission-Limits parallel laufen. Panics/Fehler werden an der Runtime-Grenze behandelt; native Plugins teilen sich aber weiterhin den Host-Prozess. |
| `Process` | Ein Pool von Worker-Prozessen lädt unabhängige Plugin-Instanzen und tauscht Requests über `PluginIpc` mit dem Host aus. | Der aktuelle Transport verwendet Unix-Domain-Sockets und wird auf Unix-Zielen unterstützt. Jeder Worker verarbeitet jeweils eine Top-Level-IPC-Operation; Parallelität entsteht durch mehrere Prozesse. Requests mit derselben nichtleeren Session-ID bleiben bis zum erfolgreichen Session-Close an denselben Prozess gebunden. |

Die Defaults von `PluginRuntimeConfig` sind 30 Sekunden für Endpoint-Aufrufe, 10 Sekunden für Unload, 10 Sekunden für Lifecycle-Callbacks, 16 persistente Host-Worker-Threads, 1 Process-Worker je Plugin, 32 zugelassene Aufrufe und Queue-Kapazität 24 pro Plugin. Dies sind Defaults, keine universelle Dimensionierungsempfehlung. Im Process-Modus wird die tatsächliche Plugin-Parallelität zusätzlich durch die Anzahl lebender Worker-Prozesse begrenzt. Der Process-Executor verwendet standardmäßig 500 ms Cancellation-Grace, 2 Sekunden Worker-Shutdown-Timeout und 4.096 Host-Capability-Aufrufe pro Top-Level-Aufruf (Soft-Limit); die Konfiguration wird innerhalb begrenzter Wertebereiche validiert.

Der Host wählt die Database Capability aus den geladenen Plugins mit Manifest-Typ `DataSource`. Anwendungen, die Datenbankzugriffe benötigen, müssen sicherstellen, dass genau eine auswählbare DataSource geladen ist; kein oder mehrere Provider machen den Datenbank-Dispatch nicht verfügbar. Domain-Plugins verwenden die Database-Capability des SDK und linken nicht gegen ein konkretes Datenbank-Plugin.

Das Laden kann mit `PluginLoadPolicy::required_all()` oder `optional_all()` und Plugin-spezifischen Overrides erfolgen. Die Policy-basierte Ladefunktion liefert einen `PluginLoadReport`, der erforderliche und optionale Fehler unterscheidet. `handle_loaded_endpoint` dispatcht ausschließlich an bereits geladene Plugins; `handle_endpoint` behält aus Kompatibilitätsgründen den Discovery-Fallback. `PluginHostInstance` stellt außerdem Health-Snapshots je Plugin, einen Readiness-Check, den Plugin-Katalog und einen unveränderlichen Snapshot der aktiven Domain-Plugin-API-Endpunkte bereit. Ein Health-Snapshot enthält Ziel-/Ist-Anzahl und PIDs der Process-Worker, Queue- und Active-Call-Zähler, effektive Parallelität, Timeout-/Fehler-/Ablehnungszähler sowie den letzten Fehler.

## Process-Worker und Sandbox

Der Process-Modus startet `ezf-plugin-worker`. `ProcessExecutorConfig` enthält den optionalen absoluten Pfad zum Worker-Binary, Sandbox-Einstellungen, eine explizite Worker-Umgebung sowie Cancellation-Grace und Shutdown-Timeout. `PluginHost` leitet diese Werte nicht aus EZF-spezifischen Umgebungsvariablen ab.

Jeder Unix-Worker wird in einer eigenen Prozessgruppe gestartet. Dadurch bleiben terminalgesteuerte Signale wie `Ctrl+C` auf die Vordergrund-Prozessgruppe des Backends beschränkt. Der Backend-Shutdown kann so zunächst den IPC-Unload der Worker abschließen; anschließend reap’t der Host die Kindprozesse. Die Überwachung und gezielte Beendigung erfolgen weiterhin über die jeweilige PID.

Der Process-Executor überwacht den Pool: Unerwartet beendete Worker werden mit begrenztem exponentiellem Backoff ersetzt; eine laufende Operation wird niemals auf einem anderen Prozess wiederholt. Bei Teilausfällen bleibt der Health-Zustand degradiert, während überlebende Worker weiterhin Requests bedienen können. Automatisches Scale-up ist optional und wird durch `ProcessExecutorConfig::max_worker_count` oberhalb der konfigurierten Mindestgröße aktiviert. Ein weiterer Prozess wird nur gestartet, wenn der gesamte Zielpool lebt und jeder Worker den konfigurierten In-Flight-Schwellenwert erreicht. Scale-down entfernt höchstens einen inaktiven Worker pro Cooldown, unterschreitet nie die Mindestgröße und entfernt keinen Worker mit Session-Affinity-Einträgen. Da jeder Prozess einen eigenen Plugin-Zustand besitzt, muss eine größere Poolgröße mit dem Zustands- und Nebenwirkungsmodell des Plugins vereinbar sein.

Der Process-Worker unterstützt aktuell folgende erzwungene Plattformprofile:

- Linux `x86_64` und `aarch64`: `DomainPlugin` verwendet Landlock-Allowlisten für schreibgeschützte Dateisystempfade, ein privates beschreibbares Temp-Verzeichnis, seccomp, `no_new_privs`, Capability-Prüfungen, FD-Bereinigung und ausgewählte `RLIMIT`-Grenzen. `DataSourcePlugin` ergänzt Landlock-Regeln für TCP-Zielports. Diese Portregeln sind keine IP-Allowlist; Ziel-IPs und Nicht-TCP-Egress benötigen weiterhin externe Firewall-/Container-Regeln.
- macOS: M1 implementiert `DomainPlugin` mit Seatbelt/SBPL, schreibgeschützten Dateisystem-Allowlisten, privatem beschreibbarem Temp-Verzeichnis, gesperrtem Netzwerk und gesperrter Prozesserzeugung, FD-Bereinigung sowie ausgewählten `RLIMIT`-Grenzen. `DataSourcePlugin` bleibt auf macOS bis zur separaten Egress-Implementierung in M2 bewusst nicht verfügbar. Apple kennzeichnet `sandbox_init` als veraltet und dokumentiert SBPL nicht als stabile Drittanbieter-Schnittstelle; die Policy muss deshalb auf jeder unterstützten macOS-Version validiert werden.
- `DevelopmentUnconfined`: ein expliziter Entwicklungs-/Testmodus ohne OS-Sandbox. Dies ist keine produktive Isolationsgrenze.

Der erzwungene Modus bricht geschlossen ab, wenn das Betriebssystem die benötigten Primitive nicht bereitstellt. Linux-DataSource-Profile benötigen Landlock ABI 4 oder neuer. Der Worker erstellt keine cgroups und keinen User-Namespace, wechselt nicht die UID und erzwingt kein Gesamtlimit für temporären Speicher; dies bleibt eine externe Aufgabe. Die exakten Umgebungsvariablen, Limits und unterstützten Kontrollen stehen in der [Worker-Dokumentation](PluginWorker/README_DE.md).

## Eigenständiger Plugin-Testhost

Die CLI wird aus dem Platform-Workspace gebaut und ausgeführt:

```bash
cargo build -p PluginTestHost -p PluginWorker
cargo test -p PluginTestHost

# Kompilierte Plugin-Bibliothek inspizieren
cargo run -p PluginTestHost -- inspect /absoluter/pfad/libmy_plugin.so

# JSON-Szenario ausführen
cargo run -p PluginTestHost -- test /absoluter/pfad/libmy_plugin.so \
  --scenario PluginTestHost/examples/scenario.json \
  --executor in-process \
  --output target/plugin-test-report.json
```

Die CLI unterstützt außerdem einen einzelnen `call`, Prozessausführung, deterministische Datenbank-Mock-Regeln, ein explizit ausgewähltes Live-DataSource-Plugin sowie die Prozesspool-Größensteuerung über `--process-workers` und `--max-process-workers`. Sie erzeugt einen maschinenlesbaren JSON-Report und verwendet Exit-Codes `0` (alle Assertions erfolgreich), `1` (Test-/Lifecycle-Assertion fehlgeschlagen) und `2` (ungültige Eingabe oder Setup-Fehler). Ein Mock-Zustand gilt pro Testhost-Prozess; eine Szenario-Suite wird sequenziell gegen eine ausgewählte Plugin-Instanz ausgeführt. Das vollständige Szenario-Schema und Beispiele für Live-Datenbankzugriff stehen in der [Testhost-Dokumentation](PluginTestHost/README_DE.md).

## Build und Tests

Die folgenden Befehle werden im Root dieses Repositories (`EZF-Plugin-Platform`) ausgeführt:

```bash
# Alle Platform-Workspace-Mitglieder bauen
cargo build --workspace

# Alle Workspace-Tests ausführen
cargo test --workspace

# Host/Runtime und Worker gezielt testen
cargo test -p PluginHost
cargo test -p PluginWorker -- --test-threads=1
cargo test -p PluginIpc
cargo test -p PluginTestHost
```

`Plugin-SDK` ist von diesem Workspace ausgeschlossen. Build und Tests des SDK werden gemäß dessen [deutscher](Plugin-SDK/README_DE.md) oder [englischer](Plugin-SDK/README.md) README aus `Plugin-SDK/` ausgeführt. Platform-Tests mit einer echten Plugin-Bibliothek benötigen eine für dasselbe Betriebssystem/dieselbe Architektur gebaute Bibliothek mit kompatiblem ABI-V2-Vertrag. Tests mit Live-DataSource benötigen zusätzlich deren pluginlokale Konfiguration und eine erreichbare Datenbank.

## Beziehung zum EZF-Backend

Im EZF-Backend ist dieses Repository als Git-Submodul `Plugin-Platform` ausgecheckt. Der Root-Cargo-Workspace des Backends schließt den Platform-Root-Workspace aus, enthält aber ausgewählte Pakete (insbesondere `PluginWorker`) bei Bedarf in seinem eigenen Build. `PluginTestHost` bleibt Mitglied des separaten Platform-Workspaces und muss aus dem Backend-Root mit `--manifest-path Plugin-Platform/Cargo.toml` gebaut werden.

Das Backend liefert Anwendungsaspekte wie Rocket-Routen, Authentifizierung, `ApplicationConfig`, Deployment-Umgebungsvariablen und die konkrete `MolgenDB`-DataSource. Die Platform liefert Host/Runtime, Worker und Testhost als wiederverwendbare Komponenten. Für die Backend-Integration und die tatsächlich bereitgestellten APIs ist die README des EZF-Backend-Repositories maßgeblich, wenn dieses Submodul dort ausgecheckt ist.

## Weiterführende Dokumentation

- [Konfiguration des Plugin-Host-Process-Executors](PluginHost/docs/process-executor-configuration.md) · [English](PluginHost/docs/process-executor-configuration.en.md)
- [Plugin Worker](PluginWorker/README_DE.md) · [Englisch](PluginWorker/README.md)
- [Plugin Test Host](PluginTestHost/README_DE.md) · [Englisch](PluginTestHost/README.md)
- [Plugin-SDK](Plugin-SDK/README_DE.md) · [Englisch](Plugin-SDK/README.md)
