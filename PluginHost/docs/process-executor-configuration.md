[English version](process-executor-configuration.en.md)

# ProcessExecutor-Konfiguration

`PluginHost` liest keine EZF-Deployment-Umgebungsvariablen. Alle Launch-Einstellungen werden über
`PluginHostConfig::process_executor` an die Runtime übergeben. Die Anwendungskomposition (oder ein
CLI-Adapter wie `PluginTestHost`) übersetzt ihre eigenen Einstellungen vor der Host-Erzeugung in
diese typisierten Konfigurationsstrukturen.

## Minimale Konfiguration

```rust
use PluginHost::PluginHostInstance::{
    PluginExecutorSelection, PluginHostConfig, PluginHostInstance,
    PluginRuntimeConfig, ProcessExecutorConfig, SandboxConfig, SandboxProfile,
};
use std::{path::PathBuf, time::Duration};

let mut runtime = PluginRuntimeConfig::default();
runtime.process_worker_count = 2; // Mindestanzahl unabhängiger Prozesse pro Plugin

let mut process = ProcessExecutorConfig::default();
process.worker_binary = Some(PathBuf::from("/absolute/path/to/ezf-plugin-worker"));
process.cancellation_grace = Duration::from_millis(500);
process.shutdown_timeout = Duration::from_secs(2);
process.max_capability_requests_per_call = 4_096;
process.max_worker_count = Some(4); // None deaktiviert automatisches Scale-up
process.scale_up_in_flight_per_worker = 2;
process.scale_up_cooldown = Duration::from_secs(5);
process.scale_down_idle_after = Duration::from_secs(300);
process.scale_down_cooldown = Duration::from_secs(30);
process.restart_backoff_initial = Duration::from_secs(1);
process.restart_backoff_max = Duration::from_secs(30);
process.sandbox = SandboxConfig {
    default_profile: Some(SandboxProfile::DomainPlugin),
    ..SandboxConfig::default()
};

let host = PluginHostInstance::new(PluginHostConfig {
    plugin_root: PathBuf::from("/absolute/path/to/plugins"),
    runtime,
    executor: PluginExecutorSelection::Process,
    process_executor: process,
});
```

Der `worker_binary`-Override ist optional. Ist er `None`, sucht der Host `ezf-plugin-worker` neben
dem Host-Executable; für Test-Executables gibt es zusätzlich einen Cargo-`target/<profile>`-Fallback.
Ein explizit konfigurierter Pfad muss absolut sein und auf eine Datei zeigen.

## Pool- und Dispatch-Semantik

`PluginRuntimeConfig::process_worker_count` ist die Mindestanzahl von Kindprozessen pro Plugin.
Der Standardwert ist aus Kompatibilitätsgründen `1`. `ProcessExecutorConfig::max_worker_count`
setzt die optionale Obergrenze für automatisches Scale-up. `None` bedeutet, dass der Pool auf seiner
konfigurierten Mindestgröße bleibt. Ist ein Maximum gesetzt, muss es mindestens der Mindestgröße
entsprechen und darf `16` nicht überschreiten.

Jeder Prozess besitzt eine unabhängige Plugin-Instanz und verarbeitet jeweils eine Top-Level-IPC-
Operation. Der Pool verteilt Operationen auf die einzelnen Prozesse. Die effektive Parallelität
wird begrenzt durch:

```text
min(worker_threads, max_concurrent_calls, live_worker_process_count)
```

Die Runtime-Queue und das Admission-Limit gelten auch im Process-Modus. Ein Aufruf, der auf seinen
ausgewählten Kindprozess wartet, belegt weiterhin Dispatch-Kapazität auf Host-Seite und zählt als
zugelassener Aufruf.

Requests mit derselben nichtleeren `principal.session_id` werden bis zum erfolgreichen Aufruf von
`on_session_closed` an denselben Worker geleitet. Dadurch bleiben prozesslokale Session-Caches
verfügbar. Session-Close-Callbacks werden an den Prozess gesendet, dem die Session zugeordnet ist.
Zustandslose Operationen verwenden eine Auswahl nach der geringsten Zahl laufender Requests. Wenn ein
Worker beendet wird, werden alle Session-Affinity-Einträge dieses Prozesses ungültig; das Plugin muss
verlorenen prozesslokalen Zustand über seinen normalen Cache-Miss- oder Reload-Pfad wiederherstellen.

Der Pool-Supervisor ersetzt beendete Worker mit begrenztem exponentiellem Backoff zwischen
`restart_backoff_initial` und `restart_backoff_max`. Ein Worker, der 60 Sekunden stabil läuft,
setzt seinen Restart-Zähler zurück. Bei einem Teilausfall bedienen überlebende Worker weiterhin
Requests und der Plugin-Health-Zustand bleibt `Degraded`. Sobald sich der Zielpool wieder vollständig
erholt hat, kann der Zustand automatisch auf `Ready` zurückkehren. Wenn kein Worker mehr lebt,
schlagen Aufrufe fehl, bis ein Ersatz verfügbar ist.

Der Supervisor wiederholt niemals eine laufende Plugin-Operation auf einem anderen Prozess. Die
fehlgeschlagene Operation könnte bereits nicht-idempotente Seiteneffekte ausgelöst haben; eine
Retry-Policy gehört deshalb zum Aufrufer oder zum Plugin-Protokoll. Beim Herunterfahren wird zuerst
der Supervisor gestoppt; anschließend werden Lifecycle-Callbacks an alle verbleibenden Worker
übermittelt. Unload und Destroy werden auf jedem lebenden Prozess ausgeführt. Kann ein Prozess nicht
ordnungsgemäß beendet werden, wird der Unload als nicht-graceful gemeldet und nicht stillschweigend
als erfolgreich behandelt.

## Automatische Skalierung

Automatisches Scale-up ist optional. Es fügt genau einen Prozess hinzu, wenn der gesamte aktuelle
Zielpool lebt, jeder lebende Worker mindestens `scale_up_in_flight_per_worker` zugelassene Aufrufe
hat und der Scale-up-Cooldown abgelaufen ist. Der Standard-Sättigungsschwellenwert beträgt `2`
In-Flight-Aufrufe pro Worker; der Standard-Cooldown beträgt `5` Sekunden.

Scale-down entfernt höchstens einen Worker pro Cooldown. Ein Worker ist nur dann geeignet, wenn er
mindestens `scale_down_idle_after` inaktiv war, keine aktiven Aufrufe bearbeitet und keine
Session-Affinity-Einträge besitzt. Der Pool unterschreitet niemals seine konfigurierte Mindestgröße.
Die Standardwerte betragen `300` Sekunden Inaktivität und `30` Sekunden Scale-down-Cooldown.

Ein höheres Maximum erzeugt zusätzliche unabhängige Plugin-Instanzen. Vor dem Aktivieren des
automatischen Scale-up muss geprüft werden, ob prozesslokaler Zustand, Caches, Session-Verhalten und
externe Seiteneffekte des Plugins mit mehreren Instanzen korrekt funktionieren.

## Defaults und Validierungsbereiche

| Einstellung | Standardwert | Zulässiger Bereich / Verhalten |
|---|---:|---|
| `process_worker_count` | `1` | `1..=16`; Mindestanzahl der Prozesse pro Plugin |
| `max_worker_count` | `None` | `None` deaktiviert Skalierung; sonst Mindestanzahl..`16` |
| `cancellation_grace` | `500 ms` | `10 ms..=30 s` |
| `shutdown_timeout` | `2 s` | `100 ms..=15 s` |
| `max_capability_requests_per_call` | `4.096` | Soft-Limit `1..=16.384` |
| `scale_up_in_flight_per_worker` | `2` | `1..=64` |
| `scale_up_cooldown` | `5 s` | `100 ms..=10 min` |
| `scale_down_idle_after` | `300 s` | `1 s..=24 h` |
| `scale_down_cooldown` | `30 s` | `100 ms..=10 min` |
| `supervisor_poll_interval` | `250 ms` | `50 ms..=10 s` |
| `restart_backoff_initial` | `1 s` | `100 ms..=60 s` |
| `restart_backoff_max` | `30 s` | Mindestens initialer Backoff, höchstens `10 min` |

Die Capability-Zählung gilt je Top-Level-Plugin-Operation. Requests oberhalb des konfigurierten
Soft-Limits erhalten `ResourceLimitExceeded`; der Worker bleibt für spätere Operationen verfügbar.
Eine separate harte Obergrenze von `32.768` Capability-Nachrichten pro Operation beendet einen
Worker, der den Kanal trotz wiederholter Ablehnungen weiter flutet. Diese harte Grenze kann nicht
konfiguriert werden.

## Konfigurationsfelder

- `worker_binary`: optionaler absoluter Pfad zu `ezf-plugin-worker`. Ohne Angabe verwendet der Host
  die Suche relativ zum Executable und das Cargo-Testlayout.
- `sandbox.default_profile`: Standardprofil, wenn kein Plugin-spezifisches Profil angegeben ist:
  `DomainPlugin`, `DataSourcePlugin` oder `DevelopmentUnconfined`.
- `sandbox.profiles_by_plugin`: optionale Profil-Map, deren Schlüssel kanonische absolute Pfade zu
  Plugin-Bibliotheken sind. Ist die Map nicht leer, muss jeder Plugin-Pfad im Process-Modus einen
  Eintrag besitzen.
- `sandbox.require_per_plugin_profile`: erzwingt explizite Plugin-Zuordnungen auch bei leerer Map.
- `sandbox.extra_read_paths`: zusätzliche, eng begrenzte Dateisystem-Lesepfade.
- `sandbox.library_paths`: vertrauenswürdige dynamische Library-Suchpfade; sie werden ebenfalls zur
  Read-Allowlist hinzugefügt und benötigen sichere Verzeichnisrechte.
- `sandbox.datasource_tcp_ports`: erlaubte ausgehende TCP-Zielports für DataSource-Worker; maximal
  32 von null verschiedene Ports sind zulässig.
- `sandbox.datasource_egress_policy_acknowledged`: bestätigt, dass eine externe Firewall-/Container-
  Policy die Ziel-IP-Beschränkung erzwingt. Der Worker kann diese externen Regeln nicht prüfen.
- `sandbox.allow_unconfined`: explizite Freigabe des Development-only-Modus ohne OS-Sandbox.
- `worker_environment.variables`: explizite Umgebungsvariablen für den Worker. Die Runtime validiert
  die Namen und verbietet Loader-/Runtime-Steuerungsvariablen; bei Domain-Plugins werden zusätzlich
  Secret-/datenbankähnliche Namen abgelehnt.
- `cancellation_grace` und `shutdown_timeout`: begrenzte Zeitbudgets für Cancellation und Worker-
  Shutdown.
- `max_capability_requests_per_call`: konfigurierbares Soft-Budget für Host-Capability-Aufrufe je
  Plugin-Operation.
- `max_worker_count` sowie `scale_*`- und `restart_backoff_*`-Felder: Skalierung des Prozesspools
  und Verhalten des Supervisors gemäß obiger Beschreibung.

DataSource-Worker benötigen eine nichtleere TCP-Port-Allowlist (1–32 Ports) und eine explizite
Bestätigung, dass die IP-basierte Egress-Policy extern erzwungen wird. Der Process-Executor validiert
diese Einstellungen vor dem Worker-Start. Die plattformspezifische Datei- und Sandbox-Validierung
erfolgt, sobald der konkrete Plugin-Bibliothekspfad bekannt ist.

## Übersetzung von Umgebungsvariablen und PluginTestHost

Eine Anwendung kann Umgebungsvariablen als eigene Konfigurationsschnittstelle verwenden. Sie muss
diese jedoch an ihrer Composition Root lesen und validieren und danach `PluginRuntimeConfig` sowie
`ProcessExecutorConfig` explizit an `PluginHost` übergeben. Das EZF-Backend übersetzt beispielsweise
`EZF_PLUGIN_PROCESS_WORKERS` in die Mindestanzahl (`1..=16`) und
`EZF_PLUGIN_PROCESS_MAX_WORKERS` in das optionale Maximum (mindestens Mindestanzahl, höchstens `16`).
Weitere backendseitige Einstellungen sind:

- `EZF_PLUGIN_PROCESS_SCALE_UP_IN_FLIGHT_PER_WORKER`
- `EZF_PLUGIN_PROCESS_SCALE_UP_COOLDOWN_MS`
- `EZF_PLUGIN_PROCESS_SCALE_DOWN_IDLE_MS`
- `EZF_PLUGIN_PROCESS_SCALE_DOWN_COOLDOWN_MS`
- `EZF_PLUGIN_PROCESS_SUPERVISOR_INTERVAL_MS`
- `EZF_PLUGIN_PROCESS_RESTART_BACKOFF_INITIAL_MS`
- `EZF_PLUGIN_PROCESS_RESTART_BACKOFF_MAX_MS`
- `EZF_PLUGIN_PROCESS_MAX_CAPABILITY_REQUESTS_PER_CALL`

Dies sind Einstellungen des Anwendungsadapters und keine Umgebungsvariablen, die von der Platform-
Crate selbst eingelesen werden. Änderungen an der Prozessumgebung nach der Erzeugung einer
`PluginHostInstance` ändern deren bereits übernommene Konfiguration nicht.

`PluginTestHost` bietet eine eigene CLI-Übersetzung über `--process-workers <n>` und
`--max-process-workers <n>` (jeweils `1..=16`; das Maximum darf nicht kleiner als das Minimum sein).
