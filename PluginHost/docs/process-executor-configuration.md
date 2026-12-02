# ProcessExecutor-Konfiguration

Der `ProcessExecutor` liest keine EZF-Deployment-Umgebungsvariablen. Sämtliche Launch-Parameter
werden über `PluginHostConfig::process_executor` an die Runtime übergeben.

```rust
use PluginHost::PluginHostInstance::{
    PluginExecutorSelection, PluginHostConfig, PluginHostInstance,
    PluginRuntimeConfig, ProcessExecutorConfig, SandboxConfig, SandboxProfile,
};
use std::{path::PathBuf, time::Duration};

let mut process = ProcessExecutorConfig::default();
process.worker_binary = Some(PathBuf::from("/absolute/path/to/ezf-plugin-worker"));
process.cancellation_grace = Duration::from_millis(500);
process.shutdown_timeout = Duration::from_secs(2);
process.max_capability_requests_per_call = 4_096;
process.max_worker_count = Some(4); // None keeps the configured minimum fixed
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
    runtime: PluginRuntimeConfig::default(),
    executor: PluginExecutorSelection::Process,
    process_executor: process,
});
```

For process mode, configure the number of child processes through `PluginRuntimeConfig`:

```rust
let mut runtime = PluginRuntimeConfig::default();
runtime.process_worker_count = 4;
```

Each process owns an independent plugin instance and handles one top-level IPC operation at a
time. `PluginRuntimeConfig::process_worker_count` is the minimum pool size. The effective target may
automatically grow up to `ProcessExecutorConfig::max_worker_count`. Effective plugin parallelism is
bounded by `min(worker_threads, max_concurrent_calls, live_worker_process_count)`. Requests with the
same non-empty `principal.session_id` stay on the same worker until `on_session_closed` succeeds;
this preserves process-local session caches. If a worker exits, all affinity entries for that
process are invalidated because its local cache is already lost; subsequent requests may be routed
to a surviving/replacement process and must rebuild state through the plugin's normal cache-miss or
reload path. The current request is never replayed on another process. Session-close callbacks are
routed to the owning process. Stateless operations use least-in-flight worker selection. Unload and
destroy are applied to every live process in the pool.

The default minimum count is `1` for backwards compatibility. Automatic scale-up is opt-in: if
`max_worker_count` is `None`, the configured minimum is also the maximum. EZF-Backend exposes the
minimum as `EZF_PLUGIN_PROCESS_WORKERS` (range 1–16) and the maximum as
`EZF_PLUGIN_PROCESS_MAX_WORKERS` (range minimum–16). Scale-up adds one process when the entire
current target pool is live and every worker has at least `scale_up_in_flight_per_worker` admitted
calls, subject to `scale_up_cooldown`. Scale-down removes at most one worker per
`scale_down_cooldown`, and only when it has been idle for `scale_down_idle_after`, has no active
calls, and owns no session-affinity entries. The pool never shrinks below its configured minimum.

Exited workers are replaced by the supervisor using capped exponential backoff from
`restart_backoff_initial` to `restart_backoff_max`. A worker that remains stable for 60 seconds has
its restart counter reset. Repeated start failures continue to back off; there is no tight restart
loop. During partial outage, surviving workers continue to accept calls and health is degraded; a
fully recovered pool returns to Ready automatically. If all workers are unavailable, calls fail
until a replacement becomes available. The supervisor never repeats an in-flight plugin operation,
because an operation may already have performed non-idempotent side effects before the process
exited. Pool shutdown stops the supervisor before lifecycle callbacks are sent to all remaining
workers.

Increasing the maximum creates additional independent plugin instances, so plugins with
process-local global state or external side effects must be reviewed before enabling autoscaling.

## Konfigurationsfelder

- `worker_binary`: Optionaler absoluter Pfad zum `ezf-plugin-worker`. `None` sucht das Worker-Binary
  neben dem Host-Executable bzw. im Cargo-Testlayout unter `target/<profile>`.
- `sandbox.default_profile`: Standardprofil (`DomainPlugin`, `DataSourcePlugin` oder
  `DevelopmentUnconfined`).
- `sandbox.profiles_by_plugin`: optionale Profile pro kanonischem absolutem Plugin-Pfad. Ist die Map
  nicht leer, muss jeder Prozessmodus-Pluginpfad darin vorhanden sein.
- `sandbox.require_per_plugin_profile`: erzwingt die per-Plugin-Zuordnung auch dann, wenn die Map
  leer ist.
- `sandbox.extra_read_paths`: zusätzliche, eng begrenzte Dateisystem-Lesepfade.
- `sandbox.library_paths`: vertrauenswürdige dynamische Library-Suchpfade; sie werden ebenfalls als
  Lesepfade freigegeben und müssen sichere Verzeichnisrechte besitzen.
- `sandbox.datasource_tcp_ports`: erlaubte Zielports für DataSource-Worker.
- `sandbox.datasource_egress_policy_acknowledged`: bestätigt, dass eine Firewall oder Container-Policy
  die Ziel-IP-Beschränkung außerhalb von seccomp erzwingt.
- `sandbox.allow_unconfined`: explizite Freigabe des Development-only-Modus ohne OS-Sandbox.
- `worker_environment.variables`: explizite Worker-Umgebungsvariablen. Die Runtime validiert Namen
  und verbietet Loader-/Runtime-Steuerungsvariablen; für Domain-Plugins werden zusätzlich
  secret-/datenbankähnliche Variablennamen abgelehnt.
- `cancellation_grace` und `shutdown_timeout`: Zeitfenster für Cancellation- und Shutdown-Eskalation.
- `max_capability_requests_per_call`: Soft-Limit für Datenbank-/Host-Capability-Aufrufe je Top-Level-Operation (Standard `4096`, Wertebereich `1–16384`). Oberhalb des Soft-Limits erhält das Plugin `ResourceLimitExceeded`; der Worker bleibt für Folgeaufrufe aktiv. Erst das separate absolute Sicherheitslimit von `32768` Capability-Nachrichten pro Aufruf beendet einen Worker, der auch nach wiederholten Ablehnungen weiterflutet.
- `PluginRuntimeConfig::process_worker_count`: Mindestanzahl unabhängiger PluginWorker-Prozesse je
  Plugin; Standard ist `1`.
- `max_worker_count`: Maximale Poolgröße (1–16). `None` deaktiviert automatische Skalierung.
- `scale_up_in_flight_per_worker`: Auslastungsschwelle, ab der jeder Worker als gesättigt gilt.
- `scale_up_cooldown`: Mindestabstand zwischen Scale-up-Entscheidungen.
- `scale_down_idle_after`: Mindest-Leerlaufzeit vor einer möglichen Worker-Entfernung.
- `scale_down_cooldown`: Mindestabstand zwischen Scale-down-Entscheidungen.
- `supervisor_poll_interval`: Polling-Intervall für Prozessüberwachung, Restart und Skalierung.
- `restart_backoff_initial` / `restart_backoff_max`: Grenzen der exponentiellen Restart-Verzögerung.

Die Zeitbudgets werden auf 10 ms bis 30 s bzw. 100 ms bis 15 s begrenzt. DataSource-Worker benötigen
zusätzlich eine nichtleere TCP-Portliste (1 bis 32 Ports) und die externe Egress-Policy-Bestätigung.

## Environment-Übersetzung

Die Anwendung darf weiterhin Umgebungsvariablen als Deployment-Konfiguration verwenden. Sie liest
und validiert diese aber an ihrer Composition Root (im EZF-Backend beispielsweise
`BackendSrv::plugin_host_config`) und übergibt danach `PluginRuntimeConfig` und
`ProcessExecutorConfig` explizit an den Host. `EZF_PLUGIN_PROCESS_WORKERS` steuert die Mindestanzahl (1–16),
`EZF_PLUGIN_PROCESS_MAX_WORKERS` die optionale Maximalanzahl (muss mindestens der Mindestanzahl
entsprechen). Weitere dynamische Einstellungen sind `EZF_PLUGIN_PROCESS_SCALE_UP_IN_FLIGHT_PER_WORKER`,
`EZF_PLUGIN_PROCESS_SCALE_UP_COOLDOWN_MS`, `EZF_PLUGIN_PROCESS_SCALE_DOWN_IDLE_MS`,
`EZF_PLUGIN_PROCESS_SCALE_DOWN_COOLDOWN_MS`, `EZF_PLUGIN_PROCESS_SUPERVISOR_INTERVAL_MS`,
`EZF_PLUGIN_PROCESS_RESTART_BACKOFF_INITIAL_MS` und `EZF_PLUGIN_PROCESS_RESTART_BACKOFF_MAX_MS`.
`EZF_PLUGIN_PROCESS_MAX_CAPABILITY_REQUESTS_PER_CALL`
setzt das Capability-Soft-Limit je Plugin-Aufruf (Standard `4096`, Wertebereich `1–16384`).
`PluginTestHost` besitzt eine eigene CLI-seitige Konfigurationsübersetzung und unterstützt
`--process-workers <n>` (1–16) sowie `--max-process-workers <n>` (1–16). Änderungen an der
Prozessumgebung nach Erzeugung einer Host-Instanz beeinflussen deren Konfiguration nicht.
