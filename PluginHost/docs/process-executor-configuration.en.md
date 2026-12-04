# ProcessExecutor configuration

`PluginHost` does not read EZF deployment environment variables. All worker-launch settings are
passed to the runtime through `PluginHostConfig::process_executor`. The application composition
root (or a CLI adapter such as `PluginTestHost`) translates its own settings into these typed
configuration structures before creating the host instance.

## Minimal configuration

```rust
use PluginHost::PluginHostInstance::{
    PluginExecutorSelection, PluginHostConfig, PluginHostInstance,
    PluginRuntimeConfig, ProcessExecutorConfig, SandboxConfig, SandboxProfile,
};
use std::{path::PathBuf, time::Duration};

let mut runtime = PluginRuntimeConfig::default();
runtime.process_worker_count = 2; // minimum number of independent processes per plugin

let mut process = ProcessExecutorConfig::default();
process.worker_binary = Some(PathBuf::from("/absolute/path/to/ezf-plugin-worker"));
process.cancellation_grace = Duration::from_millis(500);
process.shutdown_timeout = Duration::from_secs(2);
process.max_capability_requests_per_call = 4_096;
process.max_worker_count = Some(4); // None disables automatic scale-up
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

The `worker_binary` override is optional. When it is `None`, the host resolves
`ezf-plugin-worker` beside the host executable, with a Cargo `target/<profile>` fallback for test
executables. A configured path must be absolute and point to a file.

## Pool and dispatch semantics

`PluginRuntimeConfig::process_worker_count` is the minimum number of child processes created for
each plugin. It defaults to `1` for backwards compatibility. `ProcessExecutorConfig::max_worker_count`
sets the optional automatic scale-up ceiling. `None` means the pool remains at its configured
minimum; when set, the maximum must be between that minimum and `16`.

Each process owns an independent plugin instance and processes one top-level IPC operation at a
time. The pool distributes operations across processes. Effective plugin parallelism is bounded
by:

```text
min(worker_threads, max_concurrent_calls, live_worker_process_count)
```

The runtime worker queue and admission limit remain in force in process mode. A call waiting for
its selected child process still occupies host-side dispatch capacity and counts as admitted work.

Requests with the same non-empty `principal.session_id` are routed to the same worker until
`on_session_closed` succeeds. This preserves process-local session caches. Session-close callbacks
are sent to the process which owns the session. Stateless operations use least-in-flight worker
selection. When a worker exits, all session-affinity entries for that process are invalidated; the
plugin must rebuild lost process-local state through its normal cache-miss or reload path.

The pool supervisor replaces exited workers using capped exponential backoff from
`restart_backoff_initial` to `restart_backoff_max`. A worker that remains alive for 60 seconds has
its restart counter reset. During a partial outage, surviving workers continue accepting calls and
plugin health is degraded. Once the target pool has recovered, health can return to Ready. If no
worker is alive, calls fail until a replacement is available.

The supervisor never replays an in-flight plugin operation on another process. The failed
operation may already have performed a non-idempotent side effect, so retry policy belongs to the
caller or plugin protocol. Pool shutdown stops supervision before lifecycle callbacks are sent to
all remaining workers. Unload and destroy are applied to each live process; a process that cannot
be stopped cleanly is reported as a non-graceful unload rather than silently treated as success.

## Automatic scaling

Automatic scale-up is opt-in. It adds one process only when the entire current target pool is live,
every live worker has at least `scale_up_in_flight_per_worker` admitted calls, and the scale-up
cooldown has elapsed. The default saturation threshold is `2` in-flight calls per worker and the
default scale-up cooldown is `5` seconds.

Scale-down removes at most one worker per cooldown. A worker is eligible only after it has been
idle for `scale_down_idle_after`, has no active calls and owns no session-affinity entries. The
pool never shrinks below its configured minimum. Defaults are `300` seconds idle time and `30`
seconds scale-down cooldown.

Increasing the maximum creates additional independent plugin instances. Before enabling automatic
scale-up, verify that the plugin's process-local state, cache behavior, session handling and
external side effects remain correct with multiple instances.

## Defaults and validation ranges

| Setting | Default | Accepted range / behavior |
|---|---:|---|
| `process_worker_count` | `1` | `1..=16`; minimum processes per plugin |
| `max_worker_count` | `None` | `None` disables scaling; otherwise minimum..`16` |
| `cancellation_grace` | `500 ms` | `10 ms..=30 s` |
| `shutdown_timeout` | `2 s` | `100 ms..=15 s` |
| `max_capability_requests_per_call` | `4,096` | Soft limit `1..=16,384` |
| `scale_up_in_flight_per_worker` | `2` | `1..=64` |
| `scale_up_cooldown` | `5 s` | `100 ms..=10 min` |
| `scale_down_idle_after` | `300 s` | `1 s..=24 h` |
| `scale_down_cooldown` | `30 s` | `100 ms..=10 min` |
| `supervisor_poll_interval` | `250 ms` | `50 ms..=10 s` |
| `restart_backoff_initial` | `1 s` | `100 ms..=60 s` |
| `restart_backoff_max` | `30 s` | At least initial backoff and at most `10 min` |

Capability-request accounting applies to each top-level plugin operation. Requests above the
configured soft limit receive `ResourceLimitExceeded`; the worker remains available for later
operations. A separate hard ceiling of `32,768` capability messages per operation terminates a
worker that continues flooding the channel after repeated rejections. This hard ceiling is not a
configurable tuning parameter.

## Configuration fields

- `worker_binary`: optional absolute path to `ezf-plugin-worker`. When absent, the host performs
  executable-relative and Cargo test-layout resolution.
- `sandbox.default_profile`: default profile used when no per-plugin profile is supplied:
  `DomainPlugin`, `DataSourcePlugin` or `DevelopmentUnconfined`.
- `sandbox.profiles_by_plugin`: optional profile map keyed by canonical absolute plugin-library
  path. When non-empty, every process-mode plugin must have an entry.
- `sandbox.require_per_plugin_profile`: requires an explicit per-plugin mapping even when the map
  is empty.
- `sandbox.extra_read_paths`: additional, narrowly scoped filesystem read paths.
- `sandbox.library_paths`: trusted dynamic-library search paths; they are also added to the read
  allowlist and must have safe directory permissions.
- `sandbox.datasource_tcp_ports`: allowed outbound TCP destination ports for DataSource workers;
  at most 32 non-zero ports may be configured.
- `sandbox.datasource_egress_policy_acknowledged`: confirms that an external firewall/container
  policy restricts destination IPs. The worker cannot verify those external rules.
- `sandbox.allow_unconfined`: explicit opt-in to the development-only mode without an OS sandbox.
- `worker_environment.variables`: explicit environment variables passed to the worker. The runtime
  validates variable names and rejects loader/runtime control variables; Domain plugins are also
  prevented from receiving secret-/database-like names.
- `cancellation_grace` and `shutdown_timeout`: bounded cancellation and worker-shutdown budgets.
- `max_capability_requests_per_call`: configurable per-operation soft budget for host capabilities.
- `max_worker_count` and the `scale_*` / `restart_backoff_*` fields: process-pool scaling and
  supervisor behavior described above.

DataSource workers require a non-empty TCP port allowlist (1–32 ports) and an explicit acknowledgement
that IP-level egress policy is enforced externally. The process executor validates these settings
before starting workers. Platform-specific filesystem and sandbox validation occurs when the
concrete plugin-library path is known.

## Environment translation and PluginTestHost

The application may use environment variables as its own configuration interface, but it must
read and validate them at its composition root and then pass `PluginRuntimeConfig` and
`ProcessExecutorConfig` explicitly to `PluginHost`. For example, the EZF backend translates
`EZF_PLUGIN_PROCESS_WORKERS` to the minimum count (`1..=16`) and
`EZF_PLUGIN_PROCESS_MAX_WORKERS` to the optional maximum (at least the minimum and at most `16`).
Additional backend-side settings are:

- `EZF_PLUGIN_PROCESS_SCALE_UP_IN_FLIGHT_PER_WORKER`
- `EZF_PLUGIN_PROCESS_SCALE_UP_COOLDOWN_MS`
- `EZF_PLUGIN_PROCESS_SCALE_DOWN_IDLE_MS`
- `EZF_PLUGIN_PROCESS_SCALE_DOWN_COOLDOWN_MS`
- `EZF_PLUGIN_PROCESS_SUPERVISOR_INTERVAL_MS`
- `EZF_PLUGIN_PROCESS_RESTART_BACKOFF_INITIAL_MS`
- `EZF_PLUGIN_PROCESS_RESTART_BACKOFF_MAX_MS`
- `EZF_PLUGIN_PROCESS_MAX_CAPABILITY_REQUESTS_PER_CALL`

These are application-adapter settings, not environment variables parsed by the Platform crate.
Changing the process environment after a `PluginHostInstance` has been constructed does not alter
that instance's captured configuration.

`PluginTestHost` provides its own CLI translation through `--process-workers <n>` and
`--max-process-workers <n>` (each `1..=16`; the maximum must not be smaller than the minimum).
