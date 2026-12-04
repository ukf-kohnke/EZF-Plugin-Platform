# EZF Plugin Platform

[Deutsche Dokumentation](README_DE.md) · [Plugin SDK](Plugin-SDK/README.md) · [Plugin Test Host](PluginTestHost/README.md) · [Plugin Worker](PluginWorker/README.md)

`EZF-Plugin-Platform` is the reusable Rust workspace for hosting, executing, and testing EZF plugins. It contains the plugin runtime, ABI execution core, process-worker IPC protocol, worker executable, standalone test host, and shared filter contracts. It is not the EZF application backend: HTTP routing, authentication, application configuration, deployment layout, and domain-specific use cases remain in the consuming application and its plugins.

The nested `Plugin-SDK` Git submodule is an independent Cargo workspace and owns its own `README.md` and `README_DE.md`. This document covers the platform around that SDK; it intentionally does not replace or duplicate the SDK documentation.

## Current source baseline

| Item | Current source value |
|---|---|
| Platform workspace version | `1.0.19` |
| Rust edition | `2024` |
| Cargo resolver | `2` |
| Plugin ABI | ABI V2 (`InstantiateV2`, ABI version `2`) |
| Logical plugin contract | SDK contract `12`; host accepts manifest contracts `8..=12` (description v9, endpoint authorization v10, scoped authorization v11, error display handling v12) |
| Host/worker IPC | Protocol `1.0` |
| Default executor | `InProcess` |
| Worker package / binary | `PluginWorker` `1.0.5` / `ezf-plugin-worker` |
| Test-host package / binary | `PluginTestHost` / `ezf-plugin-test-host` |
| Nested SDK workspace version | `1.0.8` |

The platform package version, SDK package version, manifest contract version, and binary ABI version describe different compatibility boundaries. Do not increment or compare them as though they were one version. Contract compatibility is feature-aware: optional descriptions require contract 9, endpoint authorization metadata requires 10, scoped authorization metadata requires 11, and endpoint-error display handling requires 12.

## Workspace components

The root `Cargo.toml` includes the following workspace members. `Plugin-SDK` is explicitly excluded and is built/tested as its own workspace.

| Crate | Package version | Responsibility |
|---|---:|---|
| `PluginHost` | `1.0.19` | Explicitly configured host instance, plugin catalog/registry, endpoint index, loading policy, lifecycle, health, DataSource selection, and executor selection. |
| `PluginExecutionCore` | `1.0.19` | Shared native-library loading and ABI V2 calls, ABI layout checks, response-buffer ownership and freeing. |
| `PluginIpc` | `1.0.19` | Versioned IPC messages, bounded frame encoding/decoding, request correlation and capability protocol types. It does not spawn processes or load plugins. |
| `PluginWorker` | `1.0.5` | `ezf-plugin-worker` process that loads and invokes one plugin library and serves host-brokered capabilities. |
| `PluginTestHost` | `1.0.19` | `ezf-plugin-test-host` CLI for inspecting, invoking and scenario-testing a plugin outside `BackendSrv`. |
| `FilterContracts` | `1.0.19` | Shared, database-independent filtering, sorting, column and pagination data structures. |

### Component boundaries

- **`PluginHost`** owns one `PluginHostInstance`. The instance captures its plugin root, executor choice, runtime limits, DataSource selection, database capability callback, catalog, and lifecycle state. Separate instances do not share a process-global registry or database callback. Logging is a separate boundary: ABI V2 does not provide host context in the logger callback, and the SDK logger is global per loaded plugin image. The host therefore supplies the same stable callback for all instances and forwards plugin logs to the application logger. The SDK rejects a different callback rather than silently retaining the first; separate per-host log sinks require a future ABI extension.
- **`PluginExecutionCore`** is the common ABI V2 dynamic-library execution layer used by the in-process host and worker. It owns the library for the plugin lifetime and handles plugin-owned response buffers according to the ABI contract.
- **`PluginIpc`** defines the worker wire protocol. The current protocol is version `1.0`; the fixed header is 36 bytes, the default control section is limited to 1 MiB, and the default payload section to 64 MiB.
- **`PluginWorker`** runs outside the backend process in process mode. It loads the plugin through `PluginExecutionCore` and brokers database/log requests through IPC. It does not expose HTTP routes and does not own the host's plugin catalog.
- **`PluginTestHost`** exercises the same host/runtime path from a CLI. It supports deterministic database fixtures or a separately loaded live `DataSource` plugin.
- **`FilterContracts`** is a neutral filter/query model shared by domain components. It is not part of `Plugin-SDK` and does not define the plugin ABI or database capability contract.

## Runtime and execution modes

Consumers construct a `PluginHostConfig` and pass it to `PluginHostInstance::new`. The host library deliberately does not read deployment environment variables or application-specific configuration. The application composition root (or a CLI adapter such as `PluginTestHost`) translates its own settings into the typed host configuration.

`PluginHostConfig` includes the plugin root, `PluginRuntimeConfig`, executor selection (`InProcess` or `Process`) and `ProcessExecutorConfig`.

| Mode | Execution | Current constraints |
|---|---|---|
| `InProcess` | Plugin library is loaded and invoked in the host process through `PluginExecutionCore`. | Plugin calls can run concurrently within the per-plugin worker/admission limits. A plugin panic/error is contained by the runtime boundary, but a native plugin still shares the host process. |
| `Process` | A pool of worker processes loads independent instances of the plugin and exchanges requests with the host using `PluginIpc`. | The current transport uses Unix-domain sockets and is supported on Unix targets. Each worker handles one top-level IPC operation at a time; parallelism comes from multiple processes. Requests with the same non-empty session ID keep process affinity until session close succeeds. |

The default `PluginRuntimeConfig` is 30 seconds for endpoint calls, 10 seconds for unload, 10 seconds for lifecycle callbacks, 16 persistent host-side worker threads, 1 process worker per plugin, 32 admitted calls and queue capacity 24 per plugin. These are defaults, not universal sizing recommendations. In process mode, actual plugin parallelism is additionally bounded by the number of live worker processes. The Process executor defaults to 500 ms cancellation grace, a 2 second worker shutdown timeout and 4,096 host-capability requests per top-level call (soft limit); its configuration is validated against bounded ranges.

A host selects database capability from loaded plugins with manifest kind `DataSource`. Consumers that require database access must make sure exactly one selectable DataSource is loaded; zero or multiple providers make database dispatch unavailable. Domain plugins use the SDK database capability and do not link to a concrete database plugin.

Plugin loading can use `PluginLoadPolicy::required_all()` or `optional_all()` with per-plugin overrides. The policy-aware load API returns a `PluginLoadReport` that distinguishes required from optional failures. `handle_loaded_endpoint` dispatches only to already loaded plugins; `handle_endpoint` retains discovery fallback behavior for compatibility. `PluginHostInstance` also exposes per-plugin health snapshots, a readiness check, the plugin catalog, and an immutable snapshot of active Domain-plugin API endpoints. A health snapshot includes process-pool target/live counts and PIDs, queue and active-call counts, effective parallelism, timeout/failure/rejection counters, and the last error.

## Process worker and sandbox

Process mode launches `ezf-plugin-worker`. `ProcessExecutorConfig` carries the optional absolute worker-binary path, sandbox settings, explicit worker environment, cancellation grace and shutdown timeout. `PluginHost` does not infer these values from EZF-specific environment variables.

Each Unix worker is started in its own process group. This keeps terminal-generated signals such as `Ctrl+C` scoped to the backend foreground process group, allowing the backend shutdown hook to complete the worker IPC unload before the host reaps the child. The host continues to supervise and terminate each worker by PID.

The process worker currently supports these enforced platform profiles:

- Linux `x86_64` and `aarch64`: `DomainPlugin` uses Landlock read-only filesystem rules, a private writable temp directory, seccomp, `no_new_privs`, capability checks, inherited-FD reduction and selected `RLIMIT` controls. `DataSourcePlugin` adds Landlock TCP destination-port rules. These port rules are not an IP allowlist; destination IPs and non-TCP egress still require an external firewall/container policy.
- macOS: M1 implements `DomainPlugin` using Seatbelt/SBPL, read-only filesystem allowlists, a private writable temp directory, denied network/process creation, inherited-FD reduction and selected `RLIMIT` controls. `DataSourcePlugin` remains deliberately unsupported on macOS until M2 implements a separate egress policy. Apple documents `sandbox_init` as deprecated and does not document SBPL as a stable third-party interface; validate the policy on each supported macOS release before production use.
- `DevelopmentUnconfined`: an explicit development/test mode without an OS sandbox. It is not a production isolation boundary.

Enforced mode fails closed when the platform does not provide the required primitives. Linux DataSource profiles require Landlock ABI 4 or later. The worker does not create cgroups or a user namespace, change UID, or enforce a total temporary-storage quota; those remain external responsibilities. See [Plugin Worker](PluginWorker/README.md) for the exact environment variables, limits, and supported controls.

## Standalone plugin test host

Build and run the CLI from the platform workspace:

```bash
cargo build -p PluginTestHost -p PluginWorker
cargo test -p PluginTestHost

# Inspect a compiled plugin library
cargo run -p PluginTestHost -- inspect /absolute/path/to/libmy_plugin.so

# Run a JSON scenario
cargo run -p PluginTestHost -- test /absolute/path/to/libmy_plugin.so \
  --scenario PluginTestHost/examples/scenario.json \
  --executor in-process \
  --output target/plugin-test-report.json
```

The CLI also supports a single `call`, process execution, deterministic database mock rules, an explicitly selected live DataSource plugin, and process-pool sizing through `--process-workers` / `--max-process-workers`. It emits a machine-readable JSON report and uses exit codes `0` (all assertions passed), `1` (test/lifecycle assertion failed), and `2` (invalid input or setup error). A mock state is scoped to one test-host process; a scenario suite is executed sequentially against one selected plugin instance. See [Plugin Test Host](PluginTestHost/README.md) for the complete scenario schema and live-database examples.

## Build and test

Run these commands from the root of this repository (`EZF-Plugin-Platform`):

```bash
# Build all platform workspace members
cargo build --workspace

# Run all workspace tests
cargo test --workspace

# Focus on host/runtime and worker integration
cargo test -p PluginHost
cargo test -p PluginWorker -- --test-threads=1
cargo test -p PluginIpc
cargo test -p PluginTestHost
```

`Plugin-SDK` is excluded from this workspace. Run its own build/tests from `Plugin-SDK/` according to its [English](Plugin-SDK/README.md) or [German](Plugin-SDK/README_DE.md) README. Platform builds that load a real plugin still require a plugin library built for the same operating system/architecture and compatible ABI V2 contract. Tests which use a live DataSource additionally require its plugin-local configuration and an available database.

## Relationship to EZF-Backend

In EZF-Backend this repository is checked out as the `Plugin-Platform` Git submodule. The backend root Cargo workspace excludes the platform root workspace but includes selected packages (notably `PluginWorker`) where needed by its own build. `PluginTestHost` remains a member of the separate platform workspace and should be built with `--manifest-path Plugin-Platform/Cargo.toml` when invoked from the backend root.

The backend supplies application concerns such as Rocket routes, authentication, `ApplicationConfig`, deployment environment parsing and the concrete `MolgenDB` DataSource. The platform supplies the reusable host/runtime, worker and test-host components. For backend-specific integration and the currently exposed API, consult the EZF-Backend repository README when this submodule is checked out inside EZF-Backend.

## Further documentation

- [Plugin Host process-executor configuration](PluginHost/docs/process-executor-configuration.en.md) · [Deutsch](PluginHost/docs/process-executor-configuration.md)
- [Plugin Worker](PluginWorker/README.md) · [German](PluginWorker/README_DE.md)
- [Plugin Test Host](PluginTestHost/README.md) · [German](PluginTestHost/README_DE.md)
- [Plugin SDK](Plugin-SDK/README.md) · [German](Plugin-SDK/README_DE.md)
