//! Explicit process-executor and worker launch configuration.
//!
//! This module intentionally does not read environment variables. The application composition
//! root (or a CLI adapter) translates deployment settings into these typed values before creating
//! a PluginHostInstance.

use PluginIpc::SandboxProfile;
use std::{ collections::BTreeMap, ffi::OsString, path::PathBuf, time::Duration };

const DEFAULT_CANCEL_GRACE: Duration = Duration::from_millis(500);
const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
const MIN_CANCEL_GRACE: Duration = Duration::from_millis(10);
const MAX_CANCEL_GRACE: Duration = Duration::from_secs(30);
const MIN_SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(100);
const MAX_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_MAX_CAPABILITY_REQUESTS_PER_CALL: u32 = 4_096;
const MAX_CONFIGURED_CAPABILITY_REQUESTS_PER_CALL: u32 = 16_384;
const DEFAULT_SCALE_UP_IN_FLIGHT_PER_WORKER: usize = 2;
const DEFAULT_SCALE_UP_COOLDOWN: Duration = Duration::from_secs(5);
const DEFAULT_SCALE_DOWN_COOLDOWN: Duration = Duration::from_secs(30);
const DEFAULT_SCALE_DOWN_IDLE_AFTER: Duration = Duration::from_secs(300);
const DEFAULT_SUPERVISOR_POLL_INTERVAL: Duration = Duration::from_millis(250);
const DEFAULT_RESTART_BACKOFF_INITIAL: Duration = Duration::from_secs(1);
const DEFAULT_RESTART_BACKOFF_MAX: Duration = Duration::from_secs(30);

/// Sandbox policy and filesystem/network permissions for process-backed plugins.
#[derive(Debug, Clone, Default)]
pub struct SandboxConfig {
    /// Default profile used when no plugin-specific profile is configured.
    pub default_profile: Option<SandboxProfile>,
    /// Optional profile overrides keyed by canonical absolute plugin-library path.
    /// If this map is non-empty, every loaded plugin must have an entry.
    pub profiles_by_plugin: BTreeMap<PathBuf, SandboxProfile>,
    /// Requires a per-plugin profile mapping even when the map is empty. This preserves the
    /// distinction between an absent legacy mapping and an explicitly configured empty mapping.
    pub require_per_plugin_profile: bool,
    /// Additional filesystem paths readable by the worker.
    pub extra_read_paths: Vec<PathBuf>,
    /// Trusted dynamic-library search paths. These are also added to the read allowlist.
    pub library_paths: Vec<PathBuf>,
    /// Outbound TCP destination ports allowed for DataSource workers.
    pub datasource_tcp_ports: Vec<u16>,
    /// True only when a deployment firewall/container enforces destination-IP egress policy.
    pub datasource_egress_policy_acknowledged: bool,
    /// Explicit opt-in for development-only execution without an OS sandbox.
    pub allow_unconfined: bool,
}

/// Explicit values passed to a worker process.
///
/// Enforced sandbox modes clear the inherited environment and pass only these variables.
/// DevelopmentUnconfined intentionally retains the parent environment for local debugging and
/// overlays these explicitly configured values.
#[derive(Debug, Clone, Default)]
pub struct WorkerEnvironment {
    pub variables: BTreeMap<String, OsString>,
}

/// All inputs that control one ProcessExecutor launch.
///
/// `worker_binary == None` means resolve `ezf-plugin-worker` beside the current host executable
/// (with the Cargo `target/<profile>` fallback for test executables). The executor does not read
/// environment variables when consuming this configuration.
#[derive(Debug, Clone)]
pub struct ProcessExecutorConfig {
    pub worker_binary: Option<PathBuf>,
    pub sandbox: SandboxConfig,
    pub cancellation_grace: Duration,
    pub shutdown_timeout: Duration,
    /// Maximum number of host capabilities a single top-level plugin operation may request.
    /// Requests beyond this soft limit are rejected with `ResourceLimitExceeded`; the worker is
    /// kept alive so one oversized operation does not take down its process or the whole pool.
    pub max_capability_requests_per_call: u32,
    /// Maximum number of process workers after automatic scale-up. `None` disables automatic
    /// scale-up and keeps the configured `PluginRuntimeConfig::process_worker_count` as the pool
    /// size. The configured process count remains the minimum pool size in all cases.
    pub max_worker_count: Option<usize>,
    /// Scale up when every live worker has at least this many admitted calls (including calls
    /// waiting at that worker's single-flight IPC gate).
    pub scale_up_in_flight_per_worker: usize,
    /// Minimum interval between scale-up decisions.
    pub scale_up_cooldown: Duration,
    /// Minimum interval between scale-down decisions to avoid repeated churn.
    pub scale_down_cooldown: Duration,
    /// A process worker may be retired only after this idle duration and only when it owns no
    /// session-affinity assignments.
    pub scale_down_idle_after: Duration,
    /// Polling interval for worker supervision, restart, and scaling decisions.
    pub supervisor_poll_interval: Duration,
    /// First restart delay after an unexpected worker exit. Retries use capped exponential backoff.
    pub restart_backoff_initial: Duration,
    /// Maximum restart delay after repeated worker failures.
    pub restart_backoff_max: Duration,
    pub worker_environment: WorkerEnvironment,
}

impl Default for ProcessExecutorConfig {
    fn default() -> Self {
        Self {
            worker_binary: None,
            sandbox: SandboxConfig::default(),
            cancellation_grace: DEFAULT_CANCEL_GRACE,
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            max_capability_requests_per_call: DEFAULT_MAX_CAPABILITY_REQUESTS_PER_CALL,
            max_worker_count: None,
            scale_up_in_flight_per_worker: DEFAULT_SCALE_UP_IN_FLIGHT_PER_WORKER,
            scale_up_cooldown: DEFAULT_SCALE_UP_COOLDOWN,
            scale_down_cooldown: DEFAULT_SCALE_DOWN_COOLDOWN,
            scale_down_idle_after: DEFAULT_SCALE_DOWN_IDLE_AFTER,
            supervisor_poll_interval: DEFAULT_SUPERVISOR_POLL_INTERVAL,
            restart_backoff_initial: DEFAULT_RESTART_BACKOFF_INITIAL,
            restart_backoff_max: DEFAULT_RESTART_BACKOFF_MAX,
            worker_environment: WorkerEnvironment::default(),
        }
    }
}

impl ProcessExecutorConfig {
    /// Validates time budgets and the explicitly configured worker path.
    /// Filesystem and sandbox policy validation happens immediately before worker creation,
    /// after the concrete plugin-library path is known.
    pub fn validate(&self) -> Result<(), String> {
        if self.cancellation_grace < MIN_CANCEL_GRACE || self.cancellation_grace > MAX_CANCEL_GRACE {
            return Err(
                format!(
                    "process cancellation grace must be between {:?} and {:?}",
                    MIN_CANCEL_GRACE,
                    MAX_CANCEL_GRACE
                )
            );
        }
        if
            self.shutdown_timeout < MIN_SHUTDOWN_TIMEOUT ||
            self.shutdown_timeout > MAX_SHUTDOWN_TIMEOUT
        {
            return Err(
                format!(
                    "process shutdown timeout must be between {:?} and {:?}",
                    MIN_SHUTDOWN_TIMEOUT,
                    MAX_SHUTDOWN_TIMEOUT
                )
            );
        }
        if self.max_capability_requests_per_call == 0 ||
            self.max_capability_requests_per_call > MAX_CONFIGURED_CAPABILITY_REQUESTS_PER_CALL
        {
            return Err(format!(
                "max_capability_requests_per_call must be between 1 and {MAX_CONFIGURED_CAPABILITY_REQUESTS_PER_CALL}"
            ));
        }
        if self.max_worker_count.is_some_and(|count| count == 0 || count > 16) {
            return Err("max_worker_count must be between 1 and 16 when configured".to_owned());
        }
        if self.scale_up_in_flight_per_worker == 0 || self.scale_up_in_flight_per_worker > 64 {
            return Err("scale_up_in_flight_per_worker must be between 1 and 64".to_owned());
        }
        if self.scale_up_cooldown < Duration::from_millis(100) ||
            self.scale_up_cooldown > Duration::from_secs(600)
        {
            return Err("scale_up_cooldown must be between 100ms and 10min".to_owned());
        }
        if self.scale_down_cooldown < Duration::from_millis(100) ||
            self.scale_down_cooldown > Duration::from_secs(600)
        {
            return Err("scale_down_cooldown must be between 100ms and 10min".to_owned());
        }
        if self.scale_down_idle_after < Duration::from_secs(1) ||
            self.scale_down_idle_after > Duration::from_secs(86_400)
        {
            return Err("scale_down_idle_after must be between 1s and 24h".to_owned());
        }
        if self.supervisor_poll_interval < Duration::from_millis(50) ||
            self.supervisor_poll_interval > Duration::from_secs(10)
        {
            return Err("supervisor_poll_interval must be between 50ms and 10s".to_owned());
        }
        if self.restart_backoff_initial < Duration::from_millis(100) ||
            self.restart_backoff_initial > Duration::from_secs(60)
        {
            return Err("restart_backoff_initial must be between 100ms and 60s".to_owned());
        }
        if self.restart_backoff_max < self.restart_backoff_initial ||
            self.restart_backoff_max > Duration::from_secs(600)
        {
            return Err("restart_backoff_max must be >= restart_backoff_initial and <= 10min".to_owned());
        }
        if let Some(worker) = self.worker_binary.as_ref() {
            if !worker.is_absolute() {
                return Err(
                    "ProcessExecutorConfig.worker_binary must be an absolute path".to_owned()
                );
            }
            if !worker.is_file() {
                return Err(
                    format!(
                        "ProcessExecutorConfig.worker_binary does not name a file: {}",
                        worker.display()
                    )
                );
            }
        }
        if self.sandbox.datasource_tcp_ports.iter().any(|port| *port == 0) {
            return Err("DataSource TCP ports must be between 1 and 65535".to_owned());
        }
        if self.sandbox.datasource_tcp_ports.len() > 32 {
            return Err("DataSource TCP port allowlist may contain at most 32 ports".to_owned());
        }
        if self.sandbox.profiles_by_plugin.keys().any(|path| !path.is_absolute()) {
            return Err(
                "SandboxConfig.profiles_by_plugin keys must be absolute canonical plugin paths".to_owned()
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::ProcessExecutorConfig;
    use std::time::Duration;

    #[test]
    fn default_process_configuration_is_valid() {
        let config = ProcessExecutorConfig::default();
        assert!(config.validate().is_ok());
        assert_eq!(config.max_capability_requests_per_call, 4_096);
    }

    #[test]
    fn capability_request_budget_is_bounded() {
        let mut config = ProcessExecutorConfig::default();
        config.max_capability_requests_per_call = 0;
        assert!(config.validate().is_err());
        config.max_capability_requests_per_call = 16_385;
        assert!(config.validate().is_err());
        config.max_capability_requests_per_call = 8_192;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn dynamic_worker_management_configuration_is_bounded() {
        let mut config = ProcessExecutorConfig::default();
        assert!(config.validate().is_ok());

        config.max_worker_count = Some(0);
        assert!(config.validate().is_err());
        config.max_worker_count = Some(17);
        assert!(config.validate().is_err());
        config.max_worker_count = Some(4);
        assert!(config.validate().is_ok());

        config.scale_up_in_flight_per_worker = 0;
        assert!(config.validate().is_err());
        config.scale_up_in_flight_per_worker = 2;
        config.scale_down_cooldown = Duration::from_millis(50);
        assert!(config.validate().is_err());
        config.scale_down_cooldown = Duration::from_secs(30);
        config.restart_backoff_max = Duration::from_millis(100);
        assert!(config.validate().is_err());
    }

    #[test]
    fn cancellation_grace_is_bounded() {
        let mut config = ProcessExecutorConfig::default();
        config.cancellation_grace = Duration::ZERO;
        assert!(config.validate().is_err());
    }

    #[test]
    fn shutdown_timeout_is_bounded() {
        let mut config = ProcessExecutorConfig::default();
        config.shutdown_timeout = Duration::from_secs(60);
        assert!(config.validate().is_err());
    }

    #[test]
    fn configured_worker_binary_must_be_absolute() {
        let mut config = ProcessExecutorConfig::default();
        config.worker_binary = Some("./ezf-plugin-worker".into());
        assert!(config.validate().is_err());
    }

    #[test]
    fn datasource_port_list_is_bounded_and_rejects_zero() {
        let mut config = ProcessExecutorConfig::default();
        config.sandbox.datasource_tcp_ports = vec![0];
        assert!(config.validate().is_err());

        config.sandbox.datasource_tcp_ports = (1..=33).collect();
        assert!(config.validate().is_err());
    }

    #[test]
    fn per_plugin_sandbox_profile_keys_must_be_absolute() {
        let mut config = ProcessExecutorConfig::default();
        config.sandbox.profiles_by_plugin.insert(
            "relative/plugin.so".into(),
            PluginIpc::SandboxProfile::DomainPlugin
        );
        assert!(config.validate().is_err());
    }

    #[test]
    fn explicit_empty_per_plugin_mapping_is_preserved() {
        let mut config = ProcessExecutorConfig::default();
        config.sandbox.require_per_plugin_profile = true;
        assert!(config.sandbox.profiles_by_plugin.is_empty());
        assert!(config.validate().is_ok());
    }
}
