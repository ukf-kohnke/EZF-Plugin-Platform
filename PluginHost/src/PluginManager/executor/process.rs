//! Process-backed adapter for `PluginExecutor`.
//!
//! Each process worker runs one plugin request at a time. The ProcessExecutor pool distributes
//! calls across independent worker processes while retaining session affinity.
//! Worker-originated database capabilities are dispatched to a bounded host broker, while logs
//! travel over IPC with host-side plugin identity attached. Calls that exceed their deadline
//! request cooperative cancellation and force-terminate/reap the worker after a bounded grace
//! period. A pool supervisor replaces exited workers using capped exponential backoff; active
//! operations are never replayed on replacement workers.

use super::{ PluginCallContext, PluginCancellationSource, PluginExecutor, PluginLifecycleStatus };
use super::super::runtime::PluginExecutorKind;
use super::super::{ LoadedPlugin, PluginRuntime, PluginRuntimeConfig };
use crate::PluginHostInstance::ProcessExecutorConfig;
use crate::PluginHostInstance::{ with_database_dispatcher, DatabaseDispatcher, PluginManagerError };
use crate::PluginManager::executor::PluginCancellationToken;
use PluginAbi::{
    AbiBuffer,
    AbiSlice,
    PluginCancellationV2,
    PLUGIN_ABI_VERSION_V2,
    PLUGIN_STATUS_OK,
};
use PluginContracts::ApiContract::{
    PluginEndpointError,
    PluginEndpointRequest,
    PluginEndpointResponse,
    PluginLifecycleError,
    PluginManifest,
    PluginSessionContext,
    PluginKind,
    PluginDatabaseCapabilityRequest,
};
use PluginIpc::{
    CancelControl,
    CapabilityKind,
    CapabilityRequestControl,
    CapabilityResultControl,
    FrameLimits,
    HelloControl,
    InitializeControl,
    InitializedControl,
    InvokeControl,
    InvokeOperation,
    IpcErrorCode,
    IpcFrame,
    LoadPluginControl,
    LogControl,
    LogLevel,
    MessageType,
    ProtocolErrorControl,
    ResultControl,
    RuntimeLimits,
    SandboxProfile,
    SandboxReadyControl,
    ShutdownCompleteControl,
    ShutdownControl,
    DEFAULT_MAX_PAYLOAD_BYTES,
    IPC_MAJOR_VERSION,
    IPC_MINOR_VERSION,
};
use std::path::{ Path, PathBuf };
use std::ffi::OsString;
use std::sync::atomic::{ AtomicBool, AtomicU64, AtomicUsize, Ordering };
use std::collections::{ BTreeMap, HashMap };
use std::sync::{ mpsc, Condvar, Mutex };
use std::thread::{ self, JoinHandle };
use std::time::{ Duration, Instant };
use std::{ fs, io };
use std::process::{ Child, Command, ExitStatus, Stdio };
use std::sync::Arc;
use std::os::unix::fs::{ DirBuilderExt, PermissionsExt };
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::net::Shutdown;
use std::os::unix::net::{ UnixListener, UnixStream };

const SOCKET_STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const RECEIVE_POLL_INTERVAL: Duration = Duration::from_millis(10);
const WORKER_BINARY_NAME: &str = "ezf-plugin-worker";
const MAX_DATABASE_CAPABILITY_BYTES: usize = 1024 * 1024;
/// Absolute safety ceiling for a single call, even when the configurable soft budget is raised.
/// The soft budget returns ResourceLimitExceeded to the plugin; this hard ceiling is reserved for
/// workers that continue flooding the capability channel after repeated rejections.
const HARD_MAX_CAPABILITY_REQUESTS_PER_CALL: u32 = 32_768;
const MAX_LOG_MESSAGES_PER_CALL: u32 = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CapabilityBudgetDecision {
    Dispatch,
    Reject,
    Terminate,
}

fn capability_budget_decision(
    request_count: u32,
    configured_soft_limit: u32
) -> CapabilityBudgetDecision {
    if request_count >= HARD_MAX_CAPABILITY_REQUESTS_PER_CALL {
        CapabilityBudgetDecision::Terminate
    } else if request_count > configured_soft_limit {
        CapabilityBudgetDecision::Reject
    } else {
        CapabilityBudgetDecision::Dispatch
    }
}
const MAX_LOG_MESSAGE_BYTES: usize = 16 * 1024;

static SOCKET_DIRECTORY_COUNTER: AtomicU64 = AtomicU64::new(1);

struct WorkerSupervisor {
    child: Mutex<Option<Child>>,
    exit_status: Mutex<Option<WorkerExit>>,
    terminated: AtomicBool,
    active_calls: AtomicUsize,
    pid: u32,
    started_at: Instant,
}

#[derive(Clone, Copy, Debug)]
struct WorkerExit {
    success: bool,
    code: Option<i32>,
    signal: Option<i32>,
    elapsed: Duration,
    forced: bool,
}

struct OpenCallGuard<'a>(&'a AtomicUsize);

impl Drop for OpenCallGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct ActiveRequestGuard<'a> {
    active_request_id: &'a AtomicU64,
    request_id: u64,
}

impl Drop for ActiveRequestGuard<'_> {
    fn drop(&mut self) {
        let _ = self.active_request_id.compare_exchange(
            self.request_id,
            0,
            Ordering::AcqRel,
            Ordering::Acquire
        );
    }
}

impl WorkerSupervisor {
    fn new(child: Child) -> Self {
        let pid = child.id();
        Self {
            child: Mutex::new(Some(child)),
            exit_status: Mutex::new(None),
            terminated: AtomicBool::new(false),
            active_calls: AtomicUsize::new(0),
            pid,
            started_at: Instant::now(),
        }
    }

    /// Tracks executor calls from before they wait for the single-flight IPC gate. Thus a child
    /// exit report includes both the current wire request and calls blocked behind it.
    fn track_call(&self) -> OpenCallGuard<'_> {
        self.active_calls.fetch_add(1, Ordering::AcqRel);
        OpenCallGuard(&self.active_calls)
    }

    fn ensure_alive(&self) -> Result<(), String> {
        match self.poll_exit()? {
            None => Ok(()),
            Some(_) => Err(self.exit_description()),
        }
    }

    /// `Some(success)` means the child has exited and its status has been collected/reaped.
    fn poll_exit(&self) -> Result<Option<bool>, String> {
        let mut child_guard = self.child.lock().unwrap_or_else(|p| p.into_inner());
        let Some(child) = child_guard.as_mut() else {
            let result = *self.exit_status.lock().unwrap_or_else(|p| p.into_inner());
            return Ok(Some(result.map(|status| status.success).unwrap_or(false)));
        };

        match child.try_wait() {
            Ok(None) => Ok(None),
            Ok(Some(status)) => {
                *child_guard = None;
                let exit = self.record_exit(status, false, None);
                Ok(Some(exit.success))
            }
            Err(error) => Err(format!("could not inspect plugin worker process: {error}")),
        }
    }

    fn wait_for_exit(&self, timeout: Duration) -> Result<Option<bool>, String> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.poll_exit()? {
                return Ok(Some(status));
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
            thread::sleep(
                RECEIVE_POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now()))
            );
        }
    }

    /// Kills (if needed) and waits for the worker. No other component owns or waits on `Child`.
    /// Holding the `Child` mutex makes this the sole kill/wait path even when a timeout, a reader
    /// disconnect and runtime teardown race with one another.
    fn terminate_and_reap(&self, reason: Option<&str>) -> Option<bool> {
        let mut child_guard = self.child.lock().unwrap_or_else(|p| p.into_inner());
        let Some(child) = child_guard.as_mut() else {
            self.terminated.store(true, Ordering::Release);
            let exit = *self.exit_status.lock().unwrap_or_else(|p| p.into_inner());
            return exit.map(|status| status.success);
        };

        let (status, forced) = match child.try_wait() {
            Ok(Some(status)) => (Some(status), false),
            Ok(None) => {
                let kill_succeeded = child.kill().is_ok();
                match child.wait() {
                    Ok(status) => (Some(status), kill_succeeded),
                    Err(error) => {
                        log::error!(
                            "could not reap plugin worker pid={} after kill request: {}; reason={:?}",
                            self.pid,
                            error,
                            reason
                        );
                        (None, kill_succeeded)
                    }
                }
            }
            Err(poll_error) => {
                log::warn!(
                    "could not poll plugin worker pid={} before termination: {}; requesting kill; reason={:?}",
                    self.pid,
                    poll_error,
                    reason
                );
                let kill_succeeded = child.kill().is_ok();
                match child.wait() {
                    Ok(status) => (Some(status), kill_succeeded),
                    Err(error) => {
                        log::error!(
                            "could not reap plugin worker pid={} after poll and kill errors: {}; reason={:?}",
                            self.pid,
                            error,
                            reason
                        );
                        (None, kill_succeeded)
                    }
                }
            }
        };
        match status {
            Some(status) => {
                // Only clear the Child after `try_wait`/`wait` returned an ExitStatus. If wait
                // fails, retain the handle so a later teardown path can retry instead of losing
                // the only ability to reap the process.
                *child_guard = None;
                Some(self.record_exit(status, forced, reason).success)
            }
            None => {
                self.terminated.store(false, Ordering::Release);
                None
            }
        }
    }

    fn record_exit(&self, status: ExitStatus, forced: bool, reason: Option<&str>) -> WorkerExit {
        let exit = WorkerExit {
            success: status.success(),
            code: status.code(),
            signal: status.signal(),
            elapsed: self.started_at.elapsed(),
            forced,
        };
        *self.exit_status.lock().unwrap_or_else(|p| p.into_inner()) = Some(exit);
        self.terminated.store(true, Ordering::Release);
        let open_calls = self.active_calls.load(Ordering::Acquire);
        if forced || !exit.success {
            log::warn!(
                "plugin worker exited: pid={} success={} exit_code={:?} signal={:?} runtime_ms={} open_calls={} forced={} restart_count=managed restart_policy=pool-supervisor reason={:?}",
                self.pid,
                exit.success,
                exit.code,
                exit.signal,
                exit.elapsed.as_millis(),
                open_calls,
                exit.forced,
                reason
            );
        } else {
            log::info!(
                "plugin worker exited cleanly: pid={} exit_code={:?} runtime_ms={} open_calls={} restart_count=managed restart_policy=pool-supervisor",
                self.pid,
                exit.code,
                exit.elapsed.as_millis(),
                open_calls
            );
        }
        exit
    }

    fn exit_description(&self) -> String {
        let exit = *self.exit_status.lock().unwrap_or_else(|p| p.into_inner());
        match exit {
            Some(exit) =>
                format!(
                    "plugin worker pid={} has exited (success={}, exit_code={:?}, signal={:?}, runtime_ms={}, forced={})",
                    self.pid,
                    exit.success,
                    exit.code,
                    exit.signal,
                    exit.elapsed.as_millis(),
                    exit.forced
                ),
            None => format!("plugin worker pid={} is no longer available", self.pid),
        }
    }
}

impl Drop for WorkerSupervisor {
    fn drop(&mut self) {
        let _ = self.terminate_and_reap(Some("supervisor dropped"));
    }
}

struct SocketDirectory(PathBuf);

impl SocketDirectory {
    fn create() -> Result<Self, String> {
        for _ in 0..16 {
            let counter = SOCKET_DIRECTORY_COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env
                ::temp_dir()
                .join(format!("ezf-pr-{}-{counter}", std::process::id()));
            let result = fs::DirBuilder::new().mode(0o700).create(&path);
            match result {
                Ok(()) => {
                    return Ok(Self(path));
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    continue;
                }
                Err(error) => {
                    return Err(
                        format!("could not create private worker socket directory: {error}")
                    );
                }
            }
        }
        Err("could not allocate a unique worker socket directory".to_owned())
    }

    fn socket_path(&self) -> PathBuf {
        self.0.join("worker.sock")
    }

    fn create_plugin_temp_directory(&self) -> Result<PathBuf, String> {
        let path = self.0.join("plugin-tmp");
        fs::DirBuilder
            ::new()
            .mode(0o700)
            .create(&path)
            .map_err(|error| {
                format!("could not create private plugin temp directory: {error}")
            })?;
        fs
            ::set_permissions(&path, fs::Permissions::from_mode(0o700))
            .map_err(|error| {
                format!("could not restrict plugin temp directory permissions: {error}")
            })?;
        path.canonicalize().map_err(|error|
            format!("could not canonicalize plugin temp directory: {error}")
        )
    }

    fn cleanup(&self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

impl Drop for SocketDirectory {
    fn drop(&mut self) {
        self.cleanup();
    }
}

enum ReaderEvent {
    Frame(IpcFrame),
    Disconnected(String),
}

struct InvocationResponse {
    control: ResultControl,
    payload: Vec<u8>,
}

struct CapabilityJob {
    request_id: u64,
    parent_request_id: u64,
    operation_id: u64,
    invocation_operation: InvokeOperation,
    capability: CapabilityKind,
    payload: Vec<u8>,
    context: PluginCallContext,
}

struct ProcessWorkerExecutor {
    supervisor: Arc<WorkerSupervisor>,
    writer: Arc<Mutex<UnixStream>>,
    events: Mutex<mpsc::Receiver<ReaderEvent>>,
    // The current protocol has one in-flight top-level invocation per worker process. This gate
    // serializes calls even when the host runtime admits/schedules more of them. Process-pool
    // parallelism is achieved by routing independent calls to separate child processes, not by
    // multiplexing multiple top-level operations over this worker's IPC stream.
    call_gate: Mutex<()>,
    reader_thread: Mutex<Option<JoinHandle<()>>>,
    socket_directory: SocketDirectory,
    next_request_id: AtomicU64,
    active_request_id: Arc<AtomicU64>,
    limits: FrameLimits,
    cancellation_grace: Duration,
    shutdown_timeout: Duration,
    max_capability_requests_per_call: u32,
    destroyed: AtomicBool,
    plugin_name: String,
    plugin_kind: PluginKind,
    manifest: PluginManifest,
    capability_sender: mpsc::SyncSender<CapabilityJob>,
    on_unload_completed: AtomicBool,
    // 0 = not completed, 1 = graceful success, 2 = process termination confirmed.
    destroy_outcome: AtomicUsize,
}

impl ProcessWorkerExecutor {
    fn start(
        plugin_path: &Path,
        _config: &PluginRuntimeConfig,
        process_config: &ProcessExecutorConfig,
        database: Option<PluginContracts::ApiContract::PluginDatabaseCapability>,
        database_dispatcher: DatabaseDispatcher
    ) -> Result<Self, String> {
        let plugin_path = plugin_path
            .canonicalize()
            .map_err(|error| {
                format!("could not canonicalize plugin path {}: {error}", plugin_path.display())
            })?;
        if !plugin_path.is_absolute() || !plugin_path.is_file() {
            return Err(
                format!("plugin path must be an absolute file path: {}", plugin_path.display())
            );
        }
        let plugin_directory = plugin_path.parent().unwrap_or_else(|| Path::new("/"));
        process_config.validate()?;
        let sandbox_launch = configured_sandbox_launch(&plugin_path, process_config)?;
        let worker_binary = resolve_worker_binary(process_config.worker_binary.as_deref())?;
        let socket_directory = SocketDirectory::create()?;
        let socket_path = socket_directory.socket_path();
        let listener = UnixListener::bind(&socket_path).map_err(|error|
            format!("could not bind private worker IPC socket: {error}")
        )?;
        fs
            ::set_permissions(&socket_path, fs::Permissions::from_mode(0o600))
            .map_err(|error| format!("could not restrict worker IPC socket permissions: {error}"))?;
        listener
            .set_nonblocking(true)
            .map_err(|error| format!("could not configure worker IPC listener: {error}"))?;

        let mut command = Command::new(&worker_binary);
        command.arg("--ipc-socket").arg(&socket_path);
        if sandbox_launch.profile != SandboxProfile::DevelopmentUnconfined {
            command.env_clear().current_dir(plugin_directory);
        }
        match sandbox_launch.profile {
            SandboxProfile::DevelopmentUnconfined => {
                command.arg("--allow-unconfined");
            }
            SandboxProfile::DomainPlugin | SandboxProfile::DataSourcePlugin => {
                command
                    .arg("--sandbox-profile")
                    .arg(sandbox_profile_argument(sandbox_launch.profile));
                let temp_directory = socket_directory.create_plugin_temp_directory()?;
                command.arg("--plugin-temp-dir").arg(&temp_directory);
                for path in &sandbox_launch.extra_read_paths {
                    command.arg("--extra-read-path").arg(path);
                }
                for path in &sandbox_launch.library_paths {
                    command.arg("--extra-library-path").arg(path);
                }
                if sandbox_launch.profile == SandboxProfile::DataSourcePlugin {
                    let ports = sandbox_launch.datasource_tcp_ports
                        .iter()
                        .map(u16::to_string)
                        .collect::<Vec<_>>()
                        .join(",");
                    command
                        .arg("--datasource-tcp-ports")
                        .arg(ports)
                        .arg("--datasource-egress-policy-acknowledged");
                }
                // Enforced workers do not inherit backend secrets, proxy settings, loader overrides,
                // or arbitrary open-environment configuration. Only explicitly configured names
                // are copied across this process boundary below.
                if !sandbox_launch.library_paths.is_empty() {
                    let paths = std::env
                        ::join_paths(&sandbox_launch.library_paths)
                        .map_err(|error|
                            format!("could not encode trusted worker library paths: {error}")
                        )?;
                    // This is assembled only from canonical, operator-configured read-only paths;
                    // arbitrary inherited loader overrides are never propagated.
                    if cfg!(target_os = "macos") {
                        command.env("DYLD_LIBRARY_PATH", paths);
                    } else {
                        command.env("LD_LIBRARY_PATH", paths);
                    }
                }
                command.env("TMPDIR", &temp_directory);
                command.env("HOME", &temp_directory);
            }
        }
        for (name, value) in &sandbox_launch.worker_environment {
            command.env(name, value);
        }
        command.stdin(Stdio::null()).stdout(Stdio::null());
        if sandbox_launch.profile == SandboxProfile::DevelopmentUnconfined {
            command.stderr(Stdio::inherit());
        } else {
            // An enforced worker must not inherit the backend's stderr/log file descriptor. Setup
            // diagnostics are returned through ProtocolError and exit telemetry is host-owned.
            command.stderr(Stdio::null());
        }
        // Keep the worker out of the backend's foreground process group. Terminals deliver
        // Ctrl+C (SIGINT) to every process in that group; without a dedicated group the worker
        // would exit at the same time as the backend, before Rocket can run the graceful IPC
        // shutdown fairing. The host still controls this child directly through its PID.
        command.process_group(0);
        let child = command
            .spawn()
            .map_err(|error|
                format!("could not start worker {}: {error}", worker_binary.display())
            )?;
        let supervisor = Arc::new(WorkerSupervisor::new(child));
        let mut stream = accept_worker(&listener, &supervisor)?;
        drop(listener);
        stream
            .set_read_timeout(Some(HANDSHAKE_TIMEOUT))
            .map_err(|error| format!("could not set worker handshake read timeout: {error}"))?;
        stream
            .set_write_timeout(Some(HANDSHAKE_TIMEOUT))
            .map_err(|error| format!("could not set worker handshake write timeout: {error}"))?;

        let limits = FrameLimits::default();
        startup_round_trip(
            &mut stream,
            MessageType::Hello,
            1,
            &(HelloControl {
                protocol_major: IPC_MAJOR_VERSION,
                protocol_minor: IPC_MINOR_VERSION,
                worker_build: format!("PluginHost/{}", env!("CARGO_PKG_VERSION")),
            }),
            MessageType::Hello,
            None,
            limits
        )?;

        let cancellation_grace = process_config.cancellation_grace;
        let shutdown_timeout = process_config.shutdown_timeout;
        let max_capability_requests_per_call = process_config.max_capability_requests_per_call;
        let sandbox_status_frame = startup_round_trip(
            &mut stream,
            MessageType::Initialize,
            2,
            &(InitializeControl {
                protocol_major: IPC_MAJOR_VERSION,
                protocol_minor: IPC_MINOR_VERSION,
                worker_build: format!("PluginHost/{}", env!("CARGO_PKG_VERSION")),
                plugin_path: plugin_path.to_string_lossy().into_owned(),
                plugin_directory: plugin_directory.to_string_lossy().into_owned(),
                // These are the capabilities this IPC implementation can transport. The host
                // still authorizes every database request against the validated manifest kind;
                // a DataSource plugin cannot recurse through the broker.
                allowed_capabilities: vec![CapabilityKind::DatabaseExecute, CapabilityKind::Log],
                // The child is deliberately configured for one call at a time. The runtime's
                // `max_concurrent_calls` is an admission bound and must not be mistaken for
                // effective process-mode execution parallelism.
                runtime_limits: RuntimeLimits {
                    max_concurrent_calls: 1,
                    max_payload_bytes: DEFAULT_MAX_PAYLOAD_BYTES as u32,
                    cancellation_grace_ms: cancellation_grace
                        .as_millis()
                        .min(u64::MAX as u128) as u64,
                },
                sandbox_profile: sandbox_launch.profile,
            }),
            MessageType::SandboxReady,
            Some(sandbox_launch.profile),
            limits
        )?;
        let sandbox_status: SandboxReadyControl = sandbox_status_frame
            .decode_control()
            .map_err(|error| format!("invalid SandboxReady control: {error}"))?;
        if sandbox_launch.profile == SandboxProfile::DevelopmentUnconfined {
            log::warn!(
                "starting plugin worker in DevelopmentUnconfined mode; no OS sandbox is active"
            );
        } else {
            log::info!(
                "plugin worker sandbox profile {:?} active features: {}",
                sandbox_launch.profile,
                sandbox_status.active_features.join(",")
            );
            for missing in &sandbox_status.missing_features {
                log::warn!("plugin worker sandbox requires deployment control: {missing}");
            }
            if sandbox_launch.profile == SandboxProfile::DataSourcePlugin {
                log::warn!(
                    "DataSourcePlugin TCP port restrictions do not enforce destination IP allowlists; deployment firewall/container egress policy must be active"
                );
            }
        }
        // No plugin request is dispatched until SandboxReady has been validated and the worker
        // has confirmed the selected policy before loading plugin code.
        let load = IpcFrame::with_control(
            MessageType::LoadPlugin,
            3,
            &(LoadPluginControl { expected_abi_version: PLUGIN_ABI_VERSION_V2 })
        ).map_err(|error| error.to_string())?;
        load.write_to(&mut stream, limits).map_err(|error| error.to_string())?;
        let initialized_frame = loop {
            let frame = IpcFrame::read_from(&mut stream, limits).map_err(|error|
                format!("worker failed while loading plugin: {error}")
            )?;
            if frame.message_type == MessageType::Log {
                match frame.decode_control::<LogControl>() {
                    Ok(log) => log_worker_message("plugin-startup", log.level, &log.message),
                    Err(error) =>
                        log::warn!("plugin worker sent malformed startup Log control: {error}"),
                }
                continue;
            }
            break frame;
        };
        ensure_response_type(&initialized_frame, MessageType::Initialized, 3)?;
        let initialized: InitializedControl = initialized_frame
            .decode_control()
            .map_err(|error| format!("invalid worker Initialized response: {error}"))?;
        if initialized.abi_version != PLUGIN_ABI_VERSION_V2 {
            return Err(
                format!("worker loaded unexpected plugin ABI version {}", initialized.abi_version)
            );
        }
        if initialized.plugin_name.trim().is_empty() {
            return Err("worker returned an empty plugin name".to_owned());
        }
        let manifest: PluginManifest = serde_json
            ::from_str(&initialized.manifest_json)
            .map_err(|error| format!("worker returned invalid manifest JSON: {error}"))?;
        if !manifest.name.eq_ignore_ascii_case(&initialized.plugin_name) {
            return Err("worker plugin name and manifest name do not match".to_owned());
        }
        if manifest.name.trim().is_empty() {
            return Err("worker returned a manifest with an empty plugin name".to_owned());
        }
        let plugin_name = manifest.name.clone();
        let plugin_kind = manifest.kind;
        match (sandbox_launch.profile, plugin_kind) {
            | (SandboxProfile::DomainPlugin, PluginKind::Domain)
            | (SandboxProfile::DataSourcePlugin, PluginKind::DataSource)
            | (SandboxProfile::DevelopmentUnconfined, _) => {}
            (profile, kind) => {
                return Err(
                    format!(
                        "plugin manifest kind {kind:?} does not match configured sandbox profile {profile:?}; worker will be terminated"
                    )
                );
            }
        }

        // Disable startup timeouts before the long-lived reader takes ownership of a cloned stream.
        stream
            .set_read_timeout(None)
            .map_err(|error| format!("could not clear worker read timeout: {error}"))?;
        stream
            .set_write_timeout(None)
            .map_err(|error| format!("could not clear worker write timeout: {error}"))?;
        let reader = stream
            .try_clone()
            .map_err(|error| format!("could not clone worker IPC socket: {error}"))?;
        let (event_sender, event_receiver) = mpsc::channel();
        let reader_supervisor = Arc::clone(&supervisor);
        let reader_disconnect_grace = cancellation_grace;
        let reader_thread = thread::Builder
            ::new()
            .name(format!("ezf-plugin-ipc-reader-{}", std::process::id()))
            .spawn(move ||
                reader_loop(
                    reader,
                    limits,
                    event_sender,
                    reader_supervisor,
                    reader_disconnect_grace
                )
            )
            .map_err(|error| format!("could not start worker IPC reader: {error}"))?;

        let writer = Arc::new(Mutex::new(stream));
        let (capability_sender, capability_receiver) = mpsc::sync_channel::<CapabilityJob>(8);
        let broker_writer = Arc::clone(&writer);
        let broker_active_request_id = Arc::new(AtomicU64::new(0));
        let capability_active_request_id = Arc::clone(&broker_active_request_id);
        let broker_plugin_name = plugin_name.clone();
        let _capability_thread = thread::Builder
            ::new()
            .name(format!("ezf-plugin-capability-broker-{}", std::process::id()))
            .spawn(move ||
                capability_broker_loop(
                    capability_receiver,
                    broker_writer,
                    broker_plugin_name,
                    plugin_kind,
                    capability_active_request_id,
                    limits,
                    database,
                    database_dispatcher
                )
            )
            .map_err(|error| format!("could not start capability broker dispatcher: {error}"))?;
        Ok(Self {
            supervisor,
            writer,
            events: Mutex::new(event_receiver),
            call_gate: Mutex::new(()),
            reader_thread: Mutex::new(Some(reader_thread)),
            socket_directory,
            next_request_id: AtomicU64::new(100),
            active_request_id: broker_active_request_id,
            limits,
            cancellation_grace,
            shutdown_timeout,
            max_capability_requests_per_call,
            destroyed: AtomicBool::new(false),
            plugin_name,
            plugin_kind,
            manifest,
            capability_sender,
            on_unload_completed: AtomicBool::new(false),
            destroy_outcome: AtomicUsize::new(0),
        })
    }

    fn invoke(
        &self,
        operation: InvokeOperation,
        payload: &[u8],
        context: &PluginCallContext
    ) -> Result<InvocationResponse, String> {
        // Count calls before acquiring the single-flight gate. If the child exits while one call is
        // executing, the supervisor diagnostics then include every caller queued behind it too.
        let _open_call = self.supervisor.track_call();
        let _call_guard = self.call_gate.lock().unwrap_or_else(|p| p.into_inner());
        self.supervisor.ensure_alive()?;
        if self.destroyed.load(Ordering::Acquire) {
            return Err("process plugin instance has already been destroyed".to_owned());
        }
        if context.is_deadline_expired() || context.cancellation_token().is_cancelled() {
            return Err(
                "plugin operation was cancelled or timed out before worker dispatch".to_owned()
            );
        }

        // This lock is intentionally held across the full IPC exchange: the current worker protocol
        // is single-flight, not multiplexed. Calls admitted behind it consume runtime admission and
        // host-side worker resources while waiting, but only one plugin operation runs in the child.
        let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        self.active_request_id.store(request_id, Ordering::Release);
        let _active_request = ActiveRequestGuard {
            active_request_id: self.active_request_id.as_ref(),
            request_id,
        };
        let remaining = context.remaining_budget();
        let remaining_budget_ms = remaining
            .as_millis()
            .max(1)
            .min(u64::MAX as u128) as u64;
        let mut frame = IpcFrame::with_control(
            MessageType::Invoke,
            request_id,
            &(InvokeControl {
                operation,
                operation_id: context.operation_id(),
                remaining_budget_ms,
            })
        ).map_err(|error| format!("could not encode worker invoke request: {error}"))?;
        frame.payload = payload.to_vec();
        self.write_frame(&frame)?;

        let cancellation = context.cancellation_token();
        let mut cancellation_started: Option<Instant> = None;
        let mut capability_requests = 0u32;
        let mut capability_limit_warned = false;
        let mut log_messages = 0u32;
        let mut log_limit_warned = false;
        loop {
            if
                cancellation_started.is_none() &&
                (context.is_deadline_expired() || cancellation.is_cancelled())
            {
                let reason = if context.is_deadline_expired() {
                    "operation deadline expired"
                } else {
                    "operation cancellation requested"
                };
                let cancel = IpcFrame::with_control(
                    MessageType::Cancel,
                    request_id,
                    &(CancelControl { reason: Some(reason.to_owned()) })
                ).map_err(|error| format!("could not encode worker cancellation: {error}"))?;
                if let Err(error) = self.write_frame(&cancel) {
                    self.force_stop("failed to send cancellation to worker");
                    return Err(format!("could not send worker cancellation: {error}"));
                }
                cancellation_started = Some(Instant::now());
            }

            if let Some(started) = cancellation_started {
                if started.elapsed() >= self.cancellation_grace {
                    self.force_stop(
                        "worker did not complete after cancellation; process was terminated"
                    );
                    return Err(
                        format!(
                            "plugin operation {:?} exceeded its deadline/cancellation grace period; worker was terminated and reaped",
                            operation
                        )
                    );
                }
            }

            let wait_for = cancellation_started
                .map(|started|
                    self.cancellation_grace
                        .saturating_sub(started.elapsed())
                        .min(RECEIVE_POLL_INTERVAL)
                )
                .unwrap_or(RECEIVE_POLL_INTERVAL);
            let event = {
                let receiver = self.events.lock().unwrap_or_else(|p| p.into_inner());
                receiver.recv_timeout(wait_for)
            };
            match event {
                Ok(ReaderEvent::Frame(response)) => {
                    if response.message_type == MessageType::Log {
                        log_messages = log_messages.saturating_add(1);
                        if log_messages <= MAX_LOG_MESSAGES_PER_CALL {
                            if let Ok(log) = response.decode_control::<LogControl>() {
                                log_worker_message(&self.plugin_name, log.level, &log.message);
                            } else {
                                log::warn!(
                                    "plugin={} sent malformed Log control data",
                                    self.plugin_name
                                );
                            }
                        } else if !log_limit_warned {
                            log_limit_warned = true;
                            log::warn!(
                                "plugin={} exceeded the per-call logging limit ({}); additional worker logs are suppressed",
                                self.plugin_name,
                                MAX_LOG_MESSAGES_PER_CALL
                            );
                        }
                        continue;
                    }
                    if response.message_type == MessageType::CapabilityRequest {
                        capability_requests = capability_requests.saturating_add(1);
                        match capability_budget_decision(
                            capability_requests,
                            self.max_capability_requests_per_call
                        ) {
                            CapabilityBudgetDecision::Terminate => {
                                self.force_stop(
                                    "worker exceeded absolute per-call capability request safety ceiling"
                                );
                                return Err(format!(
                                    "plugin {} exceeded the absolute per-call capability request safety ceiling ({HARD_MAX_CAPABILITY_REQUESTS_PER_CALL})",
                                    self.plugin_name
                                ));
                            }
                            CapabilityBudgetDecision::Reject => {
                                if !capability_limit_warned {
                                    capability_limit_warned = true;
                                    log::warn!(
                                        "plugin={} exceeded configured per-call capability request budget ({}); rejecting further capability requests without terminating the worker",
                                        self.plugin_name,
                                        self.max_capability_requests_per_call
                                    );
                                }
                                if let Err(message) = self.reject_capability_request(
                                    response,
                                    request_id,
                                    context.operation_id(),
                                    operation,
                                    context,
                                    "per-call capability request budget exceeded"
                                ) {
                                    self.force_stop("could not reject over-budget capability request");
                                    return Err(message);
                                }
                            }
                            CapabilityBudgetDecision::Dispatch => {
                                if let Err(message) = self.dispatch_capability_request(
                                    response,
                                    request_id,
                                    context.operation_id(),
                                    operation,
                                    context
                                ) {
                                    self.force_stop("invalid or unserviceable capability request");
                                    return Err(message);
                                }
                            }
                        }
                        continue;
                    }
                    if response.request_id != request_id {
                        self.force_stop("worker returned a response for an unknown request id");
                        return Err(
                            format!(
                                "worker protocol violation: expected response request_id {request_id}, received {}",
                                response.request_id
                            )
                        );
                    }
                    match response.message_type {
                        MessageType::Result => {
                            let control: ResultControl = match response.decode_control() {
                                Ok(control) => control,
                                Err(error) => {
                                    self.force_stop(
                                        "worker returned malformed Result control data"
                                    );
                                    return Err(format!("invalid worker Result control: {error}"));
                                }
                            };
                            // Deadline/cancellation wins if it was observed before consuming the
                            // result. A late result is not returned to the caller.
                            if
                                cancellation_started.is_none() &&
                                (context.is_deadline_expired() || cancellation.is_cancelled())
                            {
                                let cancel = IpcFrame::with_control(
                                    MessageType::Cancel,
                                    request_id,
                                    &(CancelControl {
                                        reason: Some(
                                            "operation completed after cancellation/deadline".to_owned()
                                        ),
                                    })
                                ).map_err(|error| error.to_string())?;
                                if self.write_frame(&cancel).is_err() {
                                    self.force_stop(
                                        "could not send cancellation after a late response"
                                    );
                                }
                                return Err(
                                    "plugin operation completed after its deadline/cancellation was observed".to_owned()
                                );
                            }
                            if cancellation_started.is_some() {
                                // The response arrived within the grace period. The worker remains
                                // healthy; its request loop consumes the queued Cancel before the
                                // next Invoke because writes are serialized by this executor.
                                return Err(
                                    "plugin operation was cancelled or timed out".to_owned()
                                );
                            }
                            if operation == InvokeOperation::Manifest {
                                let manifest: PluginManifest = serde_json
                                    ::from_slice(&response.payload)
                                    .map_err(|error|
                                        format!(
                                            "worker returned invalid runtime manifest JSON: {error}"
                                        )
                                    )?;
                                if
                                    !manifest.name.eq_ignore_ascii_case(&self.plugin_name) ||
                                    manifest.kind != self.plugin_kind
                                {
                                    self.force_stop(
                                        "plugin runtime manifest changed after capability policy was bound"
                                    );
                                    return Err(
                                        format!(
                                            "plugin runtime manifest identity/policy changed: startup name={:?} kind={:?}, runtime name={:?} kind={:?}",
                                            self.plugin_name,
                                            self.plugin_kind,
                                            manifest.name,
                                            manifest.kind
                                        )
                                    );
                                }
                            }
                            return Ok(InvocationResponse { control, payload: response.payload });
                        }
                        MessageType::ProtocolError => {
                            let details: ProtocolErrorControl = response
                                .decode_control()
                                .unwrap_or(ProtocolErrorControl {
                                    code: IpcErrorCode::ProtocolViolation,
                                    message: "worker returned malformed ProtocolError".to_owned(),
                                });
                            self.force_stop("worker reported an IPC protocol error");
                            return Err(
                                format!(
                                    "worker protocol error {:?}: {}",
                                    details.code,
                                    details.message
                                )
                            );
                        }
                        other => {
                            self.force_stop("worker returned an unexpected message type");
                            return Err(
                                format!(
                                    "worker protocol violation: unexpected {:?} during Invoke",
                                    other
                                )
                            );
                        }
                    }
                }
                Ok(ReaderEvent::Disconnected(message)) => {
                    self.force_stop("worker IPC connection closed during Invoke");
                    return Err(
                        format!("plugin worker disconnected during {:?}: {message}", operation)
                    );
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if let Err(message) = self.supervisor.ensure_alive() {
                        self.force_stop("worker exited while an operation was active");
                        return Err(
                            format!("plugin worker exited during {:?}: {message}", operation)
                        );
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    self.force_stop("worker IPC reader disconnected");
                    return Err("plugin worker IPC reader disconnected".to_owned());
                }
            }
        }
    }

    /// Decodes and validates the worker's capability envelope before either dispatching or
    /// rejecting it. The same correlation checks apply after the soft budget has been exceeded.
    fn decode_capability_job(
        &self,
        request: IpcFrame,
        invocation_request_id: u64,
        operation_id: u64,
        invocation_operation: InvokeOperation,
        context: &PluginCallContext
    ) -> Result<CapabilityJob, String> {
        if
            request.request_id == 0 ||
            request.request_id == invocation_request_id ||
            request.correlation_id != Some(invocation_request_id)
        {
            return Err(format!(
                "worker capability correlation violation: expected parent request_id {}, got request_id={} correlation_id={:?}",
                invocation_request_id,
                request.request_id,
                request.correlation_id
            ));
        }
        let control: CapabilityRequestControl = request.decode_control().map_err(|error| {
            format!("worker sent malformed CapabilityRequest control: {error}")
        })?;
        if control.operation_id != operation_id {
            return Err(format!(
                "worker capability operation mismatch: expected operation_id {operation_id}, got {}",
                control.operation_id
            ));
        }

        Ok(CapabilityJob {
            request_id: request.request_id,
            parent_request_id: invocation_request_id,
            operation_id,
            invocation_operation,
            capability: control.capability,
            payload: request.payload,
            context: context.clone(),
        })
    }

    /// Validates and enqueues worker-originated capabilities. Database work runs on a bounded,
    /// persistent dispatcher thread so the invocation loop can continue handling Cancel/Log and
    /// the IPC reader never waits for database execution.
    fn dispatch_capability_request(
        &self,
        request: IpcFrame,
        invocation_request_id: u64,
        operation_id: u64,
        invocation_operation: InvokeOperation,
        context: &PluginCallContext
    ) -> Result<(), String> {
        let job = self.decode_capability_job(
            request,
            invocation_request_id,
            operation_id,
            invocation_operation,
            context
        )?;
        match self.capability_sender.try_send(job) {
            Ok(()) => Ok(()),
            Err(mpsc::TrySendError::Full(job)) => {
                send_capability_result(
                    &self.writer,
                    job.request_id,
                    job.parent_request_id,
                    CapabilityResultControl {
                        success: false,
                        error_code: Some(IpcErrorCode::ResourceLimitExceeded),
                        error_message: Some("host capability dispatcher queue is full".to_owned()),
                    },
                    Vec::new(),
                    self.limits
                )
            }
            Err(mpsc::TrySendError::Disconnected(job)) => {
                send_capability_result(
                    &self.writer,
                    job.request_id,
                    job.parent_request_id,
                    CapabilityResultControl {
                        success: false,
                        error_code: Some(IpcErrorCode::WorkerExited),
                        error_message: Some("host capability dispatcher is unavailable".to_owned()),
                    },
                    Vec::new(),
                    self.limits
                )
            }
        }
    }

    /// Returns a bounded resource-limit failure to the plugin without killing its process.
    /// A well-behaved plugin propagates this database error and completes the current invocation;
    /// the executor remains available for subsequent requests.
    fn reject_capability_request(
        &self,
        request: IpcFrame,
        invocation_request_id: u64,
        operation_id: u64,
        invocation_operation: InvokeOperation,
        context: &PluginCallContext,
        reason: &str
    ) -> Result<(), String> {
        let job = self.decode_capability_job(
            request,
            invocation_request_id,
            operation_id,
            invocation_operation,
            context
        )?;
        send_capability_result(
            &self.writer,
            job.request_id,
            job.parent_request_id,
            CapabilityResultControl {
                success: false,
                error_code: Some(IpcErrorCode::ResourceLimitExceeded),
                error_message: Some(reason.to_owned()),
            },
            Vec::new(),
            self.limits
        )
    }

    fn invoke_payload(
        &self,
        operation: InvokeOperation,
        payload: &[u8],
        context: &PluginCallContext
    ) -> Result<Vec<u8>, String> {
        let response = self.invoke(operation, payload, context)?;
        if response.control.success {
            Ok(response.payload)
        } else {
            Err(
                response.control.error_message.unwrap_or_else(|| {
                    format!("worker reported {:?} for {:?}", response.control.error_code, operation)
                })
            )
        }
    }

    fn invoke_lifecycle(
        &self,
        operation: InvokeOperation,
        context: &PluginCallContext
    ) -> Result<PluginLifecycleStatus, String> {
        let response = self.invoke(operation, &[], context)?;
        let status = serde_json
            ::from_slice::<i32>(&response.payload)
            .map_err(|error| {
                response.control.error_message
                    .clone()
                    .unwrap_or_else(|| {
                        format!(
                            "worker returned invalid lifecycle status for {:?}: {error}",
                            operation
                        )
                    })
            })?;
        if status != PluginAbi::PLUGIN_STATUS_OK {
            return Ok(PluginLifecycleStatus::Failed(status));
        }
        if !response.control.success {
            return Err(
                response.control.error_message.unwrap_or_else(|| {
                    format!("worker reported {:?} failure without a non-zero ABI status", operation)
                })
            );
        }
        Ok(PluginLifecycleStatus::Success)
    }

    fn write_frame(&self, frame: &IpcFrame) -> Result<(), String> {
        let mut writer = self.writer.lock().unwrap_or_else(|p| p.into_inner());
        frame.write_to(&mut *writer, self.limits).map_err(|error| error.to_string())
    }

    fn graceful_shutdown_after_destroy(&self) -> bool {
        let _call_guard = self.call_gate.lock().unwrap_or_else(|p| p.into_inner());
        if self.supervisor.ensure_alive().is_err() {
            self.force_stop("worker exited after destroy before graceful shutdown");
            return false;
        }

        let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        let frame = match
            IpcFrame::with_control(
                MessageType::Shutdown,
                request_id,
                &(ShutdownControl {
                    grace_budget_ms: self.shutdown_timeout.as_millis().min(u64::MAX as u128) as u64,
                })
            )
        {
            Ok(frame) => frame,
            Err(error) => {
                self.force_stop("could not encode graceful worker shutdown");
                log::warn!("could not encode graceful worker shutdown: {error}");
                return false;
            }
        };
        if let Err(error) = self.write_frame(&frame) {
            self.force_stop("could not send graceful worker shutdown");
            log::warn!("could not send graceful worker shutdown: {error}");
            return false;
        }

        let deadline = Instant::now() + self.shutdown_timeout;
        let mut graceful_response = None;
        while Instant::now() < deadline {
            let wait = RECEIVE_POLL_INTERVAL.min(
                deadline.saturating_duration_since(Instant::now())
            );
            let event = {
                let receiver = self.events.lock().unwrap_or_else(|p| p.into_inner());
                receiver.recv_timeout(wait)
            };
            match event {
                Ok(ReaderEvent::Frame(frame)) if
                    frame.request_id == request_id &&
                    frame.message_type == MessageType::ShutdownComplete
                => {
                    graceful_response = frame
                        .decode_control::<ShutdownCompleteControl>()
                        .ok()
                        .map(|v| v.graceful);
                    break;
                }
                Ok(ReaderEvent::Frame(frame)) if frame.message_type == MessageType::Log => {
                    if let Ok(log) = frame.decode_control::<PluginIpc::LogControl>() {
                        log_worker_message(&self.plugin_name, log.level, &log.message);
                    }
                }
                Ok(ReaderEvent::Frame(frame)) => {
                    log::warn!(
                        "unexpected worker message {:?} during shutdown (request_id={})",
                        frame.message_type,
                        frame.request_id
                    );
                }
                Ok(ReaderEvent::Disconnected(_)) => {
                    break;
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if self.supervisor.poll_exit().ok().flatten().is_some() {
                        break;
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    break;
                }
            }
        }

        let process_exit = self.supervisor.wait_for_exit(
            deadline.saturating_duration_since(Instant::now())
        );
        let clean_exit = matches!(process_exit, Ok(Some(true)));
        let graceful = graceful_response == Some(true) && clean_exit;
        if !graceful {
            log::warn!(
                "plugin worker required forced termination or did not report graceful shutdown after destroy; plugin code has been isolated by process exit"
            );
            let _ = self.supervisor.terminate_and_reap(
                Some("graceful shutdown did not complete cleanly")
            );
        }
        self.close_transport_and_join_reader();
        self.socket_directory.cleanup();
        graceful
    }

    pub(crate) fn force_stop(&self, reason: &str) {
        if !self.supervisor.terminated.load(Ordering::Acquire) {
            log::warn!("stopping plugin worker: {reason}");
        }
        let _ = self.supervisor.terminate_and_reap(Some(reason));
        self.close_transport_and_join_reader();
        self.socket_directory.cleanup();
    }

    fn pid_if_alive(&self) -> Option<u32> {
        match self.supervisor.poll_exit() {
            Ok(None) => Some(self.supervisor.pid),
            Ok(Some(_)) | Err(_) => None,
        }
    }

    fn close_transport_and_join_reader(&self) {
        let writer = self.writer.lock().unwrap_or_else(|p| p.into_inner());
        let _ = writer.shutdown(Shutdown::Both);
        drop(writer);
        let handle = self.reader_thread
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(handle) = handle {
            if handle.thread().id() != thread::current().id() {
                let _ = handle.join();
            }
        }
    }
}

impl PluginExecutor for ProcessWorkerExecutor {
    fn kind(&self) -> PluginExecutorKind {
        PluginExecutorKind::Process
    }

    fn worker_pid(&self) -> Option<u32> {
        self.pid_if_alive()
    }

    fn validate(&self) -> Result<(), String> {
        self.supervisor.ensure_alive()?;
        if self.destroyed.load(Ordering::Acquire) {
            return Err("process plugin has already been destroyed".to_owned());
        }
        Ok(())
    }

    fn validate_for_lifecycle(&self) -> Result<(), String> {
        // If the ABI destroy callback completed but the shutdown path could not confirm reaping,
        // retain the Child handle and retry the one serialized kill/wait path on the next unload
        // attempt. Do not detach a possibly-live worker just because the instance is already
        // marked destroyed.
        if
            self.destroyed.load(Ordering::Acquire) &&
            !self.supervisor.terminated.load(Ordering::Acquire)
        {
            log::warn!(
                "retrying process termination/reaping for destroyed plugin worker pid={}",
                self.supervisor.pid
            );
            let _ = self.supervisor.terminate_and_reap(
                Some("retrying teardown after incomplete graceful shutdown")
            );
            self.close_transport_and_join_reader();
            self.socket_directory.cleanup();
        }
        self.validate()
    }

    fn name_bytes(&self, context: &PluginCallContext) -> Result<Vec<u8>, String> {
        self.invoke_payload(InvokeOperation::Name, &[], context)
    }

    fn manifest_bytes(&self, context: &PluginCallContext) -> Result<Vec<u8>, String> {
        self.invoke_payload(InvokeOperation::Manifest, &[], context)
    }

    fn is_loaded(&self, context: &PluginCallContext) -> Result<bool, String> {
        let bytes = self.invoke_payload(InvokeOperation::IsLoaded, &[], context)?;
        serde_json
            ::from_slice(&bytes)
            .map_err(|error| format!("failed to decode worker is_loaded response: {error}"))
    }

    fn handle_endpoint(
        &self,
        request_bytes: &[u8],
        context: &PluginCallContext
    ) -> Result<Result<PluginEndpointResponse, PluginEndpointError>, String> {
        let bytes = self.invoke_payload(InvokeOperation::HandleEndpoint, request_bytes, context)?;
        serde_json
            ::from_slice(&bytes)
            .map_err(|error| format!("failed to decode worker endpoint response: {error}"))
    }

    fn on_session_closed(
        &self,
        request_bytes: &[u8],
        context: &PluginCallContext
    ) -> Result<Result<(), PluginLifecycleError>, String> {
        let bytes = self.invoke_payload(InvokeOperation::SessionClosed, request_bytes, context)?;
        serde_json
            ::from_slice(&bytes)
            .map_err(|error| format!("failed to decode worker session-closed response: {error}"))
    }

    fn execute_database(
        &self,
        request_bytes: &[u8],
        context: &PluginCallContext
    ) -> Result<
        Result<DatabaseContracts::DatabaseResponse, DatabaseContracts::DatabaseError>,
        String
    > {
        let bytes = self.invoke_payload(InvokeOperation::ExecuteDatabase, request_bytes, context)?;
        serde_json
            ::from_slice(&bytes)
            .map_err(|error| format!("failed to decode worker database response: {error}"))
    }

    fn execute_database_bytes(
        &self,
        request_bytes: &[u8],
        context: &PluginCallContext
    ) -> Result<Vec<u8>, String> {
        self.invoke_payload(InvokeOperation::ExecuteDatabase, request_bytes, context)
    }

    fn on_unload(&self, context: &PluginCallContext) -> Result<PluginLifecycleStatus, String> {
        if self.on_unload_completed.load(Ordering::Acquire) {
            return Ok(PluginLifecycleStatus::Success);
        }
        let result = match self.invoke_lifecycle(InvokeOperation::OnUnload, context) {
            Err(error) if self.supervisor.terminated.load(Ordering::Acquire) => {
                log::warn!(
                    "plugin worker exit/reaping was confirmed before graceful on_unload completion: {}",
                    error
                );
                self.destroyed.store(true, Ordering::Release);
                self.destroy_outcome.store(2, Ordering::Release);
                Ok(PluginLifecycleStatus::ForcedTermination)
            }
            result => result,
        };
        if matches!(result, Ok(PluginLifecycleStatus::Success)) {
            self.on_unload_completed.store(true, Ordering::Release);
        }
        if matches!(result, Ok(PluginLifecycleStatus::ForcedTermination)) {
            self.destroy_outcome.store(2, Ordering::Release);
        }
        result
    }

    fn destroy(&self, context: &PluginCallContext) -> Result<PluginLifecycleStatus, String> {
        match self.destroy_outcome.load(Ordering::Acquire) {
            1 => return Ok(PluginLifecycleStatus::Success),
            2 => return Ok(PluginLifecycleStatus::ForcedTermination),
            _ => {}
        }
        let status = match self.invoke_lifecycle(InvokeOperation::Destroy, context) {
            Ok(status) => status,
            Err(error) if self.supervisor.terminated.load(Ordering::Acquire) => {
                log::warn!(
                    "plugin worker exit/reaping was confirmed before graceful destroy completion: {}",
                    error
                );
                self.destroyed.store(true, Ordering::Release);
                self.destroy_outcome.store(2, Ordering::Release);
                return Ok(PluginLifecycleStatus::ForcedTermination);
            }
            Err(error) => {
                return Err(error);
            }
        };
        if status == PluginLifecycleStatus::Success {
            self.destroyed.store(true, Ordering::Release);
            // The ABI destroy callback has succeeded. Even if the worker fails to acknowledge
            // graceful shutdown, process termination is the final resource-reclamation boundary;
            // do not keep a destroyed plugin registered solely because shutdown acknowledgement failed.
            if !self.graceful_shutdown_after_destroy() {
                if self.supervisor.terminated.load(Ordering::Acquire) {
                    self.destroy_outcome.store(2, Ordering::Release);
                    return Ok(PluginLifecycleStatus::ForcedTermination);
                }
                return Err(
                    "graceful worker shutdown failed and process termination/reaping could not be confirmed; unload may be retried".to_owned()
                );
            }
        }
        match status {
            PluginLifecycleStatus::Success => {
                self.destroy_outcome.store(1, Ordering::Release);
            }
            PluginLifecycleStatus::ForcedTermination => {
                self.destroy_outcome.store(2, Ordering::Release);
            }
            PluginLifecycleStatus::Failed(_) => {}
        }
        Ok(status)
    }

    fn lifecycle_escalation_grace(&self) -> Duration {
        // Allow the executor's cooperative Cancel and bounded kill/reap path to report back after
        // the runtime has cancelled the lifecycle context at its deadline.
        self.cancellation_grace.saturating_add(Duration::from_millis(250))
    }

    fn process_exit_confirmed(&self) -> bool {
        self.supervisor.terminated.load(Ordering::Acquire)
    }

    fn emergency_shutdown(&self) {
        self.force_stop("runtime requested emergency shutdown");
    }
}

impl Drop for ProcessWorkerExecutor {
    fn drop(&mut self) {
        self.force_stop("process executor dropped");
    }
}

const MAX_PROCESS_WORKER_COUNT: usize = 16;
const WORKER_STABLE_BEFORE_RESTART_RESET: Duration = Duration::from_secs(60);
static PROCESS_POOL_LIFECYCLE_ID: AtomicU64 = AtomicU64::new(1);

type PluginWorkerIdentity = (String, PluginKind, PluginManifest);

struct ProcessPoolWorkerSlot {
    worker: Option<Arc<ProcessWorkerExecutor>>,
    in_flight: usize,
    restarting: bool,
    retiring: bool,
    restart_count: u32,
    restart_at: Instant,
    last_started_at: Instant,
    last_used_at: Instant,
    /// A process in this slot exited unexpectedly and has not yet been replaced successfully.
    /// This is cleared only after a replacement worker completes its initialization handshake.
    unrecovered_exit: bool,
}

struct ProcessPoolSchedulingState {
    slots: BTreeMap<usize, ProcessPoolWorkerSlot>,
    next_worker_id: usize,
    next_dispatch_id: usize,
    session_workers: HashMap<String, usize>,
    /// Number of workers currently desired. This starts at the configured minimum and may grow
    /// under load or shrink after an idle period, but never leaves the configured min/max range.
    target_workers: usize,
    min_workers: usize,
    max_workers: usize,
    shutting_down: bool,
    last_scale_up_at: Instant,
    last_scale_down_at: Instant,
}

struct ProcessPoolShared {
    scheduler: Mutex<ProcessPoolSchedulingState>,
    changed: Condvar,
}

/// Removes all process-local session assignments when their owning worker has exited or is
/// intentionally retired. Its process-local cache no longer exists, so the next request may be
/// assigned to a live worker and rebuild state through the plugin's normal cache-miss behavior.
fn invalidate_worker_sessions(
    scheduler: &mut ProcessPoolSchedulingState,
    worker_id: usize
) -> usize {
    let before = scheduler.session_workers.len();
    scheduler.session_workers.retain(|_, assigned_worker| *assigned_worker != worker_id);
    before.saturating_sub(scheduler.session_workers.len())
}

/// Returns true while at least one slot has not yet recovered from an unexpected process exit.
/// A successful replacement clears the slot-local marker; a historical crash alone must not
/// make a later graceful unload fail.
fn has_unrecovered_worker_slot(scheduler: &ProcessPoolSchedulingState) -> bool {
    scheduler.slots.values().any(|slot| slot.unrecovered_exit)
}

fn restart_backoff(initial: Duration, maximum: Duration, restart_count: u32) -> Duration {
    let exponent = restart_count.saturating_sub(1).min(16);
    let multiplier = 1u32.checked_shl(exponent).unwrap_or(u32::MAX);
    initial.saturating_mul(multiplier).min(maximum)
}

fn should_scale_up(
    live_worker_count: usize,
    target_worker_count: usize,
    max_worker_count: usize,
    all_live_workers_saturated: bool,
    cooldown_elapsed: bool
) -> bool {
    live_worker_count > 0 &&
        live_worker_count == target_worker_count &&
        target_worker_count < max_worker_count &&
        all_live_workers_saturated &&
        cooldown_elapsed
}

fn should_scale_down(
    live_worker_count: usize,
    target_worker_count: usize,
    min_worker_count: usize,
    has_idle_unaffined_worker: bool,
    cooldown_elapsed: bool
) -> bool {
    live_worker_count == target_worker_count &&
        target_worker_count > min_worker_count &&
        has_idle_unaffined_worker &&
        cooldown_elapsed
}

struct ProcessWorkerLease {
    shared: Arc<ProcessPoolShared>,
    worker_id: usize,
}

impl Drop for ProcessWorkerLease {
    fn drop(&mut self) {
        let mut scheduler = self.shared.scheduler
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(slot) = scheduler.slots.get_mut(&self.worker_id) {
            slot.in_flight = slot.in_flight.saturating_sub(1);
            slot.last_used_at = Instant::now();
        }
        self.shared.changed.notify_all();
    }
}

/// A supervised pool of independent PluginWorker processes. Every child remains single-flight;
/// parallelism is introduced only by adding independent processes. Session affinity is retained
/// while the owning process lives and is invalidated on process loss or graceful scale-down.
struct ProcessExecutor {
    shared: Arc<ProcessPoolShared>,
    plugin_path: PathBuf,
    runtime_config: PluginRuntimeConfig,
    process_config: ProcessExecutorConfig,
    database: Option<PluginContracts::ApiContract::PluginDatabaseCapability>,
    database_dispatcher: DatabaseDispatcher,
    expected_identity: PluginWorkerIdentity,
    maintenance_thread: Mutex<Option<JoinHandle<()>>>,
}

impl ProcessExecutor {
    fn start(
        plugin_path: &Path,
        config: &PluginRuntimeConfig,
        process_config: &ProcessExecutorConfig,
        database: Option<PluginContracts::ApiContract::PluginDatabaseCapability>,
        database_dispatcher: DatabaseDispatcher
    ) -> Result<Self, String> {
        process_config.validate()?;
        let min_workers = config.process_worker_count;
        if min_workers == 0 || min_workers > MAX_PROCESS_WORKER_COUNT {
            return Err(
                format!(
                    "process_worker_count must be between 1 and {MAX_PROCESS_WORKER_COUNT}, got {min_workers}"
                )
            );
        }
        let max_workers = process_config.max_worker_count.unwrap_or(min_workers);
        if max_workers < min_workers || max_workers > MAX_PROCESS_WORKER_COUNT {
            return Err(format!(
                "max_worker_count must be between process_worker_count ({min_workers}) and {MAX_PROCESS_WORKER_COUNT}, got {max_workers}"
            ));
        }

        let mut workers: BTreeMap<usize, ProcessPoolWorkerSlot> = BTreeMap::new();
        let mut expected_identity: Option<PluginWorkerIdentity> = None;
        for index in 0..min_workers {
            let worker = match ProcessWorkerExecutor::start(
                plugin_path,
                config,
                process_config,
                database,
                database_dispatcher.clone()
            ) {
                Ok(worker) => Arc::new(worker),
                Err(error) => {
                    for slot in workers.values() {
                        if let Some(worker) = slot.worker.as_ref() {
                            worker.force_stop("another process worker failed during pool startup");
                        }
                    }
                    return Err(
                        format!("could not start plugin process worker {}/{}: {error}", index + 1, min_workers)
                    );
                }
            };

            let identity = (
                worker.plugin_name.clone(),
                worker.plugin_kind,
                worker.manifest.clone(),
            );
            if let Some(expected) = expected_identity.as_ref() {
                if expected != &identity {
                    worker.force_stop("plugin identity differed from pool startup workers");
                    for slot in workers.values() {
                        if let Some(worker) = slot.worker.as_ref() {
                            worker.force_stop("plugin identity differed during pool startup");
                        }
                    }
                    return Err(format!(
                        "plugin worker {index} returned inconsistent manifest identity or endpoint contract: expected {:?}, got {:?}",
                        expected,
                        identity
                    ));
                }
            } else {
                expected_identity = Some(identity);
            }
            log::info!(
                "started plugin process worker: plugin={} worker_index={} worker_count={} pid={}",
                worker.plugin_name,
                index,
                min_workers,
                worker.supervisor.pid
            );
            let now = Instant::now();
            workers.insert(index, ProcessPoolWorkerSlot {
                worker: Some(worker),
                in_flight: 0,
                restarting: false,
                retiring: false,
                restart_count: 0,
                restart_at: now,
                last_started_at: now,
                last_used_at: now,
                unrecovered_exit: false,
            });
        }

        let expected_identity = expected_identity.ok_or_else(|| {
            "process worker pool startup completed without a worker identity".to_owned()
        })?;
        let now = Instant::now();
        let shared = Arc::new(ProcessPoolShared {
            scheduler: Mutex::new(ProcessPoolSchedulingState {
                slots: workers,
                next_worker_id: min_workers,
                next_dispatch_id: 0,
                session_workers: HashMap::new(),
                target_workers: min_workers,
                min_workers,
                max_workers,
                shutting_down: false,
                // Allow the first pressure event to scale immediately; subsequent starts are
                // limited by the configured cooldown.
                last_scale_up_at: now.checked_sub(process_config.scale_up_cooldown).unwrap_or(now),
                last_scale_down_at: now,
            }),
            changed: Condvar::new(),
        });

        let executor = Self {
            shared: Arc::clone(&shared),
            plugin_path: plugin_path.to_path_buf(),
            runtime_config: *config,
            process_config: process_config.clone(),
            database,
            database_dispatcher,
            expected_identity,
            maintenance_thread: Mutex::new(None),
        };
        let supervisor_shared = Arc::clone(&shared);
        let supervisor_path = executor.plugin_path.clone();
        let supervisor_runtime_config = executor.runtime_config;
        let supervisor_process_config = executor.process_config.clone();
        let supervisor_dispatcher = executor.database_dispatcher.clone();
        let supervisor_expected_identity = executor.expected_identity.clone();
        let supervisor_database = executor.database;
        let handle = thread::Builder::new()
            .name("ezf-plugin-process-supervisor".to_owned())
            .spawn(move || {
                supervise_process_pool(
                    supervisor_shared,
                    supervisor_path,
                    supervisor_runtime_config,
                    supervisor_process_config,
                    supervisor_database,
                    supervisor_dispatcher,
                    supervisor_expected_identity
                );
            })
            .map_err(|error| {
                let workers = executor.worker_snapshot(true);
                for worker in workers {
                    worker.force_stop("could not start process-pool supervisor thread");
                }
                format!("could not start plugin process-pool supervisor: {error}")
            })?;
        *executor.maintenance_thread.lock().unwrap_or_else(|p| p.into_inner()) = Some(handle);
        Ok(executor)
    }

    fn worker_snapshot(&self, include_retiring: bool) -> Vec<Arc<ProcessWorkerExecutor>> {
        let scheduler = self.shared.scheduler.lock().unwrap_or_else(|p| p.into_inner());
        scheduler.slots.values()
            .filter(|slot| include_retiring || !slot.retiring)
            .filter_map(|slot| slot.worker.as_ref().map(Arc::clone))
            .collect()
    }

    fn stop_maintenance(&self) {
        {
            let mut scheduler = self.shared.scheduler.lock().unwrap_or_else(|p| p.into_inner());
            scheduler.shutting_down = true;
            self.shared.changed.notify_all();
        }
        let handle = self.maintenance_thread
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(handle) = handle {
            if handle.thread().id() != thread::current().id() {
                if handle.join().is_err() {
                    log::error!("plugin process-pool supervisor thread panicked during shutdown");
                }
            }
        }
    }

    fn maybe_request_scale_up(
        &self,
        scheduler: &mut ProcessPoolSchedulingState,
        plugin_name: &str
    ) {
        let live_slots: Vec<&ProcessPoolWorkerSlot> = scheduler.slots.values()
            .filter(|slot| !slot.retiring && slot.worker.is_some())
            .collect();
        let all_saturated = !live_slots.is_empty() && live_slots.iter().all(|slot| {
            slot.in_flight >= self.process_config.scale_up_in_flight_per_worker
        });
        let now = Instant::now();
        if should_scale_up(
            live_slots.len(),
            scheduler.target_workers,
            scheduler.max_workers,
            all_saturated,
            now.duration_since(scheduler.last_scale_up_at) >= self.process_config.scale_up_cooldown
        ) {
            scheduler.target_workers += 1;
            scheduler.last_scale_up_at = now;
            log::info!(
                "plugin={} process pool scale-up requested: target_workers={} max_workers={} threshold_per_worker={}",
                plugin_name,
                scheduler.target_workers,
                scheduler.max_workers,
                self.process_config.scale_up_in_flight_per_worker
            );
            self.shared.changed.notify_all();
        }
    }

    fn mark_worker_unavailable(
        scheduler: &mut ProcessPoolSchedulingState,
        worker_id: usize,
        error: &str,
        process_config: &ProcessExecutorConfig
    ) -> Option<Arc<ProcessWorkerExecutor>> {
        let now = Instant::now();
        let (worker, restart_count, retry_in) = {
            let slot = scheduler.slots.get_mut(&worker_id)?;
            let worker = slot.worker.take()?;
            slot.restart_count = slot.restart_count.saturating_add(1);
            let retry_in = restart_backoff(
                process_config.restart_backoff_initial,
                process_config.restart_backoff_max,
                slot.restart_count
            );
            slot.restart_at = now + retry_in;
            slot.restarting = false;
            slot.last_used_at = now;
            slot.unrecovered_exit = true;
            (worker, slot.restart_count, retry_in)
        };
        let invalidated = invalidate_worker_sessions(scheduler, worker_id);
        log::warn!(
            "plugin={} worker_slot={} became unavailable; invalidated_session_affinities={} restart_count={} retry_in_ms={} error={}",
            worker.plugin_name,
            worker_id,
            invalidated,
            restart_count,
            retry_in.as_millis(),
            error
        );
        Some(worker)
    }

    fn reserve_worker(
        &self,
        session_id: Option<&str>
    ) -> Result<(Arc<ProcessWorkerExecutor>, ProcessWorkerLease), String> {
        let mut unavailable_workers = Vec::new();
        let mut scheduler = self.shared.scheduler.lock().unwrap_or_else(|p| p.into_inner());
        if scheduler.shutting_down {
            return Err("plugin process pool is shutting down".to_owned());
        }
        let session_id = session_id.filter(|value| !value.trim().is_empty());

        if let Some(session_id) = session_id {
            if let Some(worker_id) = scheduler.session_workers.get(session_id).copied() {
                let candidate = scheduler.slots.get(&worker_id).and_then(|slot| {
                    if slot.retiring { None } else { slot.worker.as_ref().map(Arc::clone) }
                });
                if let Some(worker) = candidate {
                    match worker.validate() {
                        Ok(()) => {
                            {
                                let slot = scheduler.slots.get_mut(&worker_id).expect("session slot exists");
                                slot.in_flight = slot.in_flight.saturating_add(1);
                                slot.last_used_at = Instant::now();
                            }
                            self.maybe_request_scale_up(&mut scheduler, &worker.plugin_name);
                            let lease = ProcessWorkerLease {
                                shared: Arc::clone(&self.shared),
                                worker_id,
                            };
                            drop(scheduler);
                            return Ok((worker, lease));
                        }
                        Err(error) => {
                            if let Some(dead) = Self::mark_worker_unavailable(
                                &mut scheduler,
                                worker_id,
                                &error,
                                &self.process_config
                            ) {
                                unavailable_workers.push(dead);
                            }
                        }
                    }
                } else {
                    scheduler.session_workers.remove(session_id);
                }
            }
        }

        let start_after = scheduler.next_dispatch_id;
        let mut candidates: Vec<(usize, usize, Arc<ProcessWorkerExecutor>)> = Vec::new();
        let worker_ids: Vec<usize> = scheduler.slots.keys().copied().collect();
        for worker_id in worker_ids {
            let candidate = scheduler.slots.get(&worker_id).and_then(|slot| {
                if slot.retiring { None } else { slot.worker.as_ref().map(|worker| (slot.in_flight, Arc::clone(worker))) }
            });
            let Some((in_flight, worker)) = candidate else { continue; };
            match worker.validate() {
                Ok(()) => candidates.push((worker_id, in_flight, worker)),
                Err(error) => {
                    if let Some(dead) = Self::mark_worker_unavailable(
                        &mut scheduler,
                        worker_id,
                        &error,
                        &self.process_config
                    ) {
                        unavailable_workers.push(dead);
                    }
                }
            }
        }

        if candidates.is_empty() {
            let target = scheduler.target_workers;
            drop(scheduler);
            drop(unavailable_workers);
            return Err(format!(
                "no live plugin process workers are currently available (target={target}); automatic restart is scheduled"
            ));
        }

        candidates.sort_by_key(|(worker_id, in_flight, _)| (*in_flight, worker_id.wrapping_sub(start_after)));
        let (worker_id, _, worker) = candidates.remove(0);
        let slot = scheduler.slots.get_mut(&worker_id).expect("selected worker slot exists");
        slot.in_flight = slot.in_flight.saturating_add(1);
        slot.last_used_at = Instant::now();
        scheduler.next_dispatch_id = worker_id.wrapping_add(1);
        if let Some(session_id) = session_id {
            scheduler.session_workers.insert(session_id.to_owned(), worker_id);
        }

        self.maybe_request_scale_up(&mut scheduler, &worker.plugin_name);

        let lease = ProcessWorkerLease {
            shared: Arc::clone(&self.shared),
            worker_id,
        };
        drop(scheduler);
        drop(unavailable_workers);
        Ok((worker, lease))
    }

    fn reserve_existing_session_worker(
        &self,
        session_id: &str
    ) -> Result<Option<(Arc<ProcessWorkerExecutor>, ProcessWorkerLease)>, String> {
        let unavailable_worker;
        let mut scheduler = self.shared.scheduler.lock().unwrap_or_else(|p| p.into_inner());
        if scheduler.shutting_down {
            return Err("plugin process pool is shutting down".to_owned());
        }
        let Some(worker_id) = scheduler.session_workers.get(session_id).copied() else {
            return Ok(None);
        };
        let worker = scheduler.slots.get(&worker_id).and_then(|slot| {
            if slot.retiring { None } else { slot.worker.as_ref().map(Arc::clone) }
        });
        let Some(worker) = worker else {
            scheduler.session_workers.remove(session_id);
            return Ok(None);
        };
        if let Err(error) = worker.validate() {
            unavailable_worker = Self::mark_worker_unavailable(
                &mut scheduler,
                worker_id,
                &error,
                &self.process_config
            );
            drop(scheduler);
            drop(unavailable_worker);
            return Ok(None);
        }
        let slot = scheduler.slots.get_mut(&worker_id).expect("session slot exists");
        slot.in_flight = slot.in_flight.saturating_add(1);
        slot.last_used_at = Instant::now();
        Ok(Some((worker, ProcessWorkerLease {
            shared: Arc::clone(&self.shared),
            worker_id,
        })))
    }

    fn reserve_stateless_worker(&self) -> Result<(Arc<ProcessWorkerExecutor>, ProcessWorkerLease), String> {
        self.reserve_worker(None)
    }

    fn run_lifecycle_on_all(
        &self,
        context: &PluginCallContext,
        operation: &'static str,
        callback: fn(
            &ProcessWorkerExecutor,
            &PluginCallContext
        ) -> Result<PluginLifecycleStatus, String>
    ) -> Result<PluginLifecycleStatus, String> {
        self.stop_maintenance();
        let workers = self.worker_snapshot(true);
        let outcomes = thread::scope(|scope| {
            let handles = workers
                .iter()
                .enumerate()
                .map(|(index, worker)| {
                    let worker = Arc::clone(worker);
                    let handle = scope.spawn(move || callback(worker.as_ref(), context));
                    (index, handle)
                })
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|(index, handle)| {
                    let result = handle.join().unwrap_or_else(|_| {
                        Err(format!("plugin process worker {index} panicked during {operation}"))
                    });
                    (index, result)
                })
                .collect::<Vec<_>>()
        });

        let mut forced_termination = false;
        let mut failed_status = None;
        let mut errors = Vec::new();
        for (index, outcome) in outcomes {
            match outcome {
                Ok(PluginLifecycleStatus::Success) => {}
                Ok(PluginLifecycleStatus::ForcedTermination) => forced_termination = true,
                Ok(PluginLifecycleStatus::Failed(status)) => {
                    failed_status.get_or_insert(status);
                }
                Err(error) => errors.push(format!("worker {index}: {error}")),
            }
        }

        if forced_termination {
            for worker in &workers {
                worker.force_stop("sibling worker terminated during plugin lifecycle operation");
            }
            return Ok(PluginLifecycleStatus::ForcedTermination);
        }
        if !errors.is_empty() {
            return Err(format!("plugin {operation} failed: {}", errors.join("; ")));
        }
        if let Some(status) = failed_status {
            return Ok(PluginLifecycleStatus::Failed(status));
        }

        // A failed slot remains non-graceful until a replacement has completed its startup
        // handshake. If a replacement is live, its own on_unload/destroy callbacks determine
        // whether the current pool can be unloaded gracefully. This keeps a historical crash
        // from poisoning a later successful recovery, while still reporting forced cleanup when
        // shutdown begins before a failed slot has been recovered.
        if operation == "destroy" {
            let scheduler = self.shared.scheduler.lock().unwrap_or_else(|p| p.into_inner());
            if has_unrecovered_worker_slot(&scheduler) {
                log::warn!(
                    "plugin process pool still has an unrecovered worker slot; unload completed with non-graceful cleanup"
                );
                return Ok(PluginLifecycleStatus::ForcedTermination);
            }
        }
        Ok(PluginLifecycleStatus::Success)
    }
}

fn create_pool_worker(
    plugin_path: &Path,
    runtime_config: &PluginRuntimeConfig,
    process_config: &ProcessExecutorConfig,
    database: Option<PluginContracts::ApiContract::PluginDatabaseCapability>,
    database_dispatcher: &DatabaseDispatcher,
    expected_identity: &PluginWorkerIdentity
) -> Result<Arc<ProcessWorkerExecutor>, String> {
    let worker = Arc::new(ProcessWorkerExecutor::start(
        plugin_path,
        runtime_config,
        process_config,
        database,
        database_dispatcher.clone()
    )?);
    let identity = (
        worker.plugin_name.clone(),
        worker.plugin_kind,
        worker.manifest.clone(),
    );
    if &identity != expected_identity {
        worker.force_stop("replacement worker returned a different plugin identity");
        return Err(format!(
            "replacement worker returned inconsistent plugin identity or endpoint manifest: expected {:?}, got {:?}",
            expected_identity,
            identity
        ));
    }
    Ok(worker)
}

fn retire_pool_worker(worker: &ProcessWorkerExecutor, lifecycle_timeout: Duration) -> bool {
    let operation_id = PROCESS_POOL_LIFECYCLE_ID.fetch_add(1, Ordering::Relaxed);
    let cancellation = PluginCancellationSource::new(None);
    let context = PluginCallContext::new(
        operation_id,
        Instant::now() + lifecycle_timeout,
        cancellation.token()
    );
    let mut graceful = false;
    match worker.on_unload(&context) {
        Ok(PluginLifecycleStatus::Success) => {
            match worker.destroy(&context) {
                Ok(PluginLifecycleStatus::Success) => graceful = true,
                Ok(PluginLifecycleStatus::ForcedTermination) => {}
                Ok(PluginLifecycleStatus::Failed(status)) => {
                    log::warn!("scale-down worker destroy returned status={status}; forcing process exit");
                }
                Err(error) => log::warn!("scale-down worker destroy failed: {error}; forcing process exit"),
            }
        }
        Ok(PluginLifecycleStatus::ForcedTermination) => {}
        Ok(PluginLifecycleStatus::Failed(status)) => {
            log::warn!("scale-down worker on_unload returned status={status}; forcing process exit");
        }
        Err(error) => log::warn!("scale-down worker on_unload failed: {error}; forcing process exit"),
    }
    if !worker.process_exit_confirmed() {
        worker.force_stop("process worker retired during automatic scale-down");
    }
    let reaped = worker.process_exit_confirmed();
    if reaped && graceful {
        log::info!("plugin={} worker process scaled down gracefully pid={}", worker.plugin_name, worker.supervisor.pid);
    } else if reaped {
        log::warn!("plugin={} worker process scaled down after forced lifecycle cleanup pid={}", worker.plugin_name, worker.supervisor.pid);
    }
    reaped
}

fn supervise_process_pool(
    shared: Arc<ProcessPoolShared>,
    plugin_path: PathBuf,
    runtime_config: PluginRuntimeConfig,
    process_config: ProcessExecutorConfig,
    database: Option<PluginContracts::ApiContract::PluginDatabaseCapability>,
    database_dispatcher: DatabaseDispatcher,
    expected_identity: PluginWorkerIdentity
) {
    loop {
        let now = Instant::now();
        let mut failed_workers = Vec::new();
        let mut restart_ids = Vec::new();
        let mut retire_workers = Vec::new();
        let mut retry_retired_workers = Vec::new();
        {
            let mut scheduler = shared.scheduler.lock().unwrap_or_else(|p| p.into_inner());
            if scheduler.shutting_down {
                break;
            }

            // Retry OS reaping for a worker quarantined during scale-down. Such a process is
            // never returned to request routing while its teardown state is uncertain.
            for (worker_id, slot) in scheduler.slots.iter() {
                if slot.retiring {
                    if let Some(worker) = slot.worker.as_ref() {
                        if worker.process_exit_confirmed() {
                            retry_retired_workers.push((*worker_id, Arc::clone(worker)));
                        } else {
                            retry_retired_workers.push((*worker_id, Arc::clone(worker)));
                        }
                    }
                }
            }

            // Notice child exits even when the plugin is idle. The process handle is polled
            // through Child::try_wait; active calls are never replayed on the replacement.
            let worker_ids: Vec<usize> = scheduler.slots.keys().copied().collect();
            for worker_id in worker_ids {
                let worker = scheduler.slots.get(&worker_id).and_then(|slot| {
                    if slot.retiring { None } else { slot.worker.as_ref().map(Arc::clone) }
                });
                if let Some(worker) = worker {
                    if let Err(error) = worker.validate() {
                        if let Some(dead) = ProcessExecutor::mark_worker_unavailable(
                            &mut scheduler,
                            worker_id,
                            &error,
                            &process_config
                        ) {
                            failed_workers.push(dead);
                        }
                    } else if let Some(slot) = scheduler.slots.get_mut(&worker_id) {
                        if now.duration_since(slot.last_started_at) >= WORKER_STABLE_BEFORE_RESTART_RESET {
                            slot.restart_count = 0;
                        }
                    }
                }
            }

            // Add a new logical slot after scale-up. Failed slots remain present and are restarted
            // in place, preserving stable worker IDs for scheduler accounting.
            while scheduler.slots.len() < scheduler.target_workers {
                let worker_id = scheduler.next_worker_id;
                scheduler.next_worker_id = scheduler.next_worker_id.saturating_add(1);
                scheduler.slots.insert(worker_id, ProcessPoolWorkerSlot {
                    worker: None,
                    in_flight: 0,
                    restarting: false,
                    retiring: false,
                    restart_count: 0,
                    restart_at: now,
                    last_started_at: now,
                    last_used_at: now,
                    unrecovered_exit: false,
                });
            }

            // Scale up only if the full target pool is live and every worker is saturated. This
            // avoids scaling above target while an exited worker is already waiting for replacement,
            // and avoids creating more processes merely because one session-affine worker is busy.
            let live_slots_count = scheduler.slots.values()
                .filter(|slot| !slot.retiring && slot.worker.is_some())
                .count();
            let all_saturated = live_slots_count > 0 && scheduler.slots.values()
                .filter(|slot| !slot.retiring && slot.worker.is_some())
                .all(|slot| slot.in_flight >= process_config.scale_up_in_flight_per_worker);
            if should_scale_up(
                live_slots_count,
                scheduler.target_workers,
                scheduler.max_workers,
                all_saturated,
                now.duration_since(scheduler.last_scale_up_at) >= process_config.scale_up_cooldown
            ) {
                scheduler.target_workers += 1;
                scheduler.last_scale_up_at = now;
                log::info!(
                    "plugin process pool auto-scale-up: target_workers={} max_workers={}",
                    scheduler.target_workers,
                    scheduler.max_workers
                );
                while scheduler.slots.len() < scheduler.target_workers {
                    let worker_id = scheduler.next_worker_id;
                    scheduler.next_worker_id = scheduler.next_worker_id.saturating_add(1);
                    scheduler.slots.insert(worker_id, ProcessPoolWorkerSlot {
                        worker: None,
                        in_flight: 0,
                        restarting: false,
                        retiring: false,
                        restart_count: 0,
                        restart_at: now,
                        last_started_at: now,
                        last_used_at: now,
                        unrecovered_exit: false,
                    });
                }
            }

            // Idle scale-down is permitted only for workers with no active call and no session
            // affinity. We run plugin lifecycle callbacks before removing the child process.
            if scheduler.target_workers > scheduler.min_workers {
                let candidate = scheduler.slots.iter()
                    .filter(|(_, slot)| {
                        slot.worker.is_some() &&
                        !slot.retiring &&
                        !slot.restarting &&
                        slot.in_flight == 0 &&
                        now.duration_since(slot.last_used_at) >= process_config.scale_down_idle_after
                    })
                    .filter(|(worker_id, _)| {
                        !scheduler.session_workers.values().any(|assigned| assigned == *worker_id)
                    })
                    .map(|(worker_id, slot)| (*worker_id, Arc::clone(slot.worker.as_ref().expect("candidate worker exists"))))
                    .max_by_key(|(worker_id, _)| *worker_id);
                if should_scale_down(
                    live_slots_count,
                    scheduler.target_workers,
                    scheduler.min_workers,
                    candidate.is_some(),
                    now.duration_since(scheduler.last_scale_down_at) >= process_config.scale_down_cooldown
                ) {
                    if let Some((worker_id, worker)) = candidate {
                        if let Some(slot) = scheduler.slots.get_mut(&worker_id) {
                            slot.retiring = true;
                        }
                        // Keep the desired target unchanged until lifecycle teardown and OS
                        // reaping are confirmed. Health must remain degraded while the process is
                        // quarantined and still owned by the host.
                        scheduler.last_scale_down_at = now;
                        retire_workers.push((worker_id, worker));
                    }
                }
            }

            // Retry unavailable slots using capped exponential backoff. No new start is attempted
            // while shutdown is in progress or while a previous start for that slot is in flight.
            for (worker_id, slot) in scheduler.slots.iter_mut() {
                if
                    slot.worker.is_none() &&
                    !slot.retiring &&
                    !slot.restarting &&
                    now >= slot.restart_at
                {
                    slot.restarting = true;
                    restart_ids.push(*worker_id);
                }
            }
        }
        drop(failed_workers);

        for (worker_id, worker) in retry_retired_workers {
            if !worker.process_exit_confirmed() {
                worker.force_stop("retrying reaping of quarantined scale-down worker");
            }
            if worker.process_exit_confirmed() {
                let mut scheduler = shared.scheduler.lock().unwrap_or_else(|p| p.into_inner());
                if scheduler.slots.remove(&worker_id).is_some() {
                    scheduler.target_workers = scheduler.target_workers
                        .saturating_sub(1)
                        .max(scheduler.min_workers);
                    log::info!(
                        "plugin={} worker_slot={} removed after deferred scale-down reap; target_workers={}",
                        worker.plugin_name,
                        worker_id,
                        scheduler.target_workers
                    );
                }
                shared.changed.notify_all();
            }
        }

        for (worker_id, worker) in retire_workers {
            let reaped = retire_pool_worker(&worker, runtime_config.lifecycle_timeout);
            let mut scheduler = shared.scheduler.lock().unwrap_or_else(|p| p.into_inner());
            if reaped {
                scheduler.slots.remove(&worker_id);
                scheduler.target_workers = scheduler.target_workers
                    .saturating_sub(1)
                    .max(scheduler.min_workers);
                let removed = invalidate_worker_sessions(&mut scheduler, worker_id);
                log::info!(
                    "plugin={} worker_slot={} removed after idle scale-down; stale_sessions={} target_workers={}",
                    worker.plugin_name,
                    worker_id,
                    removed,
                    scheduler.target_workers
                );
            } else if let Some(slot) = scheduler.slots.get_mut(&worker_id) {
                // Keep the slot quarantined if the OS did not confirm process reaping. Do not
                // route new calls to a process whose teardown state is uncertain.
                slot.retiring = true;
                log::error!(
                    "plugin={} worker_slot={} could not be reaped after scale-down; slot remains quarantined",
                    worker.plugin_name,
                    worker_id
                );
            }
            shared.changed.notify_all();
        }

        for worker_id in restart_ids {
            let result = create_pool_worker(
                &plugin_path,
                &runtime_config,
                &process_config,
                database,
                &database_dispatcher,
                &expected_identity
            );
            let mut scheduler = shared.scheduler.lock().unwrap_or_else(|p| p.into_inner());
            let shutting_down = scheduler.shutting_down;
            let Some(slot) = scheduler.slots.get_mut(&worker_id) else {
                drop(scheduler);
                if let Ok(worker) = result {
                    worker.force_stop("replacement completed after its pool slot was removed");
                }
                continue;
            };
            if shutting_down || slot.retiring {
                slot.restarting = false;
                drop(scheduler);
                if let Ok(worker) = result {
                    worker.force_stop("replacement completed while process pool was shutting down");
                }
                continue;
            }
            match result {
                Ok(worker) => {
                    let pid = worker.supervisor.pid;
                    slot.worker = Some(Arc::clone(&worker));
                    slot.restarting = false;
                    slot.last_started_at = Instant::now();
                    slot.last_used_at = Instant::now();
                    // The replacement has initialized successfully. From this point, final
                    // unload is judged against the live replacement instance's own lifecycle;
                    // a past worker crash no longer makes a later clean unload non-graceful.
                    slot.unrecovered_exit = false;
                    log::info!(
                        "plugin={} process worker replacement started: worker_slot={} pid={} restart_count={}",
                        worker.plugin_name,
                        worker_id,
                        pid,
                        slot.restart_count
                    );
                }
                Err(error) => {
                    slot.restarting = false;
                    slot.restart_count = slot.restart_count.saturating_add(1);
                    let backoff = restart_backoff(
                        process_config.restart_backoff_initial,
                        process_config.restart_backoff_max,
                        slot.restart_count
                    );
                    slot.restart_at = Instant::now() + backoff;
                    log::error!(
                        "plugin process worker replacement failed: worker_slot={} restart_count={} retry_in_ms={} error={}",
                        worker_id,
                        slot.restart_count,
                        backoff.as_millis(),
                        error
                    );
                }
            }
            shared.changed.notify_all();
        }

        let scheduler = shared.scheduler.lock().unwrap_or_else(|p| p.into_inner());
        if scheduler.shutting_down {
            break;
        }
        let _ = shared.changed.wait_timeout(
            scheduler,
            process_config.supervisor_poll_interval
        ).unwrap_or_else(|p| p.into_inner());
    }
}

impl PluginExecutor for ProcessExecutor {
    fn kind(&self) -> PluginExecutorKind {
        PluginExecutorKind::Process
    }

    fn worker_pid(&self) -> Option<u32> {
        self.worker_pids().into_iter().next()
    }

    fn worker_process_count(&self) -> usize {
        self.shared.scheduler.lock().unwrap_or_else(|p| p.into_inner()).target_workers
    }

    fn live_worker_process_count(&self) -> usize {
        self.worker_pids().len()
    }

    fn worker_pids(&self) -> Vec<u32> {
        let workers = self.worker_snapshot(false);
        workers.iter().filter_map(|worker| worker.pid_if_alive()).collect()
    }

    fn validate(&self) -> Result<(), String> {
        let workers = self.worker_snapshot(false);
        if workers.iter().any(|worker| worker.validate().is_ok()) {
            Ok(())
        } else {
            let scheduler = self.shared.scheduler.lock().unwrap_or_else(|p| p.into_inner());
            Err(format!(
                "no live plugin process workers are currently available (target={}, slots={}, restarting={})",
                scheduler.target_workers,
                scheduler.slots.len(),
                scheduler.slots.values().filter(|slot| slot.restarting || slot.worker.is_none()).count()
            ))
        }
    }

    fn validate_for_lifecycle(&self) -> Result<(), String> {
        self.stop_maintenance();
        let workers = self.worker_snapshot(true);
        let mut retried_destroyed_child = false;
        for worker in &workers {
            if worker.destroyed.load(Ordering::Acquire) && !worker.process_exit_confirmed() {
                retried_destroyed_child = true;
                let _ = worker.validate_for_lifecycle();
            }
        }
        if retried_destroyed_child {
            for worker in &workers {
                worker.force_stop(
                    "process pool teardown retry after a child destroy/shutdown did not complete"
                );
            }
            return Err(if self.process_exit_confirmed() {
                "a plugin process worker required forced termination during lifecycle retry".to_owned()
            } else {
                "process pool teardown remains incomplete because not all child processes could be reaped".to_owned()
            });
        }
        if workers.iter().any(|worker| worker.validate().is_ok()) || self.process_exit_confirmed() {
            Ok(())
        } else {
            Err("no live plugin process worker is available for lifecycle cleanup".to_owned())
        }
    }

    fn name_bytes(&self, context: &PluginCallContext) -> Result<Vec<u8>, String> {
        let (worker, _lease) = self.reserve_stateless_worker()?;
        worker.name_bytes(context)
    }

    fn manifest_bytes(&self, context: &PluginCallContext) -> Result<Vec<u8>, String> {
        let (worker, _lease) = self.reserve_stateless_worker()?;
        worker.manifest_bytes(context)
    }

    fn is_loaded(&self, context: &PluginCallContext) -> Result<bool, String> {
        let workers = self.worker_snapshot(false);
        if workers.is_empty() {
            return Err("no live plugin process workers are available for is_loaded".to_owned());
        }
        for worker in workers {
            if !worker.is_loaded(context)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn handle_endpoint(
        &self,
        request_bytes: &[u8],
        context: &PluginCallContext
    ) -> Result<Result<PluginEndpointResponse, PluginEndpointError>, String> {
        let request: PluginEndpointRequest = serde_json::from_slice(request_bytes)
            .map_err(|error| format!("could not read session affinity from plugin request: {error}"))?;
        let session_id = request.principal.session_id.as_str();
        let (worker, _lease) = self.reserve_worker(Some(session_id))?;
        worker.handle_endpoint(request_bytes, context)
    }

    fn on_session_closed(
        &self,
        request_bytes: &[u8],
        context: &PluginCallContext
    ) -> Result<Result<(), PluginLifecycleError>, String> {
        let session: PluginSessionContext = serde_json::from_slice(request_bytes)
            .map_err(|error| format!("could not decode plugin session-close context: {error}"))?;
        let Some((worker, _lease)) = self.reserve_existing_session_worker(&session.session_id)? else {
            return Ok(Ok(()));
        };
        let result = worker.on_session_closed(request_bytes, context)?;
        if result.is_ok() {
            let mut scheduler = self.shared.scheduler.lock().unwrap_or_else(|p| p.into_inner());
            scheduler.session_workers.remove(&session.session_id);
            self.shared.changed.notify_all();
        }
        Ok(result)
    }

    fn execute_database(
        &self,
        request_bytes: &[u8],
        context: &PluginCallContext
    ) -> Result<
        Result<DatabaseContracts::DatabaseResponse, DatabaseContracts::DatabaseError>,
        String
    > {
        let (worker, _lease) = self.reserve_stateless_worker()?;
        worker.execute_database(request_bytes, context)
    }

    fn execute_database_bytes(
        &self,
        request_bytes: &[u8],
        context: &PluginCallContext
    ) -> Result<Vec<u8>, String> {
        let (worker, _lease) = self.reserve_stateless_worker()?;
        worker.execute_database_bytes(request_bytes, context)
    }

    fn on_unload(&self, context: &PluginCallContext) -> Result<PluginLifecycleStatus, String> {
        self.run_lifecycle_on_all(context, "on_unload", ProcessWorkerExecutor::on_unload)
    }

    fn destroy(&self, context: &PluginCallContext) -> Result<PluginLifecycleStatus, String> {
        self.run_lifecycle_on_all(context, "destroy", ProcessWorkerExecutor::destroy)
    }

    fn lifecycle_escalation_grace(&self) -> Duration {
        self.worker_snapshot(true)
            .iter()
            .map(|worker| worker.lifecycle_escalation_grace())
            .max()
            .unwrap_or(Duration::ZERO)
    }

    fn process_exit_confirmed(&self) -> bool {
        self.worker_snapshot(true).iter().all(|worker| worker.process_exit_confirmed())
    }

    fn emergency_shutdown(&self) {
        self.stop_maintenance();
        for worker in self.worker_snapshot(true) {
            worker.emergency_shutdown();
        }
    }
}

impl Drop for ProcessExecutor {
    fn drop(&mut self) {
        self.stop_maintenance();
        for worker in self.worker_snapshot(true) {
            worker.force_stop("process executor dropped");
        }
    }
}

pub(super) fn load_plugin(
    path: &Path,
    config: PluginRuntimeConfig,
    process_config: ProcessExecutorConfig,
    database: Option<PluginContracts::ApiContract::PluginDatabaseCapability>,
    database_dispatcher: DatabaseDispatcher
) -> Result<LoadedPlugin, PluginManagerError> {
    let executor = ProcessExecutor::start(
        path,
        &config,
        &process_config,
        database,
        database_dispatcher
    ).map_err(|message| {
        PluginManagerError::PluginAbiCall { path: path.to_path_buf(), message }
    })?;
    let executor: Arc<dyn PluginExecutor> = Arc::new(executor);
    let runtime = PluginRuntime::new(executor, config).map_err(|message| {
        PluginManagerError::PluginAbiIncompatible { path: path.to_path_buf(), message }
    })?;

    // Keep the same host-side metadata decoding and consistency checks as InProcessExecutor. The
    // worker's Initialized frame is only a startup acknowledgement, not the registry authority.
    let plugin_name = runtime.name().map_err(|message| PluginManagerError::PluginAbiCall {
        path: path.to_path_buf(),
        message,
    })?;
    let manifest: PluginManifest = runtime
        .manifest()
        .map_err(|message| PluginManagerError::PluginAbiCall {
            path: path.to_path_buf(),
            message,
        })?;
    if !plugin_name.eq_ignore_ascii_case(&manifest.name) {
        return Err(PluginManagerError::PluginNameMismatch {
            path: path.to_path_buf(),
            runtime_name: plugin_name,
            manifest_name: manifest.name.clone(),
        });
    }
    Ok(LoadedPlugin { runtime, manifest })
}

#[derive(Debug)]
struct SandboxLaunchConfig {
    profile: SandboxProfile,
    extra_read_paths: Vec<PathBuf>,
    library_paths: Vec<PathBuf>,
    datasource_tcp_ports: Vec<u16>,
    worker_environment: Vec<(String, OsString)>,
}

fn configured_sandbox_launch(
    plugin_path: &Path,
    process_config: &ProcessExecutorConfig
) -> Result<SandboxLaunchConfig, String> {
    let sandbox = &process_config.sandbox;
    let path_key = plugin_path.to_string_lossy().into_owned();
    let selected = if sandbox.require_per_plugin_profile || !sandbox.profiles_by_plugin.is_empty() {
        Some(
            *sandbox.profiles_by_plugin
                .get(plugin_path)
                .ok_or_else(|| {
                    format!(
                        "no sandbox profile configured for plugin path {path_key}; configure this canonical path in ProcessExecutorConfig.sandbox.profiles_by_plugin"
                    )
                })?
        )
    } else {
        sandbox.default_profile
    };
    let profile = match selected {
        Some(profile) => profile,
        None if sandbox.allow_unconfined => SandboxProfile::DevelopmentUnconfined,
        None => {
            return Err(
                "process plugin execution requires an explicit sandbox profile (DomainPlugin or DataSourcePlugin), or the explicit development opt-in SandboxConfig::allow_unconfined=true".into()
            );
        }
    };

    if profile == SandboxProfile::DevelopmentUnconfined {
        if !sandbox.allow_unconfined {
            return Err(
                "DevelopmentUnconfined requires the explicit SandboxConfig::allow_unconfined=true opt-in".into()
            );
        }
        let worker_environment = configured_worker_environment(
            profile,
            &process_config.worker_environment.variables
        )?;
        return Ok(SandboxLaunchConfig {
            profile,
            extra_read_paths: Vec::new(),
            library_paths: Vec::new(),
            datasource_tcp_ports: Vec::new(),
            worker_environment,
        });
    }

    #[cfg(target_os = "macos")]
    if profile == SandboxProfile::DataSourcePlugin {
        return Err(
            "DataSourcePlugin enforced sandbox is not yet implemented on macOS; M1 supports DomainPlugin only (M2 adds macOS egress policy)".into(),
        );
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    return Err(
        format!(
            "sandbox profile {profile:?} is not implemented on this platform; use explicit DevelopmentUnconfined mode only for development"
        )
    );

    let mut library_paths = Vec::new();
    for path in &sandbox.library_paths {
        if path.as_os_str().is_empty() {
            continue;
        }
        let canonical = path
            .canonicalize()
            .map_err(|error| {
                format!(
                    "configured sandbox library path {} does not exist or cannot be canonicalized: {error}",
                    path.display()
                )
            })?;
        if !canonical.is_dir() || canonical == Path::new("/") {
            return Err(
                format!(
                    "sandbox library path must be a specific directory, not {}",
                    canonical.display()
                )
            );
        }
        for forbidden in ["/proc", "/sys", "/dev", "/run"] {
            let forbidden = Path::new(forbidden);
            if canonical == forbidden || canonical.starts_with(forbidden) {
                return Err(
                    format!(
                        "configured sandbox library path {} is not permitted",
                        canonical.display()
                    )
                );
            }
        }
        for broad_root in ["/etc", "/home", "/root", "/var", "/tmp"] {
            if canonical == Path::new(broad_root) {
                return Err(
                    format!(
                        "sandbox library path {broad_root} is too broad; configure a specific library directory"
                    )
                );
            }
        }
        let metadata = fs
            ::metadata(&canonical)
            .map_err(|error| {
                format!("could not inspect library directory {}: {error}", canonical.display())
            })?;
        if (metadata.permissions().mode() & 0o022) != 0 {
            return Err(
                format!(
                    "sandbox library directory {} must not be group- or world-writable",
                    canonical.display()
                )
            );
        }
        library_paths.push(canonical);
    }
    library_paths.sort();
    library_paths.dedup();

    let mut extra_read_paths = library_paths.clone();
    for path in &sandbox.extra_read_paths {
        if path.as_os_str().is_empty() {
            continue;
        }
        let canonical = path
            .canonicalize()
            .map_err(|error| {
                format!(
                    "configured sandbox read path {} does not exist or cannot be canonicalized: {error}",
                    path.display()
                )
            })?;
        if canonical == Path::new("/") {
            return Err("sandbox extra read paths may not grant access to filesystem root".into());
        }
        for forbidden in ["/proc", "/sys", "/dev", "/run"] {
            let forbidden = Path::new(forbidden);
            if canonical == forbidden || canonical.starts_with(forbidden) {
                return Err(
                    format!("configured sandbox read path {} is not permitted", canonical.display())
                );
            }
        }
        for broad_root in ["/etc", "/home", "/root", "/var", "/tmp"] {
            if canonical == Path::new(broad_root) {
                return Err(
                    format!(
                        "sandbox read path {broad_root} is too broad; configure a specific file or subdirectory"
                    )
                );
            }
        }
        extra_read_paths.push(canonical);
    }
    extra_read_paths.sort();
    extra_read_paths.dedup();

    let mut datasource_tcp_ports = sandbox.datasource_tcp_ports.clone();
    if profile == SandboxProfile::DataSourcePlugin {
        if !sandbox.datasource_egress_policy_acknowledged {
            return Err(
                "DataSourcePlugin requires datasource_egress_policy_acknowledged=true because IP-level egress allowlisting must be enforced by the deployment firewall/container".into()
            );
        }
        if datasource_tcp_ports.iter().any(|port| *port == 0) {
            return Err("DataSource TCP ports must be between 1 and 65535".into());
        }
        datasource_tcp_ports.sort_unstable();
        datasource_tcp_ports.dedup();
        if datasource_tcp_ports.is_empty() || datasource_tcp_ports.len() > 32 {
            return Err("DataSource TCP port allowlist must contain between 1 and 32 ports".into());
        }
    }

    let worker_environment = configured_worker_environment(
        profile,
        &process_config.worker_environment.variables
    )?;
    Ok(SandboxLaunchConfig {
        profile,
        extra_read_paths,
        library_paths,
        datasource_tcp_ports,
        worker_environment,
    })
}

fn sandbox_profile_argument(profile: SandboxProfile) -> &'static str {
    match profile {
        SandboxProfile::DomainPlugin => "domain_plugin",
        SandboxProfile::DataSourcePlugin => "data_source_plugin",
        SandboxProfile::DevelopmentUnconfined => "development_unconfined",
    }
}

fn configured_worker_environment(
    profile: SandboxProfile,
    variables: &std::collections::BTreeMap<String, OsString>
) -> Result<Vec<(String, OsString)>, String> {
    let mut result = Vec::with_capacity(variables.len());
    for (name, value) in variables {
        if
            name.is_empty() ||
            !name.chars().all(|ch| { ch.is_ascii_alphanumeric() || ch == '_' }) ||
            name.as_bytes()[0].is_ascii_digit()
        {
            return Err(format!("invalid worker environment variable name: {name:?}"));
        }
        let upper = name.to_ascii_uppercase();
        if
            upper.starts_with("LD_") ||
            upper.starts_with("DYLD_") ||
            upper.starts_with("EZF_PLUGIN_") ||
            upper == "RUSTFLAGS" ||
            upper == "TMPDIR" ||
            upper == "TMP" ||
            upper == "TEMP" ||
            upper == "HOME" ||
            upper == "PATH"
        {
            return Err(
                format!(
                    "environment variable {name} is not permitted in the plugin worker environment"
                )
            );
        }
        if
            profile == SandboxProfile::DomainPlugin &&
            [
                "SECRET",
                "TOKEN",
                "PASSWORD",
                "PASSWD",
                "CREDENTIAL",
                "DATABASE",
                "CONNECTION",
                "DB_",
                "SQL",
                "ODBC",
                "MOLGENDB",
                "PRIVATE_KEY",
                "API_KEY",
            ]
                .iter()
                .any(|marker| upper.contains(marker))
        {
            return Err(
                format!(
                    "secret/database-like environment variable name {name} cannot be passed to a DomainPlugin worker"
                )
            );
        }
        result.push((name.clone(), value.clone()));
    }
    result.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(result)
}

fn resolve_worker_binary(configured: Option<&Path>) -> Result<PathBuf, String> {
    if let Some(path) = configured {
        if !path.is_absolute() {
            return Err("ProcessExecutorConfig.worker_binary must be an absolute path".to_owned());
        }
        if !path.is_file() {
            return Err(
                format!(
                    "ProcessExecutorConfig.worker_binary does not name a file: {}",
                    path.display()
                )
            );
        }
        return path
            .canonicalize()
            .map_err(|error| { format!("could not canonicalize worker binary path: {error}") });
    }

    let current = std::env
        ::current_exe()
        .map_err(|error| format!("could not locate host executable: {error}"))?;
    let parent = current.parent().ok_or("host executable has no parent directory")?;
    let mut candidates = vec![parent.join(WORKER_BINARY_NAME)];
    if
        parent
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name == "deps")
    {
        if let Some(target_dir) = parent.parent() {
            candidates.push(target_dir.join(WORKER_BINARY_NAME));
        }
    }
    for candidate in candidates {
        if candidate.is_file() {
            return candidate
                .canonicalize()
                .map_err(|error| { format!("could not canonicalize worker binary path: {error}") });
        }
    }
    Err(
        format!(
            "could not find {WORKER_BINARY_NAME} beside the host executable; configure ProcessExecutorConfig.worker_binary with an absolute path"
        )
    )
}

fn accept_worker(
    listener: &UnixListener,
    supervisor: &WorkerSupervisor
) -> Result<UnixStream, String> {
    let deadline = Instant::now() + SOCKET_STARTUP_TIMEOUT;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream
                    .set_nonblocking(false)
                    .map_err(|error| {
                        format!(
                            "could not switch accepted worker IPC socket to blocking mode: {error}"
                        )
                    })?;
                return Ok(stream);
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(error) => {
                return Err(format!("could not accept worker IPC connection: {error}"));
            }
        }
        supervisor
            .ensure_alive()
            .map_err(|error| format!("worker exited before connecting: {error}"))?;
        if Instant::now() >= deadline {
            return Err(
                format!(
                    "worker did not connect to its private IPC socket within {:?}",
                    SOCKET_STARTUP_TIMEOUT
                )
            );
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn startup_round_trip<T: serde::Serialize>(
    stream: &mut UnixStream,
    outgoing_type: MessageType,
    request_id: u64,
    control: &T,
    expected_type: MessageType,
    expected_sandbox_profile: Option<SandboxProfile>,
    limits: FrameLimits
) -> Result<IpcFrame, String> {
    let frame = IpcFrame::with_control(outgoing_type, request_id, control).map_err(|error|
        format!("could not encode startup {:?}: {error}", outgoing_type)
    )?;
    frame
        .write_to(stream, limits)
        .map_err(|error| format!("could not send startup {:?}: {error}", outgoing_type))?;
    let response = IpcFrame::read_from(stream, limits).map_err(|error|
        format!("could not read startup response to {:?}: {error}", outgoing_type)
    )?;
    ensure_response_type(&response, expected_type, request_id)?;
    if expected_type == MessageType::SandboxReady {
        let sandbox: SandboxReadyControl = response
            .decode_control()
            .map_err(|error| format!("invalid SandboxReady control: {error}"))?;
        let expected = expected_sandbox_profile.ok_or(
            "missing expected sandbox profile for SandboxReady"
        )?;
        if sandbox.profile != expected {
            return Err(
                format!(
                    "worker returned sandbox profile {:?}, expected {:?}",
                    sandbox.profile,
                    expected
                )
            );
        }
        if expected == SandboxProfile::DevelopmentUnconfined {
            if sandbox.sandbox_enforced {
                return Err(
                    "worker incorrectly claimed an OS sandbox for DevelopmentUnconfined mode".to_owned()
                );
            }
        } else {
            if !sandbox.sandbox_enforced {
                return Err(format!("worker did not enforce sandbox profile {:?}", expected));
            }
            let required_features: &[&str] = if cfg!(target_os = "macos") {
                &[
                    "seatbelt_sandbox_profile_applied",
                    "seatbelt_filesystem_read_allowlist",
                    "seatbelt_private_writable_temp_directory",
                    "seatbelt_temp_path_ancestor_metadata_only",
                    "seatbelt_network_access_denied",
                    "seatbelt_process_creation_denied",
                    "seatbelt_signal_delivery_denied",
                    "worker_effective_uid_unprivileged",
                    "rlimit_nofile_at_most_128",
                    "rlimit_fsize_at_most_67108864",
                    "rlimit_core_0",
                    "inherited_file_descriptors_closed",
                ]
            } else {
                &[
                    "prctl_no_new_privs",
                    "dumpable_disabled",
                    "effective_capabilities_zero",
                    "seccomp_process_creation_and_privilege_syscalls_restricted",
                    "seccomp_cross_process_signals_and_capability_mutation_denied",
                ]
            };
            for required in required_features {
                if !sandbox.active_features.iter().any(|feature| feature == required) {
                    return Err(
                        format!(
                            "worker reported enforced sandbox without required feature {required}"
                        )
                    );
                }
            }
            if cfg!(target_os = "linux") &&
                !sandbox.active_features.iter().any(|feature| feature.starts_with("landlock_abi_"))
            {
                return Err(
                    "worker reported enforced sandbox without active Landlock ABI".to_owned()
                );
            }
            let profile_feature = if cfg!(target_os = "macos") {
                match expected {
                    SandboxProfile::DomainPlugin => "seatbelt_network_access_denied",
                    SandboxProfile::DataSourcePlugin => {
                        return Err("macOS DataSourcePlugin sandbox is not implemented".into());
                    }
                    SandboxProfile::DevelopmentUnconfined => unreachable!(),
                }
            } else {
                match expected {
                    SandboxProfile::DomainPlugin => "seccomp_direct_network_syscalls_denied",
                    SandboxProfile::DataSourcePlugin => "landlock_tcp_connect_port_allowlist",
                    SandboxProfile::DevelopmentUnconfined => unreachable!(),
                }
            };
            if !sandbox.active_features.iter().any(|feature| feature == profile_feature) {
                return Err(
                    format!(
                        "worker reported enforced profile {:?} without required feature {profile_feature}",
                        expected
                    )
                );
            }
        }
    }
    Ok(response)
}

fn ensure_response_type(
    frame: &IpcFrame,
    expected_type: MessageType,
    request_id: u64
) -> Result<(), String> {
    if frame.request_id != request_id {
        return Err(
            format!(
                "worker startup correlation failure: expected request_id {request_id}, got {}",
                frame.request_id
            )
        );
    }
    if frame.message_type == MessageType::ProtocolError {
        let error = frame
            .decode_control::<ProtocolErrorControl>()
            .map_err(|decode| format!("worker returned an invalid ProtocolError: {decode}"))?;
        return Err(format!("worker rejected startup with {:?}: {}", error.code, error.message));
    }
    if frame.message_type != expected_type {
        return Err(
            format!(
                "worker startup protocol violation: expected {:?}, got {:?}",
                expected_type,
                frame.message_type
            )
        );
    }
    Ok(())
}

fn reader_loop(
    mut stream: UnixStream,
    limits: FrameLimits,
    sender: mpsc::Sender<ReaderEvent>,
    supervisor: Arc<WorkerSupervisor>,
    shutdown_timeout: Duration
) {
    loop {
        match IpcFrame::read_from(&mut stream, limits) {
            Ok(frame) => {
                if sender.send(ReaderEvent::Frame(frame)).is_err() {
                    reap_after_ipc_disconnect(&supervisor, shutdown_timeout);
                    return;
                }
            }
            Err(error) => {
                // Notify the active call before waiting. If the IPC channel closes while idle and
                // the child remains alive, the reader still escalates and reaps it after the
                // bounded cancellation grace. No operation is ever replayed; the pool supervisor
                // may start a replacement process for subsequent calls.
                let _ = sender.send(ReaderEvent::Disconnected(error.to_string()));
                reap_after_ipc_disconnect(&supervisor, shutdown_timeout);
                return;
            }
        }
    }
}

fn reap_after_ipc_disconnect(supervisor: &WorkerSupervisor, grace: Duration) {
    match supervisor.wait_for_exit(grace) {
        Ok(Some(_)) => {}
        Ok(None) => {
            log::warn!(
                "plugin worker pid={} closed IPC but remained alive after {:?}; terminating and reaping",
                supervisor.pid,
                grace
            );
            let _ = supervisor.terminate_and_reap(
                Some("IPC disconnected while child remained alive")
            );
        }
        Err(error) => {
            log::error!(
                "could not inspect plugin worker pid={} after IPC disconnect: {}; terminating and reaping",
                supervisor.pid,
                error
            );
            let _ = supervisor.terminate_and_reap(
                Some("failed to inspect child after IPC disconnect")
            );
        }
    }
}

fn capability_broker_loop(
    receiver: mpsc::Receiver<CapabilityJob>,
    writer: Arc<Mutex<UnixStream>>,
    plugin_name: String,
    plugin_kind: PluginKind,
    active_request_id: Arc<AtomicU64>,
    limits: FrameLimits,
    database: Option<PluginContracts::ApiContract::PluginDatabaseCapability>,
    database_dispatcher: DatabaseDispatcher
) {
    while let Ok(job) = receiver.recv() {
        let (control, payload) = match job.capability {
            CapabilityKind::DatabaseExecute =>
                match
                    with_database_dispatcher(database_dispatcher.clone(), ||
                        execute_database_capability(
                            plugin_kind,
                            &plugin_name,
                            job.invocation_operation,
                            &job.payload,
                            &job.context,
                            database
                        )
                    )
                {
                    Ok(payload) if payload.len() <= limits.max_payload_bytes =>
                        (
                            CapabilityResultControl {
                                success: true,
                                error_code: None,
                                error_message: None,
                            },
                            payload,
                        ),
                    Ok(_) =>
                        (
                            CapabilityResultControl {
                                success: false,
                                error_code: Some(IpcErrorCode::ResourceLimitExceeded),
                                error_message: Some(
                                    format!(
                                        "database capability result exceeded {} bytes",
                                        limits.max_payload_bytes
                                    )
                                ),
                            },
                            Vec::new(),
                        ),
                    Err((code, message)) =>
                        (
                            CapabilityResultControl {
                                success: false,
                                error_code: Some(code),
                                error_message: Some(message),
                            },
                            Vec::new(),
                        ),
                }
            CapabilityKind::Log =>
                (
                    CapabilityResultControl {
                        success: false,
                        error_code: Some(IpcErrorCode::CapabilityDenied),
                        error_message: Some(
                            "logging uses the dedicated Log IPC message".to_owned()
                        ),
                    },
                    Vec::new(),
                ),
        };
        // Never deliver a late DB result to a call that timed out while the broker was working.
        // Send a cancellation result instead so the callback waiting in the worker can unwind.
        let (control, payload) = if
            job.context.is_deadline_expired() ||
            job.context.cancellation_token().is_cancelled()
        {
            (
                CapabilityResultControl {
                    success: false,
                    error_code: Some(IpcErrorCode::Cancelled),
                    error_message: Some(
                        "capability result discarded because its parent call was cancelled or expired".to_owned()
                    ),
                },
                Vec::new(),
            )
        } else {
            (control, payload)
        };
        if active_request_id.load(Ordering::Acquire) != job.parent_request_id {
            log::debug!(
                "plugin={} discarded capability result for inactive parent_request_id={} operation_id={}",
                plugin_name,
                job.parent_request_id,
                job.operation_id
            );
            continue;
        }
        if
            let Err(error) = send_capability_result(
                &writer,
                job.request_id,
                job.parent_request_id,
                control,
                payload,
                limits
            )
        {
            log::warn!(
                "plugin={} failed to send capability result request_id={} operation_id={}: {}",
                plugin_name,
                job.request_id,
                job.operation_id,
                error
            );
        }
    }
}

fn send_capability_result(
    writer: &Arc<Mutex<UnixStream>>,
    request_id: u64,
    parent_request_id: u64,
    control: CapabilityResultControl,
    payload: Vec<u8>,
    limits: FrameLimits
) -> Result<(), String> {
    let mut frame = IpcFrame::with_control(
        MessageType::CapabilityResult,
        request_id,
        &control
    ).map_err(|error| format!("could not encode CapabilityResult: {error}"))?;
    frame.correlation_id = Some(parent_request_id);
    frame.payload = payload;
    let mut writer = writer.lock().unwrap_or_else(|p| p.into_inner());
    frame.write_to(&mut *writer, limits).map_err(|error| error.to_string())
}

fn execute_database_capability(
    plugin_kind: PluginKind,
    plugin_name: &str,
    invocation_operation: InvokeOperation,
    payload: &[u8],
    context: &PluginCallContext,
    capability: Option<PluginContracts::ApiContract::PluginDatabaseCapability>
) -> Result<Vec<u8>, (IpcErrorCode, String)> {
    // A DataSource is the terminal database provider. Letting it recurse through the same
    // generic database broker can deadlock the datasource route or create an execution loop.
    if !database_capability_allowed(plugin_kind, invocation_operation) {
        return Err((
            IpcErrorCode::CapabilityDenied,
            format!(
                "database capability denied for {:?} plugin {} during {:?}",
                plugin_kind,
                plugin_name,
                invocation_operation
            ),
        ));
    }
    if payload.len() > MAX_DATABASE_CAPABILITY_BYTES {
        return Err((
            IpcErrorCode::ResourceLimitExceeded,
            format!("database capability payload exceeded {MAX_DATABASE_CAPABILITY_BYTES} bytes"),
        ));
    }
    let (request_id, request) = match serde_json
        ::from_slice::<PluginDatabaseCapabilityRequest>(payload)
    {
        Ok(envelope) => (envelope.request_id, envelope.request),
        Err(_) => {
            let legacy_request: DatabaseContracts::DatabaseRequest = serde_json
                ::from_slice(payload)
                .map_err(|error| {
                    (
                        IpcErrorCode::ProtocolViolation,
                        format!("invalid database capability request: {error}"),
                    )
                })?;
            (None, legacy_request)
        }
    };
    let request_id = request_id
        .map(|request_id| request_id.to_string())
        .unwrap_or_else(|| "none".to_owned());
    log::debug!(
        target: "PluginHost",
        "PLUGIN_WORKER_DATABASE_CAPABILITY request_id={} outcome=received",
        request_id
    );
    let statement = match &request {
        DatabaseContracts::DatabaseRequest::Query(query) => query.statement.as_str(),
        DatabaseContracts::DatabaseRequest::Execute(execute) => execute.statement.as_str(),
    };
    if statement.trim().is_empty() {
        return Err((
            IpcErrorCode::CapabilityDenied,
            "database capability requires a non-empty statement".to_owned(),
        ));
    }
    if context.is_deadline_expired() || context.cancellation_token().is_cancelled() {
        return Err((
            IpcErrorCode::Cancelled,
            "database capability was cancelled or expired before execution".to_owned(),
        ));
    }
    let capability = capability.ok_or_else(|| (
        IpcErrorCode::CapabilityDenied,
        "host database executor has not been registered for this plugin host".to_owned(),
    ))?;

    // Extend the upstream cancellation check with the parent call's deadline. This matters when
    // the DB provider is another process worker: its ABI cancellation callback must see
    // the endpoint deadline even if the endpoint process has already received Cancel.
    let upstream_cancellation = context.cancellation_token();
    let deadline = context.deadline();
    let cancellation_source = PluginCancellationSource::new(
        Some(
            Arc::new(move || { upstream_cancellation.is_cancelled() || Instant::now() >= deadline })
        )
    );
    let token = cancellation_source.token();
    let cancellation = PluginCancellationV2 {
        context: (&token as *const PluginCancellationToken).cast(),
        is_cancelled: process_cancellation_is_cancelled,
    };
    let mut response = AbiBuffer::EMPTY;
    let status = unsafe {
        (capability.execute)(AbiSlice::from_bytes(payload), cancellation, &mut response)
    };
    if status != PLUGIN_STATUS_OK {
        if !response.ptr.is_null() {
            unsafe {
                (capability.free)(response);
            }
        }
        return Err((
            if token.is_cancelled() { IpcErrorCode::Cancelled } else { IpcErrorCode::PluginError },
            format!("host database executor returned ABI status {status}"),
        ));
    }
    let bytes = (unsafe { response.to_vec() }).ok_or_else(|| {
        if !response.ptr.is_null() {
            unsafe {
                (capability.free)(response);
            }
        }
        (
            IpcErrorCode::ProtocolViolation,
            "host database executor returned an invalid response buffer".to_owned(),
        )
    })?;
    unsafe {
        (capability.free)(response);
    }

    let _ = serde_json
        ::from_slice::<
            Result<DatabaseContracts::DatabaseResponse, DatabaseContracts::DatabaseError>
        >(&bytes)
        .map_err(|error| (
            IpcErrorCode::ProtocolViolation,
            format!("host database response was not a valid result envelope: {error}"),
        ))?;

    Ok(bytes)
}

fn database_capability_allowed(kind: PluginKind, operation: InvokeOperation) -> bool {
    // Domain plugins may use the host broker only for productive/session work. DataSource plugins
    // are terminal DB providers and must not recurse through this generic capability; lifecycle
    // metadata and unload callbacks must not trigger database work either. Actual SQL/table rights
    // still belong to the configured database role because DatabaseContracts carries raw SQL.
    kind == PluginKind::Domain &&
        matches!(operation, InvokeOperation::HandleEndpoint | InvokeOperation::SessionClosed)
}

unsafe extern "C" fn process_cancellation_is_cancelled(context: *const std::ffi::c_void) -> bool {
    if context.is_null() {
        return true;
    }
    let token = unsafe { &*(context as *const super::PluginCancellationToken) };
    token.is_cancelled()
}

fn log_worker_message(plugin: &str, level: LogLevel, message: &str) {
    // Plugin identity is supplied by the validated host-side manifest, never by the IPC payload.
    // Truncate again on the host: a modified worker must not bypass the worker-side log limit.
    let bounded = if message.len() > MAX_LOG_MESSAGE_BYTES {
        let mut end = MAX_LOG_MESSAGE_BYTES;
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}… [truncated]", &message[..end])
    } else {
        message.to_owned()
    };
    match level {
        LogLevel::Error => log::error!("plugin={} {}", plugin, bounded),
        LogLevel::Warn => log::warn!("plugin={} {}", plugin, bounded),
        LogLevel::Info => log::info!("plugin={} {}", plugin, bounded),
        LogLevel::Debug => log::debug!("plugin={} {}", plugin, bounded),
        LogLevel::Trace => log::trace!("plugin={} {}", plugin, bounded),
    }
}

#[cfg(test)]
mod supervisor_tests {
    use super::*;

    #[test]
    fn database_broker_policy_allows_domain_plugins_only() {
        assert!(database_capability_allowed(PluginKind::Domain, InvokeOperation::HandleEndpoint));
        assert!(database_capability_allowed(PluginKind::Domain, InvokeOperation::SessionClosed));
        assert!(
            !database_capability_allowed(PluginKind::DataSource, InvokeOperation::HandleEndpoint)
        );
        assert!(!database_capability_allowed(PluginKind::Domain, InvokeOperation::Name));
        assert!(!database_capability_allowed(PluginKind::Domain, InvokeOperation::Manifest));
        assert!(!database_capability_allowed(PluginKind::Domain, InvokeOperation::ExecuteDatabase));
        assert!(!database_capability_allowed(PluginKind::Domain, InvokeOperation::OnUnload));
    }

    #[test]
    fn supervisor_observes_and_caches_child_exit_status() {
        let child = Command::new("/bin/sh")
            .args(["-c", "exit 17"])
            .spawn()
            .expect("test shell must start");
        let supervisor = WorkerSupervisor::new(child);

        assert_eq!(
            supervisor
                .wait_for_exit(Duration::from_secs(2))
                .expect("child status must be readable"),
            Some(false)
        );
        assert!(supervisor.terminated.load(Ordering::Acquire));
        assert!(supervisor.exit_description().contains("exit_code=Some(17)"));
        assert_eq!(
            supervisor.poll_exit().expect("cached status must remain readable"),
            Some(false)
        );
        assert!(
            supervisor.child
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_none()
        );
    }

    #[test]
    fn concurrent_termination_requests_share_one_kill_and_reap_path() {
        let child = Command::new("/bin/sleep").arg("30").spawn().expect("test child must start");
        let supervisor = Arc::new(WorkerSupervisor::new(child));
        let first_supervisor = Arc::clone(&supervisor);
        let second_supervisor = Arc::clone(&supervisor);

        let first = thread::spawn(move || {
            first_supervisor.terminate_and_reap(Some("supervisor unit test"))
        });
        let second = thread::spawn(move || {
            second_supervisor.terminate_and_reap(Some("supervisor unit test"))
        });

        assert_eq!(first.join().expect("first termination must not panic"), Some(false));
        assert_eq!(second.join().expect("second termination must not panic"), Some(false));
        assert!(supervisor.terminated.load(Ordering::Acquire));
        let exit = *supervisor.exit_status.lock().unwrap_or_else(|p| p.into_inner());
        assert!(exit.expect("exit status must be cached").forced);
        assert!(
            supervisor.child
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_none()
        );
    }

    #[test]
    fn open_call_count_includes_calls_waiting_for_the_ipc_gate() {
        let child = Command::new("/bin/sleep").arg("30").spawn().expect("test child must start");
        let supervisor = WorkerSupervisor::new(child);
        let first = supervisor.track_call();
        let second = supervisor.track_call();
        assert_eq!(supervisor.active_calls.load(Ordering::Acquire), 2);
        drop(first);
        assert_eq!(supervisor.active_calls.load(Ordering::Acquire), 1);
        drop(second);
        assert_eq!(supervisor.active_calls.load(Ordering::Acquire), 0);
        let _ = supervisor.terminate_and_reap(Some("supervisor unit test cleanup"));
    }
}

#[cfg(test)]
mod capability_budget_tests {
    use super::{ capability_budget_decision, CapabilityBudgetDecision, HARD_MAX_CAPABILITY_REQUESTS_PER_CALL };

    #[test]
    fn normal_database_capability_volume_is_dispatched() {
        assert_eq!(capability_budget_decision(32, 4_096), CapabilityBudgetDecision::Dispatch);
        assert_eq!(capability_budget_decision(4_096, 4_096), CapabilityBudgetDecision::Dispatch);
    }

    #[test]
    fn soft_budget_rejects_the_call_without_terminating_the_worker() {
        assert_eq!(capability_budget_decision(4_097, 4_096), CapabilityBudgetDecision::Reject);
        assert_eq!(capability_budget_decision(33, 32), CapabilityBudgetDecision::Reject);
    }

    #[test]
    fn only_the_absolute_safety_ceiling_terminates_a_worker() {
        assert_eq!(
            capability_budget_decision(HARD_MAX_CAPABILITY_REQUESTS_PER_CALL, 4_096),
            CapabilityBudgetDecision::Terminate
        );
    }
}

#[cfg(test)]
mod process_pool_scheduler_tests {
    use super::{
        has_unrecovered_worker_slot,
        invalidate_worker_sessions,
        restart_backoff,
        should_scale_down,
        should_scale_up,
        ProcessPoolSchedulingState,
        ProcessPoolWorkerSlot,
    };
    use std::{ collections::{ BTreeMap, HashMap }, time::{ Duration, Instant } };

    fn scheduler() -> ProcessPoolSchedulingState {
        let now = Instant::now();
        ProcessPoolSchedulingState {
            slots: BTreeMap::new(),
            next_worker_id: 3,
            next_dispatch_id: 0,
            session_workers: HashMap::from([
                ("session-a".to_owned(), 0),
                ("session-b".to_owned(), 1),
                ("session-c".to_owned(), 0),
                ("session-d".to_owned(), 2),
            ]),
            target_workers: 3,
            min_workers: 1,
            max_workers: 4,
            shutting_down: false,
            last_scale_up_at: now,
            last_scale_down_at: now,
        }
    }

    #[test]
    fn invalidating_worker_removes_all_of_its_session_affinities_only() {
        let mut scheduler = scheduler();
        assert_eq!(invalidate_worker_sessions(&mut scheduler, 0), 2);
        assert_eq!(scheduler.session_workers.len(), 2);
        assert_eq!(scheduler.session_workers.get("session-b"), Some(&1));
        assert_eq!(scheduler.session_workers.get("session-d"), Some(&2));
        assert!(!scheduler.session_workers.contains_key("session-a"));
        assert!(!scheduler.session_workers.contains_key("session-c"));
    }

    #[test]
    fn recovered_worker_slot_does_not_poison_later_graceful_unload() {
        let mut scheduler = scheduler();
        let now = Instant::now();
        scheduler.slots.insert(0, ProcessPoolWorkerSlot {
            worker: None,
            in_flight: 0,
            restarting: true,
            retiring: false,
            restart_count: 1,
            restart_at: now,
            last_started_at: now,
            last_used_at: now,
            unrecovered_exit: true,
        });
        assert!(has_unrecovered_worker_slot(&scheduler));

        // This is the state transition performed after create_pool_worker completed its
        // initialization handshake and the replacement was installed into the slot.
        let slot = scheduler.slots.get_mut(&0).expect("worker slot exists");
        slot.restarting = false;
        slot.unrecovered_exit = false;

        assert!(!has_unrecovered_worker_slot(&scheduler));
    }

    #[test]
    fn restart_backoff_is_exponential_and_capped() {
        let initial = Duration::from_secs(1);
        let maximum = Duration::from_secs(8);
        assert_eq!(restart_backoff(initial, maximum, 1), Duration::from_secs(1));
        assert_eq!(restart_backoff(initial, maximum, 2), Duration::from_secs(2));
        assert_eq!(restart_backoff(initial, maximum, 3), Duration::from_secs(4));
        assert_eq!(restart_backoff(initial, maximum, 4), Duration::from_secs(8));
        assert_eq!(restart_backoff(initial, maximum, 10), Duration::from_secs(8));
    }


    #[test]
    fn scale_up_requires_a_fully_live_saturated_pool_and_respects_maximum() {
        assert!(should_scale_up(2, 2, 4, true, true));
        assert!(!should_scale_up(1, 2, 4, true, true), "a failed member is already being replaced");
        assert!(!should_scale_up(2, 2, 2, true, true), "configured maximum must be respected");
        assert!(!should_scale_up(2, 2, 4, false, true), "every worker must be saturated");
        assert!(!should_scale_up(2, 2, 4, true, false), "scale-up cooldown must be respected");
    }

    #[test]
    fn scale_down_requires_a_fully_live_pool_an_idle_unaffined_worker_and_minimum_headroom() {
        assert!(should_scale_down(3, 3, 1, true, true));
        assert!(!should_scale_down(2, 3, 1, true, true), "do not scale down while a worker is restarting");
        assert!(!should_scale_down(1, 1, 1, true, true), "minimum worker count must be retained");
        assert!(!should_scale_down(3, 3, 1, false, true), "session-affine workers cannot be retired");
        assert!(!should_scale_down(3, 3, 1, true, false), "scale-down cooldown must be respected");
    }

    #[test]
    fn dynamic_pool_bounds_keep_target_between_minimum_and_maximum() {
        let mut scheduler = scheduler();
        scheduler.target_workers = scheduler.target_workers.saturating_add(1).min(scheduler.max_workers);
        assert_eq!(scheduler.target_workers, 4);
        scheduler.target_workers = scheduler.target_workers.saturating_sub(1).max(scheduler.min_workers);
        assert_eq!(scheduler.target_workers, 3);
        scheduler.target_workers = scheduler.min_workers;
        assert_eq!(scheduler.target_workers, 1);
    }
}

#[cfg(test)]
mod process_executor_config_tests {
    use super::{ configured_sandbox_launch, configured_worker_environment };
    use crate::PluginHostInstance::{ ProcessExecutorConfig, SandboxProfile };
    use std::{ collections::BTreeMap, ffi::OsString, path::Path };

    #[test]
    fn development_unconfined_requires_explicit_configuration() {
        let mut config = ProcessExecutorConfig::default();
        assert!(configured_sandbox_launch(Path::new("/tmp/test-plugin.so"), &config).is_err());

        config.sandbox.default_profile = Some(SandboxProfile::DevelopmentUnconfined);
        assert!(configured_sandbox_launch(Path::new("/tmp/test-plugin.so"), &config).is_err());

        config.sandbox.allow_unconfined = true;
        let launch = configured_sandbox_launch(Path::new("/tmp/test-plugin.so"), &config).expect(
            "explicit unconfined development configuration must be accepted"
        );
        assert_eq!(launch.profile, SandboxProfile::DevelopmentUnconfined);
    }

    #[test]
    fn explicit_empty_per_plugin_mapping_does_not_fall_back_to_unconfined() {
        let mut config = ProcessExecutorConfig::default();
        config.sandbox.require_per_plugin_profile = true;
        config.sandbox.allow_unconfined = true;
        assert!(configured_sandbox_launch(Path::new("/tmp/test-plugin.so"), &config).is_err());
    }

    #[test]
    fn worker_environment_rejects_loader_overrides() {
        let variables = BTreeMap::from([
            ("LD_PRELOAD".to_owned(), OsString::from("/tmp/untrusted.so")),
        ]);
        assert!(configured_worker_environment(SandboxProfile::DomainPlugin, &variables).is_err());
    }

    #[test]
    fn domain_worker_rejects_secret_like_environment_names() {
        let variables = BTreeMap::from([
            ("MOLGENDB_PASSWORD".to_owned(), OsString::from("not-a-real-secret")),
        ]);
        assert!(configured_worker_environment(SandboxProfile::DomainPlugin, &variables).is_err());
    }

    #[test]
    fn explicitly_configured_safe_worker_environment_is_forwarded() {
        let variables = BTreeMap::from([
            ("APP_MODE".to_owned(), OsString::from("integration-test")),
        ]);
        let actual = configured_worker_environment(SandboxProfile::DomainPlugin, &variables).expect(
            "safe allowlisted worker variables must be accepted"
        );
        assert_eq!(actual.len(), 1);
        assert_eq!(actual[0].0, "APP_MODE");
        assert_eq!(actual[0].1, OsString::from("integration-test"));
    }
}
