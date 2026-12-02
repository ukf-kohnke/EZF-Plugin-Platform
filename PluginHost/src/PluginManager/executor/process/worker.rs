//! Single process-worker execution, supervision, and per-worker lifecycle.
use super::*;
use super::capability_broker::{
    capability_budget_decision,
    capability_broker_loop,
    log_worker_message,
    send_capability_result,
    CapabilityBudgetDecision,
    CapabilityJob,
};
use super::ipc::{
    accept_worker,
    ensure_response_type,
    reader_loop,
    startup_round_trip,
    InvocationResponse,
    ReaderEvent,
};
use super::launch::{
    configured_sandbox_launch,
    resolve_worker_binary,
    sandbox_profile_argument,
};

pub(super) struct WorkerSupervisor {
    child: Mutex<Option<Child>>,
    exit_status: Mutex<Option<WorkerExit>>,
    terminated: AtomicBool,
    active_calls: AtomicUsize,
    pub(super) pid: u32,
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

    pub(super) fn ensure_alive(&self) -> Result<(), String> {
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

    pub(super) fn wait_for_exit(&self, timeout: Duration) -> Result<Option<bool>, String> {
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
    pub(super) fn terminate_and_reap(&self, reason: Option<&str>) -> Option<bool> {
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

pub(super) struct ProcessWorkerExecutor {
    pub(super) supervisor: Arc<WorkerSupervisor>,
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
    pub(super) destroyed: AtomicBool,
    pub(super) plugin_name: String,
    pub(super) plugin_kind: PluginKind,
    pub(super) manifest: PluginManifest,
    capability_sender: mpsc::SyncSender<CapabilityJob>,
    on_unload_completed: AtomicBool,
    // 0 = not completed, 1 = graceful success, 2 = process termination confirmed.
    destroy_outcome: AtomicUsize,
}

impl ProcessWorkerExecutor {
    pub(super) fn start(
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

    pub(super) fn invoke(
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
    pub(super) fn decode_capability_job(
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
    pub(super) fn dispatch_capability_request(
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
    pub(super) fn reject_capability_request(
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

    pub(super) fn invoke_payload(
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

    pub(super) fn invoke_lifecycle(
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

    pub(super) fn write_frame(&self, frame: &IpcFrame) -> Result<(), String> {
        let mut writer = self.writer.lock().unwrap_or_else(|p| p.into_inner());
        frame.write_to(&mut *writer, self.limits).map_err(|error| error.to_string())
    }

    pub(super) fn graceful_shutdown_after_destroy(&self) -> bool {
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

    pub(super) fn pid_if_alive(&self) -> Option<u32> {
        match self.supervisor.poll_exit() {
            Ok(None) => Some(self.supervisor.pid),
            Ok(Some(_)) | Err(_) => None,
        }
    }

    pub(super) fn close_transport_and_join_reader(&self) {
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


#[cfg(test)]
mod supervisor_tests {
    use super::*;
    use super::super::capability_broker::database_capability_allowed;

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
