#![allow(non_snake_case)]

use DatabaseContracts::{
    DatabaseColumn,
    DatabaseError,
    DatabaseRequest,
    DatabaseResponse,
    DatabaseRow,
    DatabaseValue,
    ResultSet,
};
use std::sync::atomic::{ AtomicBool, AtomicUsize, Ordering };
use std::{ fs::OpenOptions, io::Write, path::PathBuf, thread, time::Duration };

use PluginContracts::{
    declare_plugin,
    ApiContract::{
        PluginEndpointError,
        PluginEndpointRequest,
        PluginEndpointResponse,
        PluginHttpMethod,
        PluginKind,
        PluginManifest,
        PluginCancellation,
        PluginEndpointDescriptor,
        PluginLifecycleError,
        PluginSessionContext,
    },
    IPlugin::IPlugin,
};

static ACTIVE_CALLS: AtomicUsize = AtomicUsize::new(0);
static MAX_ACTIVE_CALLS: AtomicUsize = AtomicUsize::new(0);
static FAIL_UNLOAD_ONCE: AtomicBool = AtomicBool::new(true);
static FAIL_DESTROY_ONCE: AtomicBool = AtomicBool::new(true);
static SLOW_ON_UNLOAD_ONCE: AtomicBool = AtomicBool::new(true);
static SLOW_DESTROY_ONCE: AtomicBool = AtomicBool::new(true);
static NEXT_WORKER_THREAD_ID: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static WORKER_THREAD_ID: usize = NEXT_WORKER_THREAD_ID.fetch_add(1, Ordering::AcqRel);
}

fn current_worker_thread_id() -> usize {
    WORKER_THREAD_ID.with(|id| *id)
}

#[derive(Clone, Default)]
struct PluginHostIntegration {
    loaded: bool,
    plugin_directory: Option<PathBuf>,
    database: Option<PluginContracts::ApiContract::PluginDatabaseCapability>,
    logger: Option<PluginContracts::ApiContract::PluginLogger>,
    mode: String,
}

fn record_peak_active(active: usize) {
    let mut peak = MAX_ACTIVE_CALLS.load(Ordering::Acquire);
    while active > peak {
        match MAX_ACTIVE_CALLS.compare_exchange(peak, active, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => {
                break;
            }
            Err(current) => {
                peak = current;
            }
        }
    }
}

impl IPlugin for PluginHostIntegration {
    fn name(&self) -> String {
        if self.mode == "slow_name" {
            for _ in 0..30 {
                if
                    PluginContracts::ApiContract::current_plugin_cancellation().is_some_and(
                        |cancellation| cancellation.is_cancelled()
                    )
                {
                    return "PluginHostIntegration".to_owned();
                }
                thread::sleep(Duration::from_millis(5));
            }
        }
        match self.mode.as_str() {
            "catalog_conflict" => "PluginHostIntegrationConflict".to_owned(),
            "database" => "PluginHostDatabaseBridge".to_owned(),
            "database_broker" => "PluginHostDatabaseBroker".to_owned(),
            "database_broker_datasource" => "PluginHostDatabaseBrokerDataSource".to_owned(),
            "database_provider" => "PluginHostDatabaseProvider".to_owned(),
            _ => "PluginHostIntegration".to_owned(),
        }
    }

    fn to_box(&self) -> Box<dyn IPlugin> {
        Box::new(self.clone())
    }

    fn on_load(&mut self) -> bool {
        self.record_lifecycle_event("on_load");
        self.loaded = true;
        self.loaded
    }

    fn on_load_with_host(
        &mut self,
        host_services: &PluginContracts::ApiContract::PluginHostServices
    ) -> bool {
        self.plugin_directory = host_services.plugin_directory();
        self.database = host_services.database;
        self.logger = Some(host_services.logger);
        self.mode = std::env::var("EZF_PLUGIN_FIXTURE_MODE").unwrap_or_default();
        if self.mode == "catalog_conflict" {
            self.write_marker("load-conflict.marker");
        } else {
            self.write_marker("load.marker");
        }
        self.on_load()
    }

    fn on_unload(&mut self, cancellation: &PluginCancellation) -> bool {
        self.record_lifecycle_event("on_unload");
        self.write_marker("unload.marker");
        if
            matches!(self.mode.as_str(), "slow_on_unload" | "slow_on_unload_ignore_cancel") &&
            SLOW_ON_UNLOAD_ONCE.swap(false, Ordering::AcqRel)
        {
            let ignore_cancellation = self.mode == "slow_on_unload_ignore_cancel";
            let iterations = if ignore_cancellation { 300 } else { 30 };
            for _ in 0..iterations {
                if !ignore_cancellation && cancellation.is_cancelled() {
                    self.write_marker("unload-cancelled.marker");
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
        }
        if self.mode == "on_unload_failure" && FAIL_UNLOAD_ONCE.swap(false, Ordering::AcqRel) {
            return false;
        }
        self.loaded = false;
        true
    }

    fn on_destroy(&mut self, cancellation: &PluginCancellation) -> bool {
        self.record_lifecycle_event("on_destroy");
        self.write_marker("destroy.marker");
        if
            matches!(self.mode.as_str(), "slow_destroy" | "slow_destroy_ignore_cancel") &&
            SLOW_DESTROY_ONCE.swap(false, Ordering::AcqRel)
        {
            let ignore_cancellation = self.mode == "slow_destroy_ignore_cancel";
            let iterations = if ignore_cancellation { 300 } else { 30 };
            for _ in 0..iterations {
                if !ignore_cancellation && cancellation.is_cancelled() {
                    self.write_marker("destroy-cancelled.marker");
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
        }
        if self.mode == "destroy_failure" && FAIL_DESTROY_ONCE.swap(false, Ordering::AcqRel) {
            return false;
        }
        true
    }

    fn isLoaded(&self) -> bool {
        self.loaded
    }

    fn on_session_closed(
        &self,
        context: &PluginSessionContext,
        cancellation: &PluginCancellation
    ) -> Result<(), PluginLifecycleError> {
        if cancellation.is_cancelled() {
            self.write_marker("session-cancelled.marker");
            return Err(PluginLifecycleError::new("plugin_cancelled", "session cleanup cancelled"));
        }
        if self.mode == "session_failure" {
            return Err(
                PluginLifecycleError::new(
                    "fixture_session_failure",
                    "session cleanup intentionally failed"
                )
            );
        }

        self.write_marker(&format!("session-closed-{}.marker", context.session_id));
        self.write_marker(&format!(
            "session-closed-{}-pid-{}.marker",
            context.session_id,
            std::process::id()
        ));
        Ok(())
    }

    fn manifest(&self) -> PluginManifest {
        if self.mode == "slow_manifest" {
            for _ in 0..30 {
                if
                    PluginContracts::ApiContract::current_plugin_cancellation().is_some_and(
                        |cancellation| cancellation.is_cancelled()
                    )
                {
                    return PluginManifest::without_api("PluginHostIntegration");
                }
                thread::sleep(Duration::from_millis(5));
            }
        }
        let (name, kind) = if self.mode == "catalog_conflict" {
            ("PluginHostIntegrationConflict".to_owned(), PluginKind::Domain)
        } else if self.mode == "database" {
            ("PluginHostDatabaseBridge".to_owned(), PluginKind::DataSource)
        } else if self.mode == "database_broker" {
            ("PluginHostDatabaseBroker".to_owned(), PluginKind::Domain)
        } else if self.mode == "database_broker_datasource" {
            ("PluginHostDatabaseBrokerDataSource".to_owned(), PluginKind::DataSource)
        } else if self.mode == "database_provider" {
            ("PluginHostDatabaseProvider".to_owned(), PluginKind::DataSource)
        } else {
            (self.name(), PluginKind::Domain)
        };
        let mut manifest = PluginManifest::new(name, "0.0.1", kind);
        // The DataSource fixture is invoked only through ExecuteDatabase and deliberately exports
        // no HTTP endpoints, so it can be loaded beside the Domain fixture without catalog clashes.
        if self.mode != "database_provider" {
            manifest.endpoints.push(
                PluginEndpointDescriptor::get("ping", "/pluginhost-integration/ping").documented(
                    "PluginHostIntegration",
                    "Ping",
                    Some("Minimal endpoint used by PluginHost lifecycle integration tests")
                )
            );
            manifest.endpoints.push(
                PluginEndpointDescriptor::get("panic", "/pluginhost-integration/panic").documented(
                    "PluginHostIntegration",
                    "Panic",
                    Some("Endpoint used to verify ABI panic isolation")
                )
            );
            manifest.endpoints.push(
                PluginEndpointDescriptor::get("slow", "/pluginhost-integration/slow").documented(
                    "PluginHostIntegration",
                    "Slow",
                    Some("Endpoint used to verify concurrent calls and unload quiescing")
                )
            );
            manifest.endpoints.push(
                PluginEndpointDescriptor::get(
                    "sandboxProbe",
                    "/pluginhost-integration/sandbox-probe"
                ).documented(
                    "PluginHostIntegration",
                    "Sandbox probe",
                    Some(
                        "Test-only endpoint proving filesystem, network, process, and private-temp restrictions"
                    )
                )
            );
            manifest.endpoints.push(
                PluginEndpointDescriptor::get(
                    "database",
                    "/pluginhost-integration/database"
                ).documented(
                    "PluginHostDatabaseBroker",
                    "Database broker integration",
                    Some("Endpoint that exercises database and logging callbacks through IPC")
                )
            );
        }
        manifest
    }

    fn handle_endpoint(
        &self,
        request: PluginEndpointRequest,
        cancellation: &PluginCancellation
    ) -> Result<PluginEndpointResponse, PluginEndpointError> {
        if request.method != PluginHttpMethod::Get {
            return Err(PluginEndpointError::not_supported(&request.endpoint_id));
        }

        match request.endpoint_id.as_str() {
            "ping" if request.raw_path == "/pluginhost-integration/ping" =>
                PluginEndpointResponse::json(
                    200,
                    &serde_json::json!({
                        "plugin": self.name(),
                        "loaded": self.loaded,
                        "endpoint": "ping",
                        "worker_pid": std::process::id(),
                        "worker_thread": thread::current().name().unwrap_or("unnamed"),
                        "worker_thread_id": current_worker_thread_id()
                    })
                ),
            "sandboxProbe" if request.raw_path == "/pluginhost-integration/sandbox-probe" => {
                use std::net::{ SocketAddr, TcpStream };
                use std::time::Duration;
                let network_denied = match
                    TcpStream::connect_timeout(
                        &SocketAddr::from(([127, 0, 0, 1], 9)),
                        Duration::from_millis(100)
                    )
                {
                    Err(error) => error.kind() == std::io::ErrorKind::PermissionDenied,
                    Ok(_) => false,
                };
                let restricted_file_denied =
                    matches!(
                    std::fs::File::open("/etc/passwd"),
                    Err(ref error) if error.kind() == std::io::ErrorKind::PermissionDenied
                );
                let process_creation_denied = std::process::Command
                    ::new("/bin/true")
                    .status()
                    .is_err();
                // Signal 0 only probes process existence/permission; it does not deliver a
                // signal and is therefore not a useful cross-process delivery test on macOS.
                // SIGURG is ignored by default and is harmless if a policy regression lets it
                // through, while still exercising the kernel's signal-delivery authorization.
                let parent_pid = unsafe { libc::getppid() };
                let signal_result = unsafe { libc::kill(parent_pid, libc::SIGURG) };
                let signal_error = std::io::Error::last_os_error();
                let cross_process_signal_denied =
                    signal_result == -1 &&
                    signal_error.kind() == std::io::ErrorKind::PermissionDenied;
                // Seccomp rejects capability-set mutation before the kernel examines arguments.
                #[cfg(target_os = "linux")]
                let capability_mutation_denied =
                    (unsafe {
                        libc::syscall(
                            libc::SYS_capset,
                            std::ptr::null::<libc::c_void>(),
                            std::ptr::null::<libc::c_void>()
                        )
                    }) == -1 &&
                    std::io::Error::last_os_error().kind() == std::io::ErrorKind::PermissionDenied;
                #[cfg(not(target_os = "linux"))]
                let capability_mutation_denied = false;
                // The host sets TMPDIR to the exact private directory granted by Seatbelt.
                // Read it explicitly so this probe validates that path rather than relying on
                // any platform-specific fallback behavior of std::env::temp_dir().
                let temp_directory = std::env::var_os("TMPDIR").map(PathBuf::from);
                let temp_path = temp_directory.as_ref().map(|directory|
                    directory.join(format!("ezf-sandbox-probe-{}.tmp", std::process::id()))
                );
                let (temp_write_allowed, temp_write_error) = match temp_path.as_ref() {
                    None => (false, Some("TMPDIR is not set by the worker host".to_owned())),
                    Some(path) => match OpenOptions::new().write(true).create_new(true).open(path) {
                        Ok(mut file) => {
                            let write_result = file.write_all(b"sandbox-temp-ok");
                            drop(file);
                            let remove_result = std::fs::remove_file(path);
                            let mut errors = Vec::new();
                            if let Err(error) = write_result {
                                errors.push(format!("write failed: {error}"));
                            }
                            if let Err(error) = remove_result {
                                errors.push(format!("remove failed: {error}"));
                            }
                            let error = if errors.is_empty() {
                                None
                            } else {
                                Some(errors.join("; "))
                            };
                            (error.is_none(), error)
                        }
                        Err(error) => {
                            (false, Some(format!("create {} failed: {error}", path.display())))
                        }
                    },
                };
                PluginEndpointResponse::json(
                    200,
                    &serde_json::json!({
                    "network_denied": network_denied,
                    "restricted_file_denied": restricted_file_denied,
                    "process_creation_denied": process_creation_denied,
                    "cross_process_signal_denied": cross_process_signal_denied,
                    "signal_probe_error": if signal_result == -1 {
                        Some(signal_error.to_string())
                    } else {
                        None
                    },
                    "capability_mutation_denied": capability_mutation_denied,
                    "temp_write_allowed": temp_write_allowed,
                    "temp_write_error": temp_write_error,
                })
                )
            }
            "database" if
                (self.mode == "database_broker" || self.mode == "database_broker_datasource") &&
                request.raw_path == "/pluginhost-integration/database"
            => {
                if let Some(logger) = self.logger {
                    logger.log(
                        PluginContracts::ApiContract::PluginLogLevel::Info,
                        "integration fixture starting database capability request"
                    );
                }
                let query = DatabaseRequest::Query(DatabaseContracts::QueryRequest {
                    statement: "SELECT 42".to_owned(),
                    parameters: Vec::new(),
                    columns: Vec::new(),
                });
                match self.execute_database(query, cancellation) {
                    Ok(DatabaseResponse::Query(result)) =>
                        PluginEndpointResponse::json(
                            200,
                            &serde_json::json!({
                            "plugin": self.name(),
                            "endpoint": "database",
                            "rows": result.rows.len(),
                            "loaded": self.loaded
                        })
                        ),
                    Ok(DatabaseResponse::Execute(_)) =>
                        Err(
                            PluginEndpointError::new(
                                502,
                                "unexpected_database_response",
                                "database broker returned Execute for Query",
                                None
                            )
                        ),
                    Err(error) =>
                        Err(
                            PluginEndpointError::new(
                                502,
                                "database_broker_failed",
                                error.to_string(),
                                None
                            )
                        ),
                }
            }
            "panic" if self.mode == "panic" => {
                panic!("intentional PluginHost integration panic");
            }
            "slow" if request.raw_path == "/pluginhost-integration/slow" => {
                let active = ACTIVE_CALLS.fetch_add(1, Ordering::AcqRel) + 1;
                record_peak_active(active);
                if let Some(directory) = &self.plugin_directory {
                    // Per-active-count markers let the host's ABI/lifecycle tests wait until
                    // multiple callbacks are simultaneously inside this same plugin context.
                    let _ = std::fs::write(
                        directory.join(format!("slow-active-{active}.marker")),
                        b"active"
                    );
                    let _ = std::fs::write(directory.join("slow-entered.marker"), b"entered");
                }
                // The lifecycle race test asks this endpoint to stay in flight after unload has
                // requested cooperative cancellation.  The marker handshake makes the stopping
                // state observable deterministically instead of relying on a short timing window.
                let hold_until_released = request.raw_query
                    .as_deref()
                    .unwrap_or_default()
                    .split('&')
                    .any(|parameter| parameter == "hold=true");
                if hold_until_released {
                    if let Some(directory) = &self.plugin_directory {
                        let release_marker = directory.join("slow-release.marker");
                        // Keep the fixture bounded even if a test aborts before releasing it.
                        let deadline = std::time::Instant::now() + Duration::from_secs(10);
                        while !release_marker.is_file() && std::time::Instant::now() < deadline {
                            thread::sleep(Duration::from_millis(5));
                        }
                    }
                }

                // This mode is useful for timeout tests that need a callback to outlive caller-side
                // cancellation. The query-string hold above delays observing cancellation only
                // until the test releases the marker; after release cancellation is still honored.
                let ignore_cancellation = self.mode == "slow_ignore_cancel";
                let iterations = if self.mode == "slow_long" { 500 } else { 60 };
                for _ in 0..iterations {
                    if !ignore_cancellation && cancellation.is_cancelled() {
                        if let Some(directory) = &self.plugin_directory {
                            let _ = std::fs::write(
                                directory.join("slow-cancelled.marker"),
                                b"cancelled"
                            );
                        }
                        ACTIVE_CALLS.fetch_sub(1, Ordering::AcqRel);
                        return Err(
                            PluginEndpointError::new(
                                499,
                                "plugin_cancelled",
                                "plugin call cancelled",
                                None
                            )
                        );
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                if let Some(directory) = &self.plugin_directory {
                    let _ = std::fs::write(directory.join("slow-exited.marker"), b"exited");
                }
                let peak = MAX_ACTIVE_CALLS.load(Ordering::Acquire);
                ACTIVE_CALLS.fetch_sub(1, Ordering::AcqRel);
                PluginEndpointResponse::json(
                    200,
                    &serde_json::json!({
                        "plugin": self.name(),
                        "loaded": self.loaded,
                        "endpoint": "slow",
                        "worker_pid": std::process::id(),
                        "peak_active": peak
                    })
                )
            }
            _ => Err(PluginEndpointError::not_supported(&request.endpoint_id)),
        }
    }

    fn execute_database(
        &self,
        request: DatabaseRequest,
        cancellation: &PluginCancellation
    ) -> Result<DatabaseResponse, DatabaseError> {
        if self.mode == "database_provider" {
            return match request {
                DatabaseRequest::Query(query) if query.statement.trim() == "SELECT 42" => {
                    Ok(
                        DatabaseResponse::Query(ResultSet {
                            rows: vec![DatabaseRow {
                                columns: vec![DatabaseColumn {
                                    name: "answer".to_owned(),
                                    value: DatabaseValue::I32(42),
                                }],
                            }],
                        })
                    )
                }
                _ =>
                    Err(
                        DatabaseError::unsupported(
                            "database provider fixture only accepts SELECT 42"
                        )
                    ),
            };
        }
        if
            self.mode != "database" &&
            self.mode != "database_broker" &&
            self.mode != "database_broker_datasource"
        {
            return Err(
                DatabaseError::unsupported(
                    "PluginHostIntegration test fixture does not implement database execution"
                )
            );
        }

        let Some(database) = self.database else {
            return Err(
                DatabaseError::unsupported(
                    "database host capability was not supplied to the plugin"
                )
            );
        };

        let request_bytes = serde_json
            ::to_vec(&request)
            .map_err(|error|
                DatabaseError::new(
                    DatabaseContracts::DatabaseErrorKind::InvalidRequest,
                    error.to_string()
                )
            )?;
        let mut response = PluginContracts::PluginAbi::AbiBuffer::EMPTY;
        let status = unsafe {
            (database.execute)(
                PluginContracts::PluginAbi::AbiSlice::from_bytes(&request_bytes),
                cancellation.as_abi(),
                &mut response
            )
        };
        if status != PluginContracts::PluginAbi::PLUGIN_STATUS_OK {
            if !response.ptr.is_null() {
                unsafe {
                    (database.free)(response);
                }
            }
            return Err(
                DatabaseError::new(
                    DatabaseContracts::DatabaseErrorKind::Query,
                    format!("host database capability returned ABI status {status}")
                )
            );
        }

        let bytes = (unsafe { response.to_vec() }).ok_or_else(||
            DatabaseError::new(
                DatabaseContracts::DatabaseErrorKind::Decode,
                "invalid host database response buffer"
            )
        )?;
        unsafe {
            (database.free)(response);
        }
        serde_json
            ::from_slice::<Result<DatabaseResponse, DatabaseError>>(&bytes)
            .map_err(|error|
                DatabaseError::new(DatabaseContracts::DatabaseErrorKind::Decode, error.to_string())
            )?
    }
}

impl PluginHostIntegration {
    fn new() -> Self {
        Self {
            loaded: false,
            plugin_directory: None,
            database: None,
            logger: None,
            mode: String::new(),
        }
    }

    fn write_marker(&self, file_name: &str) {
        if let Some(directory) = &self.plugin_directory {
            let _ = std::fs::write(directory.join(file_name), b"marker");
        }
    }

    fn record_lifecycle_event(&self, event: &str) {
        let Some(directory) = &self.plugin_directory else {
            return;
        };
        let path = directory.join("lifecycle.order");
        let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) else {
            return;
        };
        let _ = writeln!(file, "{event}");
    }
}

fn create_plugin() -> Box<dyn IPlugin> {
    Box::new(PluginHostIntegration::new())
}

declare_plugin!(create_plugin);
