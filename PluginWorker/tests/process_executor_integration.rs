#![cfg(unix)]

//! End-to-end integration for PluginHostInstance -> ProcessExecutor -> worker -> ABI V2 fixture.
//! This test is intentionally unconfined and must never be used as a sandbox acceptance test.

use DatabaseContracts::{ DatabaseError, DatabaseErrorKind, DatabaseRequest, DatabaseResponse };
use PluginContracts::ApiContract::{
    PluginEndpointRequest,
    PluginHttpMethod,
    PluginPrincipal,
    PluginSessionContext,
};
use PluginContracts::PluginAbi::{
    AbiBuffer,
    AbiSlice,
    PluginCancellationV2,
    PLUGIN_STATUS_INVALID_ARGUMENT,
    PLUGIN_STATUS_CANCELLED,
    PLUGIN_STATUS_OK,
};
use PluginHost::PluginHostInstance::{
    PluginExecutorKind,
    PluginExecutorSelection,
    PluginHostConfig,
    PluginHostInstance,
    PluginRuntimeConfig,
    ProcessExecutorConfig,
    execute_database_raw_current,
};
use std::fs;
use std::path::{ Path, PathBuf };
use std::process::Command;
use std::sync::{ atomic::{ AtomicUsize, Ordering }, Arc, Barrier, Mutex };
use std::time::Duration;

static TEST_LOCK: Mutex<()> = Mutex::new(());
static DB_EXECUTOR_CALLS: AtomicUsize = AtomicUsize::new(0);

fn fixture_manifest_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../PluginHost/tests/pluginhost_integration_fixture/Cargo.toml"
    )
}

fn fixture_library_name() -> &'static str {
    #[cfg(target_os = "linux")]
    {
        "libpluginhost_integration_fixture.so"
    }
    #[cfg(target_os = "macos")]
    {
        "libpluginhost_integration_fixture.dylib"
    }
}

fn build_real_plugin() -> PathBuf {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    let root = std::env
        ::temp_dir()
        .join(
            format!(
                "ezf-process-executor-fixture-{}-{}",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            )
        );
    let target = root.join("target");
    fs::create_dir_all(&target).expect("fixture target must be creatable");
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let status = Command::new(cargo)
        .arg("build")
        .arg("--manifest-path")
        .arg(fixture_manifest_path())
        .arg("--locked")
        .arg("--target-dir")
        .arg(&target)
        .arg("--quiet")
        .env_remove("EZF_PLUGIN_EXECUTOR")
        .env_remove("EZF_PLUGIN_ALLOW_UNCONFINED")
        .env_remove("EZF_PLUGIN_WORKER_PATH")
        .env_remove("EZF_PLUGIN_FIXTURE_MODE")
        .status()
        .expect("cargo must be available to build the ABI V2 fixture");
    assert!(status.success(), "the ABI V2 fixture must compile");
    target.join("debug").join(fixture_library_name())
}

struct EnvGuard {
    key: &'static str,
    previous: Option<std::ffi::OsString>,
}

impl EnvGuard {
    fn set(key: &'static str, value: impl AsRef<std::ffi::OsStr>) -> Self {
        let previous = std::env::var_os(key);
        // This integration-test target contains a single test; environment changes are scoped to
        // this test process and do not affect other Cargo test binaries.
        unsafe {
            std::env::set_var(key, value);
        }
        Self { key, previous }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        unsafe {
            match self.previous.as_ref() {
                Some(value) => std::env::set_var(self.key, value),
                None => std::env::remove_var(self.key),
            }
        }
    }
}

fn process_host() -> Arc<PluginHostInstance> {
    let worker = PathBuf::from(env!("CARGO_BIN_EXE_ezf-plugin-worker"));
    let mut process_executor = ProcessExecutorConfig::default();
    process_executor.worker_binary = Some(worker);
    process_executor.sandbox.allow_unconfined = true;
    process_executor.cancellation_grace = Duration::from_millis(100);

    let config = PluginHostConfig {
        plugin_root: PathBuf::new(),
        runtime: PluginRuntimeConfig::default(),
        executor: PluginExecutorSelection::Process,
        process_executor,
    };
    Arc::new(PluginHostInstance::new(config))
}

fn ping_request() -> PluginEndpointRequest {
    PluginEndpointRequest {
        request_id: None,
        endpoint_id: "ping".to_owned(),
        method: PluginHttpMethod::Get,
        raw_path: "/pluginhost-integration/ping".to_owned(),
        base_path: "/".to_owned(),
        raw_query: None,
        content_type: None,
        body: Vec::new(),
        principal: PluginPrincipal {
            user_id: "process-integration-test".to_owned(),
            username: "process-integration-test".to_owned(),
            given_name: "Process".to_owned(),
            family_name: "Integration".to_owned(),
            groups: Vec::new(),
            session_id: "process-integration-session".to_owned(),
        },
    }
}

fn slow_request(session_id: &str) -> PluginEndpointRequest {
    PluginEndpointRequest {
        request_id: None,
        endpoint_id: "slow".to_owned(),
        method: PluginHttpMethod::Get,
        raw_path: "/pluginhost-integration/slow".to_owned(),
        base_path: "/".to_owned(),
        raw_query: None,
        content_type: None,
        body: Vec::new(),
        principal: PluginPrincipal {
            user_id: "process-integration-test".to_owned(),
            username: "process-integration-test".to_owned(),
            given_name: "Process".to_owned(),
            family_name: "Integration".to_owned(),
            groups: Vec::new(),
            session_id: session_id.to_owned(),
        },
    }
}

#[test]
fn explicit_host_uses_process_executor_for_all_runtime_calls_and_unloads_worker() {
    let _serial = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let worker = Path::new(env!("CARGO_BIN_EXE_ezf-plugin-worker"));
    assert!(worker.is_file(), "Cargo-built worker binary must exist: {}", worker.display());
    let _fixture_mode = EnvGuard::set("EZF_PLUGIN_FIXTURE_MODE", "normal");
    let host = process_host();

    let plugin = build_real_plugin();
    assert!(plugin.is_file(), "fixture library must exist: {}", plugin.display());

    let mut config = PluginRuntimeConfig::default();
    config.worker_threads = 4;
    config.process_worker_count = 2;
    config.max_concurrent_calls = 4;
    config.queue_capacity = 4;
    let id = host
        .load_plugin_file_with_config(&plugin, config)
        .expect("explicit PluginHostInstance must load the fixture through ProcessExecutor");
    assert_eq!(host.loaded_plugin_names(), vec!["PluginHostIntegration"]);
    let diagnostics = host
        .plugin_health_by_name("PluginHostIntegration")
        .expect("loaded process plugin must have a health snapshot");
    assert_eq!(diagnostics.executor, PluginExecutorKind::Process);
    assert_eq!(diagnostics.worker_threads, 4);
    assert_eq!(diagnostics.worker_process_count, 2);
    assert_eq!(diagnostics.live_worker_process_count, 2);
    assert_eq!(diagnostics.worker_pids.len(), 2);
    assert_eq!(diagnostics.max_concurrent_calls, 4);
    assert_eq!(
        diagnostics.max_parallel_plugin_calls,
        2,
        "process parallelism must be bounded by the configured two child workers"
    );
    let worker_pid = diagnostics.worker_pid.expect("live process executor must report worker PID");
    assert!(worker_pid > 0, "worker PID must be a valid non-zero process id");

    let backend_process_group = unsafe { libc::getpgrp() };
    for pid in &diagnostics.worker_pids {
        let worker_process_group = unsafe { libc::getpgid(*pid as libc::pid_t) };
        assert!(worker_process_group >= 0, "worker process group must be queryable");
        assert_ne!(
            worker_process_group,
            backend_process_group,
            "plugin workers must not share the backend foreground process group; otherwise terminal SIGINT also kills workers before graceful IPC shutdown"
        );
        assert_eq!(
            worker_process_group,
            *pid as libc::pid_t,
            "process_group(0) must make each worker the leader of its dedicated process group"
        );
    }

    let response = host
        .handle_endpoint(ping_request())
        .expect("the endpoint operation must cross the IPC/process boundary");
    assert_eq!(response.status, 200);
    let body: serde_json::Value = serde_json
        ::from_slice(&response.body)
        .expect("process-backed endpoint response must contain JSON");
    assert_eq!(body["plugin"], "PluginHostIntegration");
    assert_eq!(body["endpoint"], "ping");
    assert_eq!(body["loaded"], true);
    assert!(
        diagnostics.worker_pids.contains(
            &(body["worker_pid"].as_u64().expect("fixture must report worker pid") as u32)
        ),
        "endpoint must execute in one of the pool's child processes"
    );

    // Same-session requests remain sticky to one child process, whose own IPC protocol is
    // intentionally single-flight.
    let same_session = "process-integration-sticky-session";
    let callers = (0..2)
        .map(|_| {
            let host = Arc::clone(&host);
            std::thread::spawn(move ||
                host
                    .handle_endpoint(slow_request(same_session))
                    .expect("serialized slow endpoint call must succeed")
            )
        })
        .collect::<Vec<_>>();
    let mut same_session_pids = Vec::new();
    for caller in callers {
        let response = caller.join().expect("concurrent caller thread must not panic");
        assert_eq!(response.status, 200);
        let body: serde_json::Value = serde_json
            ::from_slice(&response.body)
            .expect("slow endpoint response must contain JSON");
        assert_eq!(
            body["peak_active"],
            1,
            "one child process must never execute two top-level plugin callbacks concurrently"
        );
        same_session_pids.push(body["worker_pid"].as_u64().expect("slow response reports pid"));
    }
    assert_eq!(
        same_session_pids[0],
        same_session_pids[1],
        "same-session requests must be routed to the same worker process"
    );

    // Distinct sessions should be placed on distinct processes while both workers are available.
    let barrier = Arc::new(Barrier::new(2));
    let parallel_callers = ["process-session-a", "process-session-b"]
        .into_iter()
        .map(|session_id| {
            let host = Arc::clone(&host);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                host.handle_endpoint(slow_request(session_id))
                    .expect("different-session parallel call must succeed")
            })
        })
        .collect::<Vec<_>>();
    let mut parallel_pids = Vec::new();
    for caller in parallel_callers {
        let response = caller.join().expect("parallel caller thread must not panic");
        let body: serde_json::Value = serde_json::from_slice(&response.body)
            .expect("parallel slow endpoint response must contain JSON");
        parallel_pids.push(body["worker_pid"].as_u64().expect("slow response reports pid"));
    }
    assert_ne!(
        parallel_pids[0],
        parallel_pids[1],
        "different sessions should use different child processes when the pool has capacity"
    );

    let session_close = host.notify_session_closed(&PluginSessionContext::new(same_session));
    assert_eq!(session_close.notified_plugins, vec!["PluginHostIntegration"]);
    assert!(session_close.failures.is_empty());
    let owning_pid = same_session_pids[0];
    let owning_session_marker = plugin
        .parent()
        .expect("fixture plugin directory must exist")
        .join(format!("session-closed-{}-pid-{}.marker", same_session, owning_pid));
    assert!(
        owning_session_marker.is_file(),
        "session-close callback must be routed to the same worker process that handled the session"
    );
    for other_pid in &diagnostics.worker_pids {
        if u64::from(*other_pid) != owning_pid {
            let other_marker = plugin
                .parent()
                .expect("fixture plugin directory must exist")
                .join(format!("session-closed-{}-pid-{}.marker", same_session, other_pid));
            assert!(
                !other_marker.exists(),
                "session-close callback must not be broadcast to non-owning worker processes"
            );
        }
    }

    host.unload_plugin(id).expect("ProcessExecutor must unload and reap the worker");
    assert!(host.loaded_plugin_names().is_empty());
    let _ = fs::remove_dir_all(
        plugin
            .parent()
            .and_then(Path::parent)
            .and_then(Path::parent)
            .unwrap_or_else(|| Path::new("/nonexistent"))
    );
}

unsafe extern "C" fn test_database_execute(
    request: AbiSlice,
    cancellation: PluginCancellationV2,
    response_out: *mut AbiBuffer
) -> i32 {
    if response_out.is_null() {
        return PLUGIN_STATUS_INVALID_ARGUMENT;
    }
    unsafe {
        *response_out = AbiBuffer::EMPTY;
    }

    let cancelled = unsafe { (cancellation.is_cancelled)(cancellation.context) };
    if cancelled {
        return PLUGIN_STATUS_CANCELLED;
    }

    let abi_request = unsafe { request.to_vec() };
    let Some(bytes) = abi_request else {
        return PLUGIN_STATUS_INVALID_ARGUMENT;
    };

    if serde_json::from_slice::<DatabaseRequest>(&bytes).is_err() {
        let result = Result::<DatabaseResponse, DatabaseError>::Err(
            DatabaseError::new(
                DatabaseErrorKind::InvalidRequest,
                "test host callback received invalid DatabaseRequest JSON"
            )
        );
        unsafe {
            *response_out = AbiBuffer::from_vec(serde_json::to_vec(&result).unwrap());
        }
        return PLUGIN_STATUS_OK;
    }

    DB_EXECUTOR_CALLS.fetch_add(1, Ordering::AcqRel);
    // Route through the dispatcher installed for this host's capability-broker scope. The
    // DataSource plugin is another worker owned by the same explicit host instance.
    let output = match execute_database_raw_current(bytes, cancellation) {
        Ok(response) => response,
        Err(error) =>
            serde_json
                ::to_vec(&Result::<DatabaseResponse, DatabaseError>::Err(error))
                .expect("database error envelope must serialize"),
    };
    unsafe {
        *response_out = AbiBuffer::from_vec(output);
    }
    PLUGIN_STATUS_OK
}

unsafe extern "C" fn test_database_free(buffer: AbiBuffer) {
    unsafe {
        buffer.free();
    }
}

#[test]
fn database_and_logging_capabilities_cross_ipc_without_deadlocking() {
    let _serial = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let worker = Path::new(env!("CARGO_BIN_EXE_ezf-plugin-worker"));
    assert!(worker.is_file(), "Cargo-built worker binary must exist: {}", worker.display());
    let _fixture_mode = EnvGuard::set("EZF_PLUGIN_FIXTURE_MODE", "database_provider");
    let host = process_host();
    host.register_database_executor(test_database_execute, test_database_free).expect(
        "host database test capability must register before process plugin load"
    );

    let plugin = build_real_plugin();
    let domain_plugin = plugin.with_file_name(
        format!(
            "domain-{}",
            plugin.file_name().expect("fixture path has a basename").to_string_lossy()
        )
    );
    fs::copy(&plugin, &domain_plugin).expect("Domain fixture library copy must succeed");
    let provider_id = host
        .load_plugin_file_with_config(&plugin, PluginRuntimeConfig::default())
        .expect("DataSource fixture must load through ProcessExecutor");

    assert_eq!(host.loaded_plugin_names(), vec!["PluginHostDatabaseProvider"]);

    let _broker_mode = EnvGuard::set("EZF_PLUGIN_FIXTURE_MODE", "database_broker");
    let id = host
        .load_plugin_file_with_config(&domain_plugin, PluginRuntimeConfig::default())
        .expect("Domain fixture must load with the host database capability broker");
    assert!(host.loaded_plugin_names().contains(&"PluginHostDatabaseBroker".to_owned()));

    let mut request = ping_request();
    request.endpoint_id = "database".to_owned();
    request.raw_path = "/pluginhost-integration/database".to_owned();
    let response = host
        .handle_endpoint(request)
        .expect("database capability must complete through the IPC broker without deadlock");
    assert_eq!(response.status, 200);
    let body: serde_json::Value = serde_json
        ::from_slice(&response.body)
        .expect("database broker response must be JSON");
    assert_eq!(body["endpoint"], "database");
    assert_eq!(body["rows"], 1);
    assert_eq!(body["loaded"], true);

    assert_eq!(
        DB_EXECUTOR_CALLS.load(Ordering::Acquire),
        1,
        "Domain plugin must cross the host DB callback once"
    );
    host.unload_plugin(id).expect("broker fixture worker must unload and be reaped");
    assert!(host.loaded_plugin_names().contains(&"PluginHostDatabaseProvider".to_owned()));
    host.unload_plugin(provider_id).expect("DataSource provider worker must unload and be reaped");
    assert!(host.loaded_plugin_names().is_empty());

    // The broker must fail closed for a DataSource plugin, otherwise it could recursively route
    // its own database request back to itself. The registered executor call count must not change.
    let _datasource_mode = EnvGuard::set("EZF_PLUGIN_FIXTURE_MODE", "database_broker_datasource");
    let datasource_id = host
        .load_plugin_file_with_config(&plugin, PluginRuntimeConfig::default())
        .expect("DataSource fixture itself must load, while generic DB capability remains denied");
    assert_eq!(host.loaded_plugin_names(), vec!["PluginHostDatabaseBrokerDataSource"]);
    let mut denied_request = ping_request();
    denied_request.endpoint_id = "database".to_owned();
    denied_request.raw_path = "/pluginhost-integration/database".to_owned();
    // A plugin endpoint error is transported as a typed PluginEndpointError, so the
    // A typed endpoint failure is returned as Err rather than a successful response. Capture the
    // result first and unload the worker before asserting: even if the expected policy
    // shape changes in a later revision, this test must not leave a process or catalog
    // entry behind and cascade failures into the next integration test.
    let denied_result = host.handle_endpoint(denied_request);
    host.unload_plugin(datasource_id).expect("DataSource fixture worker must unload and be reaped");
    assert!(host.loaded_plugin_names().is_empty());

    let denied = denied_result.expect_err(
        "DataSource capability denial must be reported as a typed plugin endpoint error, not an IPC transport failure"
    );
    assert_eq!(denied.status, 502);
    assert_eq!(denied.code, "database_broker_failed");
    assert!(denied.user_message.contains("database capability denied for DataSource plugin"));
    assert_eq!(
        DB_EXECUTOR_CALLS.load(Ordering::Acquire),
        1,
        "DataSource request must be denied before invoking the host DB callback"
    );
    let _ = fs::remove_dir_all(
        plugin
            .parent()
            .and_then(Path::parent)
            .and_then(Path::parent)
            .unwrap_or_else(|| Path::new("/nonexistent"))
    );
}
