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

const MAX_LOG_MESSAGE_BYTES: usize = 16 * 1024;

static SOCKET_DIRECTORY_COUNTER: AtomicU64 = AtomicU64::new(1);

// The public executor boundary remains stable; these modules only partition its implementation.
mod capability_broker;
mod ipc;
mod launch;
mod pool;
mod worker;

pub(super) use self::launch::load_plugin;
