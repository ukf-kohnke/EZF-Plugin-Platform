//! Public plugin health snapshots and internal health state.
/// Identifies how plugin code is hosted by the current runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginExecutorKind {
    InProcess,
    Process,
}

impl PluginExecutorKind {
    /// Stable, machine-readable value suitable for logs and metrics labels.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InProcess => "in_process",
            Self::Process => "process",
        }
    }

    /// Maximum plugin-operation parallelism supported by the selected executor.
    pub const fn max_parallel_plugin_calls(
        self,
        worker_threads: usize,
        max_concurrent_calls: usize,
        live_process_worker_count: usize
    ) -> usize {
        match self {
            Self::InProcess => {
                let workers = if worker_threads == 0 { 1 } else { worker_threads };
                let admitted = if max_concurrent_calls == 0 { 1 } else { max_concurrent_calls };
                if workers < admitted {
                    workers
                } else {
                    admitted
                }
            }
            Self::Process => {
                let workers = if worker_threads == 0 { 1 } else { worker_threads };
                let admitted = if max_concurrent_calls == 0 { 1 } else { max_concurrent_calls };
                // Unlike configured process count, the live count reflects capacity after a
                // child exits. A fully unavailable pool therefore reports zero parallelism.
                let process_limited = if live_process_worker_count < workers {
                    live_process_worker_count
                } else {
                    workers
                };
                if process_limited < admitted { process_limited } else { admitted }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PluginHealthState {
    Loading = 0,
    Ready = 1,
    Degraded = 2,
    Stopping = 3,
    Failed = 4,
    Unloaded = 5,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginHealthSnapshot {
    pub name: String,
    pub state: PluginHealthState,
    /// Concrete execution backend used for plugin code.
    pub executor: PluginExecutorKind,
    /// Process ID of the live child worker for the process executor; `None` for in-process
    /// execution and when no process worker is currently alive. In a pool this is the first live
    /// worker PID retained for compatibility with existing consumers.
    pub worker_pid: Option<u32>,
    /// Current desired/target number of independent PluginWorker processes. Zero for in-process execution.
    pub worker_process_count: usize,
    /// Number of PluginWorker processes that are currently alive.
    pub live_worker_process_count: usize,
    /// Process IDs of all currently live PluginWorker processes.
    pub worker_pids: Vec<u32>,
    /// Configured number of persistent host-side runtime worker threads for this plugin. In
    /// process mode these threads dispatch calls across the child-process pool.
    pub worker_threads: usize,
    /// Maximum number of admitted calls, including calls waiting in the queue or at a child
    /// process's single-flight IPC gate. This is not necessarily the effective plugin parallelism.
    pub max_concurrent_calls: usize,
    /// Maximum number of plugin operations that this executor can execute at once. This is
    /// `min(worker_threads, max_concurrent_calls)` for in-process execution and additionally
    /// bounded by the current live process count for process execution.
    pub max_parallel_plugin_calls: usize,
    /// Configured capacity of the worker queue.
    pub queue_capacity: usize,
    /// Jobs currently waiting in the bounded runtime worker queue.
    pub queued_jobs: usize,
    /// Jobs occupying host-side runtime worker threads. In process mode, this can include calls
    /// waiting for the selected child worker's single-flight IPC gate.
    pub running_workers: usize,
    /// Calls admitted by the runtime that have not yet completed as plugin operations. In process
    /// mode this can include calls waiting for their session-affine child worker.
    pub active_calls: usize,
    /// Admitted calls for which the caller already received a timeout, while the plugin operation
    /// itself is still running or queued.
    pub timed_out_active_calls: u64,
    /// Calls that were actually completed by a plugin worker (success or failure).
    pub completed_calls: u64,
    /// Calls whose plugin operation actually failed or panicked. Request timeouts are not counted
    /// here because a timed-out operation may still complete successfully later.
    pub failed_calls: u64,
    /// Caller-visible request timeouts. This is a cumulative counter and is independent from the
    /// eventual outcome of the still-running plugin operation.
    pub timed_out_calls: u64,
    pub total_calls: u64,
    pub rejected_calls: u64,
    pub last_error: Option<String>,
}

#[derive(Debug)]
pub(super) struct PluginHealthRuntimeState {
    pub(super) state: PluginHealthState,
    /// Tracks degradation caused specifically by missing process-pool members. It allows health
    /// to recover automatically once the supervisor has restored the configured target size,
    /// without clearing unrelated plugin/domain errors.
    pub(super) process_pool_degraded: bool,
    /// Health state that was active before the process-pool overlay. Domain/plugin failures that
    /// occur while the pool is degraded update this saved state and survive pool recovery.
    pub(super) process_pool_previous_health: Option<(PluginHealthState, Option<String>)>,
    pub(super) timed_out_active_calls: u64,
    pub(super) last_failure_call_id: u64,
    pub(super) last_error: Option<String>,
}

impl PluginHealthRuntimeState {
    pub(super) fn ready() -> Self {
        Self {
            state: PluginHealthState::Ready,
            process_pool_degraded: false,
            process_pool_previous_health: None,
            timed_out_active_calls: 0,
            last_failure_call_id: 0,
            last_error: None,
        }
    }
}
