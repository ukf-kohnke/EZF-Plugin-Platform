//! Worker-pool scheduling, session affinity, scaling, and restart supervision.
use super::*;
use super::worker::ProcessWorkerExecutor;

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
pub(super) struct ProcessExecutor {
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
    pub(super) fn start(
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
