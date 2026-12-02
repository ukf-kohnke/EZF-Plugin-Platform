//! Host-side capability request broker and worker-originated logging.
use super::*;

pub(super) struct CapabilityJob {
    pub(super) request_id: u64,
    pub(super) parent_request_id: u64,
    pub(super) operation_id: u64,
    pub(super) invocation_operation: InvokeOperation,
    pub(super) capability: CapabilityKind,
    pub(super) payload: Vec<u8>,
    pub(super) context: PluginCallContext,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CapabilityBudgetDecision {
    Dispatch,
    Reject,
    Terminate,
}

pub(super) fn capability_budget_decision(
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

pub(super) fn capability_broker_loop(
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

pub(super) fn send_capability_result(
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

pub(super) fn execute_database_capability(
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

pub(super) fn database_capability_allowed(kind: PluginKind, operation: InvokeOperation) -> bool {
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

pub(super) fn log_worker_message(plugin: &str, level: LogLevel, message: &str) {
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
