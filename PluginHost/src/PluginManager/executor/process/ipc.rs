//! Worker IPC handshake, framing, response validation, and reader lifecycle.
use super::*;
use super::worker::WorkerSupervisor;

pub(super) enum ReaderEvent {
    Frame(IpcFrame),
    Disconnected(String),
}

pub(super) struct InvocationResponse {
    pub(super) control: ResultControl,
    pub(super) payload: Vec<u8>,
}

pub(super) fn accept_worker(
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

pub(super) fn startup_round_trip<T: serde::Serialize>(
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

pub(super) fn ensure_response_type(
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

pub(super) fn reader_loop(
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

pub(super) fn reap_after_ipc_disconnect(supervisor: &WorkerSupervisor, grace: Duration) {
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
