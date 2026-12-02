//! Process-worker launch configuration and PluginExecutor construction.
use super::*;
use super::pool::ProcessExecutor;

pub(crate) fn load_plugin(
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
pub(super) struct SandboxLaunchConfig {
    pub(super) profile: SandboxProfile,
    pub(super) extra_read_paths: Vec<PathBuf>,
    pub(super) library_paths: Vec<PathBuf>,
    pub(super) datasource_tcp_ports: Vec<u16>,
    pub(super) worker_environment: Vec<(String, OsString)>,
}

pub(super) fn configured_sandbox_launch(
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

pub(super) fn sandbox_profile_argument(profile: SandboxProfile) -> &'static str {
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

pub(super) fn resolve_worker_binary(configured: Option<&Path>) -> Result<PathBuf, String> {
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
