//! Seatbelt (SBPL) sandbox for macOS process-isolated plugin workers.
//!
//! M1 deliberately implements only `DomainPlugin`. `DataSourcePlugin` remains rejected until
//! M2 provides an independently enforced egress policy for macOS.

use super::SandboxReport;
use PluginIpc::SandboxProfile;
use std::ffi::{ CStr, CString };
use std::os::unix::fs::{ MetadataExt, PermissionsExt };
use std::path::{ Path, PathBuf };

const MAX_FILE_SIZE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_OPEN_FILES: u64 = 128;

#[link(name = "sandbox")]
unsafe extern "C" {
    fn sandbox_init(
        profile: *const libc::c_char,
        flags: u64,
        errorbuf: *mut *mut libc::c_char,
    ) -> libc::c_int;
    fn sandbox_free_error(errorbuf: *mut libc::c_char);
}

pub(crate) fn activate(
    profile: SandboxProfile,
    plugin_path: &Path,
    plugin_directory: &Path,
    temp_directory: Option<&Path>,
    extra_read_paths: &[PathBuf],
    extra_library_paths: &[PathBuf],
    _datasource_tcp_ports: &[u16],
    _datasource_egress_acknowledged: bool,
    ipc_fds: &[i32],
) -> Result<SandboxReport, String> {
    if profile == SandboxProfile::DevelopmentUnconfined {
        return Ok(SandboxReport {
            enforced: false,
            active_features: vec![
                "ipc_capability_broker".to_owned(),
                "ipc_logging".to_owned(),
            ],
            missing_features: vec![
                "os_sandbox_not_implemented_for_development_profile".to_owned(),
            ],
        });
    }
    if profile != SandboxProfile::DomainPlugin {
        return Err(format!(
            "sandbox profile {profile:?} is not implemented on macOS yet; \
             DataSourcePlugin requires the separate M2 network-policy implementation"
        ));
    }

    let plugin_path = canonical_existing(plugin_path, false, "plugin library")?;
    let plugin_directory = canonical_existing(plugin_directory, true, "plugin directory")?;
    if plugin_path.parent() != Some(plugin_directory.as_path()) {
        return Err(
            "plugin library must be an immediate child of the authorized plugin directory".into(),
        );
    }
    reject_broad_directory(&plugin_directory, "plugin directory")?;
    validate_private_tree_path(&plugin_directory, "plugin directory")?;
    validate_private_tree_path(&plugin_path, "plugin library")?;

    let temp_directory_argument = temp_directory.ok_or(
        "enforced macOS sandbox requires a private plugin temp directory",
    )?;
    // Keep the caller's spelling as well as the resolved path. macOS commonly exposes
    // the same temporary directory through /var/folders and /private/var/folders;
    // Seatbelt path matching has varied between releases as to which spelling is
    // presented to the policy engine.
    let temp_directory = canonical_existing(
        temp_directory_argument,
        true,
        "plugin temp directory",
    )?;
    reject_broad_directory(&temp_directory, "plugin temp directory")?;
    if
        temp_directory.starts_with(&plugin_directory) ||
        plugin_directory.starts_with(&temp_directory)
    {
        return Err("plugin temp directory must be separate from the plugin directory".into());
    }
    let temp_metadata = std::fs::metadata(&temp_directory)
        .map_err(|error| format!("could not inspect plugin temp directory: {error}"))?;
    let temp_mode = temp_metadata.permissions().mode() & 0o777;
    if (temp_mode & 0o077) != 0 || (temp_mode & 0o700) != 0o700 {
        return Err(
            "plugin temp directory must be owner-accessible (0700) and inaccessible to group/other users"
                .into(),
        );
    }
    if temp_metadata.uid() != unsafe { libc::geteuid() } {
        return Err("plugin temp directory must be owned by the worker effective UID".into());
    }

    for path in extra_read_paths {
        validate_extra_read_path(path)?;
    }
    for path in extra_library_paths {
        validate_extra_library_path(path)?;
    }

    ensure_unprivileged_identity()?;
    // The host has already connected the private IPC channel. Retain only those descriptors and
    // standard streams; a plugin must not inherit backend-owned files or sockets.
    close_inherited_file_descriptors(ipc_fds)?;
    unsafe {
        libc::umask(0o077);
    }
    apply_resource_limits()?;

    let profile_text = build_domain_plugin_profile(
        &plugin_path,
        &plugin_directory,
        &temp_directory,
        Some(temp_directory_argument),
        extra_read_paths,
        extra_library_paths,
    )?;
    apply_seatbelt_profile(&profile_text)?;

    Ok(SandboxReport {
        enforced: true,
        active_features: vec![
            "seatbelt_sandbox_profile_applied".to_owned(),
            "seatbelt_filesystem_read_allowlist".to_owned(),
            "seatbelt_private_writable_temp_directory".to_owned(),
            "seatbelt_temp_path_ancestor_metadata_only".to_owned(),
            "seatbelt_network_access_denied".to_owned(),
            "seatbelt_process_creation_denied".to_owned(),
            "seatbelt_signal_delivery_denied".to_owned(),
            "worker_effective_uid_unprivileged".to_owned(),
            "rlimit_nofile_at_most_128".to_owned(),
            "rlimit_fsize_at_most_67108864".to_owned(),
            "rlimit_core_0".to_owned(),
            "inherited_file_descriptors_closed".to_owned(),
        ],
        missing_features: vec![
            "CPU and memory limits require an external macOS resource-control mechanism".to_owned(),
            "a dedicated worker UID is not created or changed by the worker".to_owned(),
            "RLIMIT_FSIZE limits individual files, not total plugin temp storage".to_owned(),
        ],
    })
}

fn build_domain_plugin_profile(
    plugin_path: &Path,
    plugin_directory: &Path,
    temp_directory: &Path,
    temp_directory_alias: Option<&Path>,
    extra_read_paths: &[PathBuf],
    extra_library_paths: &[PathBuf],
) -> Result<String, String> {
    let mut rules = vec![
        "(version 1)".to_owned(),
        "(deny default)".to_owned(),
        // Process introspection is scoped to this sandbox. Signal delivery is denied entirely.
        "(allow process-info* (target same-sandbox))".to_owned(),
        "(deny signal)".to_owned(),
        "(allow sysctl-read)".to_owned(),
        // macOS runtime and dynamic-loader locations. Third-party dependencies must be added
        // through ProcessExecutorConfig.sandbox.library_paths / extra_read_paths.
    ];

    for system_path in [
        "/System/Library",
        "/usr/lib",
        "/Library/Apple/System/Library",
        "/System/Cryptexes/App/usr/lib",
        "/System/Volumes/Preboot/Cryptexes/OS/System/Library",
        "/System/Volumes/Preboot/Cryptexes/OS/usr/lib",
    ] {
        let path = Path::new(system_path);
        if path.is_dir() {
            push_directory_read_rules(&mut rules, path)?;
        }
    }

    // The plugin bundle is readable, but executable mappings are granted only to the actual
    // plugin binary and explicitly configured library directories.
    push_directory_read_only_rules(&mut rules, plugin_directory)?;
    push_literal_read_rules(&mut rules, plugin_path)?;
    for path in extra_read_paths {
        push_configured_read_rules(&mut rules, path)?;
    }
    for path in extra_library_paths {
        push_directory_read_rules(&mut rules, path)?;
    }

    // The only writable filesystem location exposed to plugin code is its private temp directory.
    // Preserve both the original and canonical spelling: /var is commonly a symlink to
    // /private/var on macOS, and Seatbelt's path filter matching has differed across releases.
    let mut temp_paths = vec![temp_directory];
    if let Some(alias) = temp_directory_alias {
        if alias != temp_directory {
            temp_paths.push(alias);
        }
    }
    for path in temp_paths {
        let temp_path = sbpl_string(path)?;

        // With (deny default), allowing writes below the temp root is not sufficient on macOS:
        // the kernel must also resolve every directory component between `/` and that root.
        // Grant metadata/existence checks on those ancestors only. Do not grant file-read-data
        // or directory listing on the parent directories. The `path-ancestors` filter is used
        // by Apple's Seatbelt profiles for precisely this restricted traversal case.
        let ancestor_rule = format!(
            "(allow file-read-metadata file-test-existence (path-ancestors {temp_path}))"
        );
        if !rules.contains(&ancestor_rule) {
            rules.push(ancestor_rule);
        }

        // Retain metadata access to the root itself explicitly. Depending on the macOS release,
        // `subpath` path matching for a directory root is not equivalent to matching its parent
        // path components during pathname traversal.
        let root_metadata_rule = format!(
            "(allow file-read-metadata file-test-existence (literal {temp_path}))"
        );
        if !rules.contains(&root_metadata_rule) {
            rules.push(root_metadata_rule);
        }

        rules.push(format!("(allow file-read* (subpath {temp_path}))"));
        rules.push(format!("(allow file-test-existence (subpath {temp_path}))"));
        // Temp-file APIs use multiple file-write operations depending on how the runtime
        // creates, fills, renames, chmods or removes a file. The broad operation class is
        // still confined to this owner-only directory; its parent and siblings remain denied.
        rules.push(format!("(allow file-write* (subpath {temp_path}))"));
    }

    // Randomness and conventional null/zero devices are needed by common runtimes. No other /dev
    // subtree is exposed.
    for device in ["/dev/null", "/dev/zero", "/dev/random", "/dev/urandom"] {
        let escaped = sbpl_string(Path::new(device))?;
        rules.push(format!("(allow file-read* (literal {escaped}))"));
        rules.push(format!("(allow file-test-existence (literal {escaped}))"));
        if device == "/dev/null" || device == "/dev/zero" {
            rules.push(format!("(allow file-write* (literal {escaped}))"));
        }
    }

    // These are explicit even though deny-default also blocks them. This makes the policy's
    // network and process boundaries reviewable in the generated SBPL.
    rules.extend([
        "(deny network-outbound)".to_owned(),
        "(deny network-inbound)".to_owned(),
        "(deny network-bind)".to_owned(),
        "(deny process-exec)".to_owned(),
        "(deny process-fork)".to_owned(),
    ]);
    Ok(rules.join("\n"))
}

fn push_directory_read_rules(rules: &mut Vec<String>, path: &Path) -> Result<(), String> {
    // Seatbelt evaluates path filters against resolved filesystem paths on some macOS releases.
    // Keep both forms so system/library directories exposed through symlinks remain readable.
    let canonical = path.canonicalize().map_err(|error| {
        format!("could not canonicalize macOS runtime/library path {}: {error}", path.display())
    })?;
    for candidate in [path, canonical.as_path()] {
        let escaped = sbpl_string(candidate)?;
        let read_rule = format!("(allow file-read* (subpath {escaped}))");
        let exists_rule = format!("(allow file-test-existence (subpath {escaped}))");
        let map_rule = format!("(allow file-map-executable (subpath {escaped}))");
        if !rules.contains(&read_rule) {
            rules.push(read_rule);
        }
        if !rules.contains(&exists_rule) {
            rules.push(exists_rule);
        }
        if !rules.contains(&map_rule) {
            rules.push(map_rule);
        }
    }
    Ok(())
}

fn push_literal_read_rules(rules: &mut Vec<String>, path: &Path) -> Result<(), String> {
    let escaped = sbpl_string(path)?;
    rules.push(format!("(allow file-read* (literal {escaped}))"));
    rules.push(format!("(allow file-test-existence (literal {escaped}))"));
    rules.push(format!("(allow file-map-executable (literal {escaped}))"));
    Ok(())
}

fn push_configured_read_rules(rules: &mut Vec<String>, path: &Path) -> Result<(), String> {
    let canonical = canonical_existing(path, path.is_dir(), "extra read-only path")?;
    validate_private_tree_path(&canonical, "extra read-only path")?;
    reject_broad_directory(&canonical, "extra read-only path")?;
    if canonical.is_dir() {
        push_directory_read_only_rules(rules, &canonical)
    } else {
        push_literal_read_only_rules(rules, &canonical)
    }
}

fn push_literal_read_only_rules(rules: &mut Vec<String>, path: &Path) -> Result<(), String> {
    let escaped = sbpl_string(path)?;
    rules.push(format!("(allow file-read* (literal {escaped}))"));
    rules.push(format!("(allow file-test-existence (literal {escaped}))"));
    Ok(())
}

fn push_directory_read_only_rules(rules: &mut Vec<String>, path: &Path) -> Result<(), String> {
    let escaped = sbpl_string(path)?;
    rules.push(format!("(allow file-read* (subpath {escaped}))"));
    rules.push(format!("(allow file-test-existence (subpath {escaped}))"));
    Ok(())
}

fn sbpl_string(path: &Path) -> Result<String, String> {
    let value = path.to_str().ok_or_else(|| {
        format!(
            "macOS Seatbelt cannot represent non-UTF-8 sandbox path: {}",
            path.display()
        )
    })?;
    let mut escaped = String::with_capacity(value.len() + 2);
    escaped.push('"');
    for character in value.chars() {
        match character {
            '"' => escaped.push_str("\\\""),
            '\\' => escaped.push_str("\\\\"),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            character if character.is_control() => {
                return Err(format!(
                    "macOS Seatbelt path contains an unsupported control character: {}",
                    path.display()
                ));
            }
            character => escaped.push(character),
        }
    }
    escaped.push('"');
    Ok(escaped)
}

fn apply_seatbelt_profile(profile: &str) -> Result<(), String> {
    let profile = CString::new(profile.as_bytes())
        .map_err(|_| "generated macOS Seatbelt profile contains an embedded NUL")?;
    let mut error_buffer: *mut libc::c_char = std::ptr::null_mut();
    // flags=0 selects an inline SBPL string rather than a named Apple profile.
    let result = unsafe { sandbox_init(profile.as_ptr(), 0, &mut error_buffer) };
    if result == 0 {
        if !error_buffer.is_null() {
            unsafe { sandbox_free_error(error_buffer) };
        }
        return Ok(());
    }

    let detail = if error_buffer.is_null() {
        "no diagnostic returned by libsandbox".to_owned()
    } else {
        let message = unsafe { CStr::from_ptr(error_buffer) }
            .to_string_lossy()
            .into_owned();
        unsafe { sandbox_free_error(error_buffer) };
        message
    };
    Err(format!(
        "could not activate macOS Seatbelt sandbox (sandbox_init returned {result}): {detail}"
    ))
}

fn ensure_unprivileged_identity() -> Result<(), String> {
    if unsafe { libc::geteuid() } == 0 {
        return Err(
            "refusing enforced macOS plugin sandbox while worker effective UID is root; \
             run backend/worker under an unprivileged identity".into(),
        );
    }
    Ok(())
}

fn apply_resource_limits() -> Result<(), String> {
    set_limit(libc::RLIMIT_CORE, 0, "RLIMIT_CORE")?;
    set_limit(libc::RLIMIT_NOFILE, MAX_OPEN_FILES, "RLIMIT_NOFILE")?;
    set_limit(libc::RLIMIT_FSIZE, MAX_FILE_SIZE_BYTES, "RLIMIT_FSIZE")?;
    Ok(())
}

fn set_limit(resource: libc::c_int, requested: u64, name: &str) -> Result<(), String> {
    let mut current = unsafe { std::mem::zeroed::<libc::rlimit>() };
    if unsafe { libc::getrlimit(resource, &mut current) } != 0 {
        return Err(format!(
            "getrlimit({name}) failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    let requested = requested as libc::rlim_t;
    let maximum = current.rlim_max.min(requested);
    let limit = libc::rlimit {
        rlim_cur: current.rlim_cur.min(maximum),
        rlim_max: maximum,
    };
    if unsafe { libc::setrlimit(resource, &limit) } != 0 {
        return Err(format!(
            "setrlimit({name}) failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

fn close_inherited_file_descriptors(keep: &[i32]) -> Result<(), String> {
    let max_fd = unsafe { libc::getdtablesize() };
    if max_fd < 0 {
        return Err(format!(
            "could not determine macOS descriptor-table size: {}",
            std::io::Error::last_os_error()
        ));
    }
    for fd in 3..max_fd {
        if keep.contains(&fd) {
            continue;
        }
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if flags == -1 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::EBADF) {
                continue;
            }
            return Err(format!("could not inspect inherited descriptor {fd}: {error}"));
        }
        if unsafe { libc::close(fd) } != 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::EBADF) {
                return Err(format!("could not close inherited descriptor {fd}: {error}"));
            }
        }
    }
    Ok(())
}

fn validate_extra_read_path(path: &Path) -> Result<(), String> {
    let canonical = canonical_existing(path, path.is_dir(), "extra read-only path")?;
    reject_broad_directory(&canonical, "extra read-only path")?;
    validate_private_tree_path(&canonical, "extra read-only path")
}

fn validate_extra_library_path(path: &Path) -> Result<(), String> {
    let canonical = canonical_existing(path, true, "extra library path")?;
    reject_broad_directory(&canonical, "extra library path")?;
    validate_private_tree_path(&canonical, "extra library path")
}

fn validate_private_tree_path(path: &Path, label: &str) -> Result<(), String> {
    let metadata = std::fs::metadata(path)
        .map_err(|error| format!("could not inspect {label} {}: {error}", path.display()))?;
    if (metadata.permissions().mode() & 0o022) != 0 {
        return Err(format!(
            "{label} {} must not be group- or world-writable",
            path.display()
        ));
    }
    Ok(())
}

fn reject_broad_directory(path: &Path, label: &str) -> Result<(), String> {
    const BROAD_ROOTS: &[&str] = &[
        "/",
        "/System",
        "/Library",
        "/Users",
        "/private",
        "/var",
        "/tmp",
        "/dev",
    ];
    if BROAD_ROOTS.iter().any(|root| path == Path::new(root)) {
        return Err(format!(
            "{label} {} is too broad for an enforced sandbox",
            path.display()
        ));
    }
    Ok(())
}

fn canonical_existing(
    path: &Path,
    want_directory: bool,
    description: &str,
) -> Result<PathBuf, String> {
    let canonical = path.canonicalize().map_err(|error| {
        format!(
            "could not canonicalize {description} {}: {error}",
            path.display()
        )
    })?;
    let metadata = std::fs::metadata(&canonical).map_err(|error| {
        format!(
            "could not inspect {description} {}: {error}",
            canonical.display()
        )
    })?;
    if want_directory && !metadata.is_dir() {
        return Err(format!(
            "{description} must be a directory: {}",
            canonical.display()
        ));
    }
    if !want_directory && !metadata.is_file() {
        return Err(format!(
            "{description} must be a regular file: {}",
            canonical.display()
        ));
    }
    Ok(canonical)
}

#[cfg(test)]
mod tests {
    use super::{ activate, build_domain_plugin_profile, sbpl_string };
    use PluginIpc::SandboxProfile;
    use std::path::Path;

    #[test]
    fn domain_profile_is_default_deny_and_blocks_network_and_process_creation() {
        let profile = build_domain_plugin_profile(
            Path::new("/tmp/plugins/example.dylib"),
            Path::new("/tmp/plugins"),
            Path::new("/tmp/plugin-private"),
            None,
            &[],
            &[],
        )
        .expect("profile should be generated");
        assert!(profile.starts_with("(version 1)\n(deny default)"));
        assert!(profile.contains("(deny network-outbound)"));
        assert!(profile.contains("(deny network-inbound)"));
        assert!(profile.contains("(deny network-bind)"));
        assert!(profile.contains("(deny process-exec)"));
        assert!(profile.contains("(deny process-fork)"));
        assert!(profile.contains("(deny signal)"));
        assert!(profile.contains(
            "(allow file-write* (subpath \"/tmp/plugin-private\"))"
        ));
    }

    #[test]
    fn temp_directory_profile_allows_original_and_canonical_path_spellings() {
        let profile = build_domain_plugin_profile(
            Path::new("/private/tmp/plugins/example.dylib"),
            Path::new("/private/tmp/plugins"),
            Path::new("/private/var/folders/test/plugin-tmp"),
            Some(Path::new("/var/folders/test/plugin-tmp")),
            &[],
            &[],
        )
        .expect("profile should be generated");

        assert!(profile.contains(
            "(allow file-write* (subpath \"/private/var/folders/test/plugin-tmp\"))"
        ));
        assert!(profile.contains(
            "(allow file-write* (subpath \"/var/folders/test/plugin-tmp\"))"
        ));
    }

    #[test]
    fn temp_directory_profile_allows_only_metadata_traversal_of_ancestors() {
        let profile = build_domain_plugin_profile(
            Path::new("/private/tmp/plugins/example.dylib"),
            Path::new("/private/tmp/plugins"),
            Path::new("/private/var/folders/test/plugin-tmp"),
            Some(Path::new("/var/folders/test/plugin-tmp")),
            &[],
            &[],
        )
        .expect("profile should be generated");

        assert!(profile.contains(
            "(allow file-read-metadata file-test-existence (path-ancestors \"/private/var/folders/test/plugin-tmp\"))"
        ));
        assert!(profile.contains(
            "(allow file-read-metadata file-test-existence (path-ancestors \"/var/folders/test/plugin-tmp\"))"
        ));
        assert!(profile.contains(
            "(allow file-read-metadata file-test-existence (literal \"/private/var/folders/test/plugin-tmp\"))"
        ));
        assert!(!profile.contains("file-read-data (path-ancestors"));
        assert!(!profile.contains("file-read* (path-ancestors"));
    }

    #[test]
    fn datasource_profile_is_rejected_until_m2() {
        let error = activate(
            SandboxProfile::DataSourcePlugin,
            Path::new("/not-used/plugin.dylib"),
            Path::new("/not-used"),
            None,
            &[],
            &[],
            &[],
            false,
            &[],
        )
        .expect_err("M1 must fail closed for macOS DataSourcePlugin");
        assert!(error.contains("M2"));
    }

    #[test]
    fn sbpl_string_escapes_quotes_and_backslashes() {
        assert_eq!(
            sbpl_string(Path::new("/tmp/a\\b\"c")).expect("UTF-8 path"),
            "\"/tmp/a\\\\b\\\"c\""
        );
    }

    #[test]
    fn extra_read_only_directories_do_not_grant_executable_mapping() {
        use super::push_configured_read_rules;
        use std::fs;

        let root = std::env::temp_dir().join(format!(
            "ezf-seatbelt-read-only-{}",
            std::process::id()
        ));
        let read_only = root.join("config");
        fs::create_dir_all(&read_only).expect("test directory must be created");
        let config_file = read_only.join("settings.toml");
        fs::write(&config_file, "setting = true").expect("test file must be created");
        let mut rules = Vec::new();
        push_configured_read_rules(&mut rules, &read_only)
            .expect("directory read-only rule must be generated");
        push_configured_read_rules(&mut rules, &config_file)
            .expect("file read-only rule must be generated");
        let canonical_directory = read_only.canonicalize().unwrap();
        let canonical_file = config_file.canonicalize().unwrap();
        let joined = rules.join("\n");
        assert!(
            joined.contains(&format!(
                "(allow file-read* (subpath \"{}\"))",
                canonical_directory.display()
            ))
        );
        assert!(
            joined.contains(&format!(
                "(allow file-read* (literal \"{}\"))",
                canonical_file.display()
            ))
        );
        assert!(!joined.contains("file-map-executable"));
        fs::remove_dir_all(root).expect("test directory must be removed");
    }
}
