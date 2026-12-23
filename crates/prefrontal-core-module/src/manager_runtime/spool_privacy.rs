use super::{ManagerOpError, ManagerRuntime};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

fn cached_boot_identity(
    cache: &Mutex<Option<String>>,
    probe: impl FnOnce() -> Result<String, ManagerOpError>,
) -> Result<String, ManagerOpError> {
    let mut cached = cache.lock().unwrap_or_else(|error| error.into_inner());
    if let Some(identity) = cached.as_ref() {
        return Ok(identity.clone());
    }
    let identity = probe()?;
    *cached = Some(identity.clone());
    Ok(identity)
}

impl ManagerRuntime {
    pub(super) fn daemon_boot_identity() -> Result<String, ManagerOpError> {
        static IDENTITY: Mutex<Option<String>> = Mutex::new(None);
        cached_boot_identity(&IDENTITY, Self::probe_boot_identity)
    }

    #[cfg(unix)]
    fn probe_boot_identity() -> Result<String, ManagerOpError> {
        use prefrontal_process::Command;

        let output = if cfg!(target_os = "linux") {
            Command::new("cat")
                .arg("/proc/sys/kernel/random/boot_id")
                .output()
        } else {
            Command::new("sysctl")
                .args(["-n", "kern.boottime"])
                .output()
        }
        .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        if !output.status.success() {
            return Err(ManagerOpError::executor(
                "resolve daemon boot identity failed",
            ));
        }
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
    }

    #[cfg(windows)]
    fn probe_boot_identity() -> Result<String, ManagerOpError> {
        prefrontal_process::windows_boot_time()
            .map(|boot_time| format!("windows-boot-{boot_time}"))
            .map_err(|error| ManagerOpError::executor(error.to_string()))
    }

    pub(super) fn daemon_spool_root(&self) -> Result<PathBuf, ManagerOpError> {
        self.daemon_spool_root_with_inspection(|_| {})
    }

    pub(super) fn daemon_spool_root_with_inspection(
        &self,
        after_inspection: impl FnMut(&Path),
    ) -> Result<PathBuf, ManagerOpError> {
        let sqlite = std::fs::canonicalize(&self.core_ctx.sqlite_path).map_err(|error| {
            ManagerOpError::executor(format!(
                "resolve campaign SQLite path {}: {error}",
                prefrontal_process::strip_windows_verbatim_prefix(&self.core_ctx.sqlite_path)
                    .display()
            ))
        })?;
        let persistent_parent = sqlite.parent().ok_or_else(|| {
            ManagerOpError::invalid("campaign SQLite path has no persistent parent")
        })?;
        let private_root = persistent_parent.join(".alfonso-controller");
        let spool = private_root.join("campaign-spool");
        secure_spool_directories(&sqlite, [&private_root, &spool], after_inspection)?;
        Ok(spool)
    }
}

#[cfg(windows)]
fn secure_spool_directories(
    sqlite: &Path,
    directories: [&Path; 2],
    after_inspection: impl FnMut(&Path),
) -> Result<(), ManagerOpError> {
    prefrontal_base::private_state::secure_spool_directories(sqlite, directories, after_inspection)
        .map_err(|error| {
            if error.kind() == std::io::ErrorKind::InvalidInput {
                ManagerOpError::invalid(error.to_string())
            } else {
                ManagerOpError::executor(error.to_string())
            }
        })
}

#[cfg(unix)]
fn secure_spool_directories(
    sqlite: &Path,
    directories: [&Path; 2],
    mut after_inspection: impl FnMut(&Path),
) -> Result<(), ManagerOpError> {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};

    let sqlite_owner = std::fs::metadata(sqlite)
        .map_err(|error| ManagerOpError::executor(error.to_string()))?
        .uid();
    for path in directories {
        let invalid_directory = || {
            ManagerOpError::invalid(format!(
                "daemon campaign spool parent {} is not a private controller directory",
                path.display()
            ))
        };
        let metadata = match std::fs::symlink_metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                // Start private even if initialization stops before the permission repair.
                match std::fs::DirBuilder::new().mode(0o700).create(path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(ManagerOpError::executor(error.to_string())),
                }
                std::fs::symlink_metadata(path)
                    .map_err(|error| ManagerOpError::executor(error.to_string()))?
            }
            Err(error) => return Err(ManagerOpError::executor(error.to_string())),
        };
        if metadata.file_type().is_symlink() || !metadata.is_dir() || metadata.uid() != sqlite_owner
        {
            return Err(invalid_directory());
        }
        after_inspection(path);
        // Bind chmod to the inspected directory, not a path that could become a symlink.
        let directory = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(path)
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        let opened = directory
            .metadata()
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        if opened.dev() != metadata.dev()
            || opened.ino() != metadata.ino()
            || opened.uid() != sqlite_owner
        {
            return Err(invalid_directory());
        }
        if opened.mode() & 0o7777 != 0o700 {
            directory
                .set_permissions(std::fs::Permissions::from_mode(0o700))
                .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        }
        let current = std::fs::symlink_metadata(path)
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        if current.dev() != opened.dev()
            || current.ino() != opened.ino()
            || current.uid() != sqlite_owner
            || current.mode() & 0o7777 != 0o700
        {
            return Err(invalid_directory());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daemon_boot_identity_retries_failures_and_reuses_success() {
        let cache = Mutex::new(None);
        assert!(
            cached_boot_identity(&cache, || Err(ManagerOpError::executor("probe failed"))).is_err()
        );
        let identity = "boot identity as reported by the OS";
        assert_eq!(
            cached_boot_identity(&cache, || Ok(identity.into())).unwrap(),
            identity
        );
        assert_eq!(
            cached_boot_identity(&cache, || panic!("a successful identity must be cached"))
                .unwrap(),
            identity
        );
    }

    #[cfg(windows)]
    #[test]
    fn daemon_boot_identity_is_stable_and_precedes_process_start_on_windows() {
        use prefrontal_process::{filetime_to_unix_millis, windows_process_start_time};
        use std::time::{SystemTime, UNIX_EPOCH};

        let identity = ManagerRuntime::daemon_boot_identity().unwrap();
        assert_eq!(ManagerRuntime::daemon_boot_identity().unwrap(), identity);
        let boot = identity
            .strip_prefix("windows-boot-")
            .unwrap()
            .parse()
            .unwrap();
        let boot = filetime_to_unix_millis(boot).unwrap();
        let started =
            filetime_to_unix_millis(windows_process_start_time(std::process::id()).unwrap())
                .unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis();
        assert!(0 < boot && boot <= started && u128::from(started) <= now);
    }
}
