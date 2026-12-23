//! A single compiler-slot pool for all task worktrees, independent of harness.
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

pub(crate) const MAX_TEST_THREADS: u64 = 256;
const WRAPPER: &[u8] = include_bytes!(concat!(
    env!("OUT_DIR"),
    "/",
    env!("PREFRONTAL_BUILD_SLOT_BINARY")
));
#[cfg(unix)]
const DIRECT_WRAPPER: &[u8] = include_bytes!("../../prefrontal-build-slot/rustc-lowprio-direct.sh");
static NEXT: AtomicU64 = AtomicU64::new(0);

fn worker_limit(value: &serde_json::Value, key: &str) -> Result<Option<u64>, String> {
    match value.pointer(&format!("/workers/{key}")) {
        None => Ok(None),
        Some(value) => match value.as_u64() {
            Some(0) => Ok(None),
            Some(count) if count <= 1024 => Ok(Some(count)),
            _ => Err(format!(
                "global workers.{key} must be an integer from 0 to 1024"
            )),
        },
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Limits {
    pub(crate) build_jobs: Option<u64>,
    pub(crate) test_threads: Option<u64>,
}

impl Limits {
    fn from_settings(value: &serde_json::Value) -> Result<Self, String> {
        let build_jobs = worker_limit(value, "build_jobs")?;
        // Leave headroom for child processes without imposing a test limit on
        // workers that opted into neither budget. Match the worker shell's cap.
        let test_threads = worker_limit(value, "test_threads")?
            .or_else(|| build_jobs.map(|jobs| (jobs * 2 / 3).max(1)))
            .map(|threads| threads.min(MAX_TEST_THREADS));
        Ok(Self {
            build_jobs,
            test_threads,
        })
    }

    pub(crate) fn applied() -> Result<Self, String> {
        Self::from_settings(&applied_user_settings())
    }
}

fn applied_user_settings() -> serde_json::Value {
    crate::core_config::applied::process_effective(None).unwrap_or_default()
}

#[cfg(unix)]
fn home() -> Result<std::ffi::OsString, String> {
    std::env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "HOME is required for the machine build budget".to_string())
}

#[cfg(unix)]
fn data_home() -> Result<PathBuf, String> {
    let home = home()?;
    Ok(std::env::var_os("XDG_DATA_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(&home).join(".local/share")))
}

#[cfg(windows)]
fn data_home() -> Result<PathBuf, String> {
    std::env::var_os("LOCALAPPDATA")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| {
            "LOCALAPPDATA is not set, so prefrontal cannot find the data folder that holds the machine-wide build budget".to_string()
        })
}

/// The global configuration file and the machine-wide compile-slot pool.
///
/// The pool lives in the default worktree root, `<data>/cortexkit/alfonso/worktrees`,
/// because that is the only place under `<data>/cortexkit` that AFT's macOS sandbox lets
/// worker shells read. The rest of that tree is denied to them for reads and writes, so a
/// pool under core's own data directory failed every sandboxed compile with "Operation
/// not permitted". Workers still cannot write here: the launcher binary and its settings
/// stay out of their reach, and the launcher opens the lock files read-only. The path is
/// fixed rather than following a configured worktree root, so every worker on the machine
/// shares one pool. Its leading dot keeps it out of the 16-hex repository containers that
/// worktree enumeration walks.
pub fn locations() -> Result<(PathBuf, PathBuf), String> {
    if let Some(root) = crate::test_paths::scratch_path("build-slots") {
        return Ok((root.join("prefrontal.jsonc"), root));
    }
    let config = crate::core_config::global_config_path();
    let root = data_home()?.join("cortexkit/alfonso/worktrees/.build-slots");
    Ok((config, root))
}

/// Where older cores kept the pool and its launcher, inside core's own data directory
/// (`<data>/cortexkit/prefrontal-core/build-slots`), before it moved into the worktree root.
fn legacy_root() -> Result<PathBuf, String> {
    if let Some(root) = crate::test_paths::scratch_path("legacy-build-slots") {
        return Ok(root);
    }
    Ok(data_home()?
        .join(prefrontal_core::DATA_DIRECTORY)
        .join("build-slots"))
}

fn atomic_write(path: &Path, contents: &[u8], mode: u32) -> Result<(), String> {
    if std::fs::read(path).ok().as_deref() == Some(contents) {
        // Unchanged contents still get this file's own mode. Reopening through the
        // private-file helper would force 0600 and strip the execute bit from the
        // compiler wrappers, failing every worker compile with EACCES.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
                .map_err(|error| error.to_string())?;
        }
        return Ok(());
    }
    let temporary = path.with_extension(format!(
        "tmp-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let mut file = crate::private_state::create_new_private_file(&temporary)
        .map_err(|error| error.to_string())?;
    file.write_all(contents)
        .map_err(|error| error.to_string())?;
    prefrontal_core::write_ledger::credit(
        prefrontal_core::write_ledger::Domain::WorktreeHydration,
        "",
        contents.len() as u64,
        contents.len() as u64,
    );
    // Publish executable permissions with the binary, so concurrent Cargo
    // launches never observe a newly replaced wrapper without execute permission.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(mode))
            .map_err(|error| error.to_string())?;
    }
    #[cfg(not(unix))]
    let _ = mode;
    drop(file);
    let result = std::fs::rename(&temporary, path).map_err(|error| error.to_string());
    if result.is_err() {
        let _ = std::fs::remove_file(temporary);
    }
    result
}

/// Refresh only the limit, never the lock files: replacing a locked inode would
/// let a restarted core grant a second slot while the old compiler still runs.
pub fn apply_settings(value: &serde_json::Value) -> Result<(), String> {
    if let Some(limit) = worker_limit(value, "build_jobs")? {
        set_limit(&locations()?.1, limit)?;
    }
    Ok(())
}

fn set_limit(root: &Path, limit: u64) -> Result<(), String> {
    crate::private_state::create_private_dir(root).map_err(|error| error.to_string())?;
    // Create every lock file the limit names, plus the wait queue's, before publishing
    // the limit. A launcher in a sandboxed worker shell can only open existing files, and
    // only read-only. Existing files are opened without truncation and kept: replacing
    // the inode of a held lock would hand out its slot a second time.
    for name in (0..limit)
        .map(|index| format!("{index}.lock"))
        .chain(["queue.lock".to_string()])
    {
        crate::private_state::open_private_file(&root.join(name))
            .map_err(|error| error.to_string())?;
    }
    atomic_write(&root.join("limit"), limit.to_string().as_bytes(), 0o600)
}

/// Point a launcher installed by an older core at the current pool.
///
/// Container Cargo configurations written by that core still name the old launcher
/// until worktree preparation rewrites them. A build that runs it outside the sandbox
/// then queues in this pool rather than in a second one beside it. Nothing is created
/// when no old launcher exists.
fn retarget_legacy_launcher(legacy: &Path, root: &Path) -> Result<(), String> {
    let setting = legacy.join(SLOT_BINARY).with_extension("root");
    match std::fs::symlink_metadata(&setting) {
        Ok(metadata) if metadata.is_file() => {
            atomic_write(&setting, root.as_os_str().as_encoded_bytes(), 0o600)
        }
        _ => Ok(()),
    }
}

/// Install one native launcher in core's data directory, shared by all worktrees.
/// The pool limit comes only from global configuration; project worker settings
/// cannot raise it.
///
/// Worker compiles bypass sccache because a stalled server can park every slot in
/// the machine-wide pool. The user's primary-checkout Cargo wrapper is never read or
/// changed.
pub(crate) fn install(limit: u64) -> Result<PathBuf, String> {
    let (_, root) = locations()?;
    if let Some(binary) = converged_launcher(limit, &root) {
        return Ok(binary);
    }
    #[cfg(test)]
    INSTALL_WORK.with(|work| work.set(work.get() + 1));
    #[cfg(unix)]
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] build-slot compiler: {} (direct rustc at normal priority; sccache disabled for workers)",
        direct_wrapper_path(&root).display()
    );
    let (binary, files) = install_witnessed(&root, limit)?;
    // Best effort: an old launcher left pointing at its old pool only lets some
    // unsandboxed builds over-subscribe until their configuration converges, which is no
    // reason to refuse a worker its worktree.
    if let Err(error) = legacy_root().and_then(|legacy| retarget_legacy_launcher(&legacy, &root)) {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: build-slot launcher from an older core not retargeted: {error}"
        );
    }
    *CONVERGED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(ConvergedInstall {
        limit,
        root,
        binary: binary.clone(),
        files,
    });
    Ok(binary)
}

pub(crate) fn launcher_path() -> Result<PathBuf, String> {
    Ok(locations()?.1.join(SLOT_BINARY))
}

pub(crate) fn owns_launcher(parent: &Path, wrapper: &Path) -> bool {
    wrapper == parent.join(".cargo/alfonso-rustc-budget.py")
        || launcher_path().is_ok_and(|path| wrapper == path)
        || legacy_root().is_ok_and(|root| wrapper == root.join(SLOT_BINARY))
        || {
            #[cfg(unix)]
            let known_priority_wrapper = home()
                .is_ok_and(|home| wrapper == Path::new(&home).join(".cargo/bin/rustc-lowprio"));
            #[cfg(not(unix))]
            let known_priority_wrapper = false;
            known_priority_wrapper
        }
}

/// Metadata stamp of one file: replacing the file with a new inode, a write
/// that changes its size or modification time, and a `chmod` that strips the
/// execute bit each change it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg(unix)]
struct FileStamp {
    dev: u64,
    ino: u64,
    size: u64,
    mtime: (i64, i64),
    mode: u32,
}

#[cfg(unix)]
fn file_stamp(path: &Path) -> Option<FileStamp> {
    use std::os::unix::fs::MetadataExt;
    let metadata = std::fs::metadata(path).ok()?;
    Some(FileStamp {
        dev: metadata.dev(),
        ino: metadata.ino(),
        size: metadata.size(),
        mtime: (metadata.mtime(), metadata.mtime_nsec()),
        mode: metadata.mode(),
    })
}

#[cfg(windows)]
type FileStamp = (crate::worktree::platform::WindowsFileStamp, u64);

#[cfg(windows)]
fn file_stamp(path: &Path) -> Option<FileStamp> {
    let (stamp, metadata) = crate::worktree::platform::windows_file_stamp(path).ok()?;
    Some((stamp, metadata.len()))
}

/// The applied compiler budget and published file stamps from the last install.
struct ConvergedInstall {
    limit: u64,
    root: PathBuf,
    binary: PathBuf,
    files: Vec<(PathBuf, Option<FileStamp>)>,
}

/// Every worktree preparation and readiness check asks for the launcher. While
/// neither the global settings nor any published file changed since this
/// process last installed it, that install still holds, so the settings are
/// not reread and the install lock, hashing and logging are skipped. A change
/// to any of those stamps, including one made by another core process, makes
/// the next call install again under the lock.
static CONVERGED: std::sync::Mutex<Option<ConvergedInstall>> = std::sync::Mutex::new(None);

#[cfg(test)]
thread_local! {
    /// Installs on this thread that did the full work, for tests.
    static INSTALL_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn converged_launcher(limit: u64, root: &Path) -> Option<PathBuf> {
    let converged = CONVERGED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let converged = converged.as_ref()?;
    let unchanged = converged.limit == limit
        && converged.root == root
        && converged
            .files
            .iter()
            .all(|(path, stamp)| file_stamp(path).as_ref() == stamp.as_ref());
    unchanged.then(|| converged.binary.clone())
}

/// File name of core's own compiler launcher inside the build-slot folder.
const SLOT_BINARY: &str = env!("PREFRONTAL_BUILD_SLOT_BINARY");
#[cfg(unix)]
const DIRECT_BINARY: &str = "rustc-lowprio-direct";

/// The direct compiler wrapper core installs in the build-slot folder. The
/// launcher's one-line `.cache` setting names the program it runs; that file is
/// kept for existing launchers but always points here.
#[cfg(unix)]
fn direct_wrapper_path(root: &Path) -> PathBuf {
    root.join(DIRECT_BINARY)
}

#[cfg(any(test, feature = "test-support"))]
pub fn install_at(root: &Path, limit: u64) -> Result<PathBuf, String> {
    install_witnessed(root, limit).map(|(binary, _)| binary)
}

/// Install the launcher and return it with the stamps of every file the
/// install published, taken before the install lock is released so another
/// installer cannot slip a change in between.
fn install_witnessed(
    root: &Path,
    limit: u64,
) -> Result<(PathBuf, Vec<(PathBuf, Option<FileStamp>)>), String> {
    set_limit(root, limit)?;
    // The install lock lets only one readiness call sign and publish the launcher at a time.
    let lock = crate::private_state::open_private_file(&root.join("install.lock"))
        .map_err(|error| error.to_string())?;
    lock.lock().map_err(|error| error.to_string())?;
    let binary = publish_launcher(root)?;
    let files = (0..limit)
        .map(|index| root.join(format!("{index}.lock")))
        .chain([
            root.join("queue.lock"),
            root.join("limit"),
            binary.clone(),
            binary.with_extension("root"),
            binary.with_extension("cache"),
            binary.with_extension("sha256"),
        ])
        .chain({
            #[cfg(unix)]
            let direct = Some(direct_wrapper_path(root));
            #[cfg(windows)]
            let direct = None;
            direct
        })
        .map(|path| {
            let stamp = file_stamp(&path);
            (path, stamp)
        })
        .collect();
    drop(lock);
    Ok((binary, files))
}

/// Write the direct wrapper and the launcher's settings, and replace and sign
/// the launcher when it differs from the one this core carries. The caller
/// holds the install lock.
fn publish_launcher(root: &Path) -> Result<PathBuf, String> {
    use sha2::{Digest, Sha256};
    let binary = root.join(SLOT_BINARY);
    #[cfg(unix)]
    let direct = {
        let direct = direct_wrapper_path(root);
        atomic_write(&direct, DIRECT_WRAPPER, 0o700)?;
        direct
    };
    atomic_write(
        &binary.with_extension("root"),
        root.as_os_str().as_encoded_bytes(),
        0o600,
    )?;
    #[cfg(unix)]
    let cache = direct.as_os_str().as_encoded_bytes();
    // The Windows supervisor sets the compiler's priority itself; do not launch a Unix script.
    #[cfg(windows)]
    let cache = b"";
    atomic_write(&binary.with_extension("cache"), cache, 0o600)?;
    let source_hash = format!("{:x}", Sha256::digest(WRAPPER));
    let installed_hash = std::fs::read(&binary)
        .ok()
        .map(|bytes| format!("{:x}", Sha256::digest(bytes)));
    let expected = installed_hash.map(|hash| format!("{source_hash}\n{hash}"));
    if expected.is_some()
        && std::fs::read_to_string(binary.with_extension("sha256")).ok() == expected
    {
        return Ok(binary);
    }
    atomic_write(&binary, WRAPPER, 0o700)?;
    // Sign the launcher at its final path: macOS can reject signatures after a move.
    #[cfg(target_os = "macos")]
    {
        let status = prefrontal_process::Command::new("/usr/bin/codesign")
            .args(["--force", "--sign", "-", "--timestamp=none"])
            .arg(&binary)
            .status()
            .map_err(|error| error.to_string())?;
        if !status.success() {
            return Err("build-slot ad hoc signing failed".into());
        }
        let status = prefrontal_process::Command::new("/usr/bin/codesign")
            .args(["--verify", "--strict"])
            .arg(&binary)
            .status()
            .map_err(|error| error.to_string())?;
        if !status.success() {
            return Err("build-slot signature verification failed".into());
        }
    }
    let placed = std::fs::read(&binary).map_err(|error| error.to_string())?;
    let hashes = format!("{source_hash}\n{:x}", Sha256::digest(placed));
    atomic_write(&binary.with_extension("sha256"), hashes.as_bytes(), 0o600)?;
    Ok(binary)
}

/// Limit concurrent prerequisite installs/builds using the machine compiler-slot pool.
pub fn acquire_until(deadline: std::time::Instant) -> Result<Option<std::fs::File>, String> {
    let Some(limit) = worker_limit(&applied_user_settings(), "build_jobs")? else {
        return Ok(None);
    };
    let (_, root) = locations()?;
    set_limit(&root, limit)?;
    loop {
        let limit: usize = std::fs::read_to_string(root.join("limit"))
            .map_err(|e| e.to_string())?
            .trim()
            .parse()
            .map_err(|e: std::num::ParseIntError| e.to_string())?;
        for index in 0..limit {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(root.join(format!("{index}.lock")))
                .map_err(|e| e.to_string())?;
            match file.try_lock() {
                Ok(()) => return Ok(Some(file)),
                Err(std::fs::TryLockError::WouldBlock) => {}
                Err(std::fs::TryLockError::Error(error)) => return Err(error.to_string()),
            }
        }
        if std::time::Instant::now() >= deadline {
            return Err("timeout waiting for machine build slot".into());
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Scratch repository and prepared Git worktree beneath its budget container.
    fn container(name: &str) -> (PathBuf, PathBuf, PathBuf) {
        let dir = prefrontal_test_support::scratch_root()
            .join(format!("build-converge-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let repo = dir.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let repo = repo.canonicalize().unwrap();
        let parent = dir
            .join("worktrees")
            .join(crate::worktree::sha256_hex16(repo.to_str().unwrap()));
        std::fs::create_dir_all(&parent).unwrap();
        std::fs::write(repo.join("Cargo.toml"), "[workspace]\n").unwrap();
        for args in [
            &["init", "-q", "-b", "main"][..],
            &["add", "Cargo.toml"][..],
            &[
                "-c",
                "user.name=Budget Test",
                "-c",
                "user.email=budget-test@example.com",
                "commit",
                "-q",
                "-m",
                "init",
            ][..],
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "task",
                parent.join("task").to_str().unwrap(),
            ][..],
        ] {
            let status = prefrontal_process::Command::new("git")
                .current_dir(&repo)
                .args(args)
                .status()
                .expect("run scratch worktree Git command");
            assert!(status.success(), "git {args:?} failed");
        }
        (dir, repo, parent)
    }

    fn prepare(repo: &Path, parent: &Path) -> Result<(), String> {
        prepare_at_root(repo, parent, parent.parent().unwrap())
    }

    fn prepare_at_root(repo: &Path, parent: &Path, root: &Path) -> Result<(), String> {
        let wt = crate::worktree::TaskWorktree::new(
            parent.join("task").to_str().unwrap().into(),
            "task".into(),
            String::new(),
            repo.to_str().unwrap().into(),
            false,
            false,
            Vec::new(),
        );
        let config = crate::worktree::WorktreesConfig {
            root: Some(root.to_str().unwrap().into()),
            ..Default::default()
        };
        crate::worktree::ensure_worktree_build_budget(&wt, &config)
    }

    fn opt_in() -> impl Drop {
        crate::core_config::applied::fixtures::scoped_user(
            serde_json::json!({"workers":{"build_jobs":6}}),
        )
    }

    #[test]
    fn fresh_unconfigured_workers_do_not_publish_or_wait_for_budgets() {
        let (_, pool) = locations().unwrap();
        for (name, settings) in [
            ("absent", serde_json::json!({})),
            (
                "zero",
                serde_json::json!({"workers":{"build_jobs":0,"test_threads":0}}),
            ),
        ] {
            let _settings = crate::core_config::applied::fixtures::scoped_user(settings.clone());
            let (dir, repo, parent) = container(name);
            apply_settings(&settings).unwrap();
            prepare(&repo, &parent).unwrap();
            assert!(acquire_until(std::time::Instant::now()).unwrap().is_none());
            let config = std::fs::read_to_string(parent.join(".cargo/config.toml")).unwrap();
            assert!(config.contains("incremental = false"));
            assert!(!config.contains("rustc-wrapper") && !config.contains("TEST_THREADS"));
            assert!(!parent.join(".cargo/alfonso-test-threads").exists());
            assert!(!pool.exists(), "{name} created the compiler pool");
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn opting_out_converges_a_reused_container_without_removing_launchers_or_caller_config() {
        let (dir, repo, parent) = container("opted-out");
        let (_, pool) = locations().unwrap();
        let path = parent.join(".cargo/config.toml");
        let marker = parent.join(".cargo/alfonso-test-threads");
        let legacy = parent.join(".cargo/alfonso-rustc-budget.py");
        {
            let _settings = crate::core_config::applied::fixtures::scoped_user(
                serde_json::json!({"workers":{"build_jobs":4}}),
            );
            prepare(&repo, &parent).unwrap();
            assert_eq!(std::fs::read_to_string(pool.join("limit")).unwrap(), "4");
            assert_eq!(std::fs::read_to_string(&marker).unwrap(), "2\n");
        }
        let caller = "[env]\nRUST_TEST_THREADS = { value = \"7\", force = true }\n";
        std::fs::create_dir(parent.join("task/.cargo")).unwrap();
        let caller_path = parent.join("task/.cargo/config.toml");
        std::fs::write(&caller_path, caller).unwrap();
        std::fs::write(&legacy, "in-flight legacy launcher").unwrap();
        let contents = std::fs::read_to_string(&path).unwrap();
        std::fs::write(&path, format!("{contents}KEPT = \"yes\"\n")).unwrap();
        {
            let _test_only = crate::core_config::applied::fixtures::scoped_user(
                serde_json::json!({"workers":{"test_threads":3}}),
            );
            prepare(&repo, &parent).unwrap();
            let config = std::fs::read_to_string(&path).unwrap();
            assert!(!config.contains("rustc-wrapper"));
            assert!(config.contains("RUST_TEST_THREADS = \"3\""));
            assert_eq!(std::fs::read_to_string(&marker).unwrap(), "3\n");
        }
        let _settings = crate::core_config::applied::fixtures::scoped_user(serde_json::json!({}));
        apply_settings(&serde_json::json!({})).unwrap();
        for _ in 0..2 {
            prepare(&repo, &parent).unwrap();
            let config = std::fs::read_to_string(&path).unwrap();
            assert!(!config.contains("rustc-wrapper") && !config.contains("TEST_THREADS"));
            assert!(config.contains("KEPT = \"yes\"\n"));
            assert!(!marker.exists());
        }
        assert_eq!(std::fs::read_to_string(caller_path).unwrap(), caller);
        assert_eq!(
            std::fs::read_to_string(legacy).unwrap(),
            "in-flight legacy launcher"
        );
        assert_eq!(std::fs::read_to_string(pool.join("limit")).unwrap(), "4");
        assert!(pool.join(SLOT_BINARY).is_file() && pool.join("0.lock").is_file());
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// scripts/release/assets.py and .github/workflows/release.yml find the
    /// helper at `build/prefrontal-base/<hash>/out`. A new Cargo can change that
    /// layout, and without this test only a release build would notice.
    #[test]
    fn release_checks_find_the_embedded_helper_where_cargo_builds_it() {
        let out = std::path::Path::new(env!("OUT_DIR"));
        let names: Vec<_> = out.components().rev().map(|c| c.as_os_str()).collect();
        assert_eq!(names[0], "out");
        assert_eq!(names[2], "prefrontal-base");
        assert_eq!(names[3], "build");
        assert_eq!(std::fs::read(out.join(SLOT_BINARY)).unwrap(), WRAPPER);
    }

    #[test]
    fn resumed_worktree_converges_stale_container_configuration() {
        let _settings = opt_in();
        let (dir, repo, parent) = container("stale");
        prepare(&repo, &parent).unwrap();
        let script = parent.join(".cargo/alfonso-rustc-budget.py");
        let settings = parent.join(".cargo/alfonso-rustc-budget.json");
        let current = launcher_path().unwrap();
        let stale_paths = [script.clone(), legacy_root().unwrap().join(SLOT_BINARY)];
        #[cfg(unix)]
        let stale_paths = stale_paths.into_iter().chain(
            home()
                .ok()
                .map(|path| PathBuf::from(path).join(".cargo/bin/rustc-lowprio")),
        );
        for stale in stale_paths {
            std::fs::write(&script, "legacy launcher").unwrap();
            std::fs::write(&settings, "{}").unwrap();
            let with = |wrapper: &str| {
                let wrapper = wrapper.replace('\\', "\\\\").replace('"', "\\\"");
                format!(
                    "# Written by Alfonso for task worktrees (worktree-scoped, NEVER committed)\n\
                     [build]\n\
                     incremental = false\n\
                     rustc-wrapper = \"{wrapper}\"\n\
                     # kept comment\n\
                     [env]\n\
                     KEPT = \"yes\"\n"
                )
            };
            std::fs::write(
                parent.join(".cargo/config.toml"),
                with(&stale.to_string_lossy()),
            )
            .unwrap();
            prepare(&repo, &parent).unwrap();
            assert_eq!(
                std::fs::read_to_string(parent.join(".cargo/config.toml")).unwrap(),
                format!(
                    "{}RUST_TEST_THREADS = \"4\"\nNEXTEST_TEST_THREADS = \"4\"\n",
                    with(&current.to_string_lossy())
                ),
                "stale wrapper {stale:?}"
            );
            // Left in place: a build that started before the rewrite may still run it.
            assert_eq!(
                std::fs::read_to_string(&script).unwrap(),
                "legacy launcher",
                "retired launcher must stay in place ({stale:?})"
            );
            assert_eq!(
                std::fs::read_to_string(&settings).unwrap(),
                "{}",
                "retired settings must stay in place ({stale:?})"
            );
        }
        // A converged configuration is not rewritten again.
        let before = std::fs::metadata(parent.join(".cargo/config.toml"))
            .unwrap()
            .modified()
            .unwrap();
        prepare(&repo, &parent).unwrap();
        assert_eq!(
            std::fs::metadata(parent.join(".cargo/config.toml"))
                .unwrap()
                .modified()
                .unwrap(),
            before
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn repository_committed_cargo_configuration_is_left_alone() {
        let settings = opt_in();
        // A checkout's own committed configuration, even one that looks like core's and
        // names the retired launcher, is never read or rewritten.
        let (dir, repo, parent) = container("committed");
        let checkout_cargo = parent.join("task/.cargo");
        std::fs::create_dir_all(&checkout_cargo).unwrap();
        let checkout_script = checkout_cargo.join("alfonso-rustc-budget.py");
        std::fs::write(&checkout_script, "committed").unwrap();
        let committed = format!(
            "# Written by Alfonso for task worktrees\n[build]\nrustc-wrapper = \"{}\"\n",
            checkout_script.display()
        );
        std::fs::write(checkout_cargo.join("config.toml"), &committed).unwrap();
        prepare(&repo, &parent).unwrap();
        assert_eq!(
            std::fs::read_to_string(checkout_cargo.join("config.toml")).unwrap(),
            committed
        );
        assert!(checkout_script.exists());

        // A container configuration core did not write stays as it is, along with the
        // files beside it; readiness reports that the budget is missing instead.
        let foreign = "[build]\nrustc-wrapper = \"/usr/local/bin/other-wrapper\"\n";
        std::fs::write(parent.join(".cargo/config.toml"), foreign).unwrap();
        let script = parent.join(".cargo/alfonso-rustc-budget.py");
        std::fs::write(&script, "someone else's").unwrap();
        assert!(prepare(&repo, &parent).is_err());
        assert_eq!(
            std::fs::read_to_string(parent.join(".cargo/config.toml")).unwrap(),
            foreign
        );
        assert!(script.exists());

        drop(settings);
        let _settings = crate::core_config::applied::fixtures::scoped_user(serde_json::json!({}));
        prepare(&repo, &parent).unwrap();
        assert_eq!(
            std::fs::read_to_string(parent.join(".cargo/config.toml")).unwrap(),
            foreign
        );

        // A folder that is itself a checkout owns its configuration, header or not.
        std::fs::create_dir_all(parent.join(".git")).unwrap();
        std::fs::write(parent.join(".cargo/config.toml"), &committed).unwrap();
        assert!(prepare(&repo, &parent).is_err());
        assert_eq!(
            std::fs::read_to_string(parent.join(".cargo/config.toml")).unwrap(),
            committed
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn worker_limits_opt_in_independently_and_threads_are_capped() {
        for (workers, build_jobs, test_threads) in [
            (serde_json::json!({}), None, None),
            (
                serde_json::json!({"build_jobs":0,"test_threads":0}),
                None,
                None,
            ),
            (serde_json::json!({"build_jobs":4}), Some(4), Some(2)),
            (serde_json::json!({"build_jobs":1}), Some(1), Some(1)),
            (
                serde_json::json!({"build_jobs":12,"test_threads":0}),
                Some(12),
                Some(8),
            ),
            (
                serde_json::json!({"build_jobs":12,"test_threads":3}),
                Some(12),
                Some(3),
            ),
            (serde_json::json!({"test_threads":1024}), None, Some(256)),
            (
                serde_json::json!({"build_jobs":1024}),
                Some(1024),
                Some(256),
            ),
        ] {
            assert_eq!(
                Limits::from_settings(&serde_json::json!({"workers":workers})).unwrap(),
                Limits {
                    build_jobs,
                    test_threads
                }
            );
        }
        for key in ["build_jobs", "test_threads"] {
            for invalid in [-1, 1025].map(serde_json::Value::from).into_iter().chain([
                serde_json::json!(1.5),
                serde_json::json!("4"),
                serde_json::Value::Null,
            ]) {
                let value = serde_json::json!({"workers":{key:invalid}});
                assert!(Limits::from_settings(&value)
                    .unwrap_err()
                    .contains(&format!("workers.{key}")));
            }
        }
    }

    #[test]
    fn new_worker_cargo_config_contains_test_thread_defaults() {
        let _settings = opt_in();
        let (dir, repo, parent) = container("test-defaults");
        prepare(&repo, &parent).unwrap();
        let text = std::fs::read_to_string(parent.join(".cargo/config.toml")).unwrap();
        let config: toml::Value = toml::from_str(&text).unwrap();
        assert_eq!(config["env"]["RUST_TEST_THREADS"].as_str(), Some("4"));
        assert_eq!(config["env"]["NEXTEST_TEST_THREADS"].as_str(), Some("4"));
        assert_eq!(
            std::fs::read_to_string(parent.join(".cargo/alfonso-test-threads")).unwrap(),
            "4\n"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn non_rust_worker_publishes_test_threads_without_compiler_config() {
        let settings = opt_in();
        let (dir, repo, parent) = container("non-rust-test-defaults");
        std::fs::remove_file(repo.join("Cargo.toml")).unwrap();
        prepare(&repo, &parent).unwrap();
        assert_eq!(
            std::fs::read_to_string(parent.join(".cargo/alfonso-test-threads")).unwrap(),
            "4\n"
        );
        assert!(!parent.join(".cargo/config.toml").exists());
        drop(settings);
        let _disabled = crate::core_config::applied::fixtures::scoped_user(serde_json::json!({}));
        prepare(&repo, &parent).unwrap();
        assert!(!parent.join(".cargo/alfonso-test-threads").exists());
        assert!(!parent.join(".cargo/config.toml").exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn opting_out_refuses_unproven_budget_entries_before_editing_anything() {
        let (dir, repo, parent) = container("unproven");
        let cargo = parent.join(".cargo");
        let config_path = cargo.join("config.toml");
        let marker_path = cargo.join("alfonso-test-threads");
        {
            let _settings = opt_in();
            prepare(&repo, &parent).unwrap();
        }
        let _disabled = crate::core_config::applied::fixtures::scoped_user(serde_json::json!({}));
        let generated = std::fs::read_to_string(&config_path).unwrap();
        assert!(prepare_at_root(&repo, &parent, &dir.join("other")).is_err());
        assert_eq!(std::fs::read_to_string(&config_path).unwrap(), generated);
        assert_eq!(std::fs::read_to_string(&marker_path).unwrap(), "4\n");
        for (contents, marker) in [
            (generated.clone(), "04\n"),
            (
                generated.replace(
                    "RUST_TEST_THREADS = \"4\"",
                    "RUST_TEST_THREADS = { value = \"7\", force = true }",
                ),
                "4\n",
            ),
            (
                generated.replace(
                    &launcher_path()
                        .unwrap()
                        .to_string_lossy()
                        .replace('\\', "\\\\"),
                    "someone-elses-wrapper",
                ),
                "4\n",
            ),
        ] {
            std::fs::write(&config_path, &contents).unwrap();
            std::fs::write(&marker_path, marker).unwrap();
            assert!(prepare(&repo, &parent).is_err());
            assert_eq!(std::fs::read_to_string(&config_path).unwrap(), contents);
            assert_eq!(std::fs::read_to_string(&marker_path).unwrap(), marker);
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn opting_out_of_a_bound_container_requires_its_recorded_execution_binding() {
        use crate::projects_consumer::{ExecutionBinding, RootIncarnation};
        use crate::task_lifecycle::launch_admission::binding_container;
        use crate::worktree::{ensure_worktree_build_budget, TaskWorktree, WorktreesConfig};
        let (dir, repo, parent) = container("bound-budget");
        let binding = ExecutionBinding {
            project_id: "budget-test".into(),
            root: repo.to_str().unwrap().into(),
            incarnation: RootIncarnation {
                kind: "token".into(),
                value: "0".repeat(64),
            },
            registration_epoch: "budget-test".into(),
            common_dir: repo.join(".git").to_str().unwrap().into(),
        };
        let cfg = WorktreesConfig {
            root: Some(parent.parent().unwrap().to_str().unwrap().into()),
            ..Default::default()
        };
        let bound = binding_container(&cfg, &binding);
        std::fs::create_dir_all(&bound).unwrap();
        let checkout = bound.join("task");
        let status = prefrontal_process::Command::new("git")
            .current_dir(&repo)
            .args(["worktree", "move"])
            .arg(parent.join("task"))
            .arg(&checkout)
            .status()
            .unwrap();
        assert!(status.success());
        let mut wt = TaskWorktree::new(
            checkout.to_str().unwrap().into(),
            "task".into(),
            String::new(),
            repo.to_str().unwrap().into(),
            false,
            false,
            Vec::new(),
        );
        wt.execution_binding = Some(binding.clone());
        {
            let _settings = opt_in();
            ensure_worktree_build_budget(&wt, &cfg).unwrap();
        }
        let _disabled = crate::core_config::applied::fixtures::scoped_user(serde_json::json!({}));
        let marker = bound.join(".cargo/alfonso-test-threads");
        wt.execution_binding = None;
        assert!(ensure_worktree_build_budget(&wt, &cfg).is_err());
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), "4\n");
        wt.execution_binding = Some(binding);
        ensure_worktree_build_budget(&wt, &cfg).unwrap();
        assert!(!marker.exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn opting_out_does_not_follow_cargo_or_marker_symlinks() {
        let (dir, repo, parent) = container("budget-symlinks");
        let cargo = parent.join(".cargo");
        {
            let _settings = opt_in();
            prepare(&repo, &parent).unwrap();
        }
        let _disabled = crate::core_config::applied::fixtures::scoped_user(serde_json::json!({}));
        let alias = dir.join("root-alias");
        std::os::unix::fs::symlink(parent.parent().unwrap(), &alias).unwrap();
        assert!(prepare_at_root(&repo, &parent, &alias).is_err());
        let outside = dir.join("outside");
        std::fs::rename(&cargo, &outside).unwrap();
        let original = std::fs::read_to_string(outside.join("config.toml")).unwrap();
        std::os::unix::fs::symlink(&outside, &cargo).unwrap();
        assert!(prepare(&repo, &parent).is_err());
        assert_eq!(
            std::fs::read_to_string(outside.join("config.toml")).unwrap(),
            original
        );
        assert_eq!(
            std::fs::read_to_string(outside.join("alfonso-test-threads")).unwrap(),
            "4\n"
        );
        std::fs::remove_file(&cargo).unwrap();
        std::fs::create_dir(&cargo).unwrap();
        std::fs::write(cargo.join("config.toml"), &original).unwrap();
        let external_marker = outside.join("alfonso-test-threads");
        let link = cargo.join("alfonso-test-threads");
        std::os::unix::fs::symlink(&external_marker, &link).unwrap();
        assert!(prepare(&repo, &parent).is_err());
        assert_eq!(
            std::fs::read_to_string(cargo.join("config.toml")).unwrap(),
            original
        );
        assert_eq!(std::fs::read_link(link).unwrap(), external_marker);
        assert_eq!(std::fs::read_to_string(external_marker).unwrap(), "4\n");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A cargo started inside a worktree with none of the worker shell's environment,
    /// as a test, harness or build script that clears its environment would start it,
    /// still resolves the machine build-slot launcher. Cargo reads the container's
    /// `.cargo/config.toml` before the home configuration, so a home configuration
    /// naming a compile cache the sandbox blocks (sccache) is never the wrapper.
    #[test]
    fn cargo_with_a_cleared_environment_inside_a_worktree_resolves_the_build_slot_launcher() {
        let _settings = opt_in();
        let (dir, repo, parent) = container("cleared-env-wrapper");
        prepare(&repo, &parent).unwrap();
        let launcher = launcher_path().unwrap();
        let task = parent.join("task");
        // A home whose Cargo configuration names sccache, like a developer machine's.
        let home = dir.join("home");
        std::fs::create_dir_all(home.join(".cargo")).unwrap();
        std::fs::write(
            home.join(".cargo/config.toml"),
            "[build]\nrustc-wrapper = \"sccache\"\n",
        )
        .unwrap();
        let resolve = |home: Option<&Path>| {
            let mut command = std::process::Command::new(env!("CARGO"));
            command
                .current_dir(&task)
                .env_clear()
                // `cargo config` is unstable; this unlocks it on a stable toolchain and
                // is the only variable the cleared environment carries besides the home.
                .env("__CARGO_TEST_CHANNEL_OVERRIDE_DO_NOT_USE_THIS", "nightly")
                .args([
                    "-Zunstable-options",
                    "config",
                    "get",
                    "--format",
                    "json-value",
                    "build.rustc-wrapper",
                ]);
            if let Some(home) = home {
                command
                    .env("HOME", home)
                    .env("CARGO_HOME", home.join(".cargo"));
            }
            let output = command.output().expect("run cargo config get");
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            serde_json::from_slice::<String>(&output.stdout).unwrap_or_else(|error| {
                panic!("{error}: {}", String::from_utf8_lossy(&output.stdout))
            })
        };
        let expected = launcher.to_string_lossy();
        assert_eq!(resolve(None), expected, "fully cleared environment");
        assert_eq!(resolve(Some(&home)), expected, "home config names sccache");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn worker_test_threads_knob_updates_cargo_defaults_and_marker() {
        let (dir, repo, parent) = container("test-knob");
        prepare(&repo, &parent).unwrap();
        let settings = serde_json::json!({"workers":{"test_threads":1024}});
        let _settings = crate::core_config::applied::fixtures::scoped_user(settings.clone());
        apply_settings(&settings).unwrap();
        prepare(&repo, &parent).unwrap();
        let config: toml::Value =
            toml::from_str(&std::fs::read_to_string(parent.join(".cargo/config.toml")).unwrap())
                .unwrap();
        assert_eq!(config["env"]["RUST_TEST_THREADS"].as_str(), Some("256"));
        assert_eq!(config["env"]["NEXTEST_TEST_THREADS"].as_str(), Some("256"));
        assert!(config["build"].get("rustc-wrapper").is_none());
        assert!(!locations().unwrap().1.exists());
        assert_eq!(
            std::fs::read_to_string(parent.join(".cargo/alfonso-test-threads")).unwrap(),
            "256\n"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn generated_cargo_defaults_allow_explicit_env_and_project_overrides() {
        let _settings = opt_in();
        let (dir, repo, parent) = container("test-env-precedence");
        let target = prefrontal_test_support::ScratchDir::new("bbt");
        prepare(&repo, &parent).unwrap();
        let task = parent.join("task");
        std::fs::create_dir_all(task.join("src")).unwrap();
        std::fs::write(task.join("Cargo.toml"), "[package]\nname = \"worker-test-env-probe\"\nversion = \"0.0.0\"\nedition = \"2021\"\n[workspace]\n").unwrap();
        std::fs::write(task.join("src/lib.rs"), r#"
#[test]
fn generated_environment_reaches_test_process() {
    for name in ["RUST_TEST_THREADS", "NEXTEST_TEST_THREADS"] {
        assert_eq!(std::env::var(name).unwrap(), std::env::var("EXPECTED_THREADS").unwrap(), "{name}");
    }
}
"#).unwrap();
        let run = |nextest: bool, explicit: Option<&str>, expected: &str| {
            let mut command = std::process::Command::new("cargo");
            if nextest {
                command.args(["nextest", "run"]);
            } else {
                command.arg("test");
            }
            command
                .current_dir(&task)
                .args(["--offline", "--lib"])
                .env_remove("GIT_CONFIG_COUNT")
                .env_remove("GIT_CONFIG_KEY_0")
                .env_remove("GIT_CONFIG_VALUE_0")
                // The scratch workspace does not define the outer nextest profile.
                .env_remove("NEXTEST_PROFILE")
                // The summary assertion reads plain text even on a colored CI runner.
                .env("CARGO_TERM_COLOR", "never")
                .env("RUSTC_WRAPPER", "")
                .env("CARGO_BUILD_RUSTC_WRAPPER", "")
                .env("CARGO_TARGET_DIR", target.path())
                .env("EXPECTED_THREADS", expected);
            for name in ["RUST_TEST_THREADS", "NEXTEST_TEST_THREADS"] {
                command.env_remove(name);
                if let Some(value) = explicit {
                    command.env(name, value);
                }
            }
            let output = command.output().unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            let summary = if nextest {
                &output.stderr
            } else {
                &output.stdout
            };
            assert!(String::from_utf8_lossy(summary).contains("1 passed"));
        };
        run(false, None, "4");
        run(false, Some("2"), "2");
        // nextest 0.9.138 reads its scheduler cap from the caller environment,
        // not Cargo [env]. Model AFT reading the published decimal line here.
        let published =
            std::fs::read_to_string(parent.join(".cargo/alfonso-test-threads")).unwrap();
        run(true, Some(published.trim()), "4");
        std::fs::create_dir_all(task.join(".cargo")).unwrap();
        std::fs::write(
            task.join(".cargo/config.toml"),
            "[env]\nRUST_TEST_THREADS = \"3\"\nNEXTEST_TEST_THREADS = \"3\"\n",
        )
        .unwrap();
        run(false, None, "3");
        run(false, Some("2"), "2");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn all_worktree_launchers_share_configured_pool_and_preserve_locks() {
        let dir = prefrontal_test_support::scratch_root()
            .join(format!("build-install-{}", std::process::id()));
        let pool = dir.join("pool");
        let first = install_at(&pool, 3).unwrap();
        let modified = std::fs::metadata(&first).unwrap().modified().unwrap();
        for _substrate in ["opencode", "pi", "broca"] {
            let binary = install_at(&pool, 3).unwrap();
            assert_eq!(binary, first);
            assert_eq!(
                std::fs::metadata(&binary).unwrap().modified().unwrap(),
                modified
            );
            assert_eq!(
                std::fs::read_to_string(binary.with_extension("root")).unwrap(),
                pool.to_string_lossy()
            );
            assert_eq!(
                std::fs::read_to_string(binary.with_extension("cache")).unwrap(),
                expected_cache(&pool)
            );
        }
        std::fs::write(pool.join("0.lock"), "held inode").unwrap();
        set_limit(&pool, 3).unwrap();
        assert_eq!(
            std::fs::read_to_string(pool.join("0.lock")).unwrap(),
            "held inode"
        );
        // Every slot and the wait queue exist before any launcher runs, because a
        // sandboxed launcher cannot create them.
        for name in ["0.lock", "1.lock", "2.lock", "queue.lock"] {
            assert!(pool.join(name).is_file(), "{name} was not created");
        }
        assert!(!pool.join("3.lock").exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Make `path` and the files in it read-only, or writable again, keeping each
    /// owner execute bit as it was.
    #[cfg(unix)]
    fn set_tree_mode(path: &Path, writable: bool) {
        use std::os::unix::fs::PermissionsExt;
        let mode = |current: u32| {
            let execute = current & 0o100;
            if writable {
                0o600 | execute
            } else {
                0o400 | execute
            }
        };
        let directory = std::fs::metadata(path).unwrap().permissions().mode();
        if writable {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode(directory)))
                .unwrap();
        }
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap().path();
            let current = std::fs::metadata(&entry).unwrap().permissions().mode();
            std::fs::set_permissions(&entry, std::fs::Permissions::from_mode(mode(current)))
                .unwrap();
        }
        if !writable {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode(directory)))
                .unwrap();
        }
    }

    #[cfg(unix)]
    fn slot_is_free(pool: &Path) -> bool {
        use std::os::fd::AsRawFd;
        let slot = std::fs::File::open(pool.join("0.lock")).unwrap();
        unsafe { libc::flock(slot.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) == 0 }
    }

    #[cfg(unix)] // The fixture restricts the launcher using Unix owner mode bits.
    #[test]
    fn worker_that_may_only_read_the_pool_takes_and_releases_a_slot() {
        // AFT's macOS sandbox lets worker shells read and execute the pool but not write
        // to it. File modes model that here, and run on Linux as well.
        let dir = scratch("read-only-pool");
        let pool = dir.join("pool");
        let out = dir.join("out");
        std::fs::create_dir(&out).unwrap();
        let binary = install_at(&pool, 1).unwrap();
        set_tree_mode(&pool, false);
        if std::fs::write(pool.join("probe"), "").is_ok() {
            // Root ignores file modes, so nothing here would be read-only.
            set_tree_mode(&pool, true);
            eprintln!("skipped: file modes do not restrict this user");
            std::fs::remove_dir_all(dir).unwrap();
            return;
        }
        let listing = |pool: &Path| {
            let mut names: Vec<_> = std::fs::read_dir(pool)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            names.sort();
            names
        };
        let before = listing(&pool);
        let (started, release) = (out.join("started"), out.join("release"));
        // The fake compiler reports that it runs, then waits for the test to let it finish.
        let mut compile = std::process::Command::new(&binary)
            .args([
                "/bin/sh",
                "-c",
                r#": > "$1"; while [ ! -e "$2" ]; do sleep 0.01; done"#,
                "--emit=link",
            ])
            .arg(&started)
            .arg(&release)
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !started.exists() {
            if let Some(status) = compile.try_wait().unwrap() {
                let mut stderr = String::new();
                std::io::Read::read_to_string(&mut compile.stderr.take().unwrap(), &mut stderr)
                    .unwrap();
                set_tree_mode(&pool, true);
                panic!("launcher exited {status} without compiling: {stderr}");
            }
            assert!(
                std::time::Instant::now() < deadline,
                "compiler never started"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let held = !slot_is_free(&pool);
        std::fs::write(&release, "").unwrap();
        let status = compile.wait().unwrap();
        let released = slot_is_free(&pool);
        let after = listing(&pool);
        set_tree_mode(&pool, true);
        assert!(held, "the running compile did not hold the only slot");
        assert!(status.success(), "{status}");
        assert!(released, "the slot stayed held after the compile exited");
        assert_eq!(before, after, "the launcher wrote into the pool");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)] // This models a legacy Unix launcher using flock and /bin/sh as its compiler.
    #[test]
    fn launcher_from_an_older_core_queues_in_the_current_pool() {
        let dir = scratch("legacy-launcher");
        let legacy = dir.join("legacy");
        let pool = dir.join("pool");
        let old = install_at(&legacy, 1).unwrap();
        install_at(&pool, 1).unwrap();
        retarget_legacy_launcher(&legacy, &pool).unwrap();
        assert_eq!(
            std::fs::read_to_string(old.with_extension("root")).unwrap(),
            pool.to_string_lossy()
        );
        // With the current pool's only slot held, the old launcher must wait for it.
        use std::os::fd::AsRawFd;
        let slot = std::fs::File::open(pool.join("0.lock")).unwrap();
        assert_eq!(
            unsafe { libc::flock(slot.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
            0
        );
        let stderr = dir.join("old.stderr");
        let mut compile = std::process::Command::new(&old)
            .args(["/bin/sh", "-c", "exit 0", "--emit=link"])
            .env("PREFRONTAL_BUILD_SLOT_NOTICE_AFTER_MS", "20")
            .env("PREFRONTAL_BUILD_SLOT_NOTICE_EVERY_MS", "60000")
            .stderr(std::fs::File::create(&stderr).unwrap())
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !std::fs::read_to_string(&stderr)
            .unwrap()
            .contains("waiting for a compile slot")
        {
            assert!(
                compile.try_wait().unwrap().is_none(),
                "the old launcher compiled while the current pool was full"
            );
            assert!(std::time::Instant::now() < deadline, "no wait notice");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        drop(slot);
        assert!(compile.wait().unwrap().success());
        // Without a launcher at the old location, retargeting creates nothing there.
        let absent = dir.join("absent");
        retarget_legacy_launcher(&absent, &pool).unwrap();
        assert!(!absent.exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    fn scratch(name: &str) -> PathBuf {
        let dir = prefrontal_test_support::scratch_root()
            .join(format!("build-cache-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("cargo-home")).unwrap();
        dir
    }

    fn expected_cache(_root: &Path) -> String {
        #[cfg(unix)]
        return direct_wrapper_path(_root).to_string_lossy().into_owned();
        #[cfg(windows)]
        return String::new();
    }

    #[cfg(unix)] // A Unix direct compiler script must retain its executable mode.
    #[test]
    fn install_points_the_launcher_at_the_direct_compiler() {
        use std::os::unix::fs::PermissionsExt;
        let binary = install(6).unwrap();
        let direct = binary.parent().unwrap().join("rustc-lowprio-direct");
        assert_eq!(
            std::fs::read_to_string(binary.with_extension("cache")).unwrap(),
            direct.to_string_lossy()
        );
        assert_eq!(std::fs::read(&direct).unwrap(), DIRECT_WRAPPER);
        assert_ne!(
            std::fs::metadata(&direct).unwrap().permissions().mode() & 0o111,
            0
        );
    }

    #[cfg(unix)] // Compares exact Unix modes on the wrapper and its sidecar.
    #[test]
    fn reinstalling_unchanged_wrappers_keeps_them_executable() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("reinstall-mode");
        let pool = dir.join("pool");
        let binary = install_at(&pool, 2).unwrap();
        // The second install finds every file unchanged. It must not reset the
        // wrappers to 0600: a non-executable direct wrapper fails every worker
        // compile with EACCES.
        install_at(&pool, 2).unwrap();
        for path in [binary.clone(), pool.join(DIRECT_BINARY)] {
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o700, "{} lost its mode", path.display());
        }
        let mode = std::fs::metadata(binary.with_extension("cache"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)] // The Windows supervisor runs rustc directly and has no Unix wrapper script.
    #[test]
    fn cache_setting_always_names_core_owned_direct_wrapper() {
        let dir = scratch("direct-choice");
        let pool = dir.join("pool");
        // Rewrite an older `.cache` setting that names a cache tool to the direct
        // wrapper, without replacing the launcher binary or touching user Cargo settings.
        let binary = install_at(&pool, 2).unwrap();
        let modified = std::fs::metadata(&binary).unwrap().modified().unwrap();
        std::fs::write(binary.with_extension("cache"), "/old/sccache").unwrap();
        std::fs::write(pool.join(DIRECT_BINARY), "hand-written stale wrapper").unwrap();
        assert_eq!(install_at(&pool, 2).unwrap(), binary);
        assert_eq!(
            std::fs::read_to_string(binary.with_extension("cache")).unwrap(),
            pool.join("rustc-lowprio-direct").to_string_lossy()
        );
        assert_eq!(
            std::fs::read(pool.join(DIRECT_BINARY)).unwrap(),
            DIRECT_WRAPPER
        );
        assert_eq!(
            std::fs::metadata(binary).unwrap().modified().unwrap(),
            modified
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn repeated_install_skips_work_until_settings_or_published_files_change() {
        let work = || INSTALL_WORK.with(|work| work.replace(0));
        let binary = install(6).unwrap();
        work();
        assert_eq!(install(6).unwrap(), binary);
        assert_eq!(work(), 0, "an unchanged install must not be redone");

        // Reapply a changed budget before checking the published file stamps.
        let (_, root) = locations().unwrap();
        assert_eq!(install(7).unwrap(), binary);
        assert_eq!(work(), 1, "a changed applied limit must converge again");
        assert_eq!(install(7).unwrap(), binary);
        assert_eq!(work(), 0);

        // So does a published file changed behind this process's back, and the
        // install repairs it.
        std::fs::write(binary.with_extension("cache"), "/old/sccache").unwrap();
        assert_eq!(install(7).unwrap(), binary);
        assert_eq!(work(), 1, "a changed launcher setting must be repaired");
        assert_eq!(
            std::fs::read_to_string(binary.with_extension("cache")).unwrap(),
            expected_cache(&root)
        );
    }

    #[cfg(unix)] // Checks the Unix wrapper's DYLD_LIBRARY_PATH repair.
    #[test]
    fn direct_launcher_repairs_dyld_path_and_preserves_compiler_arguments() {
        let dir = scratch("dyld");
        let sysroot = dir.join("fake toolchain");
        std::fs::create_dir_all(sysroot.join("lib")).unwrap();
        let source = dir.join("fake_rustc.rs");
        // macOS strips DYLD_* when it runs a system-protected interpreter such as
        // /bin/sh, so a shell fake cannot see rustc's environment; a native fake can.
        std::fs::write(
            &source,
            r#"
fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args == ["--print", "sysroot"] {
        println!("{}", std::env::var("FAKE_SYSROOT").unwrap());
    } else {
        println!("{}", std::env::var("DYLD_FALLBACK_LIBRARY_PATH").unwrap());
        println!("{}", args.join("|"));
    }
}
"#,
        )
        .unwrap();
        let compiler = dir.join("fake-rustc");
        assert!(std::process::Command::new("rustc")
            .current_dir(&dir)
            .arg(&source)
            .arg("-o")
            .arg(&compiler)
            .status()
            .unwrap()
            .success());
        let binary = install_at(&dir.join("pool"), 1).unwrap();
        let output = std::process::Command::new(binary)
            .current_dir(&dir)
            .arg(&compiler)
            .args(["--emit=link", "argument with spaces"])
            .env("FAKE_SYSROOT", &sysroot)
            .env_remove("DYLD_FALLBACK_LIBRARY_PATH")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            String::from_utf8(output.stdout).unwrap(),
            format!(
                "{}\n--emit=link|argument with spaces\n",
                sysroot.join("lib").display()
            )
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
}
