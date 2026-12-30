//! Keep the newest finished Cargo profile without compiling anything for the pool.
use super::{
    HydrationStrategy, TaskWorktree, WorktreeCachePurgeResult, WorktreesConfig,
    PREFRONTAL_MODULE_ID,
};
use crate::remote_exec_policy::RemoteExecPolicy;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

#[path = "worktree_rust_seed_eviction.rs"]
mod eviction;
pub use eviction::sweep;

pub(super) fn remote_builds_enabled(policy: Option<RemoteExecPolicy>) -> bool {
    policy.is_some_and(|policy| policy.is_enabled())
}

pub fn enabled(repo_root: &str, config: &WorktreesConfig, store: &AlfonsoCoreStore) -> bool {
    // A seed is only ever cloned, and there are no copy-on-write clones on Windows.
    !cfg!(windows)
        && config.hydrate_enabled_for(repo_root)
        && config.hydrate_strategy != HydrationStrategy::None
        && !remote_builds_enabled(crate::remote_workspaces::policy_for_repository(
            store, repo_root,
        ))
}

/// Keep the newest finished Rust target for copy-on-write reuse only if future worktrees can use it.
pub fn purge_task_build_output(
    worktree: &TaskWorktree,
    task_id: &str,
    finished_at: i64,
    cache_directories: &[(String, PathBuf)],
    seedable: bool,
) -> WorktreeCachePurgeResult {
    purge(
        worktree,
        task_id,
        finished_at,
        cache_directories,
        seedable,
        false,
    )
}

pub fn purge_with_package_sets(
    worktree: &TaskWorktree,
    task_id: &str,
    finished_at: i64,
    cache_directories: &[(String, PathBuf)],
    seedable: bool,
    config: &WorktreesConfig,
) -> WorktreeCachePurgeResult {
    purge(
        worktree,
        task_id,
        finished_at,
        cache_directories,
        seedable,
        super::package_sets::enabled(&worktree.repo_root, config),
    )
}

fn purge(
    worktree: &TaskWorktree,
    task_id: &str,
    finished_at: i64,
    cache_directories: &[(String, PathBuf)],
    seedable: bool,
    keep_packages: bool,
) -> WorktreeCachePurgeResult {
    if !seedable {
        remove_disabled_seed(worktree);
    }
    let mut result = WorktreeCachePurgeResult::default();
    let parked = if keep_packages {
        super::cache_purge::park_selected(worktree, cache_directories)
    } else {
        Vec::new()
    };
    let build_dir = super::configured_local_build_directory(Path::new(&worktree.path))
        .unwrap_or_else(|| "target".into());
    for (name, path) in cache_directories {
        if parked.iter().any(|entry| entry == Path::new(name)) {
            result.deletions.push((name.clone(), 0));
            continue;
        }
        if Path::new(&worktree.path).join("Cargo.toml").is_file()
            && name == &build_dir
            && std::fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir())
        {
            match promote(worktree, task_id, finished_at, name, path, seedable) {
                Promotion::Promoted(notice) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: {notice}");
                    result.seed_notices.push(notice);
                    result.deletions.push((name.clone(), 0));
                    continue;
                }
                Promotion::Keep(notice) => {
                    crate::worktree::cache_diagnostics::record(
                        task_id,
                        path,
                        "promotion",
                        "activity_or_lock",
                        &notice,
                    );
                    result.seed_notices.push(notice);
                    result.retry = true;
                    continue;
                }
                Promotion::Unavailable(notice) => {
                    crate::worktree::cache_diagnostics::record(
                        task_id,
                        path,
                        "promotion",
                        "seed_unavailable",
                        &notice,
                    );
                    result.seed_notices.push(notice);
                }
                Promotion::Delete => {}
            }
        }
        let removed = super::purge_terminal_worktree_caches(&[(name.clone(), path.clone())]);
        result.bytes_reclaimed = result
            .bytes_reclaimed
            .saturating_add(removed.bytes_reclaimed);
        result.deletions.extend(removed.deletions);
        result.errors.extend(removed.errors);
        result.retry |= removed.retry;
    }
    result
}

/// File names of the `<key>.incoming-N` and `<key>.retired-N` folders that a
/// promotion in this process is still using: the folder it is filling with a
/// finished worker's target, and the old seed its retire thread is deleting.
/// The janitor's sweep removes every other folder of those names, because only
/// an interrupted promotion leaves one behind. Names are unique within a
/// process (`next_hydrate_nonce`), so matching on the name alone can only make
/// the sweep skip a folder, never take one this process is using.
fn promotions_in_flight() -> &'static Mutex<HashSet<OsString>> {
    static IN_FLIGHT: OnceLock<Mutex<HashSet<OsString>>> = OnceLock::new();
    IN_FLIGHT.get_or_init(Default::default)
}

/// Whether a promotion in this process is still using the folder of this name.
pub(super) fn promotion_in_flight(name: &OsStr) -> bool {
    promotions_in_flight()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains(name)
}

/// Marks one promotion folder as in use from before it exists until this value
/// is dropped, which happens only after the folder has been renamed into place
/// or deleted.
struct InFlight(OsString);

impl InFlight {
    fn claim(path: &Path) -> Self {
        let name = path.file_name().unwrap_or_default().to_owned();
        promotions_in_flight()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(name.clone());
        Self(name)
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        promotions_in_flight()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.0);
    }
}

/// Test hooks keyed by a seed directory: one runs while a promotion has staged
/// its `incoming` folder, the other holds the retire thread before it deletes
/// the old seed. They let a test run a sweep while a real promotion is in flight.
#[cfg(test)]
pub(super) mod promotion_hooks {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{mpsc, Mutex};

    type Staged = Box<dyn FnOnce() + Send>;
    static STAGED: Mutex<Option<HashMap<PathBuf, Staged>>> = Mutex::new(None);
    static RETIRE_GATES: Mutex<Option<HashMap<PathBuf, mpsc::Receiver<()>>>> = Mutex::new(None);

    #[cfg(unix)]
    pub fn on_staged(seeds: &Path, hook: impl FnOnce() + Send + 'static) {
        STAGED
            .lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .insert(seeds.to_path_buf(), Box::new(hook));
    }

    /// The retire thread for `seeds` waits until the returned sender sends or drops.
    #[cfg(unix)]
    pub fn gate_retire(seeds: &Path) -> mpsc::Sender<()> {
        let (sender, receiver) = mpsc::channel();
        RETIRE_GATES
            .lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .insert(seeds.to_path_buf(), receiver);
        sender
    }

    pub(super) fn staged(seeds: &Path) {
        let hook = STAGED
            .lock()
            .unwrap()
            .as_mut()
            .and_then(|hooks| hooks.remove(seeds));
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(super) fn retire_gate(seeds: &Path) -> Option<mpsc::Receiver<()>> {
        RETIRE_GATES
            .lock()
            .unwrap()
            .as_mut()
            .and_then(|gates| gates.remove(seeds))
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SeedReceipt {
    pub source_task: String,
    pub base_commit: String,
    pub lock_digest: Option<String>,
    pub finished_at: i64,
    pub source_path: String,
}

pub(super) fn lock_digest(checkout: &Path) -> Option<String> {
    std::fs::read(checkout.join("Cargo.lock"))
        .ok()
        .map(|bytes| super::hex_digest(&super::sha256(&bytes)))
}

pub(super) fn primary_checkout(repo: &str) -> Result<PathBuf, String> {
    super::git(repo, &["worktree", "list", "--porcelain"])?
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("worktree "))
        .map(PathBuf::from)
        .ok_or_else(|| "primary checkout is unavailable".into())
}

pub(super) struct SeedStore {
    root: PathBuf,
    _lock: std::fs::File,
}

impl SeedStore {
    pub fn lock(primary: &Path, worktree: &Path) -> Result<Self, String> {
        let directory = Self::directory(worktree)?;
        crate::private_state::create_private_dir(&directory).map_err(|error| error.to_string())?;
        Self::lock_key(&directory, &Self::key(primary))
    }

    fn directory(worktree: &Path) -> Result<PathBuf, String> {
        Ok(checkout_container(worktree)?.join(".rust-build-seeds"))
    }

    fn key(primary: &Path) -> String {
        // Git spells macOS scratch paths through /private; callers may use
        // /var or /tmp. Both must contend on the same repository seed lock.
        let primary = primary
            .canonicalize()
            .unwrap_or_else(|_| primary.to_path_buf());
        super::sha256_hex16(&primary.to_string_lossy())
    }

    fn lock_key(directory: &Path, key: &str) -> Result<Self, String> {
        let path = directory.join(format!("{key}.lock"));
        let mut options = std::fs::OpenOptions::new();
        options.read(true).write(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC);
        }
        let lock = options.open(path).map_err(|error| error.to_string())?;
        lock.try_lock()
            .map_err(|_| "repository seed is busy (clone or promotion in progress)".to_string())?;
        let root = directory.join(key);
        if std::fs::symlink_metadata(&root)
            .is_ok_and(|meta| !meta.is_dir() || meta.file_type().is_symlink())
        {
            return Err("repository seed is not a real core-owned directory".into());
        }
        Ok(Self { root, _lock: lock })
    }

    pub fn target(&self) -> PathBuf {
        self.root.join("target")
    }

    pub fn receipt(&self) -> Result<Option<SeedReceipt>, String> {
        Self::read_receipt(&self.root)
    }

    fn read_receipt(root: &Path) -> Result<Option<SeedReceipt>, String> {
        match std::fs::read(root.join("receipt.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|error| format!("invalid repository seed receipt: {error}")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.to_string()),
        }
    }

    pub fn record_use(&self) {
        let _ = write_last_use(&self.root);
    }
}

pub(super) fn checkout_container(worktree: &Path) -> Result<&Path, String> {
    let parent = worktree.parent().ok_or("worktree has no container")?;
    // The default layout groups tasks by base SHA inside a repository hash.
    // Pool checkouts and older custom layouts sit directly in the container.
    if parent
        .file_name()
        .and_then(OsStr::to_str)
        .is_some_and(|name| {
            matches!(name.len(), 40 | 64) && name.bytes().all(|byte| byte.is_ascii_hexdigit())
        })
    {
        parent
            .parent()
            .ok_or_else(|| "worktree has no repository container".into())
    } else {
        Ok(parent)
    }
}

pub fn remove_disabled_seed(worktree: &TaskWorktree) {
    let checkout = Path::new(&worktree.path);
    let Ok(directory) = SeedStore::directory(checkout) else {
        return;
    };
    if !std::fs::symlink_metadata(&directory).is_ok_and(|meta| meta.is_dir()) {
        return;
    }
    // A previous removal can leave just the lock files. Don't spawn Git in that case.
    if !std::fs::read_dir(&directory).is_ok_and(|mut entries| {
        entries
            .any(|entry| entry.is_ok_and(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir())))
    }) {
        return;
    }
    let Ok(primary) = primary_checkout(&worktree.repo_root) else {
        return;
    };
    let key = SeedStore::key(&primary);
    if !std::fs::symlink_metadata(directory.join(&key)).is_ok_and(|meta| meta.is_dir()) {
        return;
    }
    let Ok(seed) = SeedStore::lock(&primary, checkout) else {
        return;
    };
    let size = super::directory_reclaimable_bytes(&seed.root)
        .map_or_else(|_| "unknown".to_string(), |bytes| bytes.to_string());
    match std::fs::remove_dir_all(&seed.root) {
        Ok(()) => eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: Rust build seed: removed (seeding disabled) path={} reclaimable_bytes={size}", seed.root.display()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not remove disabled Rust build seed path={}: {error}", seed.root.display()),
    }
}

fn write_last_use(root: &Path) -> std::io::Result<()> {
    crate::private_state::write_private_atomic(
        &root.join(".last-used"),
        crate::clock::now_ms().to_string().as_bytes(),
    )
}

pub(super) enum Promotion {
    Promoted(String),
    Delete,
    Unavailable(String),
    Keep(String),
}

enum PromotionError {
    Unsafe(String),
    Unavailable(String),
}

impl From<String> for PromotionError {
    fn from(reason: String) -> Self {
        Self::Unavailable(reason)
    }
}

/// The caller must first claim the finished task and preserve its declared
/// artifacts. If Cargo activity cannot be ruled out, keep the worker's target
/// so a subsequent terminal build-output purge can retry safely.
pub(super) fn promote(
    worktree: &super::TaskWorktree,
    task: &str,
    finished_at: i64,
    relative: &str,
    target: &Path,
    seedable: bool,
) -> Promotion {
    match promote_inner(worktree, task, finished_at, relative, target, seedable) {
        Ok(Some(notice)) => Promotion::Promoted(notice),
        Ok(None) => Promotion::Delete,
        Err(PromotionError::Unsafe(reason)) => {
            Promotion::Keep(format!("Rust build seed: promotion deferred: {reason}"))
        }
        Err(PromotionError::Unavailable(reason)) => Promotion::Unavailable(format!(
            "Rust build seed: promotion unavailable; disposing inactive output: {reason}"
        )),
    }
}

fn promote_inner(
    worktree: &super::TaskWorktree,
    task: &str,
    finished_at: i64,
    relative: &str,
    target: &Path,
    seedable: bool,
) -> Result<Option<String>, PromotionError> {
    let deadline = Instant::now() + Duration::from_secs(10);
    if target != Path::new(&worktree.path).join(relative)
        || !super::terminal_worktree_cache_directories(worktree)
            .iter()
            .any(|(name, path)| name == relative && path == target)
    {
        return Err(PromotionError::Unsafe(
            "promotion target is not worktree-owned disposable output".into(),
        ));
    }
    // Activity and Cargo locks, not availability of an optional seed store,
    // decide whether terminal output can be disposed of safely.
    let mut guarded_profiles = vec![];
    if super::rust_hydration::reusable_profile(&target.join("debug")) {
        guarded_profiles.push(target.join("debug"));
    }
    for entry in
        std::fs::read_dir(target).map_err(|error| PromotionError::Unsafe(error.to_string()))?
    {
        let entry = entry.map_err(|error| PromotionError::Unsafe(error.to_string()))?;
        if entry.file_type().is_ok_and(|kind| kind.is_dir())
            && super::rust_hydration::reusable_profile(&entry.path().join("debug"))
        {
            guarded_profiles.push(entry.path().join("debug"));
        }
    }
    let snapshot = super::rust_hydration::profile_snapshot(&guarded_profiles, deadline)
        .map_err(PromotionError::Unsafe)?;
    let _locks =
        super::rust_hydration::cargo_read_locks(snapshot.keys()).map_err(PromotionError::Unsafe)?;
    if !seedable {
        return Ok(None);
    }
    let profiles = super::rust_hydration::profile_directories(target)?;
    if profiles.is_empty() {
        return Ok(None);
    }
    let primary = primary_checkout(&worktree.repo_root)?;
    let store = SeedStore::lock(&primary, Path::new(&worktree.path)).map_err(|reason| {
        if reason == "repository seed is busy (clone or promotion in progress)" {
            PromotionError::Unsafe(reason)
        } else {
            PromotionError::Unavailable(reason)
        }
    })?;
    if store
        .receipt()?
        .is_some_and(|current| current.finished_at >= finished_at)
    {
        return Ok(None);
    }
    if snapshot
        != super::rust_hydration::profile_snapshot(&guarded_profiles, deadline)
            .map_err(PromotionError::Unsafe)?
    {
        return Err(PromotionError::Unsafe(
            "worker output changed before promotion".into(),
        ));
    }
    let receipt = SeedReceipt {
        source_task: task.into(),
        base_commit: worktree.base_sha.clone(),
        lock_digest: lock_digest(Path::new(&worktree.path)),
        finished_at,
        source_path: target.to_string_lossy().into_owned(),
    };
    let incoming = store
        .root
        .with_extension(format!("incoming-{}", super::next_hydrate_nonce()));
    let retired = store
        .root
        .with_extension(format!("retired-{}", super::next_hydrate_nonce()));
    // Claimed before either folder exists. The seed sweep removes promotion
    // folders that nothing claims, so a claim is dropped only once its folder
    // has been renamed into place or deleted (or, on an error below, has become
    // a leftover the sweep should collect).
    let incoming_claim = InFlight::claim(&incoming);
    let retired_claim = InFlight::claim(&retired);
    std::fs::create_dir(&incoming).map_err(|error| error.to_string())?;
    let moved = incoming.join("target");
    let publish = (|| {
        std::fs::write(
            incoming.join("receipt.json"),
            serde_json::to_vec(&receipt).map_err(|error| error.to_string())?,
        )
        .map_err(|error| error.to_string())?;
        // Rename, not a copy or a compile: source artifacts become core-owned.
        std::fs::rename(target, &moved).map_err(|error| error.to_string())?;
        retain_profiles(
            &moved,
            &profiles
                .iter()
                .map(|profile| profile.strip_prefix(target).unwrap().to_path_buf())
                .collect::<Vec<_>>(),
        )?;
        super::rust_hydration::prune_and_count(&moved, deadline, &mut 0, &mut 0)?;
        // Pruning changes parent directory mtimes without changing Cargo data.
        // Restore the original mtimes so seed_snapshot's recent-write guard
        // still recognizes this finished profile as inactive and cloneable.
        for (path, (_, modified, _)) in &snapshot {
            let destination = moved.join(
                path.strip_prefix(target)
                    .map_err(|error| error.to_string())?,
            );
            if std::fs::symlink_metadata(&destination).is_ok_and(|meta| meta.is_dir()) {
                std::fs::File::open(destination)
                    .and_then(|file| {
                        file.set_times(std::fs::FileTimes::new().set_modified(*modified))
                    })
                    .map_err(|error| error.to_string())?;
            }
        }
        #[cfg(test)]
        if let Some(seeds) = store.root.parent() {
            promotion_hooks::staged(seeds);
        }
        if store.root.exists() {
            std::fs::rename(&store.root, &retired).map_err(|error| error.to_string())?;
        }
        if let Err(error) = std::fs::rename(&incoming, &store.root) {
            let _ = std::fs::rename(&retired, &store.root);
            return Err(error.to_string());
        }
        Ok(())
    })();
    if let Err(error) = publish {
        if moved.exists() {
            let _ = std::fs::rename(&moved, target);
        }
        let _ = std::fs::remove_dir_all(&incoming);
        return Err(PromotionError::Unavailable(error));
    }
    store.record_use();
    // `incoming` is now the seed itself.
    drop(incoming_claim);
    #[cfg(test)]
    let gate = store.root.parent().and_then(promotion_hooks::retire_gate);
    // Deleting the old seed removes only core-owned directory entries. CoW
    // clones in live workers and the primary checkout keep their own blocks.
    // The claim moves into the thread and is released only after the deletion
    // ends. If the process stops first, or the thread cannot start, the folder
    // is left unclaimed and the janitor's sweep removes it.
    let _ = std::thread::Builder::new()
        .name("cargo-seed-retire".into())
        .spawn(move || {
            let _retired_claim = retired_claim;
            #[cfg(test)]
            if let Some(gate) = gate {
                let _ = gate.recv();
            }
            let _ = std::fs::remove_dir_all(retired);
        });
    Ok(Some(format!("Rust build seed: promoted task {task} target {relative} to {}; base {}; lock {}; finished_at={finished_at}", store.target().display(), receipt.base_commit, receipt.lock_digest.as_deref().unwrap_or("absent"))))
}

fn retain_profiles(target: &Path, profiles: &[PathBuf]) -> Result<(), String> {
    for entry in std::fs::read_dir(target).map_err(|error| error.to_string())? {
        let entry = entry.map_err(|error| error.to_string())?;
        let relative = PathBuf::from(entry.file_name());
        if profiles.iter().any(|profile| profile == &relative) {
            continue;
        }
        if profiles
            .iter()
            .any(|profile| profile.starts_with(&relative))
        {
            for child in std::fs::read_dir(entry.path()).map_err(|error| error.to_string())? {
                let child = child.map_err(|error| error.to_string())?;
                if !profiles.contains(&relative.join(child.file_name())) {
                    remove(&child.path())?;
                }
            }
        } else {
            remove(&entry.path())?;
        }
    }
    Ok(())
}

fn remove(path: &Path) -> Result<(), String> {
    if std::fs::symlink_metadata(path)
        .map_err(|error| error.to_string())?
        .is_dir()
    {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    }
    .map_err(|error| error.to_string())
}
