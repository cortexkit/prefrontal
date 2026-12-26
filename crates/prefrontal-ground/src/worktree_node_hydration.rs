//! Package-manager-owned dependency trees: clone a proven install or install
//! from the lockfile. Never merge or copy package files individually.
use super::worktree_include::{copy_before_dependencies_recorded, BeforeDependencies};
use super::{prepare::InputRoot, HydrationRemovalHook, TaskWorktree, WorktreesConfig};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io::{self, Read};
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

const RECEIPT: &str = "alfonso-node-install.json";
const SOURCES: &str = "alfonso-node-install-sources.json";
const MAX_STATE_BYTES: u64 = 64 * 1024;
static SOURCES_LOCK: Mutex<()> = Mutex::new(());

const LOCKFILES: &[&str] = &[
    "bun.lock",
    "bun.lockb",
    "pnpm-lock.yaml",
    "yarn.lock",
    "package-lock.json",
    "npm-shrinkwrap.json",
];
const MISSING_INPUTS_NOTICE: &str = "node_modules not hydrated: no package.json/lockfile in ";

pub(super) fn missing_inputs_notice(root: &Path) -> Option<String> {
    (!root.join("package.json").is_file()
        || !LOCKFILES.iter().any(|lock| root.join(lock).is_file()))
    .then(|| format!("{MISSING_INPUTS_NOTICE}{}", root.display()))
}

pub(super) fn is_missing_inputs_notice(notice: &str) -> bool {
    notice.starts_with(MISSING_INPUTS_NOTICE)
}

// Each fixture's tool is keyed by its checkout, so spawn_blocking can resolve
// it without changing process-wide PATH or racing other tests' package tools.
#[cfg(any(test, feature = "test-support"))]
static TEST_TOOLS: Mutex<std::collections::BTreeMap<PathBuf, PathBuf>> =
    Mutex::new(std::collections::BTreeMap::new());

#[cfg(any(test, feature = "test-support"))]
pub(super) struct TestToolGuard {
    root: PathBuf,
    previous: Option<PathBuf>,
}

#[cfg(any(test, feature = "test-support"))]
impl Drop for TestToolGuard {
    fn drop(&mut self) {
        let mut tools = TEST_TOOLS.lock().unwrap();
        if let Some(previous) = self.previous.take() {
            tools.insert(self.root.clone(), previous);
        } else {
            tools.remove(&self.root);
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn test_tool(root: &Path, tool: &Path) -> TestToolGuard {
    let root = root.canonicalize().unwrap();
    let previous = TEST_TOOLS
        .lock()
        .unwrap()
        .insert(root.clone(), tool.to_path_buf());
    TestToolGuard { root, previous }
}

#[cfg(any(test, feature = "test-support"))]
thread_local! { static CLONE_SOURCES: std::cell::RefCell<Option<Vec<PathBuf>>> = const { std::cell::RefCell::new(None) }; }

#[cfg(any(test, feature = "test-support"))]
thread_local! { static TEST_CLONE: std::cell::Cell<Option<fn(&Path, &Path) -> Result<bool, String>>> = const { std::cell::Cell::new(None) }; }

/// What the task ledger says about the task that owns a registered source
/// checkout. Only a checkout whose owning tasks have all reached a terminal
/// state may lend its dependency tree: a pending, running or revived worker can
/// change `node_modules` (or be mid-install) while it is being cloned, and the
/// clone would then record a receipt for whatever partial store it copied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SourceTaskState {
    Terminal {
        task_id: String,
    },
    Active {
        task_id: String,
        state: String,
    },
    /// No task row owns the path, or the ledger could not be read.
    Unknown,
}

/// Answers [`SourceTaskState`] for each path, in order.
pub type SourceStateLookup = dyn Fn(&[PathBuf]) -> Vec<SourceTaskState> + Send + Sync;

static SOURCE_STATES: std::sync::RwLock<Option<std::sync::Arc<SourceStateLookup>>> =
    std::sync::RwLock::new(None);

#[cfg(any(test, feature = "test-support"))]
thread_local! { static TEST_SOURCE_STATES: std::cell::RefCell<std::collections::BTreeMap<PathBuf, SourceTaskState>> = const { std::cell::RefCell::new(std::collections::BTreeMap::new()) }; }

#[cfg(any(test, feature = "test-support"))]
pub fn observe_clone_sources_for_tests(
    source: PathBuf,
    state: SourceTaskState,
    clone: fn(&Path, &Path) -> Result<bool, String>,
    hydrate: impl FnOnce(),
) -> Vec<PathBuf> {
    let states = TEST_SOURCE_STATES.replace([(source, state)].into());
    let backend = TEST_CLONE.replace(Some(clone));
    let previous = CLONE_SOURCES.replace(Some(Vec::new()));
    hydrate();
    TEST_SOURCE_STATES.replace(states);
    TEST_CLONE.set(backend);
    CLONE_SOURCES.replace(previous).unwrap()
}

/// Make the daemon's task ledger available to source selection. Without it,
/// every registered source is `Unknown` and only the primary checkout can seed.
pub fn install_source_state_lookup(lookup: std::sync::Arc<SourceStateLookup>) {
    *SOURCE_STATES
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(lookup);
}

/// Declare a checkout's owning-task state for source selection on this thread.
#[cfg(test)]
pub(super) fn set_test_source_state(path: &Path, state: SourceTaskState) {
    TEST_SOURCE_STATES.with(|states| states.borrow_mut().insert(path.to_path_buf(), state));
}

fn source_task_states(paths: &[PathBuf]) -> Vec<SourceTaskState> {
    #[cfg(any(test, feature = "test-support"))]
    {
        let simulated = TEST_SOURCE_STATES.with(|states| {
            let states = states.borrow();
            (!states.is_empty()).then(|| {
                paths
                    .iter()
                    .map(|path| {
                        states
                            .get(path)
                            .cloned()
                            .unwrap_or(SourceTaskState::Unknown)
                    })
                    .collect::<Vec<_>>()
            })
        });
        if let Some(simulated) = simulated {
            return simulated;
        }
    }
    let lookup = SOURCE_STATES
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    match lookup {
        Some(lookup) => {
            let mut states = lookup(paths);
            states.resize(paths.len(), SourceTaskState::Unknown);
            states
        }
        None => vec![SourceTaskState::Unknown; paths.len()],
    }
}

/// Canonicalize a path for owner matching. Each call is one filesystem lookup,
/// counted in tests so they can show unrelated task rows cost none.
fn canonical_for_owner_match(path: &Path) -> PathBuf {
    #[cfg(any(test, feature = "test-support"))]
    OWNER_MATCH_CANONICALIZATIONS.with(|count| count.set(count.get() + 1));
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

#[cfg(any(test, feature = "test-support"))]
thread_local! { static OWNER_MATCH_CANONICALIZATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

/// Filesystem lookups made by owner matching on this thread since the last call.
#[cfg(any(test, feature = "test-support"))]
pub fn take_owner_match_canonicalizations() -> usize {
    OWNER_MATCH_CANONICALIZATIONS.with(|count| count.replace(0))
}

/// The ledger answer for each path: `Active` if any task that still owns the
/// path is not terminal (a pool directory can pass from task to task), `Terminal`
/// if every owner is terminal, `Unknown` if no row owns it or the ledger fails.
///
/// The ledger holds thousands of worktree rows, and per-row filesystem work on
/// this path can stall every hydration. So only the few candidate paths are
/// canonicalized up front; a row is considered only when its stored path ends
/// in a candidate's final component, matches by string when it can, and is
/// canonicalized only when it shares that name but not the string (a symlinked
/// spelling of the same directory).
pub fn source_task_states_from_store<
    S: prefrontal_core::manager::store::ManagerTaskStore + ?Sized,
>(
    store: &S,
    paths: &[PathBuf],
) -> Vec<SourceTaskState> {
    let Ok(tasks) = store.list_worktree_owners() else {
        return vec![SourceTaskState::Unknown; paths.len()];
    };
    let candidates: Vec<(PathBuf, PathBuf)> = paths
        .iter()
        .map(|path| (path.clone(), canonical_for_owner_match(path)))
        .collect();
    let names: std::collections::BTreeSet<&std::ffi::OsStr> = candidates
        .iter()
        .flat_map(|(raw, canonical)| [raw.file_name(), canonical.file_name()])
        .flatten()
        .collect();
    // Rows that could own a candidate, with the row path canonicalized lazily.
    let mut owners: Vec<(
        PathBuf,
        Option<PathBuf>,
        &prefrontal_core::manager::store::WorktreeOwner,
    )> = tasks
        .iter()
        .filter_map(|task| {
            let worktree: serde_json::Value =
                serde_json::from_str(task.worktree_json.as_deref()?).ok()?;
            let path = PathBuf::from(worktree["path"].as_str()?);
            names
                .contains(path.file_name()?)
                .then_some((path, None, task))
        })
        .collect();
    candidates
        .iter()
        .map(|(raw, canonical)| {
            let mut state = SourceTaskState::Unknown;
            for (owned, owned_canonical, task) in owners.iter_mut() {
                let same = *owned == *raw
                    || *owned == *canonical
                    || *owned_canonical.get_or_insert_with(|| canonical_for_owner_match(owned))
                        == *canonical;
                if !same {
                    continue;
                }
                let hydration_failed = task.worktree_json.as_deref().is_some_and(|json| {
                    serde_json::from_str::<serde_json::Value>(json).is_ok_and(|worktree| {
                        worktree["hydrationPending"].as_bool() == Some(true)
                            || worktree["hydrationErrors"]
                                .as_array()
                                .is_some_and(|errors| {
                                    // A Cargo seed notice says nothing about the dependency tree.
                                    errors.iter().any(|entry| {
                                        entry.as_str().is_none_or(|line| {
                                            !super::rust_hydration::is_notice(line)
                                        })
                                    })
                                })
                    })
                });
                if hydration_failed {
                    return SourceTaskState::Active {
                        task_id: task.background_task_id.clone(),
                        state: "dependency hydration incomplete or failed".into(),
                    };
                }
                let token = task.task_state.as_deref().unwrap_or(&task.status_snapshot);
                if prefrontal_core::manager::task_state::parse_state_token(token)
                    .is_some_and(|state| state.is_terminal())
                {
                    if state == SourceTaskState::Unknown {
                        state = SourceTaskState::Terminal {
                            task_id: task.background_task_id.clone(),
                        };
                    }
                } else {
                    return SourceTaskState::Active {
                        task_id: task.background_task_id.clone(),
                        state: token.to_string(),
                    };
                }
            }
            state
        })
        .collect()
}

/// The code that starts the error `ExistingDependencies::Keep` returns for a used checkout
/// whose package store lacks a lock-required entry.
pub(super) const REPLACEMENT_REFUSED: &str = "worktree_node_replacement_refused";

/// Whether hydration may remove a checkout's existing dependency tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExistingDependencies {
    /// A new or newly assigned checkout that no worker has used yet.
    MayReplace,
    /// A checkout a worker has already used (a revival, retry or restart
    /// re-preparation). Its processes may still be running there, so its
    /// `node_modules` is never removed. A tree whose store passes the lockfile
    /// check is kept and its receipt re-recorded; a tree that cannot be checked
    /// (hoisted layouts, npm, Yarn, an unreadable lockfile) is kept as it is.
    /// Only a store the check finds missing a lock-required entry makes
    /// hydration fail, with a `worktree_node_replacement_refused` error naming
    /// the checkout and the missing entry.
    Keep,
}

/// `.bun` and `.pnpm` are dependency layouts, not caches. These other trees
/// are migration leftovers or regenerable tooling state and must not travel.
const EXCLUDED_DIRS: &[&str] = &[
    ".cache",
    ".vite",
    ".parcel-cache",
    ".turbo",
    ".npm",
    ".pnpm-store",
    ".yarn",
    ".yarn-cache",
    ".eslintcache",
    ".stylelintcache",
];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct TreeFingerprint {
    lockfile_sha256: String,
    manifests_sha256: String,
    // Local package sources change independently of lockfiles. Their digest is
    // scoped to file:/link: dependencies and Bun's patch files; missing digests are
    // never reusable.
    #[serde(default)]
    local_dependencies_present: bool,
    local_dependencies_sha256: Option<String>,
    manager: String,
    manager_version: String,
    layout: String,
}

#[derive(Serialize, Deserialize)]
struct InstallReceipt {
    fingerprint: TreeFingerprint,
    // Older receipts recorded only the checkout's top-level node_modules,
    // omitting workspace members. Require an inventory so those receipts are
    // rejected and dependencies are reinstalled from the unchanged lockfile.
    directories: Vec<InstalledDirectory>,
}

#[derive(Serialize, Deserialize)]
struct InstalledDirectory {
    path: PathBuf,
    directory_identity: String,
    /// Logical bytes of the tree's regular files, credited to the write ledger
    /// each time the tree seeds a clone. Counting means visiting every entry
    /// of `node_modules`, so it is done once and kept here. Receipts recorded
    /// before this field existed lack it; the first clone they seed counts the
    /// tree and stores the number in the source receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    payload_bytes: Option<u64>,
    /// True when a full walk of this tree, or of the tree it was cloned from,
    /// found no excluded caches, migration leftovers or embedded checkouts.
    /// A source with this mark is not walked again before it seeds a clone.
    /// The mark is only as current as `directory_identity`, which receipt
    /// validation rechecks and which covers the tree's first-level entries
    /// (where package managers and tools put such caches and leftovers).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    clean_tree: bool,
}

/// What `record` may store for one dependency directory without walking it.
#[derive(Clone, Copy, Default)]
struct TreeFacts {
    payload_bytes: Option<u64>,
    clean_tree: bool,
}

#[derive(Serialize, Deserialize)]
struct Source {
    worktree: String,
    fingerprint: TreeFingerprint,
}

fn read_bounded(path: &Path) -> Result<Vec<u8>, String> {
    let len = path.metadata().map_err(|e| e.to_string())?.len();
    if len > 8 * 1024 * 1024 {
        return Err(format!(
            "worktree_node_input_size_limit: {} is {len} bytes",
            path.display()
        ));
    }
    let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
    Ok(bytes)
}

fn read_state<T: serde::de::DeserializeOwned>(path: &Path) -> Option<T> {
    (path.metadata().ok()?.len() <= MAX_STATE_BYTES).then_some(())?;
    serde_json::from_slice(&read_bounded(path).ok()?).ok()
}

fn admin(root: &Path) -> Result<PathBuf, String> {
    super::git(
        &root.to_string_lossy(),
        &["rev-parse", "--absolute-git-dir"],
    )
    .map(PathBuf::from)
}

// The lease lives outside node_modules so deleting packages cannot replace the
// inode locked by a clone. Nonblocking locks let cleanup retry and hydration
// choose another source instead of waiting on a multi-gigabyte operation.
fn tree_lease(root: &Path, exclusive: bool) -> Result<std::fs::File, String> {
    tree_lease_in(root, &admin(root)?, exclusive)
}

fn tree_lease_in(root: &Path, admin: &Path, exclusive: bool) -> Result<std::fs::File, String> {
    let path = admin.join("alfonso-node-install.lock");
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_GENERIC_READ, FILE_GENERIC_WRITE, WRITE_DAC,
        };
        options
            .access_mode(FILE_GENERIC_READ | FILE_GENERIC_WRITE | WRITE_DAC)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options
        .open(&path)
        .map_err(|error| format!("{}: {error}", path.display()))?;
    #[cfg(windows)]
    crate::private_state::windows::make_private(&file, false)
        .map_err(|error| format!("{}: {error}", path.display()))?;
    let lock = if exclusive {
        file.try_lock()
    } else {
        file.try_lock_shared()
    };
    if let Err(error) = lock {
        return Err(format!(
            "node_modules operation busy in {}: {error}",
            root.display(),
        ));
    }
    Ok(file)
}

pub(super) struct RemovalLease {
    _lock: std::fs::File,
    receipt: PathBuf,
}

impl RemovalLease {
    /// Invalidate before the first unlink so an interrupted purge cannot seed clones.
    pub(super) fn invalidate_receipt(&self) -> Result<(), String> {
        match std::fs::remove_file(&self.receipt) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(format!("cannot invalidate node install receipt: {error}")),
        }
    }
}

pub(super) fn lock_for_removal(root: &Path) -> Result<Option<RemovalLease>, String> {
    if !root.join("package.json").is_file() || !root.join(".git").exists() {
        return Ok(None);
    }
    let admin = admin(root)?;
    Ok(Some(RemovalLease {
        _lock: tree_lease_in(root, &admin, true)?,
        receipt: admin.join(RECEIPT),
    }))
}

/// Hold through whole-checkout removal to exclude installs and clones.
pub(super) fn invalidate_for_removal(root: &Path) -> Result<Option<RemovalLease>, String> {
    let lease = lock_for_removal(root)?;
    if let Some(lease) = &lease {
        lease.invalidate_receipt()?;
    }
    Ok(lease)
}

fn atomic_state(path: &Path, value: &impl Serialize) -> Result<(), String> {
    let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    if bytes.len() as u64 > MAX_STATE_BYTES {
        return Err(
            "worktree_node_receipt_size_limit: dependency state exceeds 65536 bytes".into(),
        );
    }
    let temp = path.with_extension(format!(
        "tmp-{}-{}",
        std::process::id(),
        super::next_hydrate_nonce()
    ));
    crate::tracked_io::write(
        prefrontal_core::write_ledger::Domain::NodeModulesClone,
        "",
        &temp,
        bytes,
    )
    .map_err(|e| e.to_string())?;
    std::fs::rename(&temp, path).map_err(|e| {
        let _ = std::fs::remove_file(&temp);
        e.to_string()
    })
}

fn layout(root: &Path, manager: &str, package: &serde_json::Value) -> Result<String, String> {
    if manager == "bun" {
        if root.join("node_modules").is_dir() {
            return Ok(if root.join("node_modules/.bun").is_dir() {
                "bun-isolated"
            } else {
                "bun-hoisted"
            }
            .into());
        }
        if root.join("bunfig.toml").is_file() {
            let text = String::from_utf8(read_bounded(&root.join("bunfig.toml"))?)
                .map_err(|e| e.to_string())?;
            let mut install = false;
            for line in text.lines().map(str::trim) {
                if line.starts_with('[') {
                    install = line == "[install]";
                }
                if install {
                    if let Some((key, value)) = line.split_once('=') {
                        if key.trim() == "linker" {
                            let value = value
                                .split('#')
                                .next()
                                .unwrap_or(value)
                                .trim()
                                .trim_matches(['\'', '"']);
                            if matches!(value, "isolated" | "hoisted") {
                                return Ok(format!("bun-{value}"));
                            }
                        }
                    }
                }
            }
        }
        return Ok(if root.join("node_modules/.bun").is_dir()
            || (!root.join("node_modules").exists() && package.get("workspaces").is_some())
        {
            "bun-isolated"
        } else {
            "bun-hoisted"
        }
        .into());
    }
    Ok(if manager == "pnpm" {
        if !root.join("node_modules").exists() || root.join("node_modules/.pnpm").is_dir() {
            "pnpm-isolated"
        } else {
            "pnpm-hoisted"
        }
    } else {
        "hoisted"
    }
    .into())
}

fn manager_and_lock(
    root: &Path,
    package: &serde_json::Value,
) -> Option<(&'static str, &'static str)> {
    let preferred = package
        .get("packageManager")
        .and_then(|value| value.as_str())
        .and_then(|value| value.split('@').next());
    let choices = [
        ("bun", "bun.lock"),
        ("bun", "bun.lockb"),
        ("pnpm", "pnpm-lock.yaml"),
        ("yarn", "yarn.lock"),
        ("npm", "package-lock.json"),
        ("npm", "npm-shrinkwrap.json"),
    ];
    choices.into_iter().find(|(manager, lock)| {
        preferred.is_none_or(|preferred| preferred == *manager) && root.join(lock).is_file()
    })
}

fn inputs(root: &Path, tool: Option<&Path>) -> Result<(TreeFingerprint, String), String> {
    let (fingerprint, executable, _) = inputs_with_paths(root, tool, InputRoot::Task)?;
    Ok((fingerprint, executable))
}

struct DependencyPaths {
    lock: &'static str,
    manifests: Vec<PathBuf>,
}

impl DependencyPaths {
    fn matching_layout(&self, primary: &Path, expected: &TreeFingerprint) -> Option<String> {
        // Compare only files the task checkout uses; the primary can contain
        // untracked trees that are never part of a task checkout's install.
        let digests = input_digests(primary, self.lock, &self.manifests).ok()?;
        if expected.lockfile_sha256 != digests.lockfile_sha256
            || expected.manifests_sha256 != digests.manifests_sha256
        {
            return None;
        }
        let package =
            serde_json::from_slice(&read_bounded(&primary.join("package.json")).ok()?).ok()?;
        layout(primary, &expected.manager, &package).ok()
    }
}

fn inputs_with_paths(
    root: &Path,
    tool: Option<&Path>,
    role: InputRoot,
) -> Result<(TreeFingerprint, String, DependencyPaths), String> {
    let package: serde_json::Value =
        serde_json::from_slice(&read_bounded(&root.join("package.json"))?)
            .map_err(|e| e.to_string())?;
    let (manager, lock) = manager_and_lock(root, &package).ok_or(
        "worktree_node_lockfile_missing: node_modules hydration requires a supported lockfile",
    )?;
    #[cfg(any(test, feature = "test-support"))]
    let fixture_tool = root
        .canonicalize()
        .ok()
        .and_then(|root| TEST_TOOLS.lock().unwrap().get(&root).cloned());
    #[cfg(any(test, feature = "test-support"))]
    let tool = tool.or(fixture_tool.as_deref());
    let executable = tool
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_else(|| manager.into());
    let output = super::prepare::node_tool_version(root, &executable)?;
    let version = output.trim().to_string();
    if version.is_empty() || version.len() > 128 {
        return Err("worktree_node_manager_version_unavailable".into());
    }
    let manifests = super::prepare::node_input_manifests(root, role)?;
    let (local_dependencies_present, local_dependencies_sha256) =
        local_dependencies_fingerprint(root, &manifests);
    let digests = input_digests(root, lock, &manifests)?;
    Ok((
        TreeFingerprint {
            lockfile_sha256: digests.lockfile_sha256,
            manifests_sha256: digests.manifests_sha256,
            local_dependencies_present,
            local_dependencies_sha256,
            manager: manager.into(),
            manager_version: version,
            layout: layout(root, manager, &package)?,
        },
        executable,
        DependencyPaths { lock, manifests },
    ))
}

#[derive(Clone)]
struct InputDigests {
    lockfile_sha256: String,
    manifests_sha256: String,
}
prefrontal_core::held_bytes!(InputDigests {
    lockfile_sha256,
    manifests_sha256
});

#[derive(PartialEq, Eq)]
struct InputStamp {
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    size: u64,
    #[cfg(unix)]
    modified: (i64, i64),
    #[cfg(unix)]
    changed: (i64, i64),
    #[cfg(windows)]
    native: crate::worktree::platform::WindowsFileStamp,
    #[cfg(windows)]
    modified: std::time::SystemTime,
}
prefrontal_core::held_bytes!(none: InputStamp);

impl InputStamp {
    #[cfg(unix)]
    fn read(path: &Path) -> Option<Self> {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(path).ok()?;
        metadata.is_file().then(|| Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            size: metadata.len(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        })
    }

    #[cfg(windows)]
    fn read(path: &Path) -> Option<Self> {
        let (native, metadata) = crate::worktree::platform::windows_file_stamp(path).ok()?;
        let modified = metadata.modified().ok()?;
        metadata.is_file().then(|| Self {
            size: metadata.len(),
            native,
            modified,
        })
    }

    fn settled_before(&self, started: std::time::SystemTime) -> bool {
        #[cfg(unix)]
        let modified = std::time::UNIX_EPOCH
            + std::time::Duration::new(
                self.modified.0.max(0) as u64,
                self.modified.1.clamp(0, 999_999_999) as u32,
            );
        #[cfg(windows)]
        let modified = self.modified;
        // Recent writes can share a coarse timestamp and hide a later change.
        started
            .duration_since(modified)
            .is_ok_and(|age| age > std::time::Duration::from_secs(2))
    }
}

struct CachedInputDigests {
    stamps: Vec<(PathBuf, Option<InputStamp>)>,
    digests: InputDigests,
}
prefrontal_core::held_bytes!(CachedInputDigests { stamps, digests });

fn input_digests_cache() -> &'static Mutex<BTreeMap<PathBuf, CachedInputDigests>> {
    static CACHE: std::sync::OnceLock<Mutex<BTreeMap<PathBuf, CachedInputDigests>>> =
        std::sync::OnceLock::new();
    prefrontal_core::held_memory::once("worktree.node_input_digests", &CACHE)
}

const INPUT_CONFIGS: &[&str] = &[
    "bunfig.toml",
    ".npmrc",
    ".yarnrc.yml",
    "pnpm-workspace.yaml",
];

/// Reuse only the manifest/lock/config part of the fingerprint. Manager version,
/// installed layout and local file/link package contents are checked separately
/// because they can change without changing these inputs.
fn input_digests(root: &Path, lock: &str, manifests: &[PathBuf]) -> Result<InputDigests, String> {
    let started = std::time::SystemTime::now();
    let stamps = manifests
        .iter()
        .cloned()
        .chain(std::iter::once(PathBuf::from(lock)))
        .chain(INPUT_CONFIGS.iter().map(|name| PathBuf::from(*name)))
        .map(|path| {
            let stamp = InputStamp::read(&root.join(&path));
            (path, stamp)
        })
        .collect::<Vec<_>>();
    let settled = stamps.iter().all(|(_, stamp)| {
        stamp
            .as_ref()
            .is_none_or(|stamp| stamp.settled_before(started))
    });
    if settled {
        if let Some(cached) = input_digests_cache()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(root)
            .filter(|cached| cached.stamps == stamps)
        {
            return Ok(cached.digests.clone());
        }
    }
    #[cfg(test)]
    INPUT_DIGEST_COMPUTATIONS.with(|count| count.set(count.get() + 1));
    let mut digest = Sha256::new();
    for path in manifests {
        digest.update(path.as_os_str().as_encoded_bytes());
        digest.update([0]);
        digest.update(read_bounded(&root.join(path))?);
    }
    for name in INPUT_CONFIGS {
        if root.join(name).is_file() {
            digest.update(name.as_bytes());
            digest.update([0]);
            digest.update(read_bounded(&root.join(name))?);
        }
    }
    let digests = InputDigests {
        lockfile_sha256: format!("{:x}", Sha256::digest(read_bounded(&root.join(lock))?)),
        manifests_sha256: format!("{:x}", digest.finalize()),
    };
    let mut cache = input_digests_cache()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    if !settled {
        cache.remove(root);
        return Ok(digests);
    }
    if cache.len() >= 64 && !cache.contains_key(root) {
        cache.clear();
    }
    cache.insert(
        root.to_path_buf(),
        CachedInputDigests {
            stamps,
            digests: digests.clone(),
        },
    );
    Ok(digests)
}

#[cfg(test)]
thread_local! {
    static INPUT_DIGEST_COMPUTATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Keep the content walk inside packages that a workspace explicitly installs
// from a local path; changing an unrelated source file must not invalidate a seed.
fn local_dependencies_fingerprint(root: &Path, manifests: &[PathBuf]) -> (bool, Option<String>) {
    let mut pending = Vec::new();
    for manifest in manifests {
        let Ok(bytes) = read_bounded(&root.join(manifest)) else {
            return (true, None);
        };
        let Ok(package) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
            return (true, None);
        };
        let Some(package_root) = root.join(manifest).parent().map(Path::to_path_buf) else {
            return (true, None);
        };
        append_local_dependencies(
            &mut pending,
            &package_root,
            &manifest.to_string_lossy(),
            &package,
        );
    }

    let present = !pending.is_empty();
    let mut hash = Sha256::new();
    let mut seen: std::collections::HashMap<PathBuf, String> = std::collections::HashMap::new();
    let mut packages = Vec::new();
    while let Some((label, source)) = pending.pop() {
        let Ok(source) = source.canonicalize() else {
            return (true, None);
        };
        let package_digest = if let Some(digest) = seen.get(&source) {
            digest.clone()
        } else {
            let Some(digest) = package_source_fingerprint(&source) else {
                return (true, None);
            };
            seen.insert(source.clone(), digest.clone());
            if source.is_dir() {
                let Ok(manifest) = read_bounded(&source.join("package.json")) else {
                    return (true, None);
                };
                let Ok(package) = serde_json::from_slice::<serde_json::Value>(&manifest) else {
                    return (true, None);
                };
                append_local_dependencies(
                    &mut pending,
                    &source,
                    &format!("{label}/package.json"),
                    &package,
                );
            }
            digest
        };
        packages.push((label, package_digest));
    }
    packages.sort_by(|left, right| left.0.cmp(&right.0));
    for (label, package_digest) in packages {
        hash.update((label.len() as u64).to_le_bytes());
        hash.update(label.as_bytes());
        hash.update(package_digest.as_bytes());
    }
    (present, Some(format!("{:x}", hash.finalize())))
}

fn append_local_dependencies(
    pending: &mut Vec<(String, PathBuf)>,
    package_root: &Path,
    package_label: &str,
    package: &serde_json::Value,
) {
    // Bun's lockfile names a patch file without its digest, so an edited patch leaves the
    // lockfile as it is. The lockfiles of pnpm and Yarn hold a digest.
    let patches = package["patchedDependencies"].as_object();
    for (name, path) in patches.into_iter().flatten() {
        if let Some(path) = path.as_str() {
            pending.push((
                format!("{package_label}:patchedDependencies:{name}={path}"),
                package_root.join(path),
            ));
        }
    }
    for section in [
        "dependencies",
        "devDependencies",
        "optionalDependencies",
        "peerDependencies",
    ] {
        let Some(dependencies) = package.get(section).and_then(serde_json::Value::as_object) else {
            continue;
        };
        for (name, value) in dependencies {
            let Some(spec) = value.as_str() else {
                continue;
            };
            let Some((protocol, path)) = spec.split_once(':') else {
                continue;
            };
            if !matches!(protocol, "file" | "link") || path.is_empty() {
                continue;
            }
            pending.push((
                format!("{package_label}:{section}:{name}={spec}"),
                package_root.join(path),
            ));
        }
    }
}

fn package_source_fingerprint(source: &Path) -> Option<String> {
    let metadata = std::fs::symlink_metadata(source).ok()?;
    let mut hash = Sha256::new();
    if metadata.is_file() {
        hash.update(b"local-file\0");
        hash_package_file(source, &mut hash)?;
        return Some(format!("{:x}", hash.finalize()));
    }
    if !metadata.is_dir() {
        return None;
    }

    let command = crate::git_policy::command(
        source,
        std::ffi::OsStr::new("git"),
        false,
        &[
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "-z",
            "--",
            ".",
        ],
    )
    .ok()?;
    let output = super::run_core_git_command(command).ok()?;
    if !output.status.success() {
        return None;
    }
    let mut files = output
        .stdout
        .split(|byte| *byte == 0)
        .filter(|path| !path.is_empty())
        .map(|path| String::from_utf8(path.to_vec()).map(PathBuf::from).ok())
        .collect::<Option<Vec<_>>>()?;
    files.retain(|path| {
        !path.components().any(|component| {
            matches!(component, std::path::Component::Normal(name) if name == "node_modules")
        })
    });
    if files.iter().any(|path| {
        !path
            .components()
            .all(|component| matches!(component, std::path::Component::Normal(_)))
    }) {
        return None;
    }
    files.sort();
    files.dedup();
    if files.is_empty() {
        return None;
    }
    hash.update(b"local-package-git-files-v1\0");
    for relative in files {
        hash.update(relative.as_os_str().as_encoded_bytes());
        hash.update([0]);
        hash_package_file(&source.join(relative), &mut hash)?;
        hash.update([0xff]);
    }
    Some(format!("{:x}", hash.finalize()))
}

fn hash_package_file(path: &Path, hash: &mut Sha256) -> Option<()> {
    let metadata = std::fs::symlink_metadata(path).ok()?;
    if metadata.file_type().is_symlink() {
        let target = std::fs::read_link(path).ok()?;
        let bytes = target.as_os_str().as_encoded_bytes();
        hash.update(b"symlink\0");
        hash.update((bytes.len() as u64).to_le_bytes());
        hash.update(bytes);
        return Some(());
    }
    if !metadata.is_file() {
        return None;
    }
    let mut file = std::fs::File::open(path).ok()?;
    hash.update(b"regular-file\0");
    hash.update(metadata.len().to_le_bytes());
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).ok()?;
        if read == 0 {
            break;
        }
        hash.update(&buffer[..read]);
    }
    Some(())
}

pub(super) fn workspace_packages(
    root: &Path,
) -> Result<std::collections::BTreeSet<PathBuf>, String> {
    let package: serde_json::Value =
        serde_json::from_slice(&read_bounded(&root.join("package.json"))?)
            .map_err(|error| error.to_string())?;
    let mut packages = std::collections::BTreeSet::from([PathBuf::new()]);
    let workspaces = &package["workspaces"];
    let mut patterns: Vec<String> = workspaces
        .as_array()
        .or_else(|| workspaces["packages"].as_array())
        .into_iter()
        .flatten()
        .filter_map(|value| value.as_str().map(str::to_owned))
        .collect();
    let workspace_file = root.join("pnpm-workspace.yaml");
    if workspace_file.is_file() {
        patterns.extend(pnpm_workspace_patterns(&read_bounded(&workspace_file)?)?);
    }
    let patterns = patterns
        .iter()
        .map(|pattern| {
            let (exclude, pattern) = pattern
                .strip_prefix('!')
                .map_or((false, pattern.as_str()), |pattern| (true, pattern));
            if Path::new(pattern).is_absolute()
                || pattern.split('/').any(|part| part == "..")
                || pattern.contains(['{', '}', '(', ')'])
            {
                return Err(format!("unsupported workspace pattern: {pattern}"));
            }
            glob::Pattern::new(pattern.trim_start_matches("./").trim_end_matches('/'))
                .map(|pattern| (exclude, pattern))
                .map_err(|error| error.to_string())
        })
        .collect::<Result<Vec<_>, _>>()?;
    let options = glob::MatchOptions {
        case_sensitive: true,
        require_literal_separator: true,
        require_literal_leading_dot: true,
    };
    // Escape the directory name without turning the Windows drive prefix into a glob.
    let glob_root = prefrontal_process::strip_windows_verbatim_prefix(root);
    for (_, pattern) in patterns.iter().filter(|(exclude, _)| !exclude) {
        let absolute_pattern = format!(
            "{}/{}/package.json",
            glob::Pattern::escape(&glob_root.to_string_lossy()),
            pattern.as_str()
        );
        for manifest in
            glob::glob_with(&absolute_pattern, options).map_err(|error| error.to_string())?
        {
            let manifest = manifest.map_err(|error| error.to_string())?;
            let parent = manifest
                .parent()
                .unwrap()
                .strip_prefix(glob_root.as_ref())
                .map_err(|error| error.to_string())?;
            let name = parent.to_string_lossy();
            if !patterns
                .iter()
                .any(|(exclude, pattern)| *exclude && pattern.matches_with(&name, options))
            {
                packages.insert(parent.to_owned());
            }
        }
    }
    for (lock, section) in [
        ("bun.lock", "workspaces"),
        ("package-lock.json", "packages"),
        ("npm-shrinkwrap.json", "packages"),
    ] {
        if !root.join(lock).is_file() {
            continue;
        }
        let text = String::from_utf8(read_bounded(&root.join(lock))?)
            .map_err(|error| error.to_string())?;
        // Legacy or non-JSON locks have no readable workspace map. In that
        // case the manifest's explicit declarations establish ownership.
        if let Ok(value) = crate::jsonc::parse_jsonc_value(&text) {
            if let Some(entries) = value[section].as_object() {
                packages.extend(entries.keys().map(PathBuf::from));
            }
        }
    }
    if root.join("pnpm-lock.yaml").is_file() {
        let text = String::from_utf8(read_bounded(&root.join("pnpm-lock.yaml"))?)
            .map_err(|error| error.to_string())?;
        packages.extend(yaml_importers(&text)?.into_iter().map(PathBuf::from));
    }
    packages.retain(|path| {
        path.components().all(|component| {
            matches!(component, std::path::Component::Normal(name) if name != "node_modules" && name != ".git")
        }) && root.join(path).join("package.json").is_file()
    });
    // An importer named '.' denotes the checkout root, already included above.
    packages.insert(PathBuf::new());
    Ok(packages)
}

/// The member patterns of a pnpm-workspace.yaml. The file may hold settings only, and pnpm
/// writes such a file itself. The root is then the only package.
fn pnpm_workspace_patterns(yaml: &[u8]) -> Result<Vec<String>, String> {
    #[derive(Deserialize)]
    struct Workspace {
        packages: Option<Vec<String>>,
    }
    let workspace: Option<Workspace> = yaml_serde::from_slice(yaml)
        .map_err(|error| format!("unsupported workspace YAML in pnpm-workspace.yaml: {error}"))?;
    Ok(workspace
        .and_then(|workspace| workspace.packages)
        .unwrap_or_default())
}

/// Read plain or quoted paths from the top-level importer map of a pnpm-lock.yaml. Refuse
/// unsupported YAML rather than omit a member that an install could modify without first
/// consulting the Git index.
fn yaml_importers(text: &str) -> Result<Vec<String>, String> {
    let section = "importers";
    let mut entries = Vec::new();
    let mut active = false;
    let mut child_indent = None;
    for line in text.lines() {
        let mut quoted = None;
        let mut escaped = false;
        let comment = line.char_indices().find_map(|(index, character)| {
            if escaped {
                escaped = false;
                return None;
            }
            if character == '\\' && quoted == Some('"') {
                escaped = true;
            } else if Some(character) == quoted {
                quoted = None;
            } else if quoted.is_none() && ['\'', '"'].contains(&character) {
                quoted = Some(character);
            } else if quoted.is_none()
                && character == '#'
                && (index == 0 || line[..index].ends_with(char::is_whitespace))
            {
                return Some(index);
            }
            None
        });
        let content = line[..comment.unwrap_or(line.len())].trim();
        if content.is_empty() || content.starts_with('#') {
            continue;
        }
        let indent = line.len() - line.trim_start().len();
        if indent == 0 {
            active = false;
            if let Some(value) = content
                .strip_prefix(&format!("{section}:"))
                .or_else(|| content.strip_prefix(&format!("'{section}':")))
                .or_else(|| content.strip_prefix(&format!("\"{section}\":")))
            {
                match value.trim() {
                    "" => active = true,
                    "{}" => {}
                    _ => {
                        return Err(format!(
                            "unsupported workspace YAML in {section}: {content}"
                        ))
                    }
                }
            }
            child_indent = None;
            continue;
        }
        if !active || indent != *child_indent.get_or_insert(indent) {
            continue;
        }
        let path = content
            .strip_suffix(':')
            .or_else(|| content.strip_suffix(": {}"));
        let path =
            path.ok_or_else(|| format!("unsupported workspace YAML in {section}: {content}"))?;
        let path = path.trim();
        let path = if path.starts_with('"') {
            serde_json::from_str::<String>(path).ok()
        } else if let Some(quoted) = path
            .strip_prefix('\'')
            .and_then(|path| path.strip_suffix('\''))
        {
            Some(quoted.replace("''", "'"))
        } else if !path.contains(['#', '[', ']', '{', '}', '&', ':'])
            && !path.starts_with(['*', '!'])
        {
            Some(path.to_owned())
        } else {
            None
        };
        entries.push(
            path.ok_or_else(|| format!("unsupported workspace YAML path in {section}: {content}"))?,
        );
    }
    Ok(entries)
}

fn check_workspace_destinations(root: &Path) -> Result<(), String> {
    for package in workspace_packages(root)? {
        let relative = package.join("node_modules");
        super::refuse_tracked_hydration_directory(root, &relative)?;
        let mut path = root.to_path_buf();
        for component in relative.components() {
            path.push(component);
            match std::fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.is_dir() => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
                _ => {
                    return Err(format!(
                        "refuse hydration directory {}: not a real local directory",
                        relative.display()
                    ))
                }
            }
        }
    }
    Ok(())
}

fn installed_receipt(root: &Path, expected: &TreeFingerprint) -> Option<InstallReceipt> {
    installed_receipt_with_manifests(root, expected, None)
}

fn installed_receipt_with_manifests(
    root: &Path,
    expected: &TreeFingerprint,
    manifests: Option<&[PathBuf]>,
) -> Option<InstallReceipt> {
    let receipt: InstallReceipt = read_state(&admin(root).ok()?.join(RECEIPT))?;
    let expected_local = expected.local_dependencies_sha256.as_ref()?;
    let discovered;
    let manifests = if let Some(manifests) = manifests {
        manifests
    } else {
        discovered = super::prepare::node_input_manifests(root, InputRoot::Task).ok()?;
        &discovered
    };
    let (local_dependencies_present, local_dependencies_sha256) =
        local_dependencies_fingerprint(root, manifests);
    if local_dependencies_present != expected.local_dependencies_present
        || local_dependencies_sha256.as_ref() != Some(expected_local)
        || receipt.fingerprint != *expected
        || !(holds_root_modules(&receipt.directories) || installed_without_node_modules(root))
    {
        return None;
    }
    let packages = workspace_packages(root).ok()?;
    let mut seen = std::collections::BTreeSet::new();
    for directory in &receipt.directories {
        // Keep clones inside this checkout and avoid cloning a directory twice
        // through overlapping paths. Symlinked parents could escape the checkout.
        let mut path = root.to_path_buf();
        let components: Vec<_> = directory.path.components().collect();
        if directory.path.file_name()? != "node_modules" || !seen.insert(&directory.path) {
            return None;
        }
        for (index, component) in components.iter().enumerate() {
            let std::path::Component::Normal(name) = component else {
                return None;
            };
            if index + 1 < components.len()
                && (*name == "node_modules" || unwanted_name(Path::new(name)))
            {
                return None;
            }
            path.push(name);
            if !std::fs::symlink_metadata(&path).ok()?.is_dir() {
                return None;
            }
        }
        if !packages.contains(directory.path.parent()?)
            || super::refuse_tracked_hydration_directory(root, &directory.path).is_err()
        {
            return None;
        }
        if installed_directory_identity(&path).as_ref() != Some(&directory.directory_identity) {
            return None;
        }
    }
    Some(receipt)
}

fn holds_root_modules(directories: &[InstalledDirectory]) -> bool {
    directories
        .iter()
        .any(|directory| directory.path == Path::new("node_modules"))
}

/// Yarn's Plug'n'Play finds packages through this file instead of node_modules folders.
fn uses_plug_and_play(root: &Path, manager: &str) -> bool {
    manager == "yarn" && root.join(".pnp.cjs").is_file()
}

/// Whether the root has no node_modules although an install succeeded. That is complete only
/// with Plug'n'Play, or when the lockfile lists no packages.
fn installed_without_node_modules(root: &Path) -> bool {
    if !std::fs::symlink_metadata(root.join("node_modules"))
        .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
    {
        return false;
    }
    let Some(package) = read_bounded(&root.join("package.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
    else {
        return false;
    };
    manager_and_lock(root, &package).is_some_and(|(manager, lock)| {
        uses_plug_and_play(root, manager)
            || read_bounded(&root.join(lock))
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .is_some_and(|text| lists_no_packages(lock, &text))
    })
}

/// Whether a lockfile says that there is nothing to install. A lockfile that can't be read
/// doesn't say so.
fn lists_no_packages(lock: &str, text: &str) -> bool {
    let mut top_level = text.lines().filter(|line| {
        !line.is_empty() && !line.starts_with(|c: char| c.is_whitespace() || c == '#')
    });
    match lock {
        "package-lock.json" | "npm-shrinkwrap.json" => {
            let Ok(lock) = serde_json::from_str::<serde_json::Value>(text) else {
                return false;
            };
            // npm 6 lists packages under `dependencies`, later versions under `packages` by
            // the folder they go to. Workspace members are listed there as well.
            let folders = lock["packages"].as_object();
            let nested = lock["dependencies"].as_object();
            lock.get("lockfileVersion").is_some()
                && nested.is_none_or(|packages| packages.is_empty())
                && !folders.is_some_and(|packages| {
                    packages
                        .keys()
                        .any(|folder| folder.split('/').any(|part| part == "node_modules"))
                })
        }
        "bun.lock" => crate::jsonc::parse_jsonc_value(text).is_ok_and(|lock| {
            lock["packages"]
                .as_object()
                .is_some_and(|map| map.is_empty())
        }),
        "pnpm-lock.yaml" => {
            text.starts_with("lockfileVersion:")
                && !top_level.any(|line| line.starts_with("packages:"))
        }
        // Newer versions of Yarn list the project's own packages too.
        "yarn.lock" => top_level.all(|line| line == "__metadata:" || line.contains("@workspace:")),
        _ => false,
    }
}

fn installed_directory_identity(path: &Path) -> Option<String> {
    fn entries(path: &Path, hash: &mut Sha256) -> Option<()> {
        let mut names = std::fs::read_dir(path)
            .ok()?
            .map(|entry| entry.map(|entry| entry.file_name()))
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        names.sort();
        hash.update((names.len() as u64).to_le_bytes());
        for name in names {
            let bytes = name.as_encoded_bytes();
            hash.update((bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
        Some(())
    }

    let mut hash = Sha256::new();
    hash.update(super::hydration_leaf_fingerprint(path)?);
    // Isolated Bun and pnpm layouts keep packages one level below node_modules.
    // Deleting a package from these stores leaves node_modules metadata unchanged.
    // Hash the first-level entry names and counts, not file contents.
    entries(path, &mut hash)?;
    for store in [".bun", ".pnpm"] {
        hash.update(store);
        match std::fs::symlink_metadata(path.join(store)) {
            Ok(metadata) if metadata.is_dir() => {
                hash.update([1]);
                entries(&path.join(store), &mut hash)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => hash.update([0]),
            _ => return None,
        }
    }
    // Older receipts recorded directory metadata but no package inventory.
    // Use a new identity version so they cannot attest the current package set.
    Some(format!("node-entries-v1:{:x}", hash.finalize()))
}

fn installed(root: &Path, expected: &TreeFingerprint) -> bool {
    installed_receipt(root, expected)
        .is_some_and(|receipt| bun_store_snapshots(root, &receipt.directories).is_ok())
        && !matches!(store_check(root, root, expected), StoreCheck::Missing(_))
}

// Inventory only the store's first level and its structural witnesses, never
// package files. Bun's shared node_modules directory is a link namespace, not a
// package entry; every other entry directory must contain its own node_modules.
fn bun_store_inventory(modules: &Path) -> Result<Option<BTreeSet<OsString>>, String> {
    let store = modules.join(".bun");
    match std::fs::symlink_metadata(&store) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Ok(metadata) if metadata.is_dir() => {}
        other => {
            return Err(format!(
                "{}: bun store is not a readable real directory ({other:?})",
                store.display()
            ))
        }
    }
    let mut names = BTreeSet::new();
    for entry in std::fs::read_dir(&store).map_err(|e| format!("{}: {e}", store.display()))? {
        let entry = entry.map_err(|e| format!("{}: {e}", store.display()))?;
        let kind = entry.file_type().map_err(|e| e.to_string())?;
        if !kind.is_dir() {
            return Err(format!(
                "{}: bun store entry is not a real directory",
                entry.path().display()
            ));
        }
        if entry.file_name() != "node_modules" {
            let inner = entry.path().join("node_modules");
            if !std::fs::symlink_metadata(&inner).is_ok_and(|metadata| metadata.is_dir()) {
                return Err(format!(
                    "{}: hollow bun store entry (missing real inner node_modules)",
                    entry.path().display()
                ));
            }
        }
        names.insert(entry.file_name());
    }
    Ok(Some(names))
}

fn bun_store_snapshots(
    root: &Path,
    directories: &[InstalledDirectory],
) -> Result<BTreeMap<PathBuf, BTreeSet<OsString>>, String> {
    let mut stores = BTreeMap::new();
    for directory in directories {
        if let Some(entries) = bun_store_inventory(&root.join(&directory.path))? {
            stores.insert(directory.path.clone(), entries);
        }
    }
    Ok(stores)
}

fn verify_bun_clone(
    source: &BTreeMap<PathBuf, BTreeSet<OsString>>,
    staged: &Path,
    directories: &[InstalledDirectory],
) -> Result<(), String> {
    let cloned = bun_store_snapshots(staged, directories)?;
    if source != &cloned {
        let counts = |stores: &BTreeMap<PathBuf, BTreeSet<OsString>>| {
            stores
                .iter()
                .map(|(path, entries)| format!("{}={}", path.display(), entries.len()))
                .collect::<Vec<_>>()
                .join(", ")
        };
        return Err(format!(
            "bun store entry inventory differs from source (source [{}], clone [{}])",
            counts(source),
            counts(&cloned)
        ));
    }
    Ok(())
}

/// How an isolated package store compares with the lockfile it must satisfy.
///
/// A receipt's directory identity only proves that a store still matches the
/// store that was recorded. It cannot tell whether that store ever held every
/// package the lockfile requires, so a store that came up short (for example a
/// copy taken while its owner was changing it) would keep seeding new checkouts
/// under a receipt that looks valid. This check reads the lockfile itself.
#[derive(Debug, PartialEq, Eq)]
enum StoreCheck {
    /// Hoisted layouts, npm and Yarn keep no per-version store directory to compare.
    NotApplicable,
    /// Every store entry the lockfile requires on this platform is present.
    Complete { required: usize },
    /// The first required store entry, in sorted order, that the store lacks.
    Missing(String),
    /// The lockfile could not be read or its format is not understood.
    Unverifiable(String),
}

impl std::fmt::Display for StoreCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreCheck::NotApplicable => write!(f, "layout has no package store to check"),
            StoreCheck::Complete { required } => {
                write!(f, "store holds all {required} lockfile-required entries")
            }
            StoreCheck::Missing(entry) => write!(f, "store lacks lockfile-required {entry}"),
            StoreCheck::Unverifiable(reason) => write!(f, "store cannot be checked: {reason}"),
        }
    }
}

/// Compare `store_root`'s isolated package store with the lockfile in
/// `lock_root`. The two differ when a candidate source is checked against the
/// checkout it would seed: the clone must satisfy the destination's lockfile.
fn store_check(lock_root: &Path, store_root: &Path, fingerprint: &TreeFingerprint) -> StoreCheck {
    if let Err(reason) = bun_store_inventory(&store_root.join("node_modules")) {
        return StoreCheck::Missing(reason);
    }
    let (store, lock, separators): (&str, &str, &[char]) = match fingerprint.layout.as_str() {
        // Bun names a store entry `<name>@<version>`, with `/` in scoped names
        // written as `+`, and appends `+<hash>` for a peer-dependency variant.
        "bun-isolated" => (".bun", "bun.lock", &['+']),
        // pnpm appends a peer-dependency variant to the entry name after `_`
        // (`_<peers>`, or a hash when that would be too long); the lockfile key
        // writes the same variant in parentheses, so `(` is accepted as well.
        "pnpm-isolated" => (".pnpm", "pnpm-lock.yaml", &['_', '(']),
        _ => return StoreCheck::NotApplicable,
    };
    let lock_path = lock_root.join(lock);
    if !lock_path.is_file() {
        return StoreCheck::Unverifiable(format!(
            "{lock} is absent (a binary bun.lockb cannot be read)"
        ));
    }
    // One launch checks the same lockfile for the destination, each candidate
    // source and the recorded receipt; parse it once while it is unchanged.
    let required = super::launch_memo::lockfile_entries(&lock_path, || {
        super::launch_memo::note_work("lockfile_parse");
        let text = read_bounded(&lock_path).and_then(|bytes| {
            String::from_utf8(bytes).map_err(|error| format!("{lock} is not UTF-8: {error}"))
        })?;
        if store == ".bun" {
            bun_required_store_entries(&text)
        } else {
            pnpm_required_store_entries(&text)
        }
        .map_err(|error| format!("{lock}: {error}"))
    });
    let required = match required {
        Ok(required) => required,
        Err(error) => return StoreCheck::Unverifiable(error),
    };
    let directory = store_root.join("node_modules").join(store);
    let entries: std::collections::BTreeSet<String> = match std::fs::read_dir(&directory) {
        Ok(entries) => entries
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect(),
        Err(error) if error.kind() == io::ErrorKind::NotFound && required.is_empty() => {
            Default::default()
        }
        Err(_) => return StoreCheck::Missing(format!("node_modules/{store}")),
    };
    for entry in required.iter() {
        let present = entries.contains(entry)
            || entries
                .range(entry.clone()..)
                .take_while(|name| name.starts_with(entry.as_str()))
                .any(|name| name[entry.len()..].starts_with(separators));
        if !present {
            return StoreCheck::Missing(format!("node_modules/{store}/{entry}"));
        }
    }
    StoreCheck::Complete {
        required: required.len(),
    }
}

/// Package managers name platforms the way Node's `process.platform` and
/// `process.arch` do, which differs from Rust's names.
fn node_platform() -> (&'static str, &'static str) {
    let os = match std::env::consts::OS {
        "macos" => "darwin",
        "windows" => "win32",
        other => other,
    };
    let cpu = match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "x64",
        "x86" => "ia32",
        other => other,
    };
    (os, cpu)
}

/// npm's `os`/`cpu`/`libc` rule: a `!value` excludes it, and a non-empty list of
/// plain values admits only those. Package managers skip excluded packages, so
/// their absence from the store is expected.
fn platform_admits<'a>(values: impl IntoIterator<Item = &'a str>, current: &str) -> bool {
    let values: Vec<&str> = values.into_iter().collect();
    if values
        .iter()
        .any(|value| value.strip_prefix('!') == Some(current))
    {
        return false;
    }
    let allowed: Vec<&&str> = values
        .iter()
        .filter(|value| !value.starts_with('!'))
        .collect();
    allowed.is_empty() || allowed.iter().any(|value| **value == current)
}

fn json_platform_admits(field: &serde_json::Value, current: &str) -> bool {
    match field {
        serde_json::Value::String(value) => platform_admits([value.as_str()], current),
        serde_json::Value::Array(values) => {
            platform_admits(values.iter().filter_map(|value| value.as_str()), current)
        }
        _ => true,
    }
}

/// A lockfile key's package chain: `astro/sharp/@img/sharp-wasm32` is
/// `["astro", "sharp", "@img/sharp-wasm32"]`.
fn package_chain(key: &str) -> Vec<&str> {
    let mut chain = Vec::new();
    let mut rest = key;
    while !rest.is_empty() {
        let split = if rest.starts_with('@') {
            rest.match_indices('/').nth(1).map(|(index, _)| index)
        } else {
            rest.find('/')
        };
        match split {
            Some(index) => {
                chain.push(&rest[..index]);
                rest = &rest[index + 1..];
            }
            None => {
                chain.push(rest);
                rest = "";
            }
        }
    }
    chain
}

/// bun.lock keys a package nested under `parent` as `parent/name` when it
/// differs from the hoisted copy. Resolve `name` from `scope` the way Node
/// resolves `node_modules`: the innermost key that exists wins.
fn bun_resolve<'a>(
    packages: &'a serde_json::Map<String, serde_json::Value>,
    scope: &str,
    name: &str,
) -> Option<&'a String> {
    let mut chain = package_chain(scope);
    loop {
        let key = if chain.is_empty() {
            name.to_string()
        } else {
            format!("{}/{name}", chain.join("/"))
        };
        if let Some((key, _)) = packages.get_key_value(&key) {
            return Some(key);
        }
        chain.pop()?;
    }
}

fn split_spec(spec: &str) -> Option<(&str, &str)> {
    let index = spec.rfind('@').filter(|index| *index > 0)?;
    Some((&spec[..index], &spec[index + 1..]))
}

/// Store entries (`<name with + for />@<version>`) that `bun install` creates
/// on this platform for a text bun.lock, found without running Bun.
///
/// Bun's `packages` map also lists packages for other platforms and packages
/// reachable only through them; a store legitimately lacks those. So walk the
/// dependency graph from the workspaces, skip packages whose `os`/`cpu` exclude
/// this platform, and do not descend into them. Registry versions start with a
/// digit; `file:`, `link:`, Git and workspace packages are not store entries
/// named by version and are not required here.
fn bun_required_store_entries(text: &str) -> Result<std::collections::BTreeSet<String>, String> {
    let lock = crate::jsonc::parse_jsonc_value(text)?;
    let packages = lock["packages"].as_object().ok_or("no packages map")?;
    let workspaces = lock["workspaces"].as_object().ok_or("no workspaces map")?;
    let (os, cpu) = node_platform();
    let mut pending = Vec::new();
    let mut add = |scope: &str, name: &str, optional: bool| -> Result<(), String> {
        match bun_resolve(packages, scope, name) {
            Some(key) => pending.push(key.clone()),
            None if optional => {}
            None => {
                return Err(format!(
                    "dependency {name} of {scope:?} has no packages entry"
                ))
            }
        }
        Ok(())
    };
    for (path, workspace) in workspaces {
        // Workspace-specific versions are keyed under the member's package name.
        let scope = if path.is_empty() {
            ""
        } else {
            workspace["name"].as_str().unwrap_or_default()
        };
        for (section, optional) in [
            ("dependencies", false),
            ("devDependencies", false),
            ("optionalDependencies", true),
        ] {
            for name in workspace[section]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(name, _)| name)
            {
                add(scope, name, optional)?;
            }
        }
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut required = std::collections::BTreeSet::new();
    while let Some(key) = pending.pop() {
        if !seen.insert(key.clone()) {
            continue;
        }
        let entry = packages[&key]
            .as_array()
            .ok_or_else(|| format!("packages entry {key} is not an array"))?;
        let spec = entry
            .first()
            .and_then(|spec| spec.as_str())
            .ok_or_else(|| format!("packages entry {key} has no name@version"))?;
        let (name, version) =
            split_spec(spec).ok_or_else(|| format!("packages entry {key} has no version"))?;
        let empty = serde_json::Map::new();
        let meta = entry
            .iter()
            .skip(1)
            .find_map(|value| value.as_object())
            .unwrap_or(&empty);
        let null = serde_json::Value::Null;
        if !json_platform_admits(meta.get("os").unwrap_or(&null), os)
            || !json_platform_admits(meta.get("cpu").unwrap_or(&null), cpu)
            || (os == "linux" && !json_platform_admits(meta.get("libc").unwrap_or(&null), "glibc"))
        {
            continue;
        }
        if version.starts_with(|c: char| c.is_ascii_digit()) {
            required.insert(format!("{}@{version}", name.replace('/', "+")));
        }
        let mut pending_here = Vec::new();
        for (section, optional) in [("dependencies", false), ("optionalDependencies", true)] {
            for dependency in meta
                .get(section)
                .and_then(|value| value.as_object())
                .into_iter()
                .flatten()
                .map(|(name, _)| name)
            {
                match bun_resolve(packages, &key, dependency) {
                    Some(resolved) => pending_here.push(resolved.clone()),
                    None if optional => {}
                    None => {
                        return Err(format!(
                            "dependency {dependency} of {key} has no packages entry"
                        ))
                    }
                }
            }
        }
        pending.extend(pending_here);
    }
    Ok(required)
}

/// Store entries (`<name with + for />@<version>`) for a pnpm-lock.yaml (v6
/// or v9), read without running pnpm. pnpm marks packages reachable only
/// through optional dependencies `optional: true` and may skip them, and it
/// skips packages whose `os`/`cpu`/`libc` exclude this platform; neither is
/// required. Older key formats (`/name/1.0.0`) are reported as unsupported.
fn pnpm_required_store_entries(text: &str) -> Result<std::collections::BTreeSet<String>, String> {
    #[derive(Default)]
    struct Block {
        optional: bool,
        fields: std::collections::BTreeMap<String, Vec<String>>,
    }
    fn unquote(value: &str) -> String {
        let value = value.trim();
        if let Some(inner) = value.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')) {
            inner.replace("''", "'")
        } else if value.starts_with('"') {
            serde_json::from_str(value).unwrap_or_else(|_| value.to_string())
        } else {
            value.to_string()
        }
    }
    let mut sections: std::collections::BTreeMap<&str, Vec<(String, Block)>> =
        std::collections::BTreeMap::new();
    let mut section: Option<&str> = None;
    let mut list_field: Option<String> = None;
    for line in text.lines() {
        let content = line.trim_end();
        if content.trim().is_empty() || content.trim_start().starts_with('#') {
            continue;
        }
        let indent = content.len() - content.trim_start().len();
        let content = content.trim_start();
        if indent == 0 {
            section = match content {
                "packages:" => Some("packages"),
                "snapshots:" => Some("snapshots"),
                _ => None,
            };
            continue;
        }
        let Some(name) = section else { continue };
        let blocks = sections.entry(name).or_default();
        if indent == 2 {
            let key = content
                .strip_suffix(": {}")
                .or_else(|| content.strip_suffix(':'))
                .ok_or_else(|| format!("unsupported {name} entry: {content}"))?;
            blocks.push((unquote(key), Block::default()));
            list_field = None;
            continue;
        }
        let Some((_, block)) = blocks.last_mut() else {
            continue;
        };
        if indent == 4 {
            list_field = None;
            let Some((field, value)) = content.split_once(':') else {
                continue;
            };
            let value = value.trim();
            match field {
                "optional" => block.optional = value == "true",
                "os" | "cpu" | "libc" if value.is_empty() => list_field = Some(field.into()),
                "os" | "cpu" | "libc" => {
                    let values = value
                        .strip_prefix('[')
                        .and_then(|value| value.strip_suffix(']'))
                        .ok_or_else(|| format!("unsupported {field} value: {value}"))?;
                    block.fields.insert(
                        field.into(),
                        values
                            .split(',')
                            .map(unquote)
                            .filter(|v| !v.is_empty())
                            .collect(),
                    );
                }
                _ => {}
            }
        } else if let (Some(field), Some(item)) = (&list_field, content.strip_prefix("- ")) {
            block
                .fields
                .entry(field.clone())
                .or_default()
                .push(unquote(item));
        }
    }
    // Keys look like `name@1.0.0`, `/name@1.0.0` (v6) or `name@1.0.0(peer@2.0.0)`.
    fn base(key: &str) -> Result<(String, String), String> {
        let key = key.strip_prefix('/').unwrap_or(key);
        let key = key.split('(').next().unwrap_or(key);
        let (name, version) = split_spec(key)
            .ok_or_else(|| format!("unsupported pnpm-lock.yaml key format: {key}"))?;
        Ok((name.to_string(), version.to_string()))
    }
    let packages = sections.remove("packages").unwrap_or_default();
    let snapshots = sections.remove("snapshots");
    let platform: std::collections::BTreeMap<(String, String), Block> = packages
        .into_iter()
        .map(|(key, block)| base(&key).map(|base| (base, block)))
        .collect::<Result<_, _>>()?;
    let (os, cpu) = node_platform();
    let admits = |block: &Block| {
        let field = |name: &str| {
            block
                .fields
                .get(name)
                .into_iter()
                .flatten()
                .map(String::as_str)
        };
        platform_admits(field("os"), os)
            && platform_admits(field("cpu"), cpu)
            && (os != "linux" || platform_admits(field("libc"), "glibc"))
    };
    let mut required = std::collections::BTreeSet::new();
    // pnpm v9 lists each installed variant under `snapshots`; v6 has only `packages`.
    let entries: Vec<(String, String, bool)> = match &snapshots {
        Some(snapshots) => snapshots
            .iter()
            .map(|(key, block)| {
                let (name, version) = base(key)?;
                let excluded = platform
                    .get(&(name.clone(), version.clone()))
                    .is_some_and(|package| !admits(package));
                Ok((name, version, block.optional || excluded))
            })
            .collect::<Result<_, String>>()?,
        None => platform
            .iter()
            .map(|((name, version), block)| {
                (
                    name.clone(),
                    version.clone(),
                    block.optional || !admits(block),
                )
            })
            .collect(),
    };
    for (name, version, skipped) in entries {
        if !skipped && version.starts_with(|c: char| c.is_ascii_digit()) {
            required.insert(format!("{}@{version}", name.replace('/', "+")));
        }
    }
    Ok(required)
}

/// Find dependency roots outside dependency trees. Isolated managers and even
/// hoisted installs with version conflicts can create workspace-local roots.
/// An isolated/hoisted layout label alone cannot identify all installed roots.
fn module_directories(root: &Path) -> Result<Vec<PathBuf>, String> {
    fn exact_spelling(
        root: &Path,
        relative: &Path,
        listings: &mut BTreeMap<PathBuf, BTreeSet<OsString>>,
    ) -> io::Result<bool> {
        let mut parent = root.to_path_buf();
        for component in relative.components() {
            let names = match listings.entry(parent.clone()) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => entry.insert(
                    std::fs::read_dir(&parent)?
                        .map(|child| child.map(|child| child.file_name()))
                        .collect::<io::Result<_>>()?,
                ),
            };
            if !names.contains(component.as_os_str()) {
                return Ok(false);
            }
            parent.push(component);
        }
        Ok(true)
    }
    let mut paths = Vec::new();
    let mut listings = BTreeMap::new();
    'packages: for package in workspace_packages(root)? {
        let mut directory = root.to_path_buf();
        for component in package.components() {
            directory.push(component);
            match std::fs::symlink_metadata(&directory) {
                Ok(metadata) if metadata.is_dir() => {}
                Ok(_) => continue 'packages,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue 'packages,
                Err(error) => return Err(error.to_string()),
            }
            if skip_project_walk_name(&directory)
                || super::hydration_context::excluded_directory(&directory)
            {
                continue 'packages;
            }
        }
        let relative = package.join("node_modules");
        let path = root.join(&relative);
        let metadata = match std::fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.to_string()),
        };
        // A probe on a case-insensitive filesystem can find a differently named
        // source tree. Verify the spelling before treating it as removable.
        if !exact_spelling(root, &relative, &mut listings).map_err(|e| e.to_string())? {
            continue;
        }
        if let Err(error) = super::refuse_tracked_hydration_directory(root, &relative) {
            eprintln!("[{PREFRONTAL_MODULE_ID}] {error}");
            continue;
        }
        if !metadata.is_dir() {
            return Err(format!(
                "worktree_node_install_incomplete: expected a real directory at {}",
                path.display()
            ));
        }
        paths.push(relative);
    }
    paths.sort();
    Ok(paths)
}

pub(super) fn ready(root: &Path) -> bool {
    inputs(root, None).is_ok_and(|(expected, _)| installed(root, &expected))
}

pub(super) fn record_install(root: &Path) -> Result<(), String> {
    let _lease = tree_lease(root, true)?;
    let directories = module_directories(root)?;
    let mut facts = BTreeMap::new();
    for path in &directories {
        if !clean_tree(&root.join(path))? {
            return Err("worktree_node_install_incomplete: excluded caches or embedded worktrees prevent source reuse".into());
        }
        facts.insert(
            path.clone(),
            TreeFacts {
                payload_bytes: None,
                clean_tree: true,
            },
        );
    }
    let (fingerprint, _) = inputs(root, None)?;
    record_with_directories(root, fingerprint, Some(directories), &facts)
}

fn source_path_missing(path: &Path) -> bool {
    // A dangling symlink or a path we cannot inspect still needs the usual checks.
    std::fs::symlink_metadata(path).is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
}

fn record(
    root: &Path,
    fingerprint: TreeFingerprint,
    known: &BTreeMap<PathBuf, TreeFacts>,
) -> Result<(), String> {
    record_with_directories(root, fingerprint, None, known)
}

/// Write `root`'s receipt and register it as a source. Reuse an inventory the
/// caller already took of this tree. `known` can omit directories for which
/// the caller did not measure bytes or check for excluded caches and nested worktrees.
fn record_with_directories(
    root: &Path,
    fingerprint: TreeFingerprint,
    directories: Option<Vec<PathBuf>>,
    known: &BTreeMap<PathBuf, TreeFacts>,
) -> Result<(), String> {
    check_workspace_destinations(root)?;
    if !std::fs::symlink_metadata(root.join("node_modules")).is_ok_and(|metadata| metadata.is_dir())
        && !installed_without_node_modules(root)
    {
        return Err(
            "worktree_node_install_incomplete: expected a real node_modules directory".into(),
        );
    }
    // A receipt certifies the tree for later reuse and cloning, so it must
    // never certify a store that lacks a package the lockfile requires. A
    // lockfile this check cannot read is recorded, but such a checkout is never
    // offered as a clone source (source selection repeats the check).
    match store_check(root, root, &fingerprint) {
        StoreCheck::Missing(entry) => {
            return Err(format!(
                "worktree_node_store_incomplete: {} lacks {entry}, which the lockfile requires",
                root.display()
            ))
        }
        StoreCheck::Unverifiable(reason) => eprintln!(
            "[{PREFRONTAL_MODULE_ID}] node_modules hydration: {}: recording receipt without a store check ({reason}); this checkout cannot seed clones",
            root.display()
        ),
        StoreCheck::NotApplicable | StoreCheck::Complete { .. } => {}
    }
    let directories = match directories {
        Some(paths) => paths,
        None => module_directories(root)?,
    };
    let directories = directories
        .into_iter()
        .map(|path| {
            let directory_identity = installed_directory_identity(&root.join(&path)).ok_or(
                "worktree_node_install_incomplete: package manager produced no node_modules",
            )?;
            let facts = known.get(&path).copied().unwrap_or_default();
            Ok(InstalledDirectory {
                path,
                directory_identity,
                payload_bytes: facts.payload_bytes,
                clean_tree: facts.clean_tree,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    bun_store_snapshots(root, &directories)
        .map_err(|reason| format!("worktree_node_store_incomplete: {reason}"))?;
    let clonable =
        holds_root_modules(&directories) && !uses_plug_and_play(root, &fingerprint.manager);
    let admin = admin(root)?;
    atomic_state(
        &admin.join(RECEIPT),
        &InstallReceipt {
            fingerprint: fingerprint.clone(),
            directories,
        },
    )?;
    failed_install::forget_copy(&admin)?;
    if !clonable {
        return Ok(());
    }
    // The bounded registry lets later tasks reuse a completed worker install
    // without changing or blessing the operator's primary dependency tree.
    let _lock = SOURCES_LOCK.lock().map_err(|e| e.to_string())?;
    let common = super::discover_git_common_directory(root)?;
    let registry = Path::new(&common).join(SOURCES);
    let mut sources: Vec<Source> = read_state(&registry).unwrap_or_default();
    sources.retain(|source| {
        let path = Path::new(&source.worktree);
        path != root && !source_path_missing(path)
    });
    sources.push(Source {
        worktree: root.to_string_lossy().into_owned(),
        fingerprint,
    });
    if sources.len() > 32 {
        sources.drain(..sources.len() - 32);
    }
    atomic_state(&registry, &sources)
}

fn unwanted_name(path: &Path) -> bool {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    name.starts_with(".old_modules-")
        || EXCLUDED_DIRS.contains(&name.as_ref())
        || matches!(name.as_ref(), ".git" | "implementation-worktrees")
}

pub(super) fn skip_project_walk_name(path: &Path) -> bool {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    matches!(
        name.as_ref(),
        "node_modules" | "dist" | "target" | ".cortexkit"
    ) || name.starts_with(".node_modules.hydrating-")
        || unwanted_name(path)
}

#[path = "worktree_node_hydration/clean_tree.rs"]
mod clean_tree;
use clean_tree::{clean_tree, clean_tree_payload};

#[path = "worktree_node_hydration/failed_install.rs"]
mod failed_install;
pub(super) use failed_install::{copy_notice, failure_notice};

/// The caller credits the write ledger after a successful clone, from the
/// source receipt's byte count rather than a walk of the source.
fn clone_tree(source: &Path, destination: &Path) -> Result<bool, String> {
    #[cfg(any(test, feature = "test-support"))]
    CLONE_SOURCES.with(|sources| {
        if let Some(sources) = sources.borrow_mut().as_mut() {
            sources.push(source.to_path_buf());
        }
    });
    #[cfg(any(test, feature = "test-support"))]
    if let Some(clone) = TEST_CLONE.with(std::cell::Cell::get) {
        return clone(source, destination);
    }
    // Linux FICLONE/Windows block-clone backends recurse file by file. Package
    // managers are the fallback there; APFS clonefile clones a directory with
    // one syscall, keeping relative symlinks intact.
    #[cfg(target_os = "macos")]
    {
        match cortexkit_cow::backend(cortexkit_cow::BackendKind::Apfs).start(source, destination) {
            Ok(()) => return Ok(true),
            Err(_) => {
                super::clear_partial_hydration_temp(destination)?;
            }
        }
    }
    #[cfg(not(target_os = "macos"))]
    let _ = (source, destination);
    Ok(false)
}

fn install_command(manager: &str, version: &str, executable: &str, scripts: bool) -> String {
    let mut command = match manager {
        "npm" => format!("{} ci", super::push_protection::shell_quote(executable)),
        "yarn" if !version.starts_with("1.") => format!(
            "{} install --immutable",
            super::push_protection::shell_quote(executable)
        ),
        _ => format!(
            "{} install --frozen-lockfile",
            super::push_protection::shell_quote(executable)
        ),
    };
    if !scripts {
        if manager == "yarn" && !version.starts_with("1.") {
            command = format!("YARN_ENABLE_SCRIPTS=0 {command}");
        } else {
            command.push_str(" --ignore-scripts");
        }
    }
    command
}

pub(super) fn hydrate(
    worktree: &TaskWorktree,
    config: &WorktreesConfig,
    before_remove: Option<HydrationRemovalHook<'_>>,
    existing: ExistingDependencies,
    notes: &mut Vec<String>,
    listed: &mut BeforeDependencies,
) -> Result<TreeFingerprint, String> {
    if existing == ExistingDependencies::MayReplace {
        copy_before_dependencies_recorded(&worktree.repo_root, &worktree.path, listed);
    }
    hydrate_recorded(worktree, config, before_remove, None, existing, notes)
}

fn hydrate_recorded(
    task_worktree: &TaskWorktree,
    config: &WorktreesConfig,
    before_remove: Option<HydrationRemovalHook<'_>>,
    tool: Option<&Path>,
    existing: ExistingDependencies,
    notes: &mut Vec<String>,
) -> Result<TreeFingerprint, String> {
    let repo = &task_worktree.repo_root;
    let worktree = &task_worktree.path;
    let root = Path::new(worktree);
    let primary = Path::new(repo);
    let _destination_lease = tree_lease(root, true)?;
    // Task retries and restored worktrees can validate dependencies without
    // creating a new checkout. Restore links to the primary checkout's sibling
    // directories before accepting an existing install receipt.
    if let Some(parent) = root.parent() {
        super::ensure_sibling_links(repo, parent);
    }
    let role = if root == primary {
        InputRoot::Primary
    } else {
        InputRoot::Task
    };
    let (mut expected, executable, paths) = inputs_with_paths(root, tool, role)?;
    // Check even absent directories: the index can contain a deleted tracked
    // file that a package-manager install would otherwise overwrite.
    check_workspace_destinations(root)?;
    if installed(root, &expected) {
        return Ok(expected);
    }
    let kept_directories = (existing == ExistingDependencies::Keep)
        .then(|| module_directories(root))
        .transpose()?;
    if let Some(directories) = kept_directories.filter(|paths| !paths.is_empty()) {
        // A worker has already used this checkout and may still have processes
        // reading its packages, so its tree is never removed or replaced here.
        // Only a store the lockfile check proves broken is refused; a tree that
        // cannot be checked is kept as it is so the revival can proceed.
        let local_sources_match_receipt = if expected.local_dependencies_present {
            read_state::<InstallReceipt>(&admin(root)?.join(RECEIPT)).is_some_and(|receipt| {
                receipt.fingerprint.local_dependencies_present
                    && receipt.fingerprint.local_dependencies_sha256
                        == expected.local_dependencies_sha256
            })
        } else {
            true
        };
        let check = store_check(root, root, &expected);
        let kept = match &check {
            StoreCheck::Missing(_) => {
                return Err(format!(
                    "{REPLACEMENT_REFUSED}: {} already has node_modules that a worker may be using, and its {check}; remove its node_modules or run a frozen install there to repair it",
                    root.display()
                ))
            }
            StoreCheck::Complete { .. } if !local_sources_match_receipt => {
                "kept unverified: local package sources changed since its install receipt".into()
            }
            StoreCheck::Complete { .. } if failed_install::holds_copy(root)? => {
                "kept unverified: copied from the main checkout after a failed install".into()
            }
            StoreCheck::Complete { .. } => {
                match record_with_directories(root, expected.clone(), Some(directories), &BTreeMap::new()) {
                    Ok(()) => format!("re-recorded its receipt; {check}"),
                    Err(error) => format!("kept unverified: receipt not re-recorded: {error}"),
                }
            }
            StoreCheck::NotApplicable | StoreCheck::Unverifiable(_) => {
                format!("kept unverified: {check}")
            }
        };
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] node_modules hydration: {} {} {}: kept the existing tree in {} ({kept})",
            expected.manager,
            expected.manager_version,
            expected.layout,
            root.display(),
        );
        return Ok(expected);
    }
    // A source's observed layout is part of its receipt, but it must also match
    // the worker's lock and manifest inputs before it can seed this checkout.
    let primary_layout = (primary != root)
        .then(|| paths.matching_layout(primary, &expected))
        .flatten();
    let primary_inputs_match = primary_layout.is_some();
    if let Some(layout) = primary_layout {
        expected.layout = layout;
    }
    let common = super::discover_git_common_directory(primary)?;
    let sources: Vec<Source> = read_state(&Path::new(&common).join(SOURCES)).unwrap_or_default();
    let primary_path = primary.to_path_buf();
    let mut registered: Vec<PathBuf> = sources
        .into_iter()
        .rev()
        .filter(|source| source.fingerprint == expected)
        .map(|source| PathBuf::from(source.worktree))
        .filter(|path| *path != primary_path && path != root)
        .fold(Vec::new(), |mut unique, path| {
            if !unique.contains(&path) {
                unique.push(path);
            }
            unique
        });
    registered.retain(|path| !source_path_missing(path));
    // Only ask the ledger when a registered source exists, so hydration with
    // nothing to choose from does not read the task table.
    let states = if registered.is_empty() {
        Vec::new()
    } else {
        source_task_states(&registered)
    };
    let candidates = std::iter::once((primary_path, None)).chain(
        registered
            .into_iter()
            .zip(states)
            .map(|(path, state)| (path, Some(state))),
    );
    let temp = root.join(format!(
        ".node_modules.hydrating-{}-{}",
        std::process::id(),
        super::next_hydrate_nonce()
    ));
    super::refuse_tracked_hydration_directory(root, temp.strip_prefix(root).unwrap())?;
    struct RemoveTemp(PathBuf, PathBuf);
    impl Drop for RemoveTemp {
        fn drop(&mut self) {
            if super::refuse_tracked_hydration_directory(
                &self.0,
                self.1.strip_prefix(&self.0).unwrap(),
            )
            .is_ok()
            {
                let _ = std::fs::remove_dir_all(&self.1);
            }
        }
    }
    let _temporary = RemoveTemp(root.to_path_buf(), temp.clone());
    let mut choice = "no complete source receipt matching lockfile, manager version and layout";
    let reject = |candidate: &Path, reason: &str| {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] node_modules hydration: {}: rejected source {}: {reason}",
            root.display(),
            candidate.display()
        );
    };
    for (candidate, state) in candidates {
        if candidate == root {
            continue;
        }
        if super::discover_git_common_directory(&candidate).as_deref() != Ok(common.as_str()) {
            reject(&candidate, "not a checkout of this repository");
            continue;
        }
        // The primary checkout is a source only through its own receipt. Any
        // other checkout must belong to tasks that have all finished.
        let provenance = match &state {
            None => "primary checkout".to_string(),
            Some(SourceTaskState::Terminal { task_id }) => format!("terminal task {task_id}"),
            Some(SourceTaskState::Active { task_id, state }) => {
                reject(
                    &candidate,
                    &format!("task {task_id} is {state}; a live checkout can change under a clone"),
                );
                choice = "registered sources belong to live or unknown tasks";
                continue;
            }
            Some(SourceTaskState::Unknown) => {
                reject(
                    &candidate,
                    "no terminal task in the ledger owns this checkout",
                );
                choice = "registered sources belong to live or unknown tasks";
                continue;
            }
        };
        let _source_lease = match tree_lease(&candidate, false) {
            Ok(lease) => lease,
            Err(reason) => {
                reject(&candidate, &reason);
                choice = "source is being installed, cloned or purged";
                continue;
            }
        };
        // Matching lockfiles and manifests do not prove that local file/link
        // packages still have the same contents. Check the complete receipt too.
        let receipt = match state {
            None if primary_inputs_match => {
                installed_receipt_with_manifests(&candidate, &expected, Some(&paths.manifests))
            }
            None => None,
            Some(_) => installed_receipt(&candidate, &expected),
        };
        let Some(mut receipt) = receipt else {
            reject(
                &candidate,
                "no receipt matching this lockfile, manager version and layout, or its recorded tree changed",
            );
            continue;
        };
        if !holds_root_modules(&receipt.directories)
            || uses_plug_and_play(&candidate, &expected.manager)
        {
            reject(&candidate, "its packages aren't in node_modules");
            choice = "source has no node_modules to clone";
            continue;
        }
        let stores = match bun_store_snapshots(&candidate, &receipt.directories) {
            Ok(stores) => stores,
            Err(reason) => {
                reject(&candidate, &reason);
                choice = "source has a hollow or unreadable bun store";
                continue;
            }
        };
        // The receipt only proves the store is unchanged since it was recorded;
        // check the store against the lockfile this checkout must satisfy.
        match store_check(root, &candidate, &expected) {
            StoreCheck::Complete { .. } | StoreCheck::NotApplicable => {}
            check => {
                reject(&candidate, &check.to_string());
                choice = "source stores do not satisfy the lockfile";
                continue;
            }
        }
        // A receipt that already carries a clean mark spares the full walk;
        // an older receipt is walked, and a clean result is stored in it below.
        let mut learned = false;
        let mut dirty = false;
        for directory in &mut receipt.directories {
            if directory.clean_tree {
                continue;
            }
            let path = candidate.join(&directory.path);
            let clean = if directory.payload_bytes.is_none() {
                clean_tree_payload(&path).map(|bytes| {
                    directory.payload_bytes = bytes;
                    bytes.is_some()
                })
            } else {
                clean_tree(&path)
            };
            if !clean.unwrap_or(false) {
                dirty = true;
                break;
            }
            directory.clean_tree = true;
            learned = true;
        }
        if dirty {
            reject(
                &candidate,
                "contains excluded caches, migration leftovers or embedded worktrees",
            );
            choice = "source contains excluded caches, migration leftovers or embedded worktrees";
            continue;
        }
        let mut cloned = true;
        let mut facts = BTreeMap::new();
        for directory in &mut receipt.directories {
            super::refuse_tracked_hydration_directory(&candidate, &directory.path)?;
            super::refuse_tracked_hydration_directory(root, &directory.path)?;
            let source = candidate.join(&directory.path);
            let staged = temp.join(&directory.path);
            std::fs::create_dir_all(staged.parent().unwrap()).map_err(|e| e.to_string())?;
            if !clone_tree(&source, &staged)? {
                cloned = false;
                break;
            }
            // The ledger counts the logical bytes a clone makes visible. The
            // source receipt holds that number; only an older receipt without
            // it costs a walk, and the result is stored in it below.
            let payload_bytes = *directory.payload_bytes.get_or_insert_with(|| {
                learned = true;
                crate::tracked_io::tree_payload(&source)
            });
            crate::tracked_io::credit(
                prefrontal_core::write_ledger::Domain::NodeModulesClone,
                "",
                payload_bytes,
                0,
            );
            facts.insert(
                directory.path.clone(),
                TreeFacts {
                    payload_bytes: Some(payload_bytes),
                    clean_tree: true,
                },
            );
        }
        if cloned {
            // Validate the staged tree before publication or receipt recording.
            // This also catches a source changed by an external package tool.
            let validation = verify_bun_clone(&stores, &temp, &receipt.directories)
                .and_then(|()| verify_bun_clone(&stores, &candidate, &receipt.directories));
            if let Err(reason) = validation {
                reject(&candidate, &reason);
                choice = "bun store changed or was incompletely cloned";
                super::clear_partial_hydration_temp(&temp)?;
                continue;
            }
            if learned {
                // Store what this clone had to compute, so the next clone from
                // this source skips the walks. The shared lease is still held
                // and the bun store was just rechecked, so the receipt still
                // describes this tree. A failed write costs only the next walk.
                if let Err(error) =
                    admin(&candidate).and_then(|admin| atomic_state(&admin.join(RECEIPT), &receipt))
                {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] node_modules hydration: {}: could not store the byte count and clean mark in its receipt: {error}",
                        candidate.display()
                    );
                }
            }
            remove_module_directories(root, before_remove)?;
            for directory in &receipt.directories {
                super::refuse_tracked_hydration_directory(root, &directory.path)?;
                let destination = root.join(&directory.path);
                std::fs::create_dir_all(destination.parent().unwrap())
                    .map_err(|e| e.to_string())?;
                std::fs::rename(temp.join(&directory.path), destination)
                    .map_err(|e| e.to_string())?;
            }
            record(root, expected.clone(), &facts)?;
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] node_modules hydration: {} {} {}: directory CoW clone into {} from {} ({provenance}; {})",
                expected.manager,
                expected.manager_version,
                expected.layout,
                root.display(),
                candidate.display(),
                store_check(root, root, &expected)
            );
            return Ok(expected);
        }
        super::refuse_tracked_hydration_directory(root, temp.strip_prefix(root).unwrap())?;
        super::clear_partial_hydration_temp(&temp)?;
        reject(&candidate, "directory CoW clone unavailable");
        choice = "directory CoW clone unavailable; package-manager install replaces file-by-file copying";
    }
    let source = primary_inputs_match.then_some(primary);
    let mut copy = |error, hook| {
        failed_install::copy_instead(root, source, &temp, config, &expected, error, notes, hook)
    };
    if let Err(error) = super::prepare::refuse_install_without_setup(primary, config) {
        if !super::node_record::node_install_is_off(&error) {
            return Err(error);
        }
        copy(error, before_remove)?;
        return Ok(expected);
    }
    remove_module_directories(root, before_remove)?;
    let scripts = super::prepare::project_install_runs_scripts(primary, config)?;
    let command = install_command(
        &expected.manager,
        &expected.manager_version,
        &executable,
        scripts,
    );
    #[cfg(all(test, target_os = "macos"))]
    let command = if std::env::var_os("PREFRONTAL_HYDRATION_MEASURE_ROOT").is_some() {
        format!("/usr/bin/time -l {command}")
    } else {
        command
    };
    eprintln!("[{PREFRONTAL_MODULE_ID}] node_modules hydration: {} {} {}: frozen install into {} ({choice}); excluded .old_modules-*, {}", expected.manager, expected.manager_version, expected.layout, root.display(), EXCLUDED_DIRS.join(", "));
    if let Err(error) = super::prepare::run_node_install(task_worktree, config, command) {
        copy(error, None)?;
        return Ok(expected);
    }
    // Count each installed tree once and keep the number in the receipt, so
    // every later clone from this checkout credits it without a walk.
    let directories = module_directories(root)?;
    let (facts, clean) = clean_tree::installed_facts(root, &directories);
    let package: serde_json::Value =
        serde_json::from_slice(&read_bounded(&root.join("package.json"))?)
            .map_err(|e| e.to_string())?;
    expected.layout = layout(root, &expected.manager, &package)?;
    clean?;
    record_with_directories(root, expected.clone(), Some(directories), &facts)?;
    Ok(expected)
}

fn remove_module_directories(
    root: &Path,
    before_remove: Option<HydrationRemovalHook<'_>>,
) -> Result<(), String> {
    check_workspace_destinations(root)?;
    let directories = module_directories(root)?;
    // Let the hook save task-declared evidence under every root first. If any
    // preservation fails, no dependency root (and no evidence) is removed.
    if let Some(hook) = before_remove {
        for path in &directories {
            let relative = path.to_string_lossy();
            #[cfg(windows)]
            let relative = relative.replace('\\', "/");
            hook(&relative, &root.join(path))?;
        }
    }
    for path in &directories {
        super::refuse_tracked_hydration_directory(root, path)?;
    }
    for path in directories {
        super::refuse_tracked_hydration_directory(root, &path)?;
        std::fs::remove_dir_all(root.join(path)).map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "worktree_node_hydration_source_tests.rs"]
mod source_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// A text bun.lock for the fixture's single registry package. The fixture
    /// tool installs it as `node_modules/.bun/pkg@1.0.0`, the entry Bun creates.
    const FIXTURE_LOCK: &str = r#"{
  "lockfileVersion": 1,
  "configVersion": 1,
  "workspaces": {
    "": {
      "dependencies": {
        "pkg": "1.0.0",
      },
    },
  },
  "packages": {
    "pkg": ["pkg@1.0.0", "", {}, "sha512-fixture"],
  }
}
"#;

    pub(super) struct Fixture {
        _root: tempfile::TempDir,
        pub(super) primary: PathBuf,
        tool: PathBuf,
        config: WorktreesConfig,
    }

    fn tool_script(tool: &Path) -> PathBuf {
        #[cfg(windows)]
        return tool.with_extension("fake-tool.sh");
        #[cfg(unix)]
        return tool.to_owned();
    }

    pub(super) fn fixture() -> Fixture {
        std::fs::create_dir_all(prefrontal_test_support::scratch_root()).unwrap();
        let root = tempfile::Builder::new()
            .prefix("node-hydration-")
            .tempdir_in(prefrontal_test_support::scratch_root())
            .unwrap();
        let primary =
            super::super::task_checkout::resolve_checkout_path(root.path()).join("primary");
        std::fs::create_dir_all(&primary).unwrap();
        let git = |args: &[&str]| super::super::git(&primary.to_string_lossy(), args).unwrap();
        git(&["init", "-q", "-b", "main"]);
        // Hydration compares the bytes on disk. A system autocrlf setting could
        // rewrite the lockfile at checkout and leave it dirty under worker Git,
        // which reads the repository config but not the system config.
        git(&["config", "core.autocrlf", "false"]);
        git(&["config", "user.email", "fixture@example.invalid"]);
        git(&["config", "user.name", "Fixture"]);
        std::fs::write(primary.join("package.json"), r#"{"private":true,"packageManager":"bun@1.4.2","workspaces":[],"dependencies":{"pkg":"1.0.0"}}"#).unwrap();
        std::fs::write(primary.join("bun.lock"), FIXTURE_LOCK).unwrap();
        std::fs::write(primary.join(".gitignore"), "node_modules/\n").unwrap();
        git(&["add", "package.json", "bun.lock", ".gitignore"]);
        git(&["commit", "-qm", "fixture inputs"]);
        let tool = prefrontal_test_support::write_fake_tool(root.path(), "fixture-bun", "#!/bin/sh\nif test \"$1\" = --version; then echo 1.4.2; exit 0; fi\nprintf '%s\\n' \"$*\" >> \"$(git rev-parse --absolute-git-dir)/node-install-trace\"\nmkdir -p node_modules/.bun/pkg@1.0.0/node_modules/pkg\nprintf package > node_modules/.bun/pkg@1.0.0/node_modules/pkg/index.js\nln -s .bun/pkg@1.0.0/node_modules/pkg node_modules/pkg\n").unwrap();
        let config = WorktreesConfig {
            root: Some(root.path().join("workers").to_string_lossy().into_owned()),
            hydrate_copy: vec!["node_modules".into()],
            ..Default::default()
        };
        hydrate_with_tool(
            &primary.to_string_lossy(),
            &primary.to_string_lossy(),
            &config,
            None,
            Some(&tool),
            ExistingDependencies::MayReplace,
        )
        .unwrap();
        Fixture {
            _root: root,
            primary,
            tool,
            config,
        }
    }

    pub(super) fn worker(fixture: &Fixture, id: &str) -> TaskWorktree {
        super::super::create_task_worktree(
            &fixture.config,
            id,
            "node hydration",
            &fixture.primary.to_string_lossy(),
        )
        .unwrap()
        .unwrap()
    }

    fn hydrate_with_tool(
        repo: &str,
        path: &str,
        config: &WorktreesConfig,
        before_remove: Option<HydrationRemovalHook<'_>>,
        tool: Option<&Path>,
        existing: ExistingDependencies,
    ) -> Result<TreeFingerprint, String> {
        let base = super::super::git(path, &["rev-parse", "HEAD"])?;
        let record = TaskWorktree::new(
            path.into(),
            String::new(),
            base,
            repo.into(),
            false,
            false,
            vec![],
        );
        hydrate_recorded(
            &record,
            config,
            before_remove,
            tool,
            existing,
            &mut Vec::new(),
        )
    }

    pub(super) fn hydrate_worker(fixture: &Fixture, worker: &TaskWorktree) -> TreeFingerprint {
        hydrate_recorded(
            worker,
            &fixture.config,
            None,
            Some(&fixture.tool),
            ExistingDependencies::MayReplace,
            &mut Vec::new(),
        )
        .unwrap()
    }

    #[test]
    fn frozen_install_keeps_the_linked_worktrees_recorded_base() {
        let fixture = fixture();
        let worker = worker(&fixture, "bg_frozen_install_scope");
        assert!(worker.git_admin_id.is_some());
        std::fs::remove_dir_all(fixture.primary.join("node_modules")).unwrap();
        let _tool = test_tool(Path::new(&worker.path), &fixture.tool);
        hydrate(
            &worker,
            &fixture.config,
            None,
            ExistingDependencies::MayReplace,
            &mut Vec::new(),
            &mut Default::default(),
        )
        .unwrap();
        assert!(admin(Path::new(&worker.path))
            .unwrap()
            .join("node-install-trace")
            .exists());
        assert_eq!(
            worker.recorded_dirty_status(&worker.branch).as_deref(),
            Some("")
        );
    }

    fn settle_input_files(root: &Path) {
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
        for path in super::super::prepare::node_input_manifests(root, InputRoot::Task)
            .unwrap()
            .into_iter()
            .chain([PathBuf::from("bun.lock")])
        {
            std::fs::OpenOptions::new()
                .write(true)
                .open(root.join(path))
                .unwrap()
                .set_modified(old)
                .unwrap();
        }
    }

    include!("worktree_node_hydration/tests/input_walk_tests.rs");
    include!("worktree_node_hydration/tests/without_node_modules_tests.rs");
    include!("worktree_node_hydration/tests/patched_packages_tests.rs");
    include!("worktree_node_hydration/tests/failed_install_tests.rs");

    struct CloneOverride;

    impl CloneOverride {
        fn new(clone: fn(&Path, &Path) -> Result<bool, String>) -> Self {
            TEST_CLONE.with(|value| value.set(Some(clone)));
            Self
        }
    }

    impl Drop for CloneOverride {
        fn drop(&mut self) {
            TEST_CLONE.with(|value| value.set(None));
        }
    }

    // Emulate a directory-clone backend on platforms without APFS. Tests can
    // damage its staged output without changing a source or invoking Bun.
    fn fixture_clone(source: &Path, destination: &Path) -> Result<bool, String> {
        fn copy(source: &Path, destination: &Path) -> std::io::Result<()> {
            let kind = std::fs::symlink_metadata(source)?.file_type();
            if kind.is_symlink() {
                let target = std::fs::read_link(source)?;
                #[cfg(unix)]
                return std::os::unix::fs::symlink(target, destination);
                #[cfg(windows)]
                {
                    use std::os::windows::fs::{symlink_dir, symlink_file, FileTypeExt};
                    return if kind.is_symlink_dir() {
                        symlink_dir(target, destination)
                    } else {
                        symlink_file(target, destination)
                    };
                }
            } else if kind.is_dir() {
                std::fs::create_dir(destination)?;
                for entry in std::fs::read_dir(source)? {
                    let entry = entry?;
                    copy(&entry.path(), &destination.join(entry.file_name()))?;
                }
                Ok(())
            } else {
                std::fs::copy(source, destination).map(|_| ())
            }
        }
        copy(source, destination).map_err(|error| error.to_string())?;
        Ok(true)
    }

    fn assert_complete_package(worker: &TaskWorktree) {
        let modules = Path::new(&worker.path).join("node_modules");
        assert_eq!(
            std::fs::read_to_string(modules.join("pkg/index.js")).unwrap(),
            "package"
        );
        assert_eq!(bun_store_inventory(&modules).unwrap().unwrap().len(), 1);
    }

    #[test]
    fn hollow_or_missing_bun_source_falls_back_to_complete_source_or_install() {
        for hollow in [true, false] {
            let fixture = fixture();
            let _clone = CloneOverride::new(fixture_clone);
            let complete = worker(&fixture, "bg_node_complete");
            let expected = hydrate_worker(&fixture, &complete);
            set_test_source_state(Path::new(&complete.path), terminal("bg_node_complete"));
            let entry = fixture.primary.join("node_modules/.bun/pkg@1.0.0");
            std::fs::remove_dir_all(if hollow {
                entry.join("node_modules")
            } else {
                entry
            })
            .unwrap();
            if hollow {
                assert!(
                    installed_receipt(&fixture.primary, &expected).is_some(),
                    "entry-name receipts alone still match hollow stores"
                );
            }
            let next = worker(&fixture, "bg_node_after_damage");
            assert_eq!(
                attempted_sources(&fixture, &next),
                vec![Path::new(&complete.path).join("node_modules")]
            );
            assert!(install_trace(&next).is_none());
            assert_complete_package(&next);

            std::fs::remove_file(admin(Path::new(&complete.path)).unwrap().join(RECEIPT)).unwrap();
            let last = worker(&fixture, "bg_node_fresh_install");
            assert!(attempted_sources(&fixture, &last).is_empty());
            assert_eq!(
                install_trace(&last).as_deref(),
                Some("install --frozen-lockfile --ignore-scripts\n")
            );
            assert_complete_package(&last);
            for checkout in [last, next, complete] {
                assert!(super::super::remove_task_worktree(&checkout, true).removed);
            }
        }
    }

    #[test]
    fn partial_bun_clone_is_rejected_before_publication() {
        fn missing(source: &Path, destination: &Path) -> Result<bool, String> {
            fixture_clone(source, destination)?;
            std::fs::remove_dir_all(destination.join(".bun/pkg@1.0.0")).unwrap();
            Ok(true)
        }
        fn hollow(source: &Path, destination: &Path) -> Result<bool, String> {
            fixture_clone(source, destination)?;
            std::fs::remove_dir_all(destination.join(".bun/pkg@1.0.0/node_modules")).unwrap();
            Ok(true)
        }
        fn same_count(source: &Path, destination: &Path) -> Result<bool, String> {
            fixture_clone(source, destination)?;
            std::fs::rename(
                destination.join(".bun/pkg@1.0.0"),
                destination.join(".bun/wrong@1.0.0"),
            )
            .unwrap();
            Ok(true)
        }
        for clone in [missing, hollow, same_count] {
            let fixture = fixture();
            let _clone = CloneOverride::new(clone);
            let next = worker(&fixture, "bg_node_partial_clone");
            assert_eq!(
                attempted_sources(&fixture, &next),
                vec![fixture.primary.join("node_modules")]
            );
            assert_eq!(
                install_trace(&next).as_deref(),
                Some("install --frozen-lockfile --ignore-scripts\n")
            );
            assert_complete_package(&next);
            assert!(super::super::remove_task_worktree(&next, true).removed);
        }
    }

    #[test]
    fn healthy_bun_clone_preserves_store_and_skips_install() {
        let fixture = fixture();
        let _clone = CloneOverride::new(fixture_clone);
        let next = worker(&fixture, "bg_node_healthy_clone");
        assert_eq!(
            attempted_sources(&fixture, &next),
            vec![fixture.primary.join("node_modules")]
        );
        assert!(install_trace(&next).is_none());
        assert_complete_package(&next);
        assert!(super::super::remove_task_worktree(&next, true).removed);
    }

    #[test]
    fn source_lease_is_held_through_directory_clone() {
        fn protected_clone(source: &Path, destination: &Path) -> Result<bool, String> {
            let caches = vec![("node_modules".into(), source.to_path_buf())];
            let refused = super::super::purge_terminal_worktree_caches(&caches);
            assert!(
                refused.retry,
                "a source must stay protected while the backend clones it"
            );
            assert!(refused.deletions.is_empty());
            fixture_clone(source, destination)
        }
        let fixture = fixture();
        let _clone = CloneOverride::new(protected_clone);
        let next = worker(&fixture, "bg_node_clone_lease");
        hydrate_worker(&fixture, &next);
        assert!(install_trace(&next).is_none());
        assert_complete_package(&next);
        assert!(super::super::remove_task_worktree(&next, true).removed);
    }

    #[test]
    fn node_source_lease_excludes_purge_and_invalidates_interrupted_removal() {
        let fixture = fixture();
        let source = worker(&fixture, "bg_node_purge_source");
        hydrate_worker(&fixture, &source);
        set_test_source_state(Path::new(&source.path), terminal("bg_node_purge_source"));
        std::fs::remove_file(admin(&fixture.primary).unwrap().join(RECEIPT)).unwrap();
        let root = Path::new(&source.path);
        let caches = vec![("node_modules".into(), root.join("node_modules"))];
        let cloning = tree_lease(root, false).unwrap();
        let refused = super::super::purge_task_build_output(
            &source,
            "bg_node_purge_source",
            0,
            &caches,
            true,
        );
        assert!(refused.retry);
        assert!(refused
            .errors
            .iter()
            .any(|error| error.contains("node_modules operation busy")));
        assert!(root.join("node_modules/pkg/index.js").is_file());
        assert!(admin(root).unwrap().join(RECEIPT).is_file());
        let removal = super::super::remove_task_worktree(&source, true);
        assert!(!removal.removed);
        assert!(removal
            .error
            .unwrap()
            .contains("node_modules operation busy"));
        drop(cloning);

        let purging = invalidate_for_removal(root).unwrap();
        assert!(!admin(root).unwrap().join(RECEIPT).exists());
        assert!(tree_lease(root, false).is_err());
        let next = worker(&fixture, "bg_node_busy_source");
        assert!(attempted_sources(&fixture, &next).is_empty());
        assert_complete_package(&next);
        drop(purging);
        // Even an interrupted purge that deleted nothing leaves no reusable receipt.
        assert!(root.join("node_modules/pkg/index.js").is_file());
        let last = worker(&fixture, "bg_node_after_interrupted_purge");
        assert!(attempted_sources(&fixture, &last).is_empty());
        assert_complete_package(&last);
        assert!(super::super::purge_terminal_worktree_caches(&caches)
            .errors
            .is_empty());
        assert!(!root.join("node_modules").exists());
        for checkout in [next, last, source] {
            assert!(super::super::remove_task_worktree(&checkout, true).removed);
        }
    }

    #[test]
    fn node_hydration_failure_notice_reports_a_timeout_and_npm_recovery_without_a_tool_probe() {
        let fixture = fixture();
        std::fs::remove_file(fixture.primary.join("bun.lock")).unwrap();
        std::fs::write(
            fixture.primary.join("package.json"),
            r#"{"packageManager":"npm@11.0.0"}"#,
        )
        .unwrap();
        std::fs::write(fixture.primary.join("package-lock.json"), "{}").unwrap();
        let notice = failure_notice(
            &fixture.primary,
            "worktree_node_hydration_failed: install timeout\nregistry unavailable",
        );
        assert_eq!(notice, "Node dependencies were not installed: install timeout registry unavailable; if needed, run `'npm' ci --ignore-scripts` in the worktree.");
    }

    #[test]
    fn hollow_frozen_install_never_gets_a_receipt_or_source_registration() {
        let fixture = fixture();
        std::fs::remove_file(admin(&fixture.primary).unwrap().join(RECEIPT)).unwrap();
        std::fs::write(tool_script(&fixture.tool), "#!/bin/sh\nif test \"$1\" = --version; then echo 1.4.2; exit 0; fi\nmkdir -p node_modules/.bun/pkg@1.0.0\n").unwrap();
        let next = worker(&fixture, "bg_node_failed_install");
        let root = Path::new(&next.path);
        let error = hydrate_with_tool(
            &next.repo_root,
            &next.path,
            &fixture.config,
            None,
            Some(&fixture.tool),
            ExistingDependencies::MayReplace,
        )
        .unwrap_err();
        assert!(error.contains("hollow bun store entry"), "{error}");
        assert!(!admin(root).unwrap().join(RECEIPT).exists());
        let common = super::super::discover_git_common_directory(root).unwrap();
        let sources: Vec<Source> = read_state(&Path::new(&common).join(SOURCES)).unwrap();
        assert!(sources.iter().all(|source| source.worktree != next.path));
        assert!(super::super::remove_task_worktree(&next, true).removed);
    }

    fn workspace_fixture() -> Fixture {
        let fixture = fixture();
        std::fs::write(
            fixture.primary.join("package.json"),
            r#"{"private":true,"packageManager":"bun@1.4.2","workspaces":["packages/*"]}"#,
        )
        .unwrap();
        for member in ["a", "b"] {
            let directory = fixture.primary.join("packages").join(member);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(
                directory.join("package.json"),
                format!(r#"{{"name":"member-{member}","dependencies":{{"pkg":"1.0.0"}}}}"#),
            )
            .unwrap();
        }
        let mut tool = std::fs::read_to_string(tool_script(&fixture.tool)).unwrap();
        tool.push_str("for member in a b; do\nmkdir -p packages/$member/node_modules\nln -s ../../../node_modules/.bun/pkg@1.0.0/node_modules/pkg packages/$member/node_modules/pkg\ndone\n");
        std::fs::write(tool_script(&fixture.tool), tool).unwrap();
        super::super::git(
            &fixture.primary.to_string_lossy(),
            &["add", "package.json", "packages"],
        )
        .unwrap();
        super::super::git(
            &fixture.primary.to_string_lossy(),
            &["commit", "-qm", "workspace inputs"],
        )
        .unwrap();
        hydrate_with_tool(
            &fixture.primary.to_string_lossy(),
            &fixture.primary.to_string_lossy(),
            &fixture.config,
            None,
            Some(&fixture.tool),
            ExistingDependencies::MayReplace,
        )
        .unwrap();
        fixture
    }

    #[test]
    fn frozen_install_resolves_node_siblings_on_creation_retry_and_revival() {
        #[cfg(unix)]
        let remove_link = |link: &Path| std::fs::remove_file(link).unwrap();
        #[cfg(windows)]
        let remove_link = |link: &Path| std::fs::remove_dir(link).unwrap();
        for protocol in ["file", "link"] {
            let scratch = prefrontal_test_support::ScratchDir::new("node-sibling-install");
            let primary = scratch.path().join("primary");
            let sibling = scratch.path().join("sib");
            std::fs::create_dir_all(&primary).unwrap();
            std::fs::create_dir_all(sibling.join("client")).unwrap();
            std::fs::write(sibling.join("client/package.json"), r#"{"name":"client"}"#).unwrap();
            super::super::git(&sibling.to_string_lossy(), &["init", "-q", "-b", "main"]).unwrap();
            super::super::git(
                &sibling.to_string_lossy(),
                &["config", "user.email", "fixture@example.invalid"],
            )
            .unwrap();
            super::super::git(
                &sibling.to_string_lossy(),
                &["config", "user.name", "Fixture"],
            )
            .unwrap();
            super::super::git(&sibling.to_string_lossy(), &["add", "."]).unwrap();
            super::super::git(
                &sibling.to_string_lossy(),
                &["commit", "-qm", "sibling package input"],
            )
            .unwrap();
            std::fs::write(
                primary.join("package.json"),
                format!(r#"{{"private":true,"packageManager":"bun@1.4.2","dependencies":{{"client":"{protocol}:../sib/client"}}}}"#),
            ).unwrap();
            std::fs::write(primary.join("bun.lock"), "fixture locked sibling graph\n").unwrap();
            std::fs::write(primary.join(".gitignore"), "node_modules/\n").unwrap();
            let git = |args: &[&str]| {
                let mut identified = vec![
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=fixture@example.invalid",
                ];
                identified.extend_from_slice(args);
                super::super::git(&primary.to_string_lossy(), &identified).unwrap()
            };
            git(&["init", "-q", "-b", "main"]);
            git(&["config", "core.autocrlf", "false"]);
            git(&["add", "."]);
            git(&["commit", "-qm", "sibling dependency inputs"]);
            let tool = prefrontal_test_support::write_fake_tool(
                scratch.path(),
                "fixture-bun",
                r#"#!/bin/sh
if test "$1" = --version; then echo 1.4.2; exit 0; fi
test "$*" = 'install --frozen-lockfile --ignore-scripts' || exit 21
test -f ../sib/client/package.json || { echo 'missing sibling package'; exit 22; }
printf '%s\n' "$*" >> "$(git rev-parse --git-common-dir)/sibling-install-trace"
mkdir -p node_modules/.bun/client/node_modules/client
cp ../sib/client/package.json node_modules/.bun/client/node_modules/client/package.json
ln -s .bun/client/node_modules/client node_modules/client
"#,
            )
            .unwrap();
            let config = WorktreesConfig {
                root: Some(
                    scratch
                        .path()
                        .join("workers")
                        .to_string_lossy()
                        .into_owned(),
                ),
                hydrate_copy: vec!["node_modules".into()],
                ..Default::default()
            };
            let _primary_tool = test_tool(&primary, &tool);
            let mut worker = super::super::create_task_worktree(
                &config,
                "bg_node_sibling",
                "sibling install",
                &primary.to_string_lossy(),
            )
            .unwrap()
            .unwrap();
            let _worker_tool = test_tool(Path::new(&worker.path), &tool);
            let link = Path::new(&worker.path).parent().unwrap().join("sib");
            assert_eq!(
                link.canonicalize().unwrap(),
                sibling.canonicalize().unwrap()
            );

            // Remove the sibling symlink so hydration must restore it before
            // the frozen install can read ../sib/client/package.json.
            remove_link(&link);
            super::super::hydrate_task_worktree(&mut worker, &config);
            assert!(
                worker.hydration_errors.is_empty(),
                "{:?}",
                worker.hydration_errors
            );
            assert_eq!(
                std::fs::read_to_string(
                    Path::new(&worker.path).join("node_modules/client/package.json")
                )
                .unwrap(),
                r#"{"name":"client"}"#
            );
            std::fs::remove_dir_all(Path::new(&worker.path).join("node_modules")).unwrap();
            remove_link(&link);
            super::super::hydrate_task_dependencies(
                &mut worker,
                &config,
                None,
                ExistingDependencies::MayReplace,
            )
            .unwrap();
            assert_eq!(
                link.canonicalize().unwrap(),
                sibling.canonicalize().unwrap()
            );

            // Even with a valid install receipt, restore the sibling symlink
            // because later builds resolve ../sib through it.
            remove_link(&link);
            super::super::hydrate_task_dependencies(
                &mut worker,
                &config,
                None,
                ExistingDependencies::MayReplace,
            )
            .unwrap();
            assert_eq!(
                link.canonicalize().unwrap(),
                sibling.canonicalize().unwrap()
            );
            git(&["worktree", "remove", "--force", &worker.path]);
            remove_link(&link);
            let mut revived =
                super::super::recreate_task_worktree_from_branch(&worker, &config).unwrap();
            assert_eq!(
                link.canonicalize().unwrap(),
                sibling.canonicalize().unwrap()
            );
            super::super::hydrate_task_worktree(&mut revived, &config);
            assert!(
                revived.hydration_errors.is_empty(),
                "{:?}",
                revived.hydration_errors
            );
            let trace =
                std::fs::read_to_string(primary.join(".git/sibling-install-trace")).unwrap();
            assert_eq!(trace.lines().count(), 3, "{trace}");
            git(&["worktree", "remove", "--force", &revived.path]);
        }
    }

    #[test]
    // Git must check out the fixture's tracked entries as Unix symbolic links.
    #[cfg(unix)]
    fn changed_file_dependency_source_is_not_seeded_from_a_stale_worker() {
        let fixture = fixture();
        let local = fixture.primary.join("vendor/client");
        std::fs::create_dir_all(local.join("src")).unwrap();
        std::fs::write(
            local.join("package.json"),
            r#"{"name":"client","files":["src"]}"#,
        )
        .unwrap();
        std::fs::write(local.join(".gitignore"), "src/ignored.js\nREADME.md\n").unwrap();
        std::fs::write(local.join("src/index.js"), "old source\n").unwrap();
        std::os::unix::fs::symlink("index.js", local.join("src/alias.js")).unwrap();
        std::fs::write(local.join("src/ignored.js"), "ignored source\n").unwrap();
        std::fs::write(local.join("README.md"), "old readme\n").unwrap();
        std::fs::write(local.join("outside.js"), "old outside file\n").unwrap();

        let manifest_path = fixture.primary.join("package.json");
        let manifest = std::fs::read_to_string(&manifest_path)
            .unwrap()
            .replace(
                r#""dependencies":{"pkg":"1.0.0"}"#,
                r#""dependencies":{"pkg":"1.0.0"},"optionalDependencies":{"client":"file:./vendor/client"}"#,
            );
        std::fs::write(&manifest_path, manifest).unwrap();
        let mut tool = std::fs::read_to_string(tool_script(&fixture.tool)).unwrap();
        tool.push_str(
            "mkdir -p node_modules/client/src\ncp vendor/client/package.json node_modules/client/package.json\ncp vendor/client/src/index.js node_modules/client/src/index.js\ncp -P vendor/client/src/alias.js node_modules/client/src/alias.js\ncp vendor/client/README.md node_modules/client/README.md\n",
        );
        std::fs::write(tool_script(&fixture.tool), tool).unwrap();
        super::super::git(
            &fixture.primary.to_string_lossy(),
            &[
                "add",
                "-f",
                "package.json",
                "vendor/client/package.json",
                "vendor/client/.gitignore",
                "vendor/client/src/index.js",
                "vendor/client/src/alias.js",
                "vendor/client/README.md",
                "vendor/client/outside.js",
            ],
        )
        .unwrap();
        super::super::git(
            &fixture.primary.to_string_lossy(),
            &["commit", "-qm", "add local file dependency"],
        )
        .unwrap();
        hydrate_with_tool(
            &fixture.primary.to_string_lossy(),
            &fixture.primary.to_string_lossy(),
            &fixture.config,
            None,
            Some(&fixture.tool),
            ExistingDependencies::MayReplace,
        )
        .unwrap();

        let before_ignored_changes = inputs(&fixture.primary, Some(&fixture.tool))
            .unwrap()
            .0
            .local_dependencies_sha256;
        std::fs::write(local.join("src/ignored.js"), "changed but ignored\n").unwrap();
        assert_eq!(
            inputs(&fixture.primary, Some(&fixture.tool))
                .unwrap()
                .0
                .local_dependencies_sha256,
            before_ignored_changes,
            "untracked files ignored by Git do not enter the inventory"
        );
        std::fs::write(
            local.join("outside.js"),
            "changed outside files allowlist\n",
        )
        .unwrap();
        assert_ne!(
            inputs(&fixture.primary, Some(&fixture.tool))
                .unwrap()
                .0
                .local_dependencies_sha256,
            before_ignored_changes,
            "a tracked file outside the package files allowlist may safely invalidate the seed"
        );
        super::super::git(
            &fixture.primary.to_string_lossy(),
            &["add", "-f", "vendor/client/outside.js"],
        )
        .unwrap();
        super::super::git(
            &fixture.primary.to_string_lossy(),
            &[
                "commit",
                "-qm",
                "change local package file outside allowlist",
            ],
        )
        .unwrap();
        hydrate_with_tool(
            &fixture.primary.to_string_lossy(),
            &fixture.primary.to_string_lossy(),
            &fixture.config,
            None,
            Some(&fixture.tool),
            ExistingDependencies::MayReplace,
        )
        .unwrap();
        let before_excluded_changes = inputs(&fixture.primary, Some(&fixture.tool))
            .unwrap()
            .0
            .local_dependencies_sha256;
        std::fs::write(local.join("README.md"), "new readme\n").unwrap();
        assert_ne!(
            inputs(&fixture.primary, Some(&fixture.tool))
                .unwrap()
                .0
                .local_dependencies_sha256,
            before_excluded_changes,
            "tracked files outside the package files allowlist remain in the safe superset"
        );
        std::fs::write(local.join("README.md"), "old readme\n").unwrap();

        let first = worker(&fixture, "bg_node_file_source_old");
        hydrate_worker(&fixture, &first);
        set_test_source_state(
            Path::new(&first.path),
            SourceTaskState::Terminal {
                task_id: "bg_node_file_source_old".into(),
            },
        );
        assert_eq!(
            std::fs::read_to_string(
                Path::new(&first.path).join("node_modules/client/src/index.js")
            )
            .unwrap(),
            "old source\n"
        );
        let first_root = Path::new(&first.path);
        let first_fingerprint = inputs(first_root, Some(&fixture.tool)).unwrap().0;
        let package_link = first_root.join("vendor/client/src/alias.js");
        assert!(installed_receipt(first_root, &first_fingerprint).is_some());
        assert_eq!(
            std::fs::read_link(&package_link).unwrap(),
            Path::new("index.js")
        );
        std::fs::remove_file(&package_link).unwrap();
        std::os::unix::fs::symlink("different-target.js", &package_link).unwrap();
        let changed_link_fingerprint = inputs(first_root, Some(&fixture.tool)).unwrap().0;
        assert_ne!(
            changed_link_fingerprint.local_dependencies_sha256,
            first_fingerprint.local_dependencies_sha256,
            "the symlink target text must be part of the package fingerprint"
        );
        assert!(
            installed_receipt(first_root, &changed_link_fingerprint).is_none(),
            "changing a tracked symlink target invalidates the old receipt"
        );
        std::fs::remove_file(&package_link).unwrap();
        std::os::unix::fs::symlink("index.js", &package_link).unwrap();
        assert!(installed_receipt(first_root, &first_fingerprint).is_some());

        let first_source = first_root.join("vendor/client/src/index.js");
        std::fs::write(&first_source, "source changed after install\n").unwrap();
        let first_receipt = admin(first_root).unwrap().join(RECEIPT);
        let receipt_before_source_change = std::fs::read(&first_receipt).unwrap();
        assert!(
            installed_receipt(first_root, &first_fingerprint).is_none(),
            "a source checkout changed after recording cannot attest its old installed copy"
        );
        hydrate_with_tool(
            &fixture.primary.to_string_lossy(),
            &first.path,
            &fixture.config,
            None,
            Some(&fixture.tool),
            ExistingDependencies::Keep,
        )
        .unwrap();
        assert_eq!(
            std::fs::read(&first_receipt).unwrap(),
            receipt_before_source_change,
            "keeping a used tree must not re-record stale local package contents"
        );
        std::fs::write(&first_source, "old source\n").unwrap();
        assert!(installed_receipt(first_root, &first_fingerprint).is_some());

        std::fs::remove_file(admin(&fixture.primary).unwrap().join(RECEIPT)).unwrap();
        std::fs::write(local.join("src/index.js"), "new source\n").unwrap();
        super::super::git(
            &fixture.primary.to_string_lossy(),
            &["add", "vendor/client/src/index.js"],
        )
        .unwrap();
        super::super::git(
            &fixture.primary.to_string_lossy(),
            &["commit", "-qm", "change local file dependency source"],
        )
        .unwrap();

        let second = worker(&fixture, "bg_node_file_source_new");
        let second_root = Path::new(&second.path);
        let second_fingerprint = inputs(second_root, Some(&fixture.tool)).unwrap().0;
        assert_ne!(
            second_fingerprint.local_dependencies_sha256, before_excluded_changes,
            "published local source changes must alter the install fingerprint"
        );
        assert!(
            installed_receipt(Path::new(&first.path), &second_fingerprint).is_none(),
            "the old install receipt must not attest the changed local package"
        );
        hydrate_worker(&fixture, &second);
        assert_eq!(
            std::fs::read_to_string(
                Path::new(&second.path).join("node_modules/client/src/index.js")
            )
            .unwrap(),
            "new source\n",
            "a changed local package must be refreshed instead of cloned from the stale worker"
        );
        assert!(
            admin(Path::new(&second.path))
                .unwrap()
                .join("node-install-trace")
                .exists(),
            "changed local source must force a frozen install"
        );
        assert!(super::super::remove_task_worktree(&second, true).removed);
        assert!(super::super::remove_task_worktree(&first, true).removed);
    }

    include!("worktree_node_hydration/tests/tracked_inputs_tests.rs");

    #[test]
    fn dependency_roots_require_workspace_membership_and_a_manifest() {
        let fixture = workspace_fixture();
        let stranger = fixture.primary.join("examples/standalone");
        std::fs::create_dir_all(stranger.join("node_modules")).unwrap();
        std::fs::write(stranger.join("package.json"), r#"{"name":"unrelated"}"#).unwrap();
        assert_eq!(module_directories(&fixture.primary).unwrap().len(), 3);
        for (file, contents) in [
            ("bun.lock", r#"{"workspaces":{"":"ignored","examples/standalone":{},"missing":{},"../outside":{},"node_modules/pkg":{}},}"#),
            ("package-lock.json", r#"{"packages":{"examples/standalone":{},"node_modules/pkg":{}}}"#),
            ("pnpm-lock.yaml", "importers:\n  .:\n    dependencies: {}\n  'examples/standalone':\n    dependencies: {}\n"),
            ("pnpm-workspace.yaml", "packages:\n  - 'examples/*'\n  - '!examples/excluded'\n"),
        ] {
            let path = fixture.primary.join(file);
            let previous = std::fs::read(&path).ok();
            std::fs::write(&path, contents).unwrap();
            assert_eq!(module_directories(&fixture.primary).unwrap().len(), 4, "{file} declares the extra workspace");
            assert!(!workspace_packages(&fixture.primary).unwrap().contains(Path::new("missing")));
            if let Some(previous) = previous { std::fs::write(path, previous).unwrap(); }
            else { std::fs::remove_file(path).unwrap(); }
        }
    }

    #[test]
    fn importers_with_comments_are_supported_and_complex_forms_fail_closed() {
        assert_eq!(
            yaml_importers(
                "importers:\n  .: {}\n  \"packages/a\": # member\n    dependencies: {}\n",
            )
            .unwrap(),
            vec![".", "packages/a"]
        );
        for yaml in [
            "importers: {packages/a: {}}\n",
            "importers: &members\n  packages/a: {}\n",
            "importers:\n  *alias : {}\n",
        ] {
            assert!(yaml_importers(yaml)
                .unwrap_err()
                .contains("unsupported workspace YAML"));
        }
    }

    #[test]
    fn a_pnpm_workspace_file_names_members_or_holds_only_settings() {
        let patterns = |yaml: &str| pnpm_workspace_patterns(yaml.as_bytes());
        let members = ["packages/*", "!packages/excluded"];
        for yaml in [
            "packages: # members\n  - packages/* # glob\n  - '!packages/excluded'\n",
            "packages: [\"packages/*\", '!packages/excluded']\n",
            "packages:\n- packages/*\n- \"!packages/excluded\"\ncatalog:\n  pkg: 1.0.0\n",
        ] {
            assert_eq!(patterns(yaml).unwrap(), members, "{yaml}");
        }
        for yaml in [
            "",
            "# nothing yet\n",
            "allowBuilds:\n  esbuild: true\n",
            "sharedWorkspaceLockfile: true\n",
            "packages:\nlinkWorkspacePackages: false\n",
            "packages: []\n",
        ] {
            assert!(patterns(yaml).unwrap().is_empty(), "{yaml}");
        }
        for yaml in [
            "packages: [packages/a\n",
            "packages: packages/a\n",
            "packages:\n  - {name: a}\n",
            "<<<<<<< HEAD\npackages:\n  - packages/a\n",
            "allowBuilds esbuild\n",
        ] {
            assert!(
                patterns(yaml)
                    .unwrap_err()
                    .contains("unsupported workspace YAML"),
                "{yaml}"
            );
        }
    }

    #[test]
    fn workspace_globs_are_not_limited_by_the_input_manifest_scan_depth() {
        let fixture = fixture();
        let member = format!("packages/{}member", "nested/".repeat(14));
        let path = fixture.primary.join(&member);
        std::fs::create_dir_all(path.join("node_modules")).unwrap();
        std::fs::write(path.join("package.json"), r#"{"name":"deep-workspace"}"#).unwrap();
        std::fs::write(
            fixture.primary.join("package.json"),
            r#"{"workspaces":{"packages":["packages/**"]}}"#,
        )
        .unwrap();
        assert!(workspace_packages(&fixture.primary)
            .unwrap()
            .contains(Path::new(&member)));
        assert_eq!(module_directories(&fixture.primary).unwrap().len(), 2);
    }

    #[test]
    fn a_deleted_tracked_root_and_literal_pathspec_directory_are_still_refused() {
        let fixture = fixture();
        for relative in ["node_modules/tracked.js", "cache[1]/tracked.js"] {
            let path = fixture.primary.join(relative);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, "tracked source").unwrap();
            super::super::git(
                &fixture.primary.to_string_lossy(),
                &["add", "-f", "--", relative],
            )
            .unwrap();
        }
        std::fs::remove_file(fixture.primary.join("node_modules/tracked.js")).unwrap();
        let error = hydrate_with_tool(
            &fixture.primary.to_string_lossy(),
            &fixture.primary.to_string_lossy(),
            &fixture.config,
            None,
            Some(&fixture.tool),
            ExistingDependencies::MayReplace,
        )
        .unwrap_err();
        assert!(error.contains("node_modules") && error.contains("Git-tracked"));
        assert!(super::super::refuse_tracked_hydration_directory(
            &fixture.primary,
            Path::new("cache[1]")
        )
        .unwrap_err()
        .contains("cache[1]"));
    }

    #[test]
    fn tracked_staging_directories_are_never_cleared() {
        let fixture = fixture();
        let relative = ".node_modules.hydrating-retained/bytes";
        let path = fixture.primary.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "tracked staging evidence").unwrap();
        super::super::git(
            &fixture.primary.to_string_lossy(),
            &["add", "-f", "--", relative],
        )
        .unwrap();
        let error = super::super::clear_partial_hydration_temp(path.parent().unwrap()).unwrap_err();
        assert!(
            error.contains(".node_modules.hydrating-retained") && error.contains("Git-tracked")
        );
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            "tracked staging evidence"
        );
    }

    #[test]
    fn workspace_receipt_records_all_roots_and_rejects_a_missing_member() {
        let fixture = workspace_fixture();
        let (expected, _) = inputs(&fixture.primary, Some(&fixture.tool)).unwrap();
        let receipt = installed_receipt(&fixture.primary, &expected).unwrap();
        assert_eq!(
            receipt
                .directories
                .iter()
                .map(|dir| dir.path.as_path())
                .collect::<Vec<_>>(),
            vec![
                Path::new("node_modules"),
                Path::new("packages/a/node_modules"),
                Path::new("packages/b/node_modules")
            ]
        );
        std::fs::remove_dir_all(fixture.primary.join("packages/b/node_modules")).unwrap();
        assert!(
            !installed(&fixture.primary, &expected),
            "a root receipt alone cannot attest a workspace install"
        );
        let worker = worker(&fixture, "bg_node_missing_member");
        hydrate_worker(&fixture, &worker);
        assert_eq!(
            std::fs::read_to_string(
                admin(Path::new(&worker.path))
                    .unwrap()
                    .join("node-install-trace")
            )
            .unwrap(),
            "install --frozen-lockfile --ignore-scripts\n"
        );
        assert!(Path::new(&worker.path)
            .join("packages/b/node_modules/pkg/index.js")
            .is_file());
        assert!(super::super::remove_task_worktree(&worker, true).removed);
    }

    #[test]
    fn receipt_rejects_a_removed_bun_package_without_root_metadata_changes() {
        let fixture = workspace_fixture();
        let (expected, _) = inputs(&fixture.primary, Some(&fixture.tool)).unwrap();
        assert!(installed_receipt(&fixture.primary, &expected).is_some());
        let root = fixture.primary.join("node_modules");
        let identity = super::super::hydration_leaf_fingerprint(&root).unwrap();
        std::fs::remove_dir_all(root.join(".bun/pkg@1.0.0")).unwrap();
        assert_eq!(
            super::super::hydration_leaf_fingerprint(&root).unwrap(),
            identity,
            "the regression must leave the recorded root's metadata unchanged"
        );
        assert!(
            installed_receipt(&fixture.primary, &expected).is_none(),
            "a missing isolated package must invalidate the completed receipt"
        );
    }

    #[test]
    fn receipt_inventory_checks_names_in_each_workspace_store() {
        let fixture = workspace_fixture();
        let root = fixture.primary.join("packages/a/node_modules");
        let store = root.join(".bun");
        std::fs::create_dir_all(store.join("member-pkg@1.0.0/node_modules")).unwrap();
        let (expected, _) = inputs(&fixture.primary, Some(&fixture.tool)).unwrap();
        record(&fixture.primary, expected.clone(), &BTreeMap::new()).unwrap();
        assert!(installed_receipt(&fixture.primary, &expected).is_some());
        let identity = super::super::hydration_leaf_fingerprint(&root).unwrap();
        std::fs::rename(
            store.join("member-pkg@1.0.0"),
            store.join("other-pkg@1.0.0"),
        )
        .unwrap();
        assert_eq!(
            super::super::hydration_leaf_fingerprint(&root).unwrap(),
            identity
        );
        assert!(
            installed_receipt(&fixture.primary, &expected).is_none(),
            "equal entry counts cannot hide a changed package name"
        );
    }

    #[test]
    fn damaged_registered_bun_source_is_not_cloned_and_falls_back_to_install() {
        let fixture = fixture();
        let source = worker(&fixture, "bg_node_source_damage");
        let expected = hydrate_worker(&fixture, &source);
        let source_root = Path::new(&source.path);
        assert!(installed_receipt(source_root, &expected).is_some());
        // Registered checkouts seed only when their task has finished.
        set_test_source_state(
            source_root,
            SourceTaskState::Terminal {
                task_id: "bg_node_source_damage".into(),
            },
        );
        // Remove the primary checkout's receipt so only the registered worker
        // can supply dependencies for the next checkout.
        std::fs::remove_file(admin(&fixture.primary).unwrap().join(RECEIPT)).unwrap();
        let retry = worker(&fixture, "bg_node_retry_damage");

        CLONE_SOURCES.with(|sources| *sources.borrow_mut() = Some(Vec::new()));
        hydrate_worker(&fixture, &retry);
        let attempted = CLONE_SOURCES.with(|sources| sources.borrow_mut().take().unwrap());
        assert!(
            attempted.contains(&source_root.join("node_modules")),
            "the complete registered source must reach the clone backend on every platform"
        );
        let trace = admin(Path::new(&retry.path))
            .unwrap()
            .join("node-install-trace");
        if trace.exists() {
            std::fs::remove_file(&trace).unwrap();
        }
        remove_module_directories(Path::new(&retry.path), None).unwrap();
        std::fs::remove_dir_all(source_root.join("node_modules/.bun/pkg@1.0.0")).unwrap();

        CLONE_SOURCES.with(|sources| *sources.borrow_mut() = Some(Vec::new()));
        hydrate_worker(&fixture, &retry);
        let attempted = CLONE_SOURCES.with(|sources| sources.borrow_mut().take().unwrap());
        assert!(
            attempted.is_empty(),
            "a stale registry entry must not reach the clone backend"
        );
        let retry_root = Path::new(&retry.path);
        assert_eq!(
            std::fs::read_to_string(&trace).unwrap(),
            "install --frozen-lockfile --ignore-scripts\n"
        );
        assert!(retry_root.join("node_modules/pkg/index.js").is_file());
        assert!(installed_receipt(retry_root, &expected).is_some());
        assert!(super::super::remove_task_worktree(&retry, true).removed);
        assert!(super::super::remove_task_worktree(&source, true).removed);
    }

    #[test]
    fn metadata_only_directory_receipts_are_not_upgraded_to_package_inventories() {
        let fixture = fixture();
        let (expected, _) = inputs(&fixture.primary, Some(&fixture.tool)).unwrap();
        let mut receipt = installed_receipt(&fixture.primary, &expected).unwrap();
        for directory in &mut receipt.directories {
            directory.directory_identity =
                super::super::hydration_leaf_fingerprint(&fixture.primary.join(&directory.path))
                    .unwrap();
        }
        atomic_state(&admin(&fixture.primary).unwrap().join(RECEIPT), &receipt).unwrap();
        assert!(installed_receipt(&fixture.primary, &expected).is_none());
    }

    #[test]
    fn root_only_receipts_and_unsafe_paths_cannot_seed_workspace_clones() {
        let fixture = workspace_fixture();
        let (expected, _) = inputs(&fixture.primary, Some(&fixture.tool)).unwrap();
        let receipt_path = admin(&fixture.primary).unwrap().join(RECEIPT);
        atomic_state(&receipt_path, &serde_json::json!({"fingerprint": expected, "directory_identity": super::super::hydration_leaf_fingerprint(&fixture.primary.join("node_modules"))})).unwrap();
        assert!(
            !installed(&fixture.primary, &expected),
            "legacy receipts lack a complete directory inventory"
        );
        record(&fixture.primary, expected.clone(), &BTreeMap::new()).unwrap();
        let mut receipt = installed_receipt(&fixture.primary, &expected).unwrap();
        receipt.directories[1].path = PathBuf::from("../node_modules");
        atomic_state(&receipt_path, &receipt).unwrap();
        assert!(!installed(&fixture.primary, &expected));
    }

    #[test]
    fn workspace_replacement_preserves_every_root_before_removing_any() {
        let fixture = workspace_fixture();
        let first = fixture.primary.join("node_modules");
        let last = fixture.primary.join("packages/b/node_modules");
        let calls = std::cell::RefCell::new(Vec::new());
        let refuse = |relative: &str, _: &Path| {
            assert!(first.is_dir());
            assert!(last.is_dir());
            calls.borrow_mut().push(relative.to_string());
            if relative == "packages/b/node_modules" {
                Err("declared workspace evidence could not be preserved".into())
            } else {
                Ok(())
            }
        };
        assert!(remove_module_directories(&fixture.primary, Some(&refuse)).is_err());
        assert_eq!(
            *calls.borrow(),
            vec![
                "node_modules",
                "packages/a/node_modules",
                "packages/b/node_modules"
            ]
        );
        assert!(first.is_dir());
        assert!(last.is_dir());
    }

    #[cfg(target_os = "macos")]
    fn real_workspace_fixture(manager: &str, linker: &str) -> Fixture {
        let mut fixture = fixture();
        remove_module_directories(&fixture.primary, None).unwrap();
        std::fs::remove_file(fixture.primary.join("bun.lock")).unwrap();
        std::fs::remove_file(admin(&fixture.primary).unwrap().join(RECEIPT)).unwrap();
        let version = std::process::Command::new(manager)
            .arg("--version")
            .output()
            .unwrap();
        assert!(version.status.success());
        let version = String::from_utf8(version.stdout).unwrap();
        std::fs::write(
            fixture.primary.join("package.json"),
            format!(
                r#"{{"private":true,"packageManager":"{manager}@{}","workspaces":["packages/*"]}}"#,
                version.trim()
            ),
        )
        .unwrap();
        for (member, dependency_version) in [("a", "1.1.1"), ("b", "1.0.1")] {
            let directory = fixture.primary.join("packages").join(member);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join("package.json"), format!(r#"{{"name":"member-{member}","version":"1.0.0","scripts":{{"check":"node check.cjs"}},"dependencies":{{"picocolors":"{dependency_version}"}}}}"#)).unwrap();
            std::fs::write(directory.join("check.cjs"), format!("if (typeof require('picocolors').createColors !== 'function') throw new Error('dependency not resolved'); console.log('{member} resolved');\n")).unwrap();
        }
        if manager == "bun" {
            std::fs::write(
                fixture.primary.join("bunfig.toml"),
                format!("[install]\nlinker = \"{linker}\"\n"),
            )
            .unwrap();
        } else if manager == "pnpm" {
            std::fs::write(
                fixture.primary.join("pnpm-workspace.yaml"),
                "packages:\n  - packages/*\n",
            )
            .unwrap();
            std::fs::write(
                fixture.primary.join(".npmrc"),
                format!("node-linker={linker}\n"),
            )
            .unwrap();
        }
        let output = std::process::Command::new(manager)
            .args(["install", "--ignore-scripts"])
            .current_dir(&fixture.primary)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        remove_module_directories(&fixture.primary, None).unwrap();
        super::super::git(&fixture.primary.to_string_lossy(), &["add", "-A"]).unwrap();
        super::super::git(
            &fixture.primary.to_string_lossy(),
            &["commit", "-qm", "real workspace lockfile"],
        )
        .unwrap();
        fixture.tool = prefrontal_test_support::write_fake_tool(fixture._root.path(), &format!("real-{manager}"), format!("#!/bin/sh\nif test \"$1\" != --version; then printf '%s\\n' \"$*\" >> \"$(git rev-parse --absolute-git-dir)/node-install-trace\"; fi\nexec {manager} \"$@\"\n")).unwrap();
        fixture
    }

    #[cfg(target_os = "macos")]
    fn assert_member_dependencies(fixture: &Fixture, worker: &TaskWorktree, manager: &str) {
        for member in ["a", "b"] {
            let output = std::process::Command::new(manager)
                .args(["run", "check"])
                .current_dir(Path::new(&worker.path).join("packages").join(member))
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{manager} run must resolve member {member}'s installed dependency: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains(&format!("{member} resolved")));
        }
        assert!(
            !admin(&fixture.primary).unwrap().join(RECEIPT).exists(),
            "the primary tree is not blessed as a clone source"
        );
    }

    #[cfg(target_os = "macos")]
    fn real_workspace_clone(manager: &str, linker: &str, missing_member: bool) {
        let fixture = real_workspace_fixture(manager, linker);
        let first = worker(&fixture, "bg_workspace_first");
        let expected = hydrate_worker(&fixture, &first);
        set_test_source_state(
            Path::new(&first.path),
            SourceTaskState::Terminal {
                task_id: "bg_workspace_first".into(),
            },
        );
        let receipt = installed_receipt(Path::new(&first.path), &expected).unwrap();
        assert!(
            receipt
                .directories
                .iter()
                .any(|dir| dir.path != Path::new("node_modules")),
            "the fixture must exercise a workspace-local dependency root"
        );
        if manager == "bun" && linker == "isolated" {
            assert_eq!(
                receipt.directories.len(),
                3,
                "both isolated workspace members must be inventoried"
            );
        }
        let trace = admin(Path::new(&first.path))
            .unwrap()
            .join("node-install-trace");
        assert!(
            trace.is_file(),
            "the first hydration must do a frozen install"
        );
        assert_member_dependencies(&fixture, &first, manager);
        if missing_member {
            let member = receipt
                .directories
                .iter()
                .find(|dir| dir.path != Path::new("node_modules"))
                .unwrap();
            std::fs::remove_dir_all(Path::new(&first.path).join(&member.path)).unwrap();
            assert!(!installed(Path::new(&first.path), &expected));
        }
        let second = worker(&fixture, "bg_workspace_second");
        hydrate_worker(&fixture, &second);
        let trace = admin(Path::new(&second.path))
            .unwrap()
            .join("node-install-trace");
        assert_eq!(
            trace.exists(),
            missing_member,
            "a complete source clones; a missing member requires frozen install"
        );
        assert_member_dependencies(&fixture, &second, manager);
        assert_eq!(
            module_directories(Path::new(&second.path)).unwrap(),
            receipt
                .directories
                .iter()
                .map(|dir| dir.path.clone())
                .collect::<Vec<_>>()
        );
        assert!(super::super::remove_task_worktree(&second, true).removed);
        assert!(super::super::remove_task_worktree(&first, true).removed);
    }

    #[test]
    #[cfg(target_os = "macos")]
    #[ignore = "requires APFS directory clones, bun, node and npm registry access"]
    fn real_bun_isolated_workspace_clone_resolves_both_members() {
        real_workspace_clone("bun", "isolated", false);
    }

    #[test]
    #[cfg(target_os = "macos")]
    #[ignore = "requires APFS directory clones, bun, node and npm registry access"]
    fn real_bun_isolated_workspace_missing_member_falls_back_to_install() {
        real_workspace_clone("bun", "isolated", true);
    }

    #[test]
    #[cfg(target_os = "macos")]
    #[ignore = "requires APFS directory clones, bun, node and npm registry access"]
    fn real_bun_hoisted_workspace_clone_resolves_conflicting_members() {
        real_workspace_clone("bun", "hoisted", false);
    }

    #[test]
    #[cfg(target_os = "macos")]
    #[ignore = "requires APFS directory clones, npm, node and npm registry access"]
    fn real_npm_hoisted_workspace_clone_resolves_conflicting_members() {
        real_workspace_clone("npm", "hoisted", false);
    }

    #[test]
    #[cfg(target_os = "macos")]
    #[ignore = "requires APFS directory clones, pnpm, node and npm registry access"]
    fn real_pnpm_isolated_workspace_clone_resolves_both_members() {
        real_workspace_clone("pnpm", "isolated", false);
    }

    #[test]
    #[cfg(target_os = "macos")]
    #[ignore = "requires APFS directory clones, pnpm, node and npm registry access"]
    fn real_pnpm_hoisted_workspace_clone_resolves_conflicting_members() {
        real_workspace_clone("pnpm", "hoisted", false);
    }

    #[test]
    #[cfg(target_os = "macos")]
    fn isolated_clone_never_walks_package_files_and_keeps_relative_symlinks() {
        let fixture = fixture();
        let directory = fixture
            .primary
            .join("node_modules/.bun/pkg@1.0.0/node_modules/pkg");
        for index in 0..10_000 {
            std::fs::write(directory.join(format!("{index}.js")), "package").unwrap();
        }
        super::super::HYDRATION_PLAIN_FILE_COPIES.with(|count| *count.borrow_mut() = 0);
        let worker = worker(&fixture, "bg_node_clone");
        let fingerprint = hydrate_worker(&fixture, &worker);
        assert_eq!(fingerprint.layout, "bun-isolated");
        let link = Path::new(&worker.path).join("node_modules/pkg");
        assert!(link.symlink_metadata().unwrap().file_type().is_symlink());
        assert_eq!(
            std::fs::read_link(link).unwrap(),
            Path::new(".bun/pkg@1.0.0/node_modules/pkg")
        );
        assert!(
            !admin(Path::new(&worker.path))
                .unwrap()
                .join("node-install-trace")
                .exists(),
            "matched source must clone, not install"
        );
        super::super::HYDRATION_PLAIN_FILE_COPIES.with(|count| assert_eq!(*count.borrow(), 0));
        assert!(
            admin(Path::new(&worker.path))
                .unwrap()
                .join(RECEIPT)
                .metadata()
                .unwrap()
                .len()
                < 2048,
            "provenance is tree-level, not per-file"
        );
        assert!(super::super::remove_task_worktree(&worker, true).removed);
    }

    #[test]
    fn leftover_patterns_choose_install_and_never_hydrate_old_modules_or_tool_caches() {
        let fixture = fixture();
        for name in [".old_modules-deadbeef", ".cache", ".vite"] {
            let directory = fixture.primary.join("node_modules").join(name);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join("stale.bin"), "stale bytes").unwrap();
        }
        let (fingerprint, _) = inputs(&fixture.primary, Some(&fixture.tool)).unwrap();
        record(&fixture.primary, fingerprint, &BTreeMap::new()).unwrap();
        let worker = worker(&fixture, "bg_node_leftovers");
        hydrate_worker(&fixture, &worker);
        for name in [".old_modules-deadbeef", ".cache", ".vite"] {
            assert!(!Path::new(&worker.path)
                .join("node_modules")
                .join(name)
                .exists());
            assert!(
                fixture.primary.join("node_modules").join(name).exists(),
                "source stays untouched"
            );
        }
        let trace = std::fs::read_to_string(
            admin(Path::new(&worker.path))
                .unwrap()
                .join("node-install-trace"),
        )
        .unwrap();
        assert_eq!(trace, "install --frozen-lockfile --ignore-scripts\n");
        assert!(super::super::remove_task_worktree(&worker, true).removed);
    }

    #[test]
    fn lockfile_mismatch_chooses_frozen_install_over_clone() {
        let fixture = fixture();
        let worker = worker(&fixture, "bg_node_lock_mismatch");
        std::fs::write(
            Path::new(&worker.path).join("bun.lock"),
            "fixture locked graph two\n",
        )
        .unwrap();
        let fingerprint = hydrate_worker(&fixture, &worker);
        assert!(installed(Path::new(&worker.path), &fingerprint));
        let trace = std::fs::read_to_string(
            admin(Path::new(&worker.path))
                .unwrap()
                .join("node-install-trace"),
        )
        .unwrap();
        assert_eq!(trace, "install --frozen-lockfile --ignore-scripts\n");
        assert_eq!(
            std::fs::read_to_string(fixture.primary.join("bun.lock")).unwrap(),
            FIXTURE_LOCK
        );
        assert!(super::super::remove_task_worktree(&worker, true).removed);
    }

    #[test]
    fn explicit_project_install_can_opt_into_lifecycle_scripts() {
        let mut fixture = fixture();
        fixture.config.prepare = Some(vec!["bun install --frozen-lockfile".into()]);
        let worker = worker(&fixture, "bg_node_scripts_configured");
        std::fs::write(Path::new(&worker.path).join("bun.lock"), "changed lock\n").unwrap();
        hydrate_worker(&fixture, &worker);
        let trace = std::fs::read_to_string(
            admin(Path::new(&worker.path))
                .unwrap()
                .join("node-install-trace"),
        )
        .unwrap();
        assert_eq!(trace, "install --frozen-lockfile\n");
        assert!(super::super::remove_task_worktree(&worker, true).removed);
    }

    #[test]
    fn mentioning_install_in_project_config_does_not_enable_lifecycle_scripts() {
        let mut fixture = fixture();
        fixture.config.prepare = Some(vec!["echo 'bun install --frozen-lockfile'".into()]);
        let worker = worker(&fixture, "bg_node_scripts_mentioned");
        std::fs::write(Path::new(&worker.path).join("bun.lock"), "changed lock\n").unwrap();
        hydrate_worker(&fixture, &worker);
        let trace = std::fs::read_to_string(
            admin(Path::new(&worker.path))
                .unwrap()
                .join("node-install-trace"),
        )
        .unwrap();
        assert_eq!(trace, "install --frozen-lockfile --ignore-scripts\n");
        assert!(super::super::remove_task_worktree(&worker, true).removed);
    }

    #[test]
    fn manager_version_change_invalidates_a_completed_install_receipt() {
        let fixture = fixture();
        let worker = worker(&fixture, "bg_node_version_changed");
        hydrate_worker(&fixture, &worker);
        let old = std::fs::read_to_string(tool_script(&fixture.tool)).unwrap();
        std::fs::write(tool_script(&fixture.tool), old.replace("1.4.2", "1.4.3")).unwrap();
        let fingerprint = hydrate_worker(&fixture, &worker);
        assert_eq!(fingerprint.manager_version, "1.4.3");
        assert!(
            admin(Path::new(&worker.path))
                .unwrap()
                .join("node-install-trace")
                .exists(),
            "version mismatch must install, not reuse"
        );
        assert!(super::super::remove_task_worktree(&worker, true).removed);
    }

    fn declared_cache_evidence_survives_replacement(install: bool) {
        let fixture = fixture();
        if install {
            std::fs::remove_file(admin(&fixture.primary).unwrap().join(RECEIPT)).unwrap();
        }
        let id = if install {
            "bg_node_evidence_install"
        } else {
            "bg_node_evidence_clone"
        };
        let worker = worker(&fixture, id);
        let root = Path::new(&worker.path);
        let cache = root.join("node_modules/.cache");
        std::fs::create_dir_all(&cache).unwrap();
        let report = cache.join("control.log");
        std::fs::write(&report, "declared proof\n").unwrap();
        std::fs::write(cache.join("scratch.tmp"), "undeclared").unwrap();
        let preserved = fixture._root.path().join("preserved");
        let declared = vec![report.to_string_lossy().into_owned()];
        let preserve = |relative: &str, directory: &Path| {
            assert_eq!(relative, "node_modules");
            assert!(
                report.is_file(),
                "the hook must run before the source is removed"
            );
            let outcome = crate::artifact_preservation::preserve_declared_artifacts(
                &preserved,
                id,
                root,
                &[(relative.into(), directory.to_path_buf())],
                &declared,
                1,
            );
            if outcome.retain.is_empty() {
                Ok(())
            } else {
                Err(outcome.notices.join("; "))
            }
        };
        hydrate_with_tool(
            &fixture.primary.to_string_lossy(),
            &worker.path,
            &fixture.config,
            Some(&preserve),
            Some(&fixture.tool),
            ExistingDependencies::MayReplace,
        )
        .unwrap();
        assert!(
            !report.exists(),
            "the original was removed with the replaced tree"
        );
        let saved = preserved
            .join(id)
            .join("files/node_modules/.cache/control.log");
        assert_eq!(std::fs::read_to_string(&saved).unwrap(), "declared proof\n");
        assert!(!saved.with_file_name("scratch.tmp").exists());
        assert!(root
            .join("node_modules/.bun/pkg@1.0.0/node_modules/pkg/index.js")
            .is_file());
        assert_eq!(
            admin(root).unwrap().join("node-install-trace").exists(),
            install,
            "clone and frozen-install coverage must reach different replacement paths"
        );
        assert!(super::super::remove_task_worktree(&worker, true).removed);
    }

    #[test]
    #[cfg(target_os = "macos")]
    fn declared_cache_evidence_survives_directory_clone() {
        declared_cache_evidence_survives_replacement(false);
    }

    #[test]
    fn declared_cache_evidence_survives_frozen_install() {
        declared_cache_evidence_survives_replacement(true);
    }

    #[test]
    fn replacement_refuses_to_remove_evidence_when_preservation_fails() {
        let fixture = fixture();
        let worker = worker(&fixture, "bg_node_evidence_retained");
        let cache = Path::new(&worker.path).join("node_modules/.cache");
        std::fs::create_dir_all(&cache).unwrap();
        let report = cache.join("control.log");
        std::fs::write(&report, "evidence cannot be lost").unwrap();
        let refuse =
            |_: &str, _: &Path| Err("declared evidence could not be preserved".to_string());
        let error = hydrate_with_tool(
            &fixture.primary.to_string_lossy(),
            &worker.path,
            &fixture.config,
            Some(&refuse),
            Some(&fixture.tool),
            ExistingDependencies::MayReplace,
        )
        .unwrap_err();
        assert!(
            error.contains("declared evidence could not be preserved"),
            "{error}"
        );
        assert_eq!(
            std::fs::read_to_string(report).unwrap(),
            "evidence cannot be lost"
        );
        assert!(!admin(Path::new(&worker.path))
            .unwrap()
            .join("node-install-trace")
            .exists());
        assert!(!std::fs::read_dir(&worker.path).unwrap().any(|entry| entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".node_modules.hydrating-")));
        assert!(super::super::remove_task_worktree(&worker, true).removed);
    }

    #[test]
    // Mode 000 makes the package unreadable even though metadata is still available.
    #[cfg(unix)]
    fn unchanged_revival_reads_no_package_contents_and_does_not_walk_dependency_leaves() {
        use std::os::unix::fs::PermissionsExt;
        let fixture = fixture();
        let worker = worker(&fixture, "bg_node_revival");
        let fingerprint = hydrate_worker(&fixture, &worker);
        let package =
            Path::new(&worker.path).join("node_modules/.bun/pkg@1.0.0/node_modules/pkg/index.js");
        std::fs::set_permissions(&package, std::fs::Permissions::from_mode(0o0)).unwrap();
        assert!(std::fs::read(&package).is_err());
        let before = std::fs::read(admin(Path::new(&worker.path)).unwrap().join(RECEIPT)).unwrap();
        super::super::HYDRATION_FINGERPRINT_IO
            .with(|io| *io.borrow_mut() = super::super::HydrationFingerprintIo::default());
        super::super::HYDRATION_PLAIN_FILE_COPIES.with(|count| *count.borrow_mut() = 0);
        assert_eq!(hydrate_worker(&fixture, &worker), fingerprint);
        assert_eq!(
            std::fs::read(admin(Path::new(&worker.path)).unwrap().join(RECEIPT)).unwrap(),
            before
        );
        super::super::HYDRATION_FINGERPRINT_IO.with(|io| {
            assert_eq!(io.borrow().content_bytes, 0);
            assert_eq!(io.borrow().metadata_calls, 1);
        });
        super::super::HYDRATION_PLAIN_FILE_COPIES.with(|count| assert_eq!(*count.borrow(), 0));
        assert!(super::super::remove_task_worktree(&worker, true).removed);
    }

    #[test]
    #[cfg(target_os = "macos")]
    fn completed_worker_receipt_can_seed_a_later_worker_without_blessing_primary() {
        let fixture = fixture();
        std::fs::remove_file(admin(&fixture.primary).unwrap().join(RECEIPT)).unwrap();
        let first = worker(&fixture, "bg_node_first_install");
        hydrate_worker(&fixture, &first);
        set_test_source_state(
            Path::new(&first.path),
            SourceTaskState::Terminal {
                task_id: "bg_node_first_install".into(),
            },
        );
        assert!(admin(Path::new(&first.path))
            .unwrap()
            .join("node-install-trace")
            .exists());
        let second = worker(&fixture, "bg_node_second_clone");
        hydrate_worker(&fixture, &second);
        assert!(!admin(Path::new(&second.path))
            .unwrap()
            .join("node-install-trace")
            .exists());
        assert!(!admin(&fixture.primary).unwrap().join(RECEIPT).exists());
        assert!(super::super::remove_task_worktree(&second, true).removed);
        assert!(super::super::remove_task_worktree(&first, true).removed);
    }

    fn terminal(id: &str) -> SourceTaskState {
        SourceTaskState::Terminal { task_id: id.into() }
    }

    fn bun_isolated() -> TreeFingerprint {
        TreeFingerprint {
            lockfile_sha256: String::new(),
            manifests_sha256: String::new(),
            local_dependencies_present: false,
            local_dependencies_sha256: Some(String::new()),
            manager: "bun".into(),
            manager_version: "1.4.2".into(),
            layout: "bun-isolated".into(),
        }
    }

    /// Write a receipt for `root`'s current tree without checking its store
    /// against the lockfile. Tests use it to give a store that lacks a required
    /// package version a receipt that still matches, and then show that source
    /// selection rejects that store anyway.
    fn unchecked_receipt(root: &Path, expected: &TreeFingerprint) {
        let directories = module_directories(root)
            .unwrap()
            .into_iter()
            .map(|path| InstalledDirectory {
                directory_identity: installed_directory_identity(&root.join(&path)).unwrap(),
                path,
                payload_bytes: None,
                clean_tree: false,
            })
            .collect();
        atomic_state(
            &admin(root).unwrap().join(RECEIPT),
            &InstallReceipt {
                fingerprint: expected.clone(),
                directories,
            },
        )
        .unwrap();
    }

    /// Leave a store with a package, but not the version the lockfile requires.
    fn shorten_store(root: &Path) {
        std::fs::rename(
            root.join("node_modules/.bun/pkg@1.0.0"),
            root.join("node_modules/.bun/pkg@0.9.0"),
        )
        .unwrap();
    }

    /// Hydrate `worker` and return the source trees that reached the clone backend.
    fn attempted_sources(fixture: &Fixture, worker: &TaskWorktree) -> Vec<PathBuf> {
        CLONE_SOURCES.with(|sources| *sources.borrow_mut() = Some(Vec::new()));
        hydrate_worker(fixture, worker);
        CLONE_SOURCES.with(|sources| sources.borrow_mut().take().unwrap())
    }

    pub(super) fn install_trace(worker: &TaskWorktree) -> Option<String> {
        std::fs::read_to_string(
            admin(Path::new(&worker.path))
                .unwrap()
                .join("node-install-trace"),
        )
        .ok()
    }

    #[test]
    fn registry_source_missing_a_lock_required_entry_is_skipped() {
        let fixture = fixture();
        std::fs::remove_file(admin(&fixture.primary).unwrap().join(RECEIPT)).unwrap();
        let complete = worker(&fixture, "bg_node_complete_source");
        let expected = hydrate_worker(&fixture, &complete);
        // Registered after `complete`, so source selection tries it first.
        let short = worker(&fixture, "bg_node_short_source");
        hydrate_worker(&fixture, &short);
        set_test_source_state(
            Path::new(&complete.path),
            terminal("bg_node_complete_source"),
        );
        set_test_source_state(Path::new(&short.path), terminal("bg_node_short_source"));
        let short_root = Path::new(&short.path);
        shorten_store(short_root);
        unchecked_receipt(short_root, &expected);
        assert!(
            installed_receipt(short_root, &expected).is_some(),
            "the receipt's identity still vouches for the short store"
        );
        assert_eq!(
            store_check(short_root, short_root, &expected),
            StoreCheck::Missing("node_modules/.bun/pkg@1.0.0".into())
        );

        let next = worker(&fixture, "bg_node_after_short");
        assert_eq!(
            attempted_sources(&fixture, &next),
            vec![Path::new(&complete.path).join("node_modules")],
            "the short store is skipped and the next valid source is used"
        );
        assert!(Path::new(&next.path)
            .join("node_modules/.bun/pkg@1.0.0")
            .is_dir());

        // With no complete source left, the frozen install is used.
        let complete_root = Path::new(&complete.path);
        shorten_store(complete_root);
        unchecked_receipt(complete_root, &expected);
        let last = worker(&fixture, "bg_node_only_short");
        assert!(attempted_sources(&fixture, &last).is_empty());
        assert_eq!(
            install_trace(&last).as_deref(),
            Some("install --frozen-lockfile --ignore-scripts\n")
        );
        assert!(Path::new(&last.path)
            .join("node_modules/.bun/pkg@1.0.0")
            .is_dir());
        for checkout in [last, next, short, complete] {
            assert!(super::super::remove_task_worktree(&checkout, true).removed);
        }
    }

    #[test]
    fn a_live_or_unknown_task_checkout_is_never_chosen_as_a_source() {
        let fixture = fixture();
        std::fs::remove_file(admin(&fixture.primary).unwrap().join(RECEIPT)).unwrap();
        let source = worker(&fixture, "bg_node_live_source");
        let expected = hydrate_worker(&fixture, &source);
        let source_root = Path::new(&source.path);
        assert!(installed_receipt(source_root, &expected).is_some());
        for (index, state) in [
            SourceTaskState::Active {
                task_id: "bg_node_live_source".into(),
                state: "running".into(),
            },
            SourceTaskState::Active {
                task_id: "bg_node_live_source".into(),
                state: "pending".into(),
            },
            SourceTaskState::Unknown,
        ]
        .into_iter()
        .enumerate()
        {
            set_test_source_state(source_root, state.clone());
            let next = worker(&fixture, &format!("bg_node_beside_live_{index}"));
            assert!(
                attempted_sources(&fixture, &next).is_empty(),
                "{state:?} must not seed a clone"
            );
            assert_eq!(
                install_trace(&next).as_deref(),
                Some("install --frozen-lockfile --ignore-scripts\n")
            );
            assert!(super::super::remove_task_worktree(&next, true).removed);
        }
        // The same checkout seeds once its task has finished.
        set_test_source_state(source_root, terminal("bg_node_live_source"));
        let next = worker(&fixture, "bg_node_beside_finished");
        assert_eq!(
            attempted_sources(&fixture, &next),
            vec![source_root.join("node_modules")]
        );
        assert!(super::super::remove_task_worktree(&next, true).removed);
        assert!(super::super::remove_task_worktree(&source, true).removed);
    }

    /// A hand-written bun.lock. Expected entries, derived by hand:
    /// - `a@1.0.0`: the root's dependency `a`;
    /// - `b@1.1.0`: `a`'s own `b`, keyed `a/b` because it differs from the hoisted copy;
    /// - `a@2.0.0`: `member`'s `a`, keyed under the member's name;
    /// - `b@1.0.0`: that `a`'s `b` (no `member/a/b` or `member/b`, so the hoisted `b`);
    /// - `@types+node@22.20.0` and its dependency `undici-types@6.21.0`.
    ///
    /// Not required: `native-elsewhere` (its `os` excludes every platform) and
    /// `only-via-native`, reachable only through it; `unused`, which nothing
    /// reaches; the `file:` package and the workspace member.
    const GRAPH_LOCK: &str = r#"{
  "lockfileVersion": 1,
  "configVersion": 1,
  "workspaces": {
    "": {
      "name": "root",
      "dependencies": { "a": "^1.0.0", "local": "file:./local" },
      "devDependencies": { "@types/node": "^22.20.0" },
      "optionalDependencies": { "native-elsewhere": "1.0.0" },
    },
    "packages/member": {
      "name": "member",
      "dependencies": { "a": "^2.0.0" },
    },
  },
  "packages": {
    "@types/node": ["@types/node@22.20.0", "", { "dependencies": { "undici-types": "~6.21.0" } }, "sha512-n"],
    "a": ["a@1.0.0", "", { "dependencies": { "b": "^1.0.0" } }, "sha512-a1"],
    "a/b": ["b@1.1.0", "", {}, "sha512-b11"],
    "b": ["b@1.0.0", "", {}, "sha512-b1"],
    "local": ["local@file:local", {}],
    "member": ["member@workspace:packages/member"],
    "member/a": ["a@2.0.0", "", { "dependencies": { "b": "^1.0.0" } }, "sha512-a2"],
    "native-elsewhere": ["native-elsewhere@1.0.0", "", { "os": "none", "dependencies": { "only-via-native": "1.0.0" } }, "sha512-x"],
    "only-via-native": ["only-via-native@1.0.0", "", {}, "sha512-o"],
    "undici-types": ["undici-types@6.21.0", "", {}, "sha512-u"],
    "unused": ["unused@9.9.9", "", {}, "sha512-unused"],
  },
}
"#;

    #[test]
    fn bun_lock_requires_the_reachable_entries_for_this_platform() {
        assert_eq!(
            bun_required_store_entries(GRAPH_LOCK).unwrap(),
            [
                "@types+node@22.20.0",
                "a@1.0.0",
                "a@2.0.0",
                "b@1.0.0",
                "b@1.1.0",
                "undici-types@6.21.0",
            ]
            .into_iter()
            .map(String::from)
            .collect()
        );
        assert!(bun_required_store_entries("fixture locked graph\n").is_err());

        let scratch = prefrontal_test_support::ScratchDir::new("bun-store-check");
        let root = scratch.path();
        std::fs::write(root.join("bun.lock"), GRAPH_LOCK).unwrap();
        let store = root.join("node_modules/.bun");
        // `+<hash>` marks a peer-dependency variant of `a@1.0.0`; `a@2.0.0-beta`
        // is a different version and does not satisfy `a@2.0.0`.
        for entry in [
            "a@1.0.0+5f2c1e0d",
            "a@2.0.0-beta",
            "b@1.0.0",
            "b@1.1.0",
            "undici-types@6.21.0",
            "@types+node@22.19.17",
        ] {
            std::fs::create_dir_all(store.join(entry).join("node_modules")).unwrap();
        }
        assert_eq!(
            store_check(root, root, &bun_isolated()),
            StoreCheck::Missing("node_modules/.bun/@types+node@22.20.0".into())
        );
        std::fs::create_dir_all(store.join("@types+node@22.20.0/node_modules")).unwrap();
        assert_eq!(
            store_check(root, root, &bun_isolated()),
            StoreCheck::Missing("node_modules/.bun/a@2.0.0".into())
        );
        std::fs::create_dir_all(store.join("a@2.0.0/node_modules")).unwrap();
        assert_eq!(
            store_check(root, root, &bun_isolated()),
            StoreCheck::Complete { required: 6 }
        );
        let hoisted = TreeFingerprint {
            layout: "bun-hoisted".into(),
            ..bun_isolated()
        };
        assert_eq!(store_check(root, root, &hoisted), StoreCheck::NotApplicable);
        std::fs::write(root.join("bun.lock"), "not a lockfile\n").unwrap();
        assert!(matches!(
            store_check(root, root, &bun_isolated()),
            StoreCheck::Unverifiable(_)
        ));
    }

    #[test]
    fn pnpm_lock_requires_installed_variants_for_this_platform() {
        // Expected by hand: `fsevents` is optional and excluded by `os`, and
        // `optional-only` is optional, so neither is required. `uses-peer` is
        // required by name and version whatever its peer suffix.
        let v9 = "lockfileVersion: '9.0'\n\nimporters:\n\n  .:\n    dependencies:\n      left-pad:\n        specifier: ^1.3.0\n        version: 1.3.0\n\npackages:\n\n  '@scope/pkg@2.0.0':\n    resolution: {integrity: sha512-x}\n\n  fsevents@2.3.3:\n    resolution: {integrity: sha512-f}\n    engines: {node: '>=11.0.0'}\n    os: [none]\n\n  left-pad@1.3.0:\n    resolution: {integrity: sha512-l}\n\n  optional-only@1.0.0:\n    resolution: {integrity: sha512-o}\n\n  uses-peer@1.0.0:\n    resolution: {integrity: sha512-p}\n    peerDependencies:\n      react: '*'\n\nsnapshots:\n\n  '@scope/pkg@2.0.0': {}\n\n  fsevents@2.3.3:\n    optional: true\n\n  left-pad@1.3.0: {}\n\n  optional-only@1.0.0:\n    optional: true\n\n  uses-peer@1.0.0(react@18.2.0):\n    dependencies:\n      react: 18.2.0\n";
        let required: std::collections::BTreeSet<String> =
            ["@scope+pkg@2.0.0", "left-pad@1.3.0", "uses-peer@1.0.0"]
                .into_iter()
                .map(String::from)
                .collect();
        assert_eq!(pnpm_required_store_entries(v9).unwrap(), required);
        let v6 = "lockfileVersion: '6.0'\n\npackages:\n\n  /left-pad@1.3.0:\n    resolution: {integrity: sha512-l}\n    dev: false\n\n  /fsevents@2.3.3:\n    resolution: {integrity: sha512-f}\n    os:\n      - none\n    requiresBuild: true\n    dev: true\n\n  /uses-peer@1.0.0(react@18.2.0):\n    resolution: {integrity: sha512-p}\n    dev: false\n";
        assert_eq!(
            pnpm_required_store_entries(v6).unwrap(),
            ["left-pad@1.3.0", "uses-peer@1.0.0"]
                .into_iter()
                .map(String::from)
                .collect()
        );
        assert!(
            pnpm_required_store_entries("packages:\n\n  /left-pad/1.3.0:\n    dev: false\n")
                .unwrap_err()
                .contains("unsupported")
        );

        let scratch = prefrontal_test_support::ScratchDir::new("pnpm-store-check");
        let root = scratch.path();
        std::fs::write(root.join("pnpm-lock.yaml"), v9).unwrap();
        for entry in [
            "@scope+pkg@2.0.0",
            "left-pad@1.3.0",
            "uses-peer@1.0.0_react@18.2.0",
        ] {
            std::fs::create_dir_all(root.join("node_modules/.pnpm").join(entry)).unwrap();
        }
        let pnpm = TreeFingerprint {
            manager: "pnpm".into(),
            layout: "pnpm-isolated".into(),
            ..bun_isolated()
        };
        assert_eq!(
            store_check(root, root, &pnpm),
            StoreCheck::Complete { required: 3 }
        );
        std::fs::remove_dir_all(root.join("node_modules/.pnpm/left-pad@1.3.0")).unwrap();
        assert_eq!(
            store_check(root, root, &pnpm),
            StoreCheck::Missing("node_modules/.pnpm/left-pad@1.3.0".into())
        );
    }

    #[test]
    fn recording_a_receipt_requires_every_lock_required_store_entry() {
        let fixture = fixture();
        let _tool = test_tool(&fixture.primary, &fixture.tool);
        let (expected, _) = inputs(&fixture.primary, Some(&fixture.tool)).unwrap();
        shorten_store(&fixture.primary);
        for error in [
            record(&fixture.primary, expected.clone(), &BTreeMap::new()).unwrap_err(),
            record_install(&fixture.primary).unwrap_err(),
        ] {
            assert!(
                error.contains("worktree_node_store_incomplete")
                    && error.contains("node_modules/.bun/pkg@1.0.0"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_used_checkout_keeps_its_tree_and_refuses_to_replace_a_short_one() {
        let fixture = fixture();
        let used = worker(&fixture, "bg_node_used_checkout");
        let expected = hydrate_worker(&fixture, &used);
        let root = Path::new(&used.path);
        let trace = install_trace(&used);
        let keep = || {
            hydrate_with_tool(
                &fixture.primary.to_string_lossy(),
                &used.path,
                &fixture.config,
                None,
                Some(&fixture.tool),
                ExistingDependencies::Keep,
            )
        };
        // The worker changed its own store: the receipt no longer matches, but
        // the store still satisfies the lockfile, so the tree is kept as it is.
        std::fs::create_dir_all(root.join("node_modules/.bun/extra@1.0.0/node_modules")).unwrap();
        assert!(!installed(root, &expected));
        assert_eq!(keep().unwrap(), expected);
        assert!(
            root.join("node_modules/.bun/extra@1.0.0").is_dir(),
            "kept, not replaced"
        );
        assert!(installed(root, &expected), "the receipt is re-recorded");
        assert_eq!(install_trace(&used), trace, "no install ran");

        // A store that lacks a lock-required package is refused by name, and
        // left in place for whatever process may still be using it.
        shorten_store(root);
        let error = keep().unwrap_err();
        assert!(
            error.contains("worktree_node_replacement_refused")
                && error.contains("node_modules/.bun/pkg@1.0.0"),
            "{error}"
        );
        assert!(root.join("node_modules/.bun/pkg@0.9.0").is_dir());
        assert!(root.join("node_modules/.bun/extra@1.0.0").is_dir());
        assert_eq!(install_trace(&used), trace, "no install ran");

        // Without an existing tree there is nothing to protect.
        std::fs::remove_dir_all(root.join("node_modules")).unwrap();
        assert_eq!(keep().unwrap(), expected);
        assert!(root.join("node_modules/.bun/pkg@1.0.0").is_dir());
        assert!(super::super::remove_task_worktree(&used, true).removed);
    }

    #[test]
    fn a_used_checkout_keeps_a_tree_that_cannot_be_checked() {
        let fixture = fixture();
        let used = worker(&fixture, "bg_node_used_unverified");
        hydrate_worker(&fixture, &used);
        let root = Path::new(&used.path);
        let trace = install_trace(&used);
        let keep = || {
            hydrate_with_tool(
                &fixture.primary.to_string_lossy(),
                &used.path,
                &fixture.config,
                None,
                Some(&fixture.tool),
                ExistingDependencies::Keep,
            )
        };
        // The lockfile changed to a form the check cannot read: the receipt no
        // longer matches, but nothing proves the tree broken, so it is kept
        // without a receipt and the revival proceeds.
        std::fs::write(root.join("bun.lock"), "fixture locked graph two\n").unwrap();
        let fingerprint = keep().unwrap();
        assert_eq!(fingerprint.layout, "bun-isolated");
        assert!(root.join("node_modules/.bun/pkg@1.0.0").is_dir());
        assert!(
            !installed(root, &fingerprint),
            "an unverified tree gets no receipt"
        );
        assert_eq!(install_trace(&used), trace, "no install ran");

        // A hoisted tree has no package store to check, and is kept as it is.
        std::fs::remove_dir_all(root.join("node_modules")).unwrap();
        std::fs::create_dir_all(root.join("node_modules/pkg")).unwrap();
        std::fs::write(root.join("node_modules/pkg/index.js"), "hoisted").unwrap();
        let fingerprint = keep().unwrap();
        assert_eq!(fingerprint.layout, "bun-hoisted");
        assert_eq!(
            std::fs::read_to_string(root.join("node_modules/pkg/index.js")).unwrap(),
            "hoisted"
        );
        assert_eq!(install_trace(&used), trace, "no install ran");
        assert!(super::super::remove_task_worktree(&used, true).removed);
    }

    const MEMOIZED_STEPS: [&str; 3] = [
        "tracked_directory_query",
        "lockfile_parse",
        "clean_tree_walk",
    ];

    /// Hydrate `worker` once, inside a launch memo when `launch` is set, and
    /// return how often each step that hydration can avoid repeating ran.
    fn hydrate_counting(
        fixture: &Fixture,
        worker: &TaskWorktree,
        launch: bool,
    ) -> BTreeMap<&'static str, usize> {
        for step in MEMOIZED_STEPS {
            super::super::launch_memo::take_work(step);
        }
        crate::tracked_io::take_tree_payload_walks();
        crate::tracked_io::take_tree_payload_entries();
        let memo = super::super::LaunchMemo::new();
        let scope = launch.then(|| memo.enter());
        hydrate_worker(fixture, worker);
        drop(scope);
        let mut counts: BTreeMap<_, _> = MEMOIZED_STEPS
            .iter()
            .map(|step| (*step, super::super::launch_memo::take_work(step)))
            .collect();
        counts.insert(
            "tree_payload_walk",
            crate::tracked_io::take_tree_payload_walks(),
        );
        counts.insert(
            "tree_payload_stat",
            crate::tracked_io::take_tree_payload_entries(),
        );
        counts
    }

    fn receipt_of(root: &Path) -> InstallReceipt {
        read_state(&admin(root).unwrap().join(RECEIPT)).unwrap()
    }

    #[test]
    fn clone_credits_the_source_receipt_byte_count_without_walking_the_source() {
        let fixture = fixture();
        let _clone = CloneOverride::new(fixture_clone);
        let walked = crate::tracked_io::tree_payload(&fixture.primary.join("node_modules"));
        assert!(walked > 0);
        let source = receipt_of(&fixture.primary);
        assert_eq!(
            source.directories[0].payload_bytes,
            Some(walked),
            "the frozen install stored its byte count in the receipt"
        );
        assert!(source.directories[0].clean_tree);
        let next = worker(&fixture, "bg_node_payload_clone");
        let ledger = crate::tracked_io::scope("bg_node_payload_clone");
        let counts = hydrate_counting(&fixture, &next, false);
        drop(ledger);
        assert!(install_trace(&next).is_none(), "the checkout was cloned");
        assert_complete_package(&next);
        assert_eq!(
            counts["tree_payload_walk"], 0,
            "the clone credits the receipt's byte count instead of walking the source"
        );
        assert_eq!(
            counts["clean_tree_walk"], 0,
            "the receipt's clean mark spares the source walk"
        );
        let root = Path::new(&next.path);
        let cloned = receipt_of(root);
        assert_eq!(cloned.directories[0].payload_bytes, Some(walked));
        assert!(cloned.directories[0].clean_tree);
        // The ledger got the source's bytes plus the two state files hydration
        // wrote under the same domain: the receipt and the source registry.
        let state_bytes = [
            admin(root).unwrap().join(RECEIPT),
            Path::new(&super::super::discover_git_common_directory(root).unwrap()).join(SOURCES),
        ]
        .iter()
        .map(|path| path.metadata().unwrap().len())
        .sum::<u64>();
        let credited = prefrontal_core::write_ledger::registry()
            .pending()
            .into_iter()
            .find(|row| {
                row.domain == "node_modules_clone" && row.scope_id == "bg_node_payload_clone"
            })
            .unwrap();
        assert_eq!(credited.logical_bytes, walked + state_bytes);
        assert!(super::super::remove_task_worktree(&next, true).removed);
    }

    #[test]
    fn receipt_without_byte_count_or_clean_mark_is_walked_once_and_stores_both() {
        crate::tracked_io::take_tree_payload_entries();
        crate::tracked_io::take_tree_payload_walks();
        let fixture = fixture();
        let fresh = (
            crate::tracked_io::take_tree_payload_entries(),
            crate::tracked_io::take_tree_payload_walks(),
        );
        eprintln!("fresh dependency install (payload metadata, separate walks): {fresh:?}");
        let extras = fixture
            .primary
            .join("node_modules/.bun/pkg@1.0.0/node_modules/pkg/extras");
        for index in 0..8 {
            let directory = extras.join(index.to_string());
            std::fs::create_dir_all(&directory).unwrap();
            for entry in 0..8 {
                std::fs::write(directory.join(entry.to_string()), "bytes").unwrap();
            }
        }
        let _clone = CloneOverride::new(fixture_clone);
        let path = admin(&fixture.primary).unwrap().join(RECEIPT);
        let mut legacy = receipt_of(&fixture.primary);
        for directory in &mut legacy.directories {
            directory.payload_bytes = None;
            directory.clean_tree = false;
        }
        atomic_state(&path, &legacy).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(
            !text.contains("payload_bytes") && !text.contains("clean_tree"),
            "written the way a receipt that predates both fields was: {text}"
        );
        let first = worker(&fixture, "bg_node_legacy_receipt");
        let counts = hydrate_counting(&fixture, &first, false);
        eprintln!("legacy dependency source: {counts:?}");
        assert!(
            install_trace(&first).is_none(),
            "an older receipt still seeds a clone"
        );
        assert_eq!(
            (counts["tree_payload_walk"], counts["clean_tree_walk"]),
            (0, 1),
            "an older receipt gets both facts in one walk"
        );
        assert_eq!(fresh.1, 0, "a fresh install also combines the walks");
        #[cfg(unix)]
        assert_eq!(
            (fresh.0, counts["tree_payload_stat"]),
            (0, 0),
            "combined walks use entry metadata instead of path-based payload stats"
        );
        let stored = receipt_of(&fixture.primary);
        let standalone_bytes =
            crate::tracked_io::tree_payload(&fixture.primary.join("node_modules"));
        let standalone_stats = crate::tracked_io::take_tree_payload_entries();
        eprintln!("standalone payload metadata for the same legacy source: {standalone_stats}");
        assert_eq!(stored.directories[0].payload_bytes, Some(standalone_bytes));
        assert!(stored.directories[0].clean_tree);
        assert_eq!(
            stored.directories[0].directory_identity,
            legacy.directories[0].directory_identity
        );
        let warm = worker(&fixture, "bg_node_legacy_warm");
        let warm_counts = hydrate_counting(&fixture, &warm, false);
        assert!(install_trace(&warm).is_none());
        assert_eq!(warm_counts["tree_payload_stat"], 0);
        assert_eq!(warm_counts["clean_tree_walk"], 0);

        // The clean mark covers only the tree its identity describes. A cache
        // added to node_modules changes that identity, so the source is
        // rejected and the checkout installs instead of cloning the cache.
        std::fs::create_dir_all(fixture.primary.join("node_modules/.cache")).unwrap();
        let second = worker(&fixture, "bg_node_legacy_after_cache");
        assert!(attempted_sources(&fixture, &second).is_empty());
        assert!(install_trace(&second).is_some());
        assert!(!Path::new(&second.path).join("node_modules/.cache").exists());
        for checkout in [second, warm, first] {
            assert!(super::super::remove_task_worktree(&checkout, true).removed);
        }
    }

    include!("worktree_node_hydration/tests/launch_memo_tests.rs");
}
