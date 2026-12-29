//! Capture ignored maintainer documents and scripts when a worker delivers so acceptance
//! can copy them into the primary checkout without adding them to Git history.

use crate::worktree::platform::{open_file_identity, FileIdentity};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
#[cfg(unix)]
use std::ffi::CString;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{Read, Seek, Write};
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd};
#[cfg(unix)]
use std::os::unix::ffi::{OsStrExt, OsStringExt};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path};
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::open_root;
#[cfg(windows)]
use windows::*;
#[cfg(windows)]
pub(crate) use windows::{inspect_child, open_directory};

mod launch_record;
use launch_record::{is_launch_version, launch_record};
mod publication;
use publication::PendingPublication;
#[cfg(any(test, feature = "test-support"))]
pub use publication::{claim_checkout_for_test, publication_has_waiter_for_test, WAITING_FOR_TEST};
pub use publication::{pending_publication, PublicationGuard};
mod references;
use references::{References, LOST_REASON};
mod retry;
pub use retry::{carry_retry_documents, carry_snapshot_documents};
mod rollback;
#[cfg(all(unix, test))]
pub(crate) use rollback::test_hooks;
#[cfg(unix)]
use rollback::{undo_exchange, ReplacementBackup};
use rollback::{NotReplaced, OwnFile, PublishedDoc};

static COPY_TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// How often a copy tries again although nothing at its destination changed, and how long it
/// waits before each try. Windows refuses to replace a file that a program holds open.
const UNCHANGED_PLAN_RETRIES: usize = 3;
const UNCHANGED_PLAN_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

#[cfg(any(test, feature = "test-support"))]
static COPY_BEFORE_WRITE_HOOK: std::sync::OnceLock<
    std::sync::Mutex<Option<(FileIdentity, String, std::sync::Arc<dyn Fn() + Send + Sync>)>>,
> = std::sync::OnceLock::new();

#[cfg(any(test, feature = "test-support"))]
pub fn set_copy_before_write_hook_for_test(
    root: &Path,
    path: Option<String>,
    hook: Option<std::sync::Arc<dyn Fn() + Send + Sync>>,
) {
    let slot = COPY_BEFORE_WRITE_HOOK.get_or_init(|| std::sync::Mutex::new(None));
    let identity = open_root(root).and_then(|file| file_identity(&file)).ok();
    *slot.lock().unwrap() =
        identity.and_then(|identity| path.zip(hook).map(|(path, hook)| (identity, path, hook)));
}

#[cfg(any(test, feature = "test-support"))]
fn run_copy_before_write_hook(root: &File, path: &str) {
    let identity = file_identity(root).ok();
    let hook = COPY_BEFORE_WRITE_HOOK.get().and_then(|slot| {
        slot.lock()
            .unwrap()
            .as_ref()
            .filter(|(original, target, _)| identity == Some(*original) && target == path)
            .map(|(_, _, hook)| hook.clone())
    });
    if let Some(hook) = hook {
        hook();
    }
}

pub const ROOT: &str = ".cortexkit/internal-docs";
const SCRIPT_ROOT: &str = ".cortexkit/scripts";
pub const CARRIED_ROOTS: &[&str] = &[ROOT, SCRIPT_ROOT];

pub fn is_carried_path(path: &str) -> bool {
    CARRIED_ROOTS
        .iter()
        .any(|root| Path::new(path).starts_with(root))
}

pub(crate) fn is_script(path: &str) -> bool {
    Path::new(path).starts_with(SCRIPT_ROOT)
}
pub const FILE_CAP: usize = 1024 * 1024;
pub const TOTAL_CAP: usize = 8 * FILE_CAP;
pub const FILE_CAP_REASON: &str = "internal_doc_file_cap (1 MiB)";
pub const TOTAL_CAP_REASON: &str = "internal_doc_total_cap (8 MiB)";
pub const SETTLE_FILE_CAP: usize = 256 * 1024 * 1024;

/// Whether a size-cap omission in a carried root is recovered from the live
/// worktree at settle time. Settlement copies these bytes straight from the
/// worker checkout (up to the settle file cap), so the preview must not call
/// them "not carried": they are not stored at delivery but are copied at
/// settle while the worktree exists. Anything larger, or outside carried
/// roots, stays "not carried".
pub fn settles_from_worktree(path: &str, reason: &str, size: u64) -> bool {
    is_carried_path(path)
        && matches!(reason, FILE_CAP_REASON | TOTAL_CAP_REASON)
        && size <= SETTLE_FILE_CAP as u64
}
const SETTLE_TEMP_PREFIX: &str = ".settle-internal-doc-";

/// Translate stored internal-document reason codes for display without changing them.
pub fn reason_label(reason: &str) -> &str {
    match reason {
        FILE_CAP_REASON => "file over 1 MiB",
        TOTAL_CAP_REASON => "delivery total reached 8 MiB",
        other => other,
    }
}

/// Skip reason naming a whole directory; the directory path follows after `: `.
const NESTED_GIT_PREFIX: &str = "nested git repository, not carried";

struct ScratchCarryRule {
    directory_components: &'static [&'static str],
    file_suffixes: &'static [&'static str],
}

/// Build trees and SQLite stores are reproducible data, so they must not consume the report budget.
const REGENERABLE_SCRATCH_CARRY_RULE: ScratchCarryRule = ScratchCarryRule {
    directory_components: &[
        "tmp",
        "temp",
        "scratch",
        "target",
        "node_modules",
        "dist",
        ".venv",
        "__pycache__",
        ".gradle",
    ],
    file_suffixes: &[".db", ".sqlite", ".db-wal", ".db-shm", "-journal"],
};

fn is_regenerable_scratch_path(path: &str) -> bool {
    if Path::new(path)
        .file_name()
        .and_then(OsStr::to_str)
        .is_some_and(|name| name.starts_with(SETTLE_TEMP_PREFIX) && name.ends_with(".tmp"))
    {
        return true;
    }
    let (directory, name) = path.rsplit_once('/').unwrap_or(("", path));
    if directory.split('/').any(|component| {
        REGENERABLE_SCRATCH_CARRY_RULE
            .directory_components
            .contains(&component)
    }) {
        return true;
    }
    let name = name.to_ascii_lowercase();
    REGENERABLE_SCRATCH_CARRY_RULE
        .file_suffixes
        .iter()
        .any(|suffix| name.ends_with(suffix))
}

/// A directory with one of these names holds build or scratch output, which is
/// never copied when a launch names an enclosing directory.
pub fn is_regenerable_scratch_directory(name: &str) -> bool {
    REGENERABLE_SCRATCH_CARRY_RULE
        .directory_components
        .contains(&name)
}

/// Use the outermost regenerable scratch directory so nested output trees produce just one row.
/// A folder named `build` is ordinary content inside carried roots and never selects this row.
pub fn scratch_directory(path: &str) -> String {
    let directory = path.rsplit_once('/').map_or("", |(directory, _)| directory);
    let mut prefix = String::new();
    for component in directory.split('/') {
        prefix.push_str(component);
        prefix.push('/');
        if is_regenerable_scratch_directory(component) {
            return prefix;
        }
    }
    format!("{directory}/")
}

fn is_capture_scratch(path: &str) -> bool {
    // A folder named `build` under carried roots holds authored maintainer material, so only
    // real regenerable output (target/, node_modules/, and the entries in
    // REGENERABLE_SCRATCH_CARRY_RULE) counts as scratch here.
    is_regenerable_scratch_path(path)
}

pub const DISPLAY_ROW_CAP: usize = 20;

pub fn cap_display_rows(rows: &mut Vec<String>) {
    let omitted = rows.len().saturating_sub(DISPLAY_ROW_CAP);
    if omitted > 0 {
        rows.truncate(DISPLAY_ROW_CAP);
        rows.push(format!("  … and {omitted} more"));
    }
}

fn is_non_regular_skip_reason(reason: &str) -> bool {
    reason == "non-regular file"
        || reason.starts_with("symbolic link")
        || reason.starts_with("non_regular_or_unreadable:")
        || reason.starts_with("unreadable:")
}

fn is_priority_carry_path(path: &str) -> bool {
    if path.starts_with(".cortexkit/scripts/") {
        return true;
    }
    Path::new(path)
        .extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| {
            matches!(
                extension.to_ascii_lowercase().as_str(),
                "md" | "markdown" | "txt" | "text"
            )
        })
}

fn is_top_level_internal_report(path: &str) -> bool {
    let Some(relative) = path.strip_prefix(&format!("{ROOT}/")) else {
        return false;
    };
    let mut components = relative.split('/');
    let Some(directory) = components.next() else {
        return false;
    };
    let Some(name) = components.next() else {
        return false;
    };
    if components.next().is_some() || !matches!(directory, "reports" | "reviews") {
        return false;
    }
    Path::new(name)
        .extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| {
            matches!(extension.to_ascii_lowercase().as_str(), "md" | "markdown")
        })
}

fn compare_path_components(left: &str, right: &str) -> std::cmp::Ordering {
    left.split('/').cmp(right.split('/'))
}

fn carry_priority_order(
    left_path: &str,
    left_size: u64,
    right_path: &str,
    right_size: u64,
    oversized_directories: &BTreeMap<String, u64>,
) -> std::cmp::Ordering {
    let left_deferred = path_within_any(left_path, oversized_directories).is_some();
    let right_deferred = path_within_any(right_path, oversized_directories).is_some();
    let deferred_order = left_deferred.cmp(&right_deferred);
    if !deferred_order.is_eq() {
        return deferred_order;
    }
    if left_deferred {
        return left_size
            .cmp(&right_size)
            .then_with(|| compare_path_components(left_path, right_path));
    }
    let priority = |path: &str| {
        if path.starts_with(".cortexkit/scripts/") || is_top_level_internal_report(path) {
            0
        } else if is_priority_carry_path(path) {
            1
        } else {
            2
        }
    };
    priority(left_path)
        .cmp(&priority(right_path))
        .then_with(|| left_size.cmp(&right_size))
        .then_with(|| compare_path_components(left_path, right_path))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InternalDoc {
    pub path: String,
    pub size: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_base64: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refusal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skipped: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub executable: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub uncarried: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    main_checkout_sha256: Option<String>,
}

impl InternalDoc {
    pub fn skip_reason(&self) -> Option<&str> {
        if self.main_checkout_sha256.is_some() {
            return None;
        }
        // Older snapshots recorded skipped entries as refusals rather than skips.
        if let Some(reason) = self.refusal.as_deref() {
            return Some(reason);
        }
        self.skipped
            .as_deref()
            .or_else(|| (self.size > FILE_CAP as u64).then_some(FILE_CAP_REASON))
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct SkippedDoc {
    pub path: String,
    pub size: u64,
    pub reason: String,
}

/// Whether a carried-root document that was not written to the main checkout still needs the
/// worker checkout kept, because that checkout holds its only copy. Git internals, nested
/// repositories, links, special files, regenerable scratch and files the settling head chose to
/// drop do not hold it.
fn skipped_doc_holds_checkout(path: &str, reason: &str) -> bool {
    is_carried_path(path)
        && !path.split('/').any(|part| part == ".git")
        && !reason.starts_with(NESTED_GIT_PREFIX)
        && reason != "non-regular file"
        && !reason.starts_with("symbolic link")
        && reason != "scratch"
        && !is_settle_choice_reason(reason)
}

/// Documents a frozen delivery capture lists without their bytes, for example a file over the
/// 1 MiB file cap or one past the 8 MiB delivery total. Settlement carries only captured bytes,
/// so the worker checkout is the only copy of these files: settle reports them as not carried
/// and keeps the checkout for its owner. Before settlement the same files need the checkout kept,
/// or an inactivity reclaim deletes them before anyone can copy them. The filter matches the one
/// settlement applies, so this lists exactly what settle would hold the checkout for.
pub fn uncaptured_delivery_docs(snapshot: &str) -> Result<Vec<SkippedDoc>, String> {
    let mut held = Vec::new();
    for doc in parse(snapshot)? {
        if doc.uncarried || !is_carried_path(&doc.path) || is_regenerable_scratch_path(&doc.path) {
            continue;
        }
        let captured = doc.content_base64.is_some()
            && doc.refusal.is_none()
            && doc.skipped.is_none()
            && doc.size <= FILE_CAP as u64;
        if captured {
            continue;
        }
        let reason = doc.skip_reason().unwrap_or("missing captured bytes");
        if skipped_doc_holds_checkout(&doc.path, reason) {
            held.push(SkippedDoc {
                path: doc.path.clone(),
                size: doc.size,
                reason: reason.to_string(),
            });
        }
    }
    Ok(held)
}

pub fn reclaim_hold(worktree_json: Option<&str>) -> Option<serde_json::Value> {
    let record: serde_json::Value = serde_json::from_str(worktree_json?).ok()?;
    record
        .get("uncarriedReclaimHold")
        .filter(|hold| hold.is_object())
        .cloned()
}

pub fn render_reclaim_hold(hold: &serde_json::Value) -> String {
    let mut text = format!(
        "worktree reclaim: held; internal documents or scripts were not carried. Copy from {} before release.\nRelease (acknowledges deletion of uncarried files): {}",
        hold["worktreePath"].as_str().unwrap_or("unknown"),
        hold["release"].as_str().unwrap_or("work(action=\"discard\", id=..., notes=...)"),
    );
    let files = hold["files"].as_array().into_iter().flatten();
    let (scratch, documents): (Vec<_>, Vec<_>) =
        files.partition(|file| file["reason"] == "scratch");
    let mut rows = documents
        .iter()
        .map(|file| {
            format!(
                "- {} · {} bytes · {}",
                file["path"].as_str().unwrap_or("unknown"),
                file["size"].as_u64().unwrap_or(0),
                file["reason"].as_str().unwrap_or("not carried"),
            )
        })
        .collect::<Vec<_>>();
    let scratch = scratch
        .iter()
        .map(|file| {
            (
                file["path"].as_str().unwrap_or("unknown"),
                file["size"].as_u64().unwrap_or(0),
                "scratch",
            )
        })
        .collect::<Vec<_>>();
    let rollup = crate::delivery_review::settlement_file_rollup(&scratch);
    rows.extend(
        rollup["directories"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|row| {
                format!(
                    "  {} · {} files · {} bytes · scratch",
                    row["path"].as_str().unwrap_or(".cortexkit/"),
                    row["fileCount"].as_u64().unwrap_or(0),
                    row["bytes"].as_u64().unwrap_or(0),
                )
            }),
    );
    cap_display_rows(&mut rows);
    for row in rows {
        text.push('\n');
        text.push_str(&row);
    }
    text
}

#[derive(Debug, Clone)]
pub struct PromptDocInspection {
    pub path: String,
    pub size: Option<u64>,
    pub reason: Option<String>,
}

/// Check launch-named internal documents without following a symlink at any
/// path component. The same caps used for internal-doc snapshots bound the
/// total context copied into a slice worktree. Directory citations name places,
/// not document inputs, so they produce no inspection entry.
pub fn inspect_prompt_docs(root: &Path, paths: &[String]) -> Vec<PromptDocInspection> {
    inspect_prompt_docs_within(root, paths, TOTAL_CAP)
}

/// Like `inspect_prompt_docs`, but files fit into `budget` bytes instead of the
/// whole total cap, so files found by expanding a named directory can share
/// what the explicitly named files left over.
pub fn inspect_prompt_docs_within(
    root: &Path,
    paths: &[String],
    budget: usize,
) -> Vec<PromptDocInspection> {
    inspect_prompt_docs_with_limits(root, paths, budget.min(TOTAL_CAP) as u64, false)
}

pub(crate) fn inspect_launch_docs(
    root: &Path,
    paths: &[String],
    budget: u64,
) -> Vec<PromptDocInspection> {
    inspect_prompt_docs_with_limits(root, paths, budget, true)
}

fn inspect_prompt_docs_with_limits(
    root: &Path,
    paths: &[String],
    budget: u64,
    launch: bool,
) -> Vec<PromptDocInspection> {
    let mut total = 0u64;
    let mut result = Vec::new();
    let ordered = paths
        .iter()
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    let docs_dir = open_root(root)
        .and_then(|checkout| open_directory(&checkout, ".cortexkit".as_ref()))
        .and_then(|cortex| open_directory(&cortex, "internal-docs".as_ref()));
    let docs_root_reason = docs_dir.as_ref().err().map(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            "internal-docs root does not exist".to_string()
        } else {
            format!("internal-docs root is unsafe or unreadable: {error}")
        }
    });
    let docs_dir = docs_dir.ok();

    for path in ordered {
        if path.ends_with('/') {
            continue;
        }
        let relative = Path::new(&path);
        if !path.starts_with(&format!("{ROOT}/"))
            || relative
                .components()
                .any(|component| !matches!(component, std::path::Component::Normal(_)))
        {
            result.push(PromptDocInspection {
                path,
                size: None,
                reason: Some("internal document is outside the internal-docs root".into()),
            });
            continue;
        }
        let Some(directory) = docs_dir.as_ref() else {
            result.push(PromptDocInspection {
                path,
                size: None,
                reason: Some(
                    docs_root_reason
                        .clone()
                        .unwrap_or_else(|| "internal-docs root is unavailable".into()),
                ),
            });
            continue;
        };
        let relative = relative.strip_prefix(ROOT).expect("validated root");
        let mut file = match open_relative_file(directory, relative) {
            Ok(file) => file,
            Err(error) => {
                let reason = if error.kind() == std::io::ErrorKind::NotFound {
                    "internal document does not exist".to_string()
                } else {
                    format!("internal document path is unsafe or unreadable: {error}")
                };
                result.push(PromptDocInspection {
                    path,
                    size: None,
                    reason: Some(reason),
                });
                continue;
            }
        };
        let metadata = match file.metadata() {
            Ok(metadata) => metadata,
            Err(error) => {
                result.push(PromptDocInspection {
                    path,
                    size: None,
                    reason: Some(error.to_string()),
                });
                continue;
            }
        };
        if metadata.is_dir() {
            continue;
        }
        let size = metadata.len();
        let reason = if !metadata.is_file() {
            Some("internal document is not a regular file".into())
        } else if launch {
            // Launch copies from an open regular file and enforces this size
            // again there. Selection doesn't need to read the file's contents.
            let reason = crate::worktree::launch_input_cap_reason(size, budget - total);
            if reason.is_none() {
                total += size;
            }
            reason.map(str::to_string)
        } else if size > FILE_CAP as u64 {
            Some(FILE_CAP_REASON.into())
        } else {
            let mut bytes = Vec::new();
            match (&mut file)
                .take(FILE_CAP as u64 + 1)
                .read_to_end(&mut bytes)
            {
                Err(error) => Some(format!("internal document is unreadable: {error}")),
                Ok(_) if bytes.len() > FILE_CAP => Some(FILE_CAP_REASON.into()),
                Ok(_) if total.saturating_add(bytes.len() as u64) > budget => {
                    Some(TOTAL_CAP_REASON.into())
                }
                Ok(_) => {
                    total += bytes.len() as u64;
                    None
                }
            }
        };
        result.push(PromptDocInspection {
            path,
            size: Some(size),
            reason,
        });
    }
    result
}

#[cfg(unix)]
pub fn open_at(parent: &File, name: &std::ffi::OsStr, flags: i32) -> std::io::Result<File> {
    open_at_mode(parent, name, flags, 0o644)
}

/// Open a nonempty relative path without following symlinks. Use nonblocking
/// I/O so the caller can reject a pipe by inspecting the opened handle.
pub fn open_relative_file(root: &File, relative: &Path) -> std::io::Result<File> {
    let mut parent = root.try_clone()?;
    let mut components = relative.components().peekable();
    while let Some(std::path::Component::Normal(name)) = components.next() {
        if components.peek().is_none() {
            return inspect_child(&parent, name);
        }
        parent = open_directory(&parent, name)?;
    }
    Err(std::io::ErrorKind::InvalidInput.into())
}

#[cfg(unix)]
fn open_at_mode(
    parent: &File,
    name: &std::ffi::OsStr,
    flags: i32,
    mode: u32,
) -> std::io::Result<File> {
    let name = CString::new(name.as_bytes())?;
    // Each component is opened relative to an already-open directory. A renamed
    // ancestor or substituted symlink cannot redirect document reads or writes.
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            flags | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            mode,
        )
    };
    if fd < 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(unsafe { File::from_raw_fd(fd) })
    }
}

#[cfg(unix)]
pub fn open_root(root: &Path) -> std::io::Result<File> {
    let root = prefrontal_core::stored_path::resolve_stored_path(root);
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(root)
}

#[cfg(unix)]
pub fn names(directory: &File) -> std::io::Result<Vec<OsString>> {
    let fd = unsafe { libc::dup(directory.as_raw_fd()) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let dir = unsafe { libc::fdopendir(fd) };
    if dir.is_null() {
        unsafe {
            libc::close(fd);
        }
        return Err(std::io::Error::last_os_error());
    }
    // The duplicated descriptor shares its read position with `directory`, so a directory
    // listed before would otherwise read as empty; start every listing from the beginning.
    unsafe {
        libc::rewinddir(dir);
    }
    let mut result = Vec::new();
    loop {
        let entry = unsafe { libc::readdir(dir) };
        if entry.is_null() {
            break;
        }
        let bytes = unsafe { std::ffi::CStr::from_ptr((*entry).d_name.as_ptr()) }.to_bytes();
        if bytes != b"." && bytes != b".." {
            result.push(OsString::from_vec(bytes.to_vec()));
        }
    }
    unsafe {
        libc::closedir(dir);
    }
    result.sort();
    Ok(result)
}

#[cfg(windows)]
pub fn names(directory: &File) -> std::io::Result<Vec<OsString>> {
    crate::worktree::hydration_fs::windows::names(directory)
}

#[cfg(unix)]
pub(crate) fn open_directory(parent: &File, name: &OsStr) -> std::io::Result<File> {
    open_at(parent, name, libc::O_RDONLY | libc::O_DIRECTORY)
}

#[cfg(unix)]
pub(crate) fn inspect_child(parent: &File, name: &OsStr) -> std::io::Result<File> {
    open_at(parent, name, libc::O_RDONLY | libc::O_NONBLOCK)
}

#[cfg(unix)]
fn refused_link(error: &std::io::Error) -> bool {
    error.raw_os_error() == Some(libc::ELOOP)
}

#[cfg(unix)]
fn create_directory(parent: &File, name: &OsStr) -> std::io::Result<()> {
    let name = CString::new(name.as_bytes())?;
    if unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o755) } != 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::AlreadyExists {
            return Err(error);
        }
    }
    Ok(())
}

#[cfg(unix)]
fn create_temporary(directory: &File, name: &OsStr, mode: u32) -> std::io::Result<File> {
    open_at_mode(
        directory,
        name,
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
        mode,
    )
}

#[cfg(unix)]
fn set_script_mode(file: &File, mode: u32) -> std::io::Result<()> {
    file.set_permissions(std::fs::Permissions::from_mode(mode))
}

#[cfg(unix)]
fn script_is_executable(metadata: &std::fs::Metadata) -> bool {
    metadata.permissions().mode() & 0o100 != 0
}

fn file_identity(file: &File) -> std::io::Result<FileIdentity> {
    open_file_identity(file, &file.metadata()?)
}

fn refused(path: String, size: u64, reason: impl Into<String>) -> InternalDoc {
    InternalDoc {
        path,
        size,
        content_base64: None,
        refusal: Some(reason.into()),
        skipped: None,
        executable: false,
        uncarried: false,
        main_checkout_sha256: None,
    }
}

/// The skip reason for a document or directory that could not be opened or read. A permission
/// denial, for example from a directory unpacked out of a Windows zip without its execute bit,
/// also names the command that restores access; `fix_root` is the checkout-relative path a
/// recursive chmod must start from. The reason keeps its `unreadable:` prefix.
fn unreadable_reason(error: &std::io::Error, fix_root: &str) -> String {
    if error.kind() == std::io::ErrorKind::PermissionDenied {
        format!(
            "unreadable: {error}; fix: chmod -R u+rwX '{}' in the checkout",
            fix_root.replace('\'', "'\\''")
        )
    } else {
        format!("unreadable: {error}")
    }
}

fn skipped(path: String, size: u64, reason: impl Into<String>) -> InternalDoc {
    InternalDoc {
        path,
        size,
        content_base64: None,
        refusal: None,
        skipped: Some(reason.into()),
        executable: false,
        uncarried: false,
        main_checkout_sha256: None,
    }
}

pub fn capture(worktree: &str, primary: Option<&str>) -> Result<Vec<InternalDoc>, String> {
    let mut result = Vec::new();
    // A failure to open the checkout is a capture failure, not a document named `.cortexkit`.
    let directory = open_root(Path::new(worktree)).map_err(|error| {
        format!("could not capture internal documents from {worktree}: {error}")
    })?;
    let primary = primary
        .and_then(|path| open_root(Path::new(path)).ok())
        .filter(|root| {
            matches!((file_identity(&directory), file_identity(root)),
                (Ok(source), Ok(destination)) if source != destination)
        });
    let hydrated = crate::worktree::hydrated_inputs(worktree);
    let mut candidates = Vec::new();
    for root in CARRIED_ROOTS {
        let opened = (|| {
            let (parent, name) = parent(&directory, root, false)?;
            open_directory(&parent, &name)
        })();
        match opened {
            Ok(root_directory) => {
                let primary_directory = primary.as_ref().and_then(|primary| {
                    let (parent, name) = parent(primary, root, false).ok()?;
                    open_directory(&parent, &name).ok()
                });
                capture_directory(
                    &root_directory,
                    primary_directory.as_ref(),
                    root,
                    &hydrated,
                    &mut candidates,
                    &mut result,
                );
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => result.push(refused(
                root.to_string(),
                0,
                format!("non_regular_or_unreadable: {error}"),
            )),
        }
    }
    let oversized_directories = oversized_directories(
        candidates
            .iter()
            .map(|candidate| (candidate.path.as_str(), candidate.size)),
    );
    candidates.sort_by(|left, right| {
        carry_priority_order(
            &left.path,
            left.size,
            &right.path,
            right.size,
            &oversized_directories,
        )
    });
    let mut total = 0_usize;
    for candidate in candidates {
        if candidate.size as usize > TOTAL_CAP.saturating_sub(total) {
            result.push(skipped(candidate.path, candidate.size, TOTAL_CAP_REASON));
            continue;
        }
        let Some(mut doc) = capture_candidate(&directory, &candidate) else {
            continue;
        };
        if doc.content_base64.is_some() {
            let size = doc.size as usize;
            if size > TOTAL_CAP.saturating_sub(total) {
                doc.content_base64 = None;
                doc.skipped = Some(TOTAL_CAP_REASON.into());
            } else {
                total += size;
            }
        }
        result.push(doc);
    }
    result.sort_by(|left, right| compare_path_components(&left.path, &right.path));
    Ok(result)
}

/// Copy the same bounded, worker-authored documents that settlement carries.
pub fn carry_worktree_documents(
    source_worktree: &str,
    destination_worktree: &str,
    work_item_id: &str,
) -> Result<(BTreeMap<String, String>, Option<String>), String> {
    let snapshot = serde_json::to_string(&capture(source_worktree, Some(destination_worktree))?)
        .map_err(|error| format!("serialize carried internal documents: {error}"))?;
    carry_snapshot_documents(snapshot, destination_worktree, work_item_id)
}

pub struct LaunchDoc {
    size: u64,
    hash: String,
}

pub type LaunchDocs = BTreeMap<String, LaunchDoc>;

pub fn launch_doc_fingerprints(snapshot: &str) -> Result<LaunchDocs, String> {
    Ok(parse(snapshot)?
        .into_iter()
        .filter(|doc| {
            !doc.uncarried && !is_regenerable_scratch_path(&doc.path) && doc.skip_reason().is_none()
        })
        .filter_map(|doc| {
            let bytes = content(&doc).ok()?;
            Some((
                doc.path,
                LaunchDoc {
                    size: doc.size,
                    hash: content_hash(&bytes),
                },
            ))
        })
        .collect())
}

impl LaunchDoc {
    /// Return the candidate's size if it is a regular file with different contents.
    pub fn differing_size(&self, root: &Path, path: &Path) -> std::io::Result<Option<u64>> {
        let file = open_relative_file(&open_root(root)?, path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Ok(None);
        }
        let size = metadata.len();
        if size != self.size {
            return Ok(Some(size));
        }
        let mut bytes = Vec::new();
        file.take(self.size + 1).read_to_end(&mut bytes)?;
        Ok((content_hash(&bytes) != self.hash).then_some(bytes.len() as u64))
    }

    pub fn size(&self) -> u64 {
        self.size
    }
}

pub fn parse_launch_hashes(
    task: &prefrontal_core::manager::ManagerTaskRecord,
) -> Result<Option<BTreeMap<String, String>>, String> {
    task.internal_doc_launch_hashes_json
        .as_deref()
        .map(|json| {
            serde_json::from_str(json)
                .map_err(|error| format!("invalid internal document launch hashes: {error}"))
        })
        .transpose()
}

/// Read launch hashes for named context and attachments from the hydration ledger.
/// Worktree materialization merges the destinations returned by `carry_worktree_documents`
/// into this map without marking them hydrated, so `capture` still includes prior worker output.
pub fn copied_launch_hashes(worktree: &str) -> BTreeMap<String, String> {
    let crate::worktree::HydratedInputs {
        content_digests,
        script_owner_execute,
    } = crate::worktree::hydrated_inputs(worktree);
    content_digests
        .into_iter()
        .filter_map(|(path, digest)| {
            if !is_carried_path(&path) {
                return None;
            }
            let hash = digest.strip_prefix("file:")?;
            let record = launch_record(hash, script_owner_execute.get(&path).copied());
            Some((path, record))
        })
        .collect()
}

/// Record ignored files outside carried roots that will be deleted at worktree cleanup.
/// Unchanged inputs copied into the worktree at launch are not worker-authored output.
pub fn capture_uncarried_ignored(worktree: &str) -> Result<Vec<InternalDoc>, String> {
    let paths = crate::worktree::authored_ignored_cortexkit_paths(worktree)?;
    let hydrated = crate::worktree::hydrated_content_digests(worktree);
    let root = open_root(Path::new(worktree)).map_err(|error| error.to_string())?;
    let mut result = Vec::new();
    for path in paths.into_iter().filter(|path| !is_carried_path(path)) {
        let opened = (|| {
            let (directory, name) = parent(&root, &path, false)?;
            inspect_child(&directory, &name)
        })();
        let mut size = 0;
        if let Ok(mut file) = opened {
            if let Ok(metadata) = file.metadata() {
                if metadata.is_dir() {
                    continue;
                }
                size = metadata.len();
                if metadata.is_file()
                    && hydrated
                        .get(&path)
                        .is_some_and(|digest| unchanged(&mut file, digest))
                {
                    continue;
                }
            }
        }
        let mut entry = skipped(path, size, "ignored file outside carried roots");
        entry.uncarried = true;
        result.push(entry);
    }
    Ok(result)
}

fn unchanged(file: &mut File, expected: &str) -> bool {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 8192];
    loop {
        match file.read(&mut buffer) {
            Ok(0) => return format!("file:{:x}", hash.finalize()) == expected,
            Ok(count) => hash.update(&buffer[..count]),
            Err(_) => return false,
        }
    }
}

struct CaptureCandidate {
    path: String,
    size: u64,
}

fn capture_directory(
    directory: &File,
    primary_directory: Option<&File>,
    relative: &str,
    hydrated: &crate::worktree::HydratedInputs,
    candidates: &mut Vec<CaptureCandidate>,
    result: &mut Vec<InternalDoc>,
) {
    let entries = match names(directory) {
        Ok(entries) => entries,
        Err(error) => {
            result.push(skipped(
                relative.into(),
                0,
                unreadable_reason(&error, relative),
            ));
            return;
        }
    };
    // A `.git` entry (a repository directory or a worktree's gitfile) makes this directory a
    // nested repository. Its history and checkout are not maintainer documents, so the whole
    // subtree is recorded once by name and none of its bytes enter the frozen snapshot.
    if entries
        .iter()
        .any(|name| name.as_os_str() == OsStr::new(".git"))
    {
        result.push(skipped(
            relative.into(),
            0,
            format!("{NESTED_GIT_PREFIX}: {relative}"),
        ));
        return;
    }
    for name in entries {
        let path = format!("{relative}/{}", name.to_string_lossy());
        if name.to_str().is_none() {
            result.push(skipped(path, 0, "non-UTF-8 name"));
            continue;
        }
        let mut file = match inspect_child(directory, &name) {
            Ok(file) => file,
            Err(error) => {
                let reason = if refused_link(&error) {
                    "symbolic link (not followed)".to_string()
                } else {
                    // Opening an entry needs the listed directory's execute bit, so a recursive
                    // chmod starts from that directory.
                    unreadable_reason(&error, relative)
                };
                result.push(skipped(path, 0, reason));
                continue;
            }
        };
        let metadata = match file.metadata() {
            Ok(metadata) => metadata,
            Err(error) => {
                let reason = unreadable_reason(&error, &path);
                result.push(skipped(path, 0, reason));
                continue;
            }
        };
        if metadata.is_dir() {
            let primary = primary_directory.and_then(|dir| open_directory(dir, &name).ok());
            capture_directory(&file, primary.as_ref(), &path, hydrated, candidates, result);
            continue;
        }
        if !metadata.is_file() {
            result.push(skipped(path, metadata.len(), "non-regular file"));
            continue;
        }
        if is_capture_scratch(&path) {
            result.push(skipped(path, metadata.len(), "scratch"));
            continue;
        }
        // Unchanged hydrated inputs are not worker output, even when they exceed the file cap.
        // Making a script executable, or the reverse, is a change even with the same bytes.
        let same_mode = hydrated
            .script_owner_execute
            .get(&path)
            .is_none_or(|recorded| *recorded == script_is_executable(&metadata));
        if let Some(expected) = hydrated.content_digests.get(&path).filter(|_| same_mode) {
            if unchanged(&mut file, expected) {
                continue;
            }
        }
        // References to the main checkout spend no snapshot bytes and do not enter the file order.
        let script = is_script(&path);
        if let Some(hash) = primary_directory.and_then(|primary| {
            matching_primary_hash(&mut file, &metadata, primary, &name, script)
                .ok()
                .flatten()
        }) {
            result.push(InternalDoc {
                path,
                size: metadata.len(),
                content_base64: None,
                refusal: None,
                skipped: None,
                executable: script && script_is_executable(&metadata),
                uncarried: false,
                main_checkout_sha256: Some(hash),
            });
            continue;
        }
        if metadata.len() > FILE_CAP as u64 {
            result.push(skipped(path, metadata.len(), FILE_CAP_REASON));
            continue;
        }
        candidates.push(CaptureCandidate {
            path,
            size: metadata.len(),
        });
    }
}

fn matching_primary_hash(
    source: &mut File,
    source_metadata: &std::fs::Metadata,
    primary: &File,
    name: &OsStr,
    script: bool,
) -> std::io::Result<Option<String>> {
    let mut destination = inspect_child(primary, name)?;
    let destination_metadata = destination.metadata()?;
    let mut remaining = source_metadata.len();
    if !destination_metadata.is_file()
        || destination_metadata.len() != source_metadata.len()
        || (script
            && script_is_executable(source_metadata) != script_is_executable(&destination_metadata))
    {
        return Ok(None);
    }
    // The hydration check may already have read the source to the end.
    source.rewind()?;
    let mut hash = Sha256::new();
    let (mut left, mut right) = ([0; 8192], [0; 8192]);
    while remaining > 0 {
        let chunk = remaining.min(left.len() as u64) as usize;
        source.read_exact(&mut left[..chunk])?;
        destination.read_exact(&mut right[..chunk])?;
        if left[..chunk] != right[..chunk] {
            return Ok(None);
        }
        hash.update(&left[..chunk]);
        remaining -= chunk as u64;
    }
    // If either file grew after the metadata check, the comparison is inconclusive.
    let complete = source.read(&mut left[..1])? == 0 && destination.read(&mut right[..1])? == 0;
    Ok(complete.then(|| format!("{:x}", hash.finalize())))
}

fn has_git_entry(directory: &File) -> std::io::Result<bool> {
    Ok(names(directory)?
        .iter()
        .any(|name| name.as_os_str() == OsStr::new(".git")))
}

fn capture_candidate(root: &File, candidate: &CaptureCandidate) -> Option<InternalDoc> {
    let opened = (|| {
        let (directory, name) = parent(root, &candidate.path, false)?;
        inspect_child(&directory, &name)
    })();
    let mut file = match opened {
        Ok(file) => file,
        Err(error) => {
            let reason = if refused_link(&error) {
                "symbolic link (not followed)".to_string()
            } else {
                let directory = candidate
                    .path
                    .rsplit_once('/')
                    .map_or(candidate.path.as_str(), |(directory, _)| directory);
                unreadable_reason(&error, directory)
            };
            return Some(skipped(candidate.path.clone(), 0, reason));
        }
    };
    let metadata = match file.metadata() {
        Ok(metadata) => metadata,
        Err(error) => {
            return Some(skipped(
                candidate.path.clone(),
                0,
                unreadable_reason(&error, &candidate.path),
            ));
        }
    };
    if !metadata.is_file() {
        return Some(skipped(
            candidate.path.clone(),
            metadata.len(),
            "non-regular file",
        ));
    }
    if metadata.len() > FILE_CAP as u64 {
        return Some(skipped(
            candidate.path.clone(),
            metadata.len(),
            FILE_CAP_REASON,
        ));
    }
    let mut bytes = Vec::new();
    if let Err(error) = (&mut file)
        .take(FILE_CAP as u64 + 1)
        .read_to_end(&mut bytes)
    {
        return Some(skipped(
            candidate.path.clone(),
            metadata.len(),
            unreadable_reason(&error, &candidate.path),
        ));
    }
    if bytes.len() > FILE_CAP {
        return Some(skipped(
            candidate.path.clone(),
            bytes.len() as u64,
            FILE_CAP_REASON,
        ));
    }
    Some(InternalDoc {
        path: candidate.path.clone(),
        size: bytes.len() as u64,
        content_base64: Some(STANDARD.encode(bytes)),
        refusal: None,
        skipped: None,
        executable: is_script(&candidate.path) && script_is_executable(&metadata),
        uncarried: false,
        main_checkout_sha256: None,
    })
}

/// Read the delivery inventory. Main-checkout references are only for retry checkout creation.
pub fn parse(json: &str) -> Result<Vec<InternalDoc>, String> {
    let mut docs = parse_with_main_references(json)?;
    docs.retain(|doc| doc.main_checkout_sha256.is_none());
    Ok(docs)
}

fn parse_with_main_references(json: &str) -> Result<Vec<InternalDoc>, String> {
    serde_json::from_str(json).map_err(|error| format!("invalid frozen internal docs: {error}"))
}

/// A captured document the head removed from the worker checkout before settling.
pub const DELETED_BEFORE_SETTLE_REASON: &str = "deleted from the worktree before settle";
/// A captured document the head named in settle's `left_out`.
pub const LEFT_OUT_REASON: &str = "left out";
/// Note for a captured document whose worktree copy changed after delivery.
pub const CHANGED_SINCE_DELIVERY_NOTE: &str =
    "changed in the worktree since delivery; carried the delivered bytes";

/// Skip reasons that record the settling head's own decision. The head chose
/// to drop these files, so they never hold the worktree back from reclaim.
pub fn is_settle_choice_reason(reason: &str) -> bool {
    reason == DELETED_BEFORE_SETTLE_REASON || reason == LEFT_OUT_REASON
}

fn normalized_left_out(entry: &str) -> &str {
    entry.trim_start_matches("./").trim_end_matches('/')
}

/// Whether a settle `left_out` entry names internal documents (a file, or a
/// directory at or under a carried root) rather than a committed delivery path.
pub fn is_internal_doc_left_out(entry: &str) -> bool {
    let entry = normalized_left_out(entry);
    !entry.is_empty() && is_carried_path(entry)
}

fn left_out_covers(entry: &str, path: &str) -> bool {
    let entry = normalized_left_out(entry);
    !entry.is_empty() && Path::new(path).starts_with(entry)
}

/// Apply the settling head's decisions to a frozen delivery capture.
///
/// Settlement carries the bytes captured at delivery: `work show` displays
/// those bytes, so they are what the head reviewed, and a later edit in the
/// worker checkout must not replace captured bytes. Files omitted for size caps
/// are recovered separately by `PreparedDocs::prepare_worktree_fallback`. The capture
/// also keeps working after the worker checkout has been reclaimed. Two head
/// decisions still apply on top of it:
/// - a captured file named (or inside a directory named) in `left_out` is not
///   carried;
/// - while the worker checkout still exists (`worktree` is `Some` and the
///   directory still has its `.git` entry), a captured file that is gone from
///   it is not carried. A file that is still there but differs from the
///   capture still carries the captured bytes; its path is returned so the
///   settle reply can say so.
///
/// Returns the adjusted capture JSON and the paths that changed since
/// delivery. An unparsable capture is returned unchanged so preparation
/// refuses it with the usual message.
pub fn apply_settle_choices(
    snapshot: &str,
    worktree: Option<&str>,
    left_out: &[String],
) -> (String, Vec<String>) {
    let Ok(mut docs) = parse(snapshot) else {
        return (snapshot.to_string(), Vec::new());
    };
    let live_root = worktree
        .and_then(|path| open_root(Path::new(path)).ok())
        .filter(|root| has_git_entry(root).unwrap_or(false));
    let mut adjusted = false;
    let mut changed = Vec::new();
    for doc in &mut docs {
        // Only size-cap omissions can be recovered from the worker checkout.
        let size_capped = matches!(doc.skip_reason(), Some(FILE_CAP_REASON | TOTAL_CAP_REASON));
        if doc.uncarried || (doc.skipped.is_some() && !size_capped) || !is_carried_path(&doc.path) {
            continue;
        }
        if left_out
            .iter()
            .any(|entry| left_out_covers(entry, &doc.path))
        {
            doc.content_base64 = None;
            doc.refusal = None;
            doc.skipped = Some(LEFT_OUT_REASON.into());
            adjusted = true;
            continue;
        }
        if size_capped {
            continue;
        }
        let Some(root) = live_root.as_ref() else {
            continue;
        };
        if doc.refusal.is_some() || validate_path(&doc.path).is_err() {
            continue;
        }
        let Ok(delivered) = content(doc) else {
            continue;
        };
        match existing(root, &doc.path) {
            Ok(None) => {
                doc.content_base64 = None;
                doc.skipped = Some(DELETED_BEFORE_SETTLE_REASON.into());
                adjusted = true;
            }
            Ok(Some(current)) if current.bytes == delivered => {}
            // Different bytes, or now a link, special file or oversized file.
            Ok(Some(_)) | Err(_) => changed.push(doc.path.clone()),
        }
    }
    if !adjusted {
        return (snapshot.to_string(), changed);
    }
    match serde_json::to_string(&docs) {
        Ok(json) => (json, changed),
        Err(_) => (snapshot.to_string(), changed),
    }
}

pub fn settlement_blocking_reason(doc: &InternalDoc) -> Option<String> {
    if doc.main_checkout_sha256.is_some() {
        return None;
    }
    if doc.uncarried {
        let path = Path::new(&doc.path);
        return (!path.starts_with(".cortexkit")
            || is_carried_path(&doc.path)
            || path == Path::new(".cortexkit")
            || path
                .components()
                .any(|component| !matches!(component, Component::Normal(_))))
        .then(|| format!("invalid ignored file path: {}", doc.path));
    }

    // A carried root that is itself a Git repository is recorded under the root's own path,
    // which is not a valid document path; the entry writes nothing, so it never blocks.
    if doc.content_base64.is_none()
        && clean_carried_path(&doc.path)
        && doc
            .skip_reason()
            .is_some_and(|reason| reason.starts_with(NESTED_GIT_PREFIX))
    {
        return None;
    }
    if let Err(reason) = validate_path(&doc.path) {
        return Some(reason);
    }
    if doc.content_base64.is_none() && doc.skip_reason().is_some() {
        return None;
    }
    if doc.content_base64.is_some()
        && doc.refusal.is_none()
        && (doc.skipped.is_some() || doc.size > FILE_CAP as u64)
    {
        return None;
    }
    content(doc).err()
}

fn validate_path(path: &str) -> Result<(), String> {
    let path = Path::new(path);
    if !is_carried_path(path.to_str().unwrap_or(""))
        || CARRIED_ROOTS.iter().any(|root| path == Path::new(root))
        || path
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
    {
        return Err(format!(
            "invalid internal document path: {}",
            path.display()
        ));
    }
    Ok(())
}

fn content(doc: &InternalDoc) -> Result<Vec<u8>, String> {
    validate_path(&doc.path)?;
    if let Some(refusal) = &doc.refusal {
        return Err(format!("{}: {refusal}", doc.path));
    }
    let bytes = STANDARD
        .decode(
            doc.content_base64
                .as_deref()
                .ok_or_else(|| format!("{}: missing captured bytes", doc.path))?,
        )
        .map_err(|e| e.to_string())?;
    if bytes.len() as u64 != doc.size || bytes.len() > FILE_CAP {
        return Err(format!("{}: invalid captured size", doc.path));
    }
    Ok(bytes)
}

/// All documents in a settlement are preflighted together before any is copied.
pub struct PreparedDocs {
    root: File,
    files: BTreeMap<String, CapturedFile>,
    destinations: BTreeMap<String, std::path::PathBuf>,
    pending: Option<PendingPublication>,
    /// Filename-safe form of the work item id, used only to suffix colliding
    /// destination names. It is not an id the work tool resolves.
    work_item_id: String,
    /// The work item id exactly as the store knows it. Notes that tell the reader
    /// to run `work show id=...` must print this form, or the hint names an id
    /// that no action accepts.
    display_item_id: String,
    launch_hashes: Option<BTreeMap<String, String>>,
    pub skipped: Vec<SkippedDoc>,
    /// Carried paths whose worker-checkout copy differs from the capture.
    changed_since_delivery: Vec<String>,
    /// Files the capture left to the main checkout's own copy.
    references: References,
}

#[derive(PartialEq, Eq)]
struct CapturedFile {
    bytes: Vec<u8>,
    executable: bool,
    size_cap: usize,
}

/// Unpublished fallback bytes. Dropping this guard only removes private temporary
/// files, never a destination another settlement may already have accepted.
pub struct StagedDocs {
    files: BTreeMap<String, StagedFile>,
}

struct StagedFile {
    directory: File,
    temporary: Option<OsString>,
    own: OwnFile,
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        if let Some(name) = &self.temporary {
            unlink_at(&self.directory, name);
        }
    }
}

/// Files a settlement has put in place but not yet recorded as accepted. Until `commit`,
/// dropping this takes them back, except where somebody saved a newer version meanwhile.
pub struct CopiedDocs {
    published: Vec<PublishedDoc>,
    #[cfg(unix)]
    backup_root: Option<File>,
    /// Ends the names of versions that rollback has to keep beside their path.
    kept_id: String,
    updated: Vec<String>,
    kept_both: Vec<(String, String)>,
    /// Files the main checkout had at delivery and has lost since.
    recovered: Vec<String>,
    no_launch_record: bool,
}

impl CopiedDocs {
    pub fn settlement_notes(&self, notes: Option<String>) -> Option<String> {
        if self.kept_both.is_empty() && self.updated.is_empty() && self.recovered.is_empty() {
            return notes;
        }
        let mut evidence = self
            .updated
            .iter()
            .map(|path| format!("updated: {path}"))
            .collect::<Vec<_>>();
        evidence.extend(self.recovered.iter().map(|path| {
            format!("copied from the worktree, because the main checkout no longer has it: {path}")
        }));
        if self.no_launch_record && !self.kept_both.is_empty() {
            evidence.push("Carry baseline: no launch record; legacy keep-both behavior.".into());
        }
        evidence.extend(self.kept_both.iter().map(|(existing, incoming)| {
            format!("kept both: {existing} unchanged; incoming written to {incoming}")
        }));
        cap_display_rows(&mut evidence);
        let evidence = evidence.join("\n");
        Some(match notes {
            Some(notes) => format!("{notes}\n{evidence}"),
            None => evidence,
        })
    }

    /// Take over another batch of the same settlement.
    fn append(&mut self, mut more: Self) {
        #[cfg(unix)]
        if self.backup_root.is_none() {
            self.backup_root = more.backup_root.take();
        }
        self.published.append(&mut more.published);
        self.updated.append(&mut more.updated);
        self.kept_both.append(&mut more.kept_both);
        self.recovered.append(&mut more.recovered);
    }

    pub fn commit(mut self) -> Vec<String> {
        self.published
            .drain(..)
            .filter_map(|doc| {
                doc.commit(
                    #[cfg(unix)]
                    self.backup_root.as_ref(),
                )
            })
            .collect()
    }

    /// Take the files back now. Returns one sentence for each path where a newer save or
    /// the earlier version had to stay under another name, for the refusal to repeat.
    pub fn roll_back(mut self) -> Vec<String> {
        self.take_back()
    }

    fn take_back(&mut self) -> Vec<String> {
        let id = &self.kept_id;
        self.published
            .drain(..)
            .rev()
            .filter_map(|doc| doc.take_back(id))
            .collect()
    }
}

impl Drop for CopiedDocs {
    fn drop(&mut self) {
        for kept in self.take_back() {
            eprintln!("[prefrontal] WARN: {kept}");
        }
    }
}

pub fn notes_with_retained_saves(notes: Option<String>, paths: Vec<String>) -> Option<String> {
    if paths.is_empty() {
        return notes;
    }
    let mut lines = paths
        .into_iter()
        .map(|path| format!("Another program was still writing one of these files while it was replaced. What it wrote is kept in {path}."))
        .collect::<Vec<_>>();
    cap_display_rows(&mut lines);
    let saves = lines.join("\n");
    Some(match notes {
        Some(notes) => format!("{notes}\n{saves}"),
        None => saves,
    })
}

/// Disposal preserves each safe document independently; a carry failure cannot veto deletion.
pub struct DisposalDocs {
    copied: CopiedDocs,
    carried_count: usize,
    carried_bytes: u64,
    skipped: Vec<SkippedDoc>,
    capture_warning: Option<String>,
    display_item_id: String,
    /// Dropped last, after `copied` has taken its files back.
    _publishing: Option<PublicationGuard>,
}

impl DisposalDocs {
    /// `worktree` is the checkout about to be deleted. A file a snapshot left to the main
    /// checkout is copied from there if the main checkout has lost it since.
    pub fn carry(
        root: Result<String, String>,
        worktree: &str,
        work_item_id: &str,
        snapshots: &[String],
        skipped: Vec<SkippedDoc>,
        launch_hashes: Option<BTreeMap<String, String>>,
    ) -> Self {
        let mut result = Self {
            copied: CopiedDocs {
                published: Vec::new(),
                #[cfg(unix)]
                backup_root: None,
                kept_id: short_item_id(work_item_id),
                updated: Vec::new(),
                kept_both: Vec::new(),
                recovered: Vec::new(),
                no_launch_record: launch_hashes.is_none(),
            },
            carried_count: 0,
            carried_bytes: 0,
            skipped,
            capture_warning: None,
            display_item_id: work_item_id.to_string(),
            _publishing: root
                .as_ref()
                .ok()
                .and_then(|root| open_root(Path::new(root)).ok())
                .and_then(|root| PublicationGuard::claim(&root).ok()),
        };
        let mut carried = BTreeMap::<String, Vec<CapturedFile>>::new();
        for snapshot in snapshots {
            let docs = match parse(snapshot) {
                Ok(docs) => docs,
                Err(reason) => {
                    result.skipped.push(SkippedDoc {
                        path: ".cortexkit/".into(),
                        size: 0,
                        reason,
                    });
                    continue;
                }
            };
            let prepared = match &root {
                Ok(root) => PreparedDocs::prepare_with_policy(
                    root,
                    work_item_id,
                    &[snapshot.clone()],
                    true,
                    launch_hashes.clone(),
                )
                .map_err(|error| {
                    format!(
                        "{}: {}",
                        error.code,
                        error.detail.unwrap_or_else(|| error.paths.join(", "))
                    )
                }),
                Err(error) => Err(error.clone()),
            };
            let mut prepared = match prepared {
                Ok(prepared) => prepared,
                Err(reason) => {
                    result
                        .skipped
                        .extend(docs.into_iter().map(|doc| SkippedDoc {
                            path: doc.path,
                            size: doc.size,
                            reason: reason.clone(),
                        }));
                    continue;
                }
            };
            result.skipped.append(&mut prepared.skipped);
            // `parse` above accepted the same snapshot.
            let references = References::new(snapshot, Some(worktree)).unwrap_or_default();
            let (lost, gone) = references.lost_by(&prepared.root);
            result
                .skipped
                .extend(gone.into_iter().map(|doc| SkippedDoc {
                    path: doc.path.clone(),
                    size: doc.size,
                    reason: LOST_REASON.into(),
                }));
            let recovered = lost.keys().cloned().collect::<HashSet<_>>();
            for (path, file) in std::mem::take(&mut prepared.files).into_iter().chain(lost) {
                if carried
                    .get(&path)
                    .is_some_and(|versions| versions.contains(&file))
                {
                    continue;
                }
                let size = file.bytes.len() as u64;
                let files = BTreeMap::from([(path.clone(), file)]);
                // Keep successful copies even if another file fails, but retain rollback until
                // the task's terminal close succeeds. Strict settlement still copies atomically.
                match prepared.copy_files(&files) {
                    Ok(copied) => {
                        result.copied.append(copied);
                        if recovered.contains(&path) {
                            result.copied.recovered.push(path.clone());
                        }
                        result.carried_count += 1;
                        result.carried_bytes += size;
                        carried.entry(path).or_default().extend(files.into_values());
                    }
                    Err(error) => result.skipped.push(SkippedDoc {
                        path,
                        size,
                        reason: format!(
                            "{}: {}",
                            error.code,
                            error.detail.unwrap_or_else(|| error.paths.join(", "))
                        ),
                    }),
                }
            }
        }
        result
            .skipped
            .sort_by(|left, right| (&left.path, &left.reason).cmp(&(&right.path, &right.reason)));
        result.skipped.dedup();
        result
    }

    pub fn settlement_display_rollup(&self, item_id: &str) -> serde_json::Value {
        let skipped = self
            .skipped
            .iter()
            .map(|doc| (doc.path.as_str(), doc.size, doc.reason.as_str()))
            .collect::<Vec<_>>();
        serde_json::json!({
            "itemId": item_id,
            "carriedCount": self.carried_count,
            "carriedBytes": self.carried_bytes,
            "skipped": crate::delivery_review::settlement_file_rollup(&skipped),
        })
    }

    pub fn has_documents(&self) -> bool {
        self.carried_count > 0 || !self.skipped.is_empty()
    }

    pub fn settlement_notes(&self, mut notes: Option<String>) -> Option<String> {
        if let Some(warning) = &self.capture_warning {
            let line = format!("Warning: {warning}.");
            notes = Some(match notes {
                Some(notes) => format!("{notes}\n{line}"),
                None => line,
            });
        }
        for doc in self
            .skipped
            .iter()
            .filter(|doc| doc.reason != "scratch")
            .take(DISPLAY_ROW_CAP)
        {
            let line = format!("Not carried: {} ({}).", doc.path, reason_label(&doc.reason));
            notes = Some(match notes {
                Some(notes) => format!("{notes}\n{line}"),
                None => line,
            });
        }
        let omitted = self
            .skipped
            .iter()
            .filter(|doc| doc.reason != "scratch")
            .count()
            .saturating_sub(DISPLAY_ROW_CAP);
        if omitted > 0 {
            let line = format!("… and {omitted} more");
            notes = Some(notes.map_or_else(|| line.clone(), |notes| format!("{notes}\n{line}")));
        }
        if !self.skipped.is_empty() {
            notes = Some(
                crate::delivery_review::render_settlement_internal_docs_notes(
                    notes.as_deref().unwrap_or_default(),
                    &self.settlement_display_rollup(&self.display_item_id),
                ),
            );
        }
        self.copied.settlement_notes(notes)
    }

    pub fn commit(self) -> Vec<String> {
        self.copied.commit()
    }

    pub fn set_capture_warning(&mut self, warning: Option<String>) {
        self.capture_warning = warning;
    }
}

#[derive(Debug)]
pub struct DocRefusal {
    pub code: &'static str,
    pub paths: Vec<String>,
    detail: Option<String>,
}

impl DocRefusal {
    /// Add what rollback had to leave under another name.
    fn with_kept_versions(mut self, kept: Vec<String>) -> Self {
        if kept.is_empty() {
            return self;
        }
        // This refusal's message lists `paths` and ignores `detail`.
        if self.code == "internal_doc_worktree_refused" {
            self.paths.extend(kept);
        } else {
            let facts = self.detail.take().into_iter().chain(kept);
            self.detail = Some(facts.collect::<Vec<_>>().join("; "));
        }
        self
    }

    fn launch_message(&self) -> String {
        let facts = self.detail.clone().unwrap_or_else(|| self.paths.join("; "));
        format!("internal_doc_input_refused: {facts}. The continued worker's internal documents couldn't be carried into the new checkout, so nothing was launched.")
    }

    pub fn message(&self, root: &str) -> String {
        if self.code == "internal_doc_worktree_refused" {
            return format!(
                "Settle refused; nothing was changed and the worktree is kept. These internal docs were too large to store at delivery and can't be copied from the worktree now: {}. Copy them out yourself and retry, or name them in left_out to settle without them (they are then deleted with the worktree).",
                self.paths.join("; "),
            );
        }
        if self.code == "internal_doc_reference_lost" {
            return format!(
                "Settle refused, and the worktree is kept. At delivery the main checkout already had these files with the same contents, so no copy was stored. Now neither the main checkout nor the worktree has them: {}. Put them back in one of the two and settle again, or name them in left_out to settle without them.",
                self.paths.join("; "),
            );
        }
        let remedy = if self.code == "internal_doc_exists" {
            let paths: Vec<_> = self
                .paths
                .iter()
                .map(|path| {
                    if is_carried_path(path) {
                        Path::new(root).join(path).display().to_string()
                    } else {
                        root.to_string()
                    }
                })
                .collect();
            format!(
                "Make the destination at {} a safe regular file within the size cap, with writable safe parent directories, then retry settle.",
                paths.join(", ")
            )
        } else {
            "Obtain a new delivery with safe, readable regular-file internal docs before settling."
                .into()
        };
        let detail = self
            .detail
            .as_deref()
            .map(|detail| format!(": {detail}"))
            .unwrap_or_default();
        format!("{}: internal docs were not carried for {}{detail}. {remedy} The internal-doc capture is frozen; changing the worker checkout cannot repair it.", self.code, self.paths.join(", "))
    }
}

fn clean_carried_path(path: &str) -> bool {
    is_carried_path(path)
        && Path::new(path)
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
}

fn path_is_within(path: &str, directory: &str) -> bool {
    path == directory
        || path
            .strip_prefix(directory)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

fn path_within_any<'a>(path: &str, directories: &'a BTreeMap<String, u64>) -> Option<&'a str> {
    directories
        .keys()
        .filter(|directory| path_is_within(path, directory))
        .min_by_key(|directory| directory.len())
        .map(String::as_str)
}

/// Directories a frozen snapshot shows to be nested Git repositories: entries capture skipped
/// as nested repositories, plus the parent of any `.git` path stored by an older capture that
/// did not skip repositories. Only the outermost of nested matches is kept, with the bytes
/// recorded under it.
fn snapshot_nested_git_roots(docs: &[InternalDoc]) -> BTreeMap<String, u64> {
    let mut roots = std::collections::BTreeSet::new();
    for doc in docs {
        if doc.uncarried || !clean_carried_path(&doc.path) {
            continue;
        }
        if doc
            .skip_reason()
            .is_some_and(|reason| reason.starts_with(NESTED_GIT_PREFIX))
        {
            roots.insert(doc.path.clone());
        }
        let components = doc.path.split('/').collect::<Vec<_>>();
        if let Some(index) = components.iter().position(|component| *component == ".git") {
            roots.insert(components[..index].join("/"));
        }
    }
    let mut roots = roots.into_iter().collect::<Vec<_>>();
    roots.sort_by_key(|path| path.split('/').count());
    let mut minimal = Vec::<String>::new();
    for path in roots {
        if !minimal
            .iter()
            .any(|ancestor| path_is_within(&path, ancestor))
        {
            minimal.push(path);
        }
    }
    minimal
        .into_iter()
        .map(|root| {
            let size = docs
                .iter()
                .filter(|doc| path_is_within(&doc.path, &root))
                .map(|doc| doc.size)
                .fold(0_u64, u64::saturating_add);
            (root, size)
        })
        .collect()
}

/// One vendored or generated tree larger than the delivery cap must not crowd out reports in
/// other directories. Carry those other files first, then take files from oversized directories
/// smallest first. Measure deepest first, excluding deferred children from their parents' sizes.
fn oversized_directories<'a>(files: impl Iterator<Item = (&'a str, u64)>) -> BTreeMap<String, u64> {
    let mut direct_sizes = BTreeMap::<String, u64>::new();
    let mut directories = std::collections::BTreeSet::new();
    for (path, size) in files {
        let Some((mut directory, _)) = path.rsplit_once('/') else {
            continue;
        };
        let direct_size = direct_sizes.entry(directory.to_string()).or_default();
        *direct_size = direct_size.saturating_add(size);
        loop {
            directories.insert(directory.to_string());
            if CARRIED_ROOTS.contains(&directory) {
                break;
            }
            let Some((parent, _)) = directory.rsplit_once('/') else {
                break;
            };
            directory = parent;
        }
    }

    let mut ordered = directories.into_iter().collect::<Vec<_>>();
    ordered.sort_by_key(|path| std::cmp::Reverse(path.split('/').count()));
    let mut retained_sizes = BTreeMap::<String, u64>::new();
    let mut oversized = BTreeMap::<String, u64>::new();
    for directory in ordered {
        let mut size = direct_sizes.get(&directory).copied().unwrap_or_default();
        for (child, child_size) in &retained_sizes {
            if child.rsplit_once('/').map(|(parent, _)| parent) == Some(directory.as_str()) {
                size = size.saturating_add(*child_size);
            }
        }
        if !CARRIED_ROOTS.contains(&directory.as_str()) && size > TOTAL_CAP as u64 {
            oversized.insert(directory, size);
        } else {
            retained_sizes.insert(directory, size);
        }
    }
    oversized
}

fn oversized_snapshot_directories(
    docs: &[InternalDoc],
    nested_git_roots: &BTreeMap<String, u64>,
) -> BTreeMap<String, u64> {
    oversized_directories(docs.iter().filter_map(|doc| {
        // Count only bytes the settlement could carry: captured content within the file cap, or
        // entries an older capture left out only because the delivery total ran out.
        let carryable = match doc.content_base64 {
            Some(_) => {
                doc.refusal.is_none() && doc.skipped.is_none() && doc.size <= FILE_CAP as u64
            }
            None => doc.skip_reason() == Some(TOTAL_CAP_REASON),
        };
        if !carryable
            || doc.uncarried
            || !clean_carried_path(&doc.path)
            || is_regenerable_scratch_path(&doc.path)
            || path_within_any(&doc.path, nested_git_roots).is_some()
        {
            return None;
        }
        Some((doc.path.as_str(), doc.size))
    }))
}

/// The nested Git repository a carried `path` would land in at `root`, if any: the prefix
/// before a `.git` component, or the nearest directory between the carried root and the
/// file's parent that contains a `.git` entry. Missing directories mean no repository.
fn existing_nested_git_repository(root: &File, path: &str) -> std::io::Result<Option<String>> {
    existing_nested_git_repository_with(root, path, |directory, _| has_git_entry(directory))
}

fn existing_nested_git_repository_with(
    root: &File,
    path: &str,
    mut check_directory: impl FnMut(&File, &str) -> std::io::Result<bool>,
) -> std::io::Result<Option<String>> {
    if !clean_carried_path(path) {
        return Ok(None);
    }
    let carried_root = CARRIED_ROOTS
        .iter()
        .find(|candidate| Path::new(path).starts_with(candidate))
        .expect("a clean carried path has a carried root");
    let components = path.split('/').collect::<Vec<_>>();
    if let Some(index) = components.iter().position(|component| *component == ".git") {
        return Ok(Some(components[..index].join("/")));
    }
    let root_components = carried_root.split('/').collect::<Vec<_>>();
    let mut directory = root.try_clone()?;
    for component in &root_components {
        directory = match open_directory(&directory, OsStr::new(component)) {
            Ok(directory) => directory,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
    }
    let mut current = (*carried_root).to_string();
    if check_directory(&directory, &current)? {
        return Ok(Some(current));
    }
    let relative = path
        .strip_prefix(carried_root)
        .and_then(|suffix| suffix.strip_prefix('/'))
        .unwrap_or_default();
    let parent_components = relative
        .split('/')
        .take(relative.split('/').count().saturating_sub(1));
    for component in parent_components {
        directory = match open_directory(&directory, OsStr::new(component)) {
            Ok(directory) => directory,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        current.push('/');
        current.push_str(component);
        if check_directory(&directory, &current)? {
            return Ok(Some(current));
        }
    }
    Ok(None)
}

impl PreparedDocs {
    pub fn announce_publication(&mut self) {
        self.pending =
            PendingPublication::register(&self.root, std::mem::take(&mut self.destinations));
    }

    pub fn finish_publication(&mut self) {
        self.pending = None;
    }

    pub fn reclaim_holds(&self) -> Vec<SkippedDoc> {
        self.skipped
            .iter()
            .filter(|doc| skipped_doc_holds_checkout(&doc.path, &doc.reason))
            .cloned()
            .collect()
    }

    pub fn settlement_display_rollup(&self, item_id: &str) -> serde_json::Value {
        let skipped = self
            .skipped
            .iter()
            .map(|doc| (doc.path.as_str(), doc.size, doc.reason.as_str()))
            .collect::<Vec<_>>();
        serde_json::json!({
            "itemId": item_id,
            "carriedCount": self.files.len(),
            "carriedBytes": self.files.values().map(|file| file.bytes.len() as u64).sum::<u64>(),
            "skipped": crate::delivery_review::settlement_reply_file_rollup(&skipped),
        })
    }

    /// Record carried paths whose worker-checkout copy changed after delivery,
    /// as found by `apply_settle_choices`, so the settle notes name them.
    pub fn set_changed_since_delivery(&mut self, paths: Vec<String>) {
        self.changed_since_delivery = paths
            .into_iter()
            .filter(|path| self.files.contains_key(path))
            .collect();
    }

    /// Recover size-cap omissions while the delivered worker checkout is still held.
    /// Keep these bytes separate from the frozen capture's limits and copy them before
    /// settlement can change Git refs or release the checkout for reclaim.
    pub fn prepare_worktree_fallback(
        &mut self,
        worktree: Option<&str>,
        snapshot: &str,
    ) -> Result<(), DocRefusal> {
        let root = worktree
            .ok_or_else(|| "worker checkout is unavailable".to_string())
            .and_then(|path| open_root(Path::new(path)).map_err(|error| error.to_string()));
        let mut files = BTreeMap::new();
        let mut failures = Vec::new();
        let mut omitted = self
            .skipped
            .iter()
            .filter(|doc| settles_from_worktree(&doc.path, &doc.reason, doc.size))
            .map(|doc| (doc.path.clone(), doc.clone()))
            .collect::<BTreeMap<_, _>>();
        // Destination classification may have hidden a cap entry behind a nested
        // repository skip. Recover the original omissions so unsafe destinations
        // refuse instead of silently releasing the only remaining source copy.
        for doc in parse(snapshot).map_err(|error| DocRefusal {
            code: "internal_doc_capture_refused",
            paths: vec![error],
            detail: None,
        })? {
            if !doc.uncarried
                && doc
                    .skip_reason()
                    .is_some_and(|reason| settles_from_worktree(&doc.path, reason, doc.size))
            {
                omitted.insert(
                    doc.path.clone(),
                    SkippedDoc {
                        path: doc.path.clone(),
                        size: doc.size,
                        reason: doc.skip_reason().unwrap_or(FILE_CAP_REASON).to_string(),
                    },
                );
            }
        }
        for doc in omitted.values() {
            let loaded = (|| {
                validate_path(&doc.path).map_err(|reason| (doc.size, reason))?;
                let root = root.as_ref().map_err(|reason| (doc.size, reason.clone()))?;
                if let Some(directory) = existing_nested_git_repository(root, &doc.path)
                    .map_err(|error| (doc.size, error.to_string()))?
                {
                    return Err((doc.size, format!("{NESTED_GIT_PREFIX}: {directory}")));
                }
                let (directory, name) = parent(root, &doc.path, false)
                    .map_err(|error| (doc.size, error.to_string()))?;
                let mut file = inspect_child(&directory, &name)
                    .map_err(|error| (doc.size, error.to_string()))?;
                let metadata = file
                    .metadata()
                    .map_err(|error| (doc.size, error.to_string()))?;
                let size = metadata.len();
                if !metadata.is_file() {
                    return Err((size, "not a regular file".into()));
                }
                if size > SETTLE_FILE_CAP as u64 {
                    return Err((size, "file over 256 MiB".into()));
                }
                let mut bytes = Vec::new();
                (&mut file)
                    .take(SETTLE_FILE_CAP as u64 + 1)
                    .read_to_end(&mut bytes)
                    .map_err(|error| (size, error.to_string()))?;
                if bytes.len() > SETTLE_FILE_CAP {
                    return Err((bytes.len() as u64, "file over 256 MiB".into()));
                }
                Ok(CapturedFile {
                    bytes,
                    executable: is_script(&doc.path) && script_is_executable(&metadata),
                    size_cap: SETTLE_FILE_CAP,
                })
            })();
            match loaded {
                Ok(file) => {
                    files.insert(doc.path.clone(), file);
                }
                Err((size, reason)) => {
                    failures.push(format!("{} · {size} bytes · {reason}", doc.path))
                }
            }
        }
        // Merge the files recovered from the worktree into the documents stored at
        // delivery, so both sets are checked against each other's destinations.
        self.files.extend(files);
        for (path, file) in &self.files {
            if file.size_cap != SETTLE_FILE_CAP {
                continue;
            }
            let planned = existing_nested_git_repository(&self.root, path).and_then(|nested| {
                if let Some(directory) = nested {
                    return Err(std::io::Error::other(format!(
                        "{NESTED_GIT_PREFIX}: {directory}"
                    )));
                }
                plan_destination(
                    &self.root,
                    path,
                    file,
                    &self.work_item_id,
                    &self.files,
                    self.launch_hashes.as_ref(),
                )
            });
            match planned {
                Ok(destination) => {
                    self.destinations.insert(path.clone(), destination.into());
                }
                Err(error) => {
                    failures.push(format!("{path} · {} bytes · {error}", file.bytes.len()))
                }
            }
        }
        if !failures.is_empty() {
            return Err(DocRefusal {
                code: "internal_doc_worktree_refused",
                paths: failures,
                detail: None,
            });
        }
        self.skipped.retain(|doc| !omitted.contains_key(&doc.path));
        Ok(())
    }

    /// Whether `publish_worktree_fallback` has anything to publish.
    pub fn has_worktree_fallback(&self) -> bool {
        self.files
            .values()
            .any(|file| file.size_cap == SETTLE_FILE_CAP)
    }

    /// Claim the destination checkout. Take the claim once, before the first batch is
    /// published, and keep it until every batch is committed or rolled back.
    pub fn claim_destination(&self) -> Result<PublicationGuard, DocRefusal> {
        PublicationGuard::claim(&self.root).map_err(|error| DocRefusal {
            code: "internal_doc_exists",
            paths: self.files.keys().cloned().collect(),
            detail: Some(format!("unsafe checkout root: {error}")),
        })
    }

    pub fn stage_worktree_fallback(&self) -> Result<StagedDocs, DocRefusal> {
        let mut staged = StagedDocs {
            files: BTreeMap::new(),
        };
        let mut failures = Vec::new();
        for (path, file) in self
            .files
            .iter()
            .filter(|(_, file)| file.size_cap == SETTLE_FILE_CAP)
        {
            match stage_worktree_file(&self.root, path, file) {
                Ok(file) => {
                    staged.files.insert(path.clone(), file);
                }
                Err(error) => {
                    failures.push(format!("{path} · {} bytes · {error}", file.bytes.len()))
                }
            }
        }
        if !failures.is_empty() {
            return Err(DocRefusal {
                code: "internal_doc_worktree_refused",
                paths: failures,
                detail: None,
            });
        }
        Ok(staged)
    }

    pub fn publish_worktree_fallback(
        &self,
        mut staged: StagedDocs,
    ) -> Result<CopiedDocs, DocRefusal> {
        self.copy_selected_files(&self.files, Some(true), Some(&mut staged))
            .map_err(|refusal| {
                if refusal.code == "internal_doc_worktree_refused" {
                    return refusal;
                }
                let paths = refusal
                    .paths
                    .iter()
                    .map(|path| {
                        let size = self.files.get(path).map_or(0, |file| file.bytes.len());
                        format!(
                            "{path} · {size} bytes · {}",
                            refusal
                                .detail
                                .as_deref()
                                .unwrap_or("unsafe or unwritable destination")
                        )
                    })
                    .collect();
                DocRefusal {
                    code: "internal_doc_worktree_refused",
                    paths,
                    detail: None,
                }
            })
    }

    pub fn settlement_notes(&self, notes: Option<String>) -> Option<String> {
        let mut evidence = Vec::new();
        if !self.skipped.is_empty()
            || self
                .files
                .values()
                .any(|file| file.size_cap == SETTLE_FILE_CAP)
        {
            let rollup = self.settlement_display_rollup(&self.display_item_id);
            evidence
                .push(crate::delivery_review::render_settlement_internal_docs_notes("", &rollup));
        }
        let carried_from_worktree = self
            .files
            .iter()
            .filter(|(_, file)| file.size_cap == SETTLE_FILE_CAP)
            .collect::<Vec<_>>();
        if carried_from_worktree.len() > 3 {
            let total = carried_from_worktree
                .iter()
                .map(|(_, file)| file.bytes.len() as u128)
                .sum::<u128>();
            evidence.push(format!(
                "{} internal docs ({}) were too large to store at delivery and were copied from the worktree instead.",
                carried_from_worktree.len(),
                crate::delivery_review::internal_doc_size(total)
            ));
        } else {
            evidence.extend(carried_from_worktree.iter().map(|(path, file)| {
                format!(
                    "{path} · {} bytes · carried from the worktree (too large to store at delivery)",
                    file.bytes.len()
                )
            }));
        }
        evidence.extend(
            self.changed_since_delivery
                .iter()
                .map(|path| format!("{path}: {CHANGED_SINCE_DELIVERY_NOTE}")),
        );
        cap_display_rows(&mut evidence);
        if evidence.is_empty() {
            return notes;
        }
        let evidence = evidence.join("\n");
        Some(match notes {
            Some(notes) => format!("{notes}\n{evidence}"),
            None => evidence,
        })
    }

    #[cfg(test)]
    pub fn prepare(
        root: &str,
        work_item_id: &str,
        snapshots: &[String],
    ) -> Result<Self, DocRefusal> {
        Self::prepare_with_launch_hashes(root, work_item_id, snapshots, None)
    }

    pub fn prepare_with_launch_hashes(
        root: &str,
        work_item_id: &str,
        snapshots: &[String],
        launch_hashes: Option<BTreeMap<String, String>>,
    ) -> Result<Self, DocRefusal> {
        Self::prepare_with_policy(root, work_item_id, snapshots, false, launch_hashes)
    }

    fn prepare_with_policy(
        root: &str,
        work_item_id: &str,
        snapshots: &[String],
        best_effort: bool,
        launch_hashes: Option<BTreeMap<String, String>>,
    ) -> Result<Self, DocRefusal> {
        let root = open_root(Path::new(root)).map_err(|e| DocRefusal {
            code: "internal_doc_exists",
            paths: vec![root.into()],
            detail: Some(format!("unsafe checkout root {root}: {e}")),
        })?;
        let mut files = BTreeMap::<String, CapturedFile>::new();
        let mut refused = Vec::new();
        let mut conflicts = Vec::new();
        let mut skipped = Vec::new();
        for snapshot in snapshots {
            let mut total = 0;
            let docs = parse(snapshot).map_err(|e| DocRefusal {
                code: "internal_doc_capture_refused",
                paths: vec![e],
                detail: None,
            })?;
            let nested_git_roots = snapshot_nested_git_roots(&docs);
            let oversized_directories = oversized_snapshot_directories(&docs, &nested_git_roots);
            for (directory, size) in &nested_git_roots {
                skipped.push(SkippedDoc {
                    path: directory.clone(),
                    size: *size,
                    reason: format!("{NESTED_GIT_PREFIX}: {directory}"),
                });
            }
            let mut existing_nested_git_roots = BTreeMap::<String, u64>::new();
            let mut candidates = Vec::new();
            for doc in docs {
                if path_within_any(&doc.path, &nested_git_roots).is_some() {
                    continue;
                }
                if clean_carried_path(&doc.path) {
                    match existing_nested_git_repository(&root, &doc.path) {
                        Ok(Some(directory)) => {
                            let size = existing_nested_git_roots.entry(directory).or_default();
                            *size = size.saturating_add(doc.size);
                            continue;
                        }
                        // A destination directory that cannot be opened safely (a symlink, a
                        // non-directory) is refused below by destination planning with the
                        // usual remedy, so it is not reported twice here.
                        Ok(None) | Err(_) => {}
                    }
                }
                if let Some(reason) = settlement_blocking_reason(&doc) {
                    if best_effort {
                        skipped.push(SkippedDoc {
                            path: doc.path,
                            size: doc.size,
                            reason,
                        });
                    } else {
                        refused.push(format!("{reason} ({} bytes)", doc.size));
                    }
                    continue;
                }
                if doc.uncarried {
                    skipped.push(SkippedDoc {
                        path: doc.path.clone(),
                        size: doc.size,
                        reason: doc
                            .skip_reason()
                            .unwrap_or("ignored file outside carried roots")
                            .into(),
                    });
                    continue;
                }
                if is_regenerable_scratch_path(&doc.path)
                    && !doc.skip_reason().is_some_and(is_non_regular_skip_reason)
                {
                    skipped.push(SkippedDoc {
                        path: doc.path.clone(),
                        size: doc.size,
                        reason: "scratch".into(),
                    });
                    continue;
                }
                if doc.content_base64.is_none() {
                    if let Some(reason) = doc.skip_reason() {
                        // Skipped entries write no bytes, and naming them lets the head review what was omitted.
                        skipped.push(SkippedDoc {
                            path: doc.path.clone(),
                            size: doc.size,
                            reason: reason.into(),
                        });
                        continue;
                    }
                } else if doc.refusal.is_none() {
                    if let Some(reason) = doc
                        .skipped
                        .as_deref()
                        .or_else(|| (doc.size > FILE_CAP as u64).then_some(FILE_CAP_REASON))
                    {
                        skipped.push(SkippedDoc {
                            path: doc.path.clone(),
                            size: doc.size,
                            reason: reason.into(),
                        });
                        continue;
                    }
                }
                candidates.push(doc);
            }
            for (directory, size) in existing_nested_git_roots {
                skipped.push(SkippedDoc {
                    path: directory.clone(),
                    size,
                    reason: format!("{NESTED_GIT_PREFIX}: {directory}"),
                });
            }
            candidates.sort_by(|left, right| {
                carry_priority_order(
                    &left.path,
                    left.size,
                    &right.path,
                    right.size,
                    &oversized_directories,
                )
            });
            for doc in candidates {
                match content(&doc) {
                    Ok(bytes) => {
                        if total + bytes.len() > TOTAL_CAP {
                            skipped.push(SkippedDoc {
                                path: doc.path,
                                size: doc.size,
                                reason: TOTAL_CAP_REASON.into(),
                            });
                            continue;
                        }
                        total += bytes.len();
                        let file = CapturedFile {
                            bytes,
                            executable: is_script(&doc.path) && doc.executable,
                            size_cap: FILE_CAP,
                        };
                        if files
                            .get(&doc.path)
                            .is_some_and(|existing| existing != &file)
                        {
                            if best_effort {
                                skipped.push(SkippedDoc {
                                    path: doc.path,
                                    size: doc.size,
                                    reason: "conflicting captured content".into(),
                                });
                                continue;
                            }
                            conflicts.push((
                                doc.path.clone(),
                                format!(
                                    "differing captured content at {} ({} and {} bytes)",
                                    doc.path,
                                    files[&doc.path].bytes.len(),
                                    file.bytes.len()
                                ),
                            ));
                        }
                        files.insert(doc.path, file);
                    }
                    Err(reason) if best_effort => skipped.push(SkippedDoc {
                        path: doc.path,
                        size: doc.size,
                        reason,
                    }),
                    Err(reason) => refused.push(reason),
                }
            }
        }
        if !refused.is_empty() {
            return Err(DocRefusal {
                code: "internal_doc_capture_refused",
                paths: refused,
                detail: None,
            });
        }
        if !conflicts.is_empty() {
            let (mut paths, problems): (Vec<_>, Vec<_>) = conflicts.into_iter().unzip();
            paths.sort();
            paths.dedup();
            return Err(DocRefusal {
                code: "internal_doc_exists",
                paths,
                detail: Some(problems.join("; ")),
            });
        }
        let display_item_id = work_item_id.to_string();
        let work_item_id = safe_work_item_id(work_item_id);
        let mut destinations = BTreeMap::new();
        let mut collision_conflicts = Vec::new();
        for (path, captured) in &files {
            let planned = plan_destination(
                &root,
                path,
                captured,
                &work_item_id,
                &files,
                launch_hashes.as_ref(),
            );
            match planned {
                Ok(destination) => {
                    destinations.insert(path.clone(), destination.into());
                }
                Err(error) => {
                    if best_effort {
                        skipped.push(SkippedDoc {
                            path: path.clone(),
                            size: captured.bytes.len() as u64,
                            reason: format!("unsafe or unwritable destination: {error}"),
                        });
                    }
                    collision_conflicts
                        .push((path.clone(), destination_problem(path, captured, &error)));
                }
            }
        }
        if best_effort {
            for (path, _) in collision_conflicts {
                files.remove(&path);
            }
        } else if !collision_conflicts.is_empty() {
            let (paths, problems): (Vec<_>, Vec<_>) = collision_conflicts.into_iter().unzip();
            return Err(DocRefusal {
                code: "internal_doc_exists",
                paths,
                detail: Some(problems.join("; ")),
            });
        }
        Ok(Self {
            root,
            files,
            destinations,
            pending: None,
            work_item_id,
            display_item_id,
            launch_hashes,
            skipped,
            changed_since_delivery: Vec::new(),
            references: References::default(),
        })
    }

    fn copy_files(&self, files: &BTreeMap<String, CapturedFile>) -> Result<CopiedDocs, DocRefusal> {
        self.copy_selected_files(files, None, None)
    }

    fn copy_selected_files(
        &self,
        files: &BTreeMap<String, CapturedFile>,
        worktree_only: Option<bool>,
        mut staged: Option<&mut StagedDocs>,
    ) -> Result<CopiedDocs, DocRefusal> {
        let selected = |file: &&CapturedFile| {
            worktree_only.is_none_or(|worktree| worktree == (file.size_cap == SETTLE_FILE_CAP))
        };
        // Git delivery acceptance can take time between preparation and copying. Recompute
        // destinations against self.launch_hashes so primary-checkout edits made after
        // PreparedDocs::prepare_with_policy are preserved.
        // Second guard against writing Git metadata: refuse before any write if a carried path
        // names a `.git` component or a nested repository appeared at the destination since
        // preflight. Collision suffixes keep the same parent directory, so checking each source
        // also covers every destination it may be renamed to.
        // Sibling files share their ancestor listings, but each path is still opened without
        // following symlinks.
        let mut checked = HashSet::new();
        let mut check_once = |directory: &File, path: &str| {
            if checked.contains(path) {
                return Ok(false);
            }
            let nested = has_git_entry(directory)?;
            if !nested {
                checked.insert(path.to_owned());
            }
            Ok(nested)
        };
        for (source, file) in files.iter().filter(|(_, file)| selected(file)) {
            match existing_nested_git_repository_with(&self.root, source, &mut check_once) {
                Ok(Some(directory)) => {
                    return Err(DocRefusal {
                        code: "internal_doc_exists",
                        paths: vec![source.clone()],
                        detail: Some(format!(
                            "{NESTED_GIT_PREFIX}: {directory}; {source} ({} bytes)",
                            file.bytes.len()
                        )),
                    });
                }
                Ok(None) => {}
                Err(error) => {
                    return Err(DocRefusal {
                        code: "internal_doc_exists",
                        paths: vec![source.clone()],
                        detail: Some(destination_problem(source, file, &error)),
                    });
                }
            }
        }
        let destinations = plan_destinations(
            &self.root,
            files,
            &self.work_item_id,
            self.launch_hashes.as_ref(),
            worktree_only,
        )
        .map_err(|errors| {
            if worktree_only == Some(true) {
                DocRefusal {
                    code: "internal_doc_worktree_refused",
                    paths: errors
                        .into_iter()
                        .map(|(path, error)| {
                            format!("{path} · {} bytes · {error}", files[&path].bytes.len())
                        })
                        .collect(),
                    detail: None,
                }
            } else {
                let (path, error) = errors.into_iter().next().unwrap();
                DocRefusal {
                    code: "internal_doc_exists",
                    detail: Some(destination_problem(&path, &files[&path], &error)),
                    paths: vec![path],
                }
            }
        })?;
        if let Some(pending) = &self.pending {
            for (source, destination) in &destinations {
                pending.set_destination(source, destination);
            }
        }
        let mut copied = CopiedDocs {
            published: Vec::new(),
            #[cfg(unix)]
            backup_root: self.root.try_clone().ok(),
            kept_id: short_item_id(&self.work_item_id),
            updated: Vec::new(),
            kept_both: Vec::new(),
            recovered: Vec::new(),
            no_launch_record: self.launch_hashes.is_none(),
        };
        let mut failures = Vec::new();
        for (source, bytes) in files.iter().filter(|(_, file)| selected(file)) {
            let result = (|| {
                let mut destination = destinations[source].clone();
                let mut unchanged_plans = 0;
                let mut beside = false;
                loop {
                    if let Some(pending) = &self.pending {
                        pending.set_destination(source, &destination);
                    }
                    let launch_hash = (destination == *source)
                        .then(|| {
                            self.launch_hashes
                                .as_ref()
                                .and_then(|hashes| hashes.get(source))
                        })
                        .flatten();
                    let result = if let Some(staged) = staged.as_deref_mut() {
                        publish_worktree_file(
                            &self.root,
                            &destination,
                            bytes,
                            launch_hash.map(String::as_str),
                            staged.files.get_mut(source).expect("fallback was staged"),
                            &mut copied,
                        )
                    } else {
                        copy_one(
                            &self.root,
                            &destination,
                            bytes,
                            launch_hash.map(String::as_str),
                            &mut copied,
                        )
                    };
                    match result {
                        Ok(()) => break,
                        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                            let refused = |error: std::io::Error| DocRefusal {
                                code: "internal_doc_exists",
                                paths: vec![source.clone()],
                                detail: Some(destination_problem(source, bytes, &error)),
                            };
                            let plan_beside = || {
                                plan_beside(&self.root, source, bytes, &self.work_item_id, files)
                            };
                            let mut planned = if beside {
                                plan_beside()
                            } else {
                                plan_destination(
                                    &self.root,
                                    source,
                                    bytes,
                                    &self.work_item_id,
                                    files,
                                    self.launch_hashes.as_ref(),
                                )
                            }
                            .map_err(refused)?;
                            // Other settlements wait for this checkout meanwhile, so never retry forever.
                            if planned == destination {
                                unchanged_plans += 1;
                                if unchanged_plans <= UNCHANGED_PLAN_RETRIES {
                                    std::thread::sleep(UNCHANGED_PLAN_WAIT);
                                } else if beside {
                                    return Err(refused(error));
                                } else {
                                    beside = true;
                                    unchanged_plans = 0;
                                    planned = plan_beside().map_err(refused)?;
                                }
                            }
                            destination = planned;
                        }
                        Err(error) => {
                            return Err(DocRefusal {
                                code: "internal_doc_exists",
                                paths: vec![source.clone()],
                                detail: Some(destination_problem(source, bytes, &error)),
                            });
                        }
                    }
                }
                Ok(destination)
            })();
            match result {
                Ok(destination) if destination != *source => {
                    copied.kept_both.push((source.clone(), destination))
                }
                Ok(_) => {}
                Err(refusal) if worktree_only == Some(true) => failures.push(format!(
                    "{source} · {} bytes · {}",
                    bytes.bytes.len(),
                    refusal
                        .detail
                        .as_deref()
                        .unwrap_or("unsafe or unwritable destination")
                )),
                Err(refusal) => return Err(refusal.with_kept_versions(copied.roll_back())),
            }
        }
        if !failures.is_empty() {
            return Err(DocRefusal {
                code: "internal_doc_worktree_refused",
                paths: failures,
                detail: None,
            }
            .with_kept_versions(copied.roll_back()));
        }
        Ok(copied)
    }
}

fn parent(root: &File, path: &str, create: bool) -> std::io::Result<(File, OsString)> {
    let mut components = Path::new(path).components().peekable();
    let mut directory = root.try_clone()?;
    while let Some(component) = components.next() {
        let name = component.as_os_str();
        if components.peek().is_none() {
            return Ok((directory, name.to_owned()));
        }
        if create {
            create_directory(&directory, name)?;
        }
        directory = open_directory(&directory, name)?;
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        "empty document path",
    ))
}

fn existing(root: &File, path: &str) -> std::io::Result<Option<CapturedFile>> {
    existing_with_cap(root, path, FILE_CAP)
}

fn destination_problem(path: &str, file: &CapturedFile, error: &std::io::Error) -> String {
    format!(
        "{error} at {path} (carried file: {} bytes)",
        file.bytes.len()
    )
}

fn existing_with_cap(
    root: &File,
    path: &str,
    size_cap: usize,
) -> std::io::Result<Option<CapturedFile>> {
    let result = (|| {
        let (directory, name) = parent(root, path, false).map_err(|error| {
            std::io::Error::new(
                error.kind(),
                format!("unsafe or unreadable destination parent: {error}"),
            )
        })?;
        let mut file = inspect_child(&directory, &name).map_err(|error| {
            let rule = if refused_link(&error) {
                "destination is not a regular file (symbolic link)"
            } else {
                "cannot open destination as a regular file"
            };
            std::io::Error::new(error.kind(), format!("{rule}: {error}"))
        })?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(std::io::Error::other(format!(
                "destination is not a regular file ({} bytes)",
                metadata.len()
            )));
        }
        let too_large = |size| {
            std::io::Error::other(format!(
            "destination exceeds internal document size cap ({size} bytes, cap {size_cap} bytes)"
        ))
        };
        if metadata.len() > size_cap as u64 {
            return Err(too_large(metadata.len()));
        }
        let mut bytes = Vec::new();
        (&mut file)
            .take(size_cap as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > size_cap {
            return Err(too_large(metadata.len().max(bytes.len() as u64)));
        }
        Ok(Some(CapturedFile {
            bytes,
            executable: is_script(path) && script_is_executable(&metadata),
            size_cap,
        }))
    })();
    match result {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        other => other,
    }
}

fn plan_destination(
    root: &File,
    source: &str,
    captured: &CapturedFile,
    work_item_id: &str,
    sources: &BTreeMap<String, CapturedFile>,
    launch_hashes: Option<&BTreeMap<String, String>>,
) -> std::io::Result<String> {
    match existing_with_cap(root, source, captured.size_cap)? {
        None => return Ok(source.to_string()),
        Some(current) if &current == captured => return Ok(source.to_string()),
        Some(current)
            if launch_hashes
                .and_then(|hashes| hashes.get(source))
                .is_some_and(|record| {
                    is_launch_version(record, &current.bytes, current.executable)
                }) =>
        {
            return Ok(source.to_string())
        }
        Some(_) => {}
    }
    plan_beside(root, source, captured, work_item_id, sources)
}

/// Find a name beside `source` that is free or already holds the same file.
fn plan_beside(
    root: &File,
    source: &str,
    captured: &CapturedFile,
    work_item_id: &str,
    sources: &BTreeMap<String, CapturedFile>,
) -> std::io::Result<String> {
    let mut counter = 1usize;
    loop {
        let candidate = suffixed_path(source, work_item_id, counter);
        counter = counter
            .checked_add(1)
            .ok_or_else(|| std::io::Error::other("internal document suffix counter exhausted"))?;
        if sources.contains_key(&candidate) {
            continue;
        }
        match existing_with_cap(root, &candidate, captured.size_cap)? {
            None => return Ok(candidate),
            Some(current) if &current == captured => return Ok(candidate),
            Some(_) => {}
        }
    }
}

fn plan_destinations(
    root: &File,
    files: &BTreeMap<String, CapturedFile>,
    work_item_id: &str,
    launch_hashes: Option<&BTreeMap<String, String>>,
    worktree_only: Option<bool>,
) -> Result<BTreeMap<String, String>, Vec<(String, std::io::Error)>> {
    let mut destinations = BTreeMap::new();
    let mut errors = Vec::new();
    for (source, captured) in files.iter().filter(|(_, file)| {
        worktree_only.is_none_or(|worktree| worktree == (file.size_cap == SETTLE_FILE_CAP))
    }) {
        match plan_destination(root, source, captured, work_item_id, files, launch_hashes) {
            Ok(destination) => {
                destinations.insert(source.clone(), destination);
            }
            Err(error) => errors.push((source.clone(), error)),
        }
    }
    if errors.is_empty() {
        Ok(destinations)
    } else {
        Err(errors)
    }
}

fn safe_work_item_id(work_item_id: &str) -> String {
    let safe: String = work_item_id
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '-' | '_') {
                character
            } else {
                '_'
            }
        })
        .collect();
    if safe.is_empty() {
        "work".into()
    } else {
        safe
    }
}

/// Enough of the work item's id to tell whose settlement left a file behind.
fn short_item_id(work_item_id: &str) -> String {
    let id = safe_work_item_id(work_item_id);
    id[id.len().saturating_sub(8)..].to_string()
}

fn suffixed_path(path: &str, work_item_id: &str, counter: usize) -> String {
    let path = Path::new(path);
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    let counter = if counter == 1 {
        String::new()
    } else {
        format!(".{counter}")
    };
    let name = match path.extension().and_then(|extension| extension.to_str()) {
        Some(extension) => format!(
            "{}.{work_item_id}{counter}.{extension}",
            path.file_stem()
                .and_then(|stem| stem.to_str())
                .unwrap_or(name)
        ),
        None => format!("{name}.{work_item_id}{counter}"),
    };
    // Carried names are repository-relative Git paths, not native path strings.
    match path.to_str().and_then(|path| path.rsplit_once('/')) {
        Some((parent, _)) => format!("{parent}/{name}"),
        None => name,
    }
}

fn copy_temp_name() -> OsString {
    OsString::from(format!(
        ".internal-doc-{}-{}.tmp",
        std::process::id(),
        COPY_TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ))
}

pub fn content_hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[cfg(unix)]
fn unlink_at(directory: &File, name: &OsStr) {
    let name = CString::new(name.as_bytes()).unwrap();
    unsafe {
        libc::unlinkat(directory.as_raw_fd(), name.as_ptr(), 0);
    }
}

#[cfg(unix)]
fn rename_exchange(directory: &File, left: &OsStr, right: &OsStr) -> std::io::Result<()> {
    let left = CString::new(left.as_bytes())?;
    let right = CString::new(right.as_bytes())?;
    #[cfg(target_os = "linux")]
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            directory.as_raw_fd(),
            left.as_ptr(),
            directory.as_raw_fd(),
            right.as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    #[cfg(target_os = "macos")]
    let result = unsafe {
        libc::renameatx_np(
            directory.as_raw_fd(),
            left.as_ptr(),
            directory.as_raw_fd(),
            right.as_ptr(),
            libc::RENAME_SWAP,
        )
    };
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    return Err(std::io::Error::other(
        "atomic document exchange is unavailable",
    ));
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

// Unix exchanges the names and verifies the displaced file. Windows denies write and delete
// sharing on the verified handle, moves that exact file aside, then publishes without replacement.
// The Windows name can briefly be absent, but a concurrent name occupant is never overwritten.
#[cfg(unix)]
fn replace_unchanged(
    directory: &File,
    temporary: &OsStr,
    name: &OsStr,
    launch_hash: &str,
    size_cap: usize,
    own: &OwnFile,
    id: &str,
) -> Result<ReplacementBackup, NotReplaced> {
    #[cfg(test)]
    {
        if test_hooks::HELD_OPEN.get() {
            return Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists).into());
        }
        test_hooks::run(&test_hooks::BEFORE_EXCHANGE);
    }
    rename_exchange(directory, temporary, name).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            std::io::ErrorKind::AlreadyExists.into()
        } else {
            error
        }
    })?;
    // rename_exchange leaves the displaced destination at temporary. Read that file instead
    // of trusting plan_destination's earlier read, restoring concurrent main edits if needed.
    let backup = ReplacementBackup::new(temporary, launch_hash, size_cap);
    if backup.unchanged(directory) {
        return Ok(backup);
    }
    Err(undo_exchange(directory, temporary, name, own, id))
}

#[cfg(unix)]
fn rename_noreplace(
    directory: &File,
    temporary: &OsStr,
    destination: &OsStr,
) -> std::io::Result<()> {
    rename_noreplace_between(directory, temporary, directory, destination)
}

#[cfg(unix)]
fn rename_noreplace_between(
    directory: &File,
    temporary: &OsStr,
    target: &File,
    destination: &OsStr,
) -> std::io::Result<()> {
    let temporary = CString::new(temporary.as_bytes())?;
    let destination = CString::new(destination.as_bytes())?;
    #[cfg(target_os = "linux")]
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            directory.as_raw_fd(),
            temporary.as_ptr(),
            target.as_raw_fd(),
            destination.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(target_os = "macos")]
    let result = unsafe {
        libc::renameatx_np(
            directory.as_raw_fd(),
            temporary.as_ptr(),
            target.as_raw_fd(),
            destination.as_ptr(),
            libc::RENAME_EXCL,
        )
    };
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    return Err(std::io::Error::other(
        "atomic no-replace document rename is unavailable",
    ));
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

fn stage_worktree_file(
    root: &File,
    path: &str,
    captured: &CapturedFile,
) -> std::io::Result<StagedFile> {
    if let Some(directory) = existing_nested_git_repository(root, path)? {
        return Err(std::io::Error::other(format!(
            "{NESTED_GIT_PREFIX}: {directory}"
        )));
    }
    let (directory, _) = parent(root, path, true)?;
    let mode = if is_script(path) {
        if captured.executable {
            0o700
        } else {
            0o600
        }
    } else {
        0o644
    };
    loop {
        let temporary = OsString::from(format!(
            "{SETTLE_TEMP_PREFIX}{}-{}.tmp",
            std::process::id(),
            COPY_TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        let mut file = match create_temporary(&directory, &temporary, mode) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        };
        let own = (|| {
            if is_script(path) {
                set_script_mode(&file, mode)?;
            }
            OwnFile::new(&file, path, &captured.bytes)
        })()
        .inspect_err(|_| unlink_at(&directory, &temporary))?;
        let staged = StagedFile {
            directory,
            temporary: Some(temporary),
            own,
        };
        #[cfg(any(test, feature = "test-support"))]
        run_copy_before_write_hook(root, path);
        file.write_all(&captured.bytes)?;
        file.sync_all()?;
        return Ok(staged);
    }
}

fn publish_worktree_file(
    root: &File,
    path: &str,
    captured: &CapturedFile,
    launch_hash: Option<&str>,
    staged: &mut StagedFile,
    copied: &mut CopiedDocs,
) -> std::io::Result<()> {
    let current = existing_with_cap(root, path, captured.size_cap)?;
    if current.as_ref() == Some(captured) {
        return Ok(());
    }
    let updating = current.is_some();
    if updating
        && !current
            .as_ref()
            .zip(launch_hash)
            .is_some_and(|(file, record)| is_launch_version(record, &file.bytes, file.executable))
    {
        return Err(std::io::ErrorKind::AlreadyExists.into());
    }
    let (directory, name) = parent(root, path, false)?;
    if file_identity(&directory)? != file_identity(&staged.directory)? {
        return Err(std::io::Error::other(
            "staging directory changed before publication",
        ));
    }
    let temporary = staged
        .temporary
        .as_ref()
        .expect("unpublished fallback has a temporary file");
    let displaced = if updating {
        let replaced = replace_unchanged(
            &directory,
            temporary,
            &name,
            launch_hash.unwrap(),
            captured.size_cap,
            &staged.own,
            &copied.kept_id,
        );
        let backup = match replaced {
            Ok(backup) => backup,
            Err(NotReplaced {
                error,
                staged: still_staged,
            }) => {
                if !still_staged {
                    staged.temporary.take();
                }
                return Err(error);
            }
        };
        copied.updated.push(path.into());
        Some(backup)
    } else {
        rename_noreplace(&directory, temporary, &name)?;
        None
    };
    staged.temporary.take();
    copied.published.push(PublishedDoc {
        directory,
        name,
        path: path.into(),
        own: staged.own.clone(),
        displaced,
    });
    Ok(())
}

fn copy_one(
    root: &File,
    path: &str,
    captured: &CapturedFile,
    launch_hash: Option<&str>,
    copied: &mut CopiedDocs,
) -> std::io::Result<()> {
    let current = existing_with_cap(root, path, captured.size_cap)?;
    if current.as_ref() == Some(captured) {
        return Ok(());
    }
    let updating = current.is_some();
    if updating
        && !current
            .as_ref()
            .zip(launch_hash)
            .is_some_and(|(file, record)| is_launch_version(record, &file.bytes, file.executable))
    {
        return Err(std::io::ErrorKind::AlreadyExists.into());
    }
    let (directory, name) = parent(root, path, true).map_err(|error| {
        std::io::Error::new(
            error.kind(),
            format!("unsafe or unwritable destination parent: {error}"),
        )
    })?;
    let mode = if is_script(path) {
        if captured.executable {
            0o700
        } else {
            0o600
        }
    } else {
        0o644
    };
    // Keep the carried path absent until its complete, synced contents are ready.
    loop {
        let temporary = copy_temp_name();
        let mut file = match create_temporary(&directory, &temporary, mode) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(std::io::Error::new(
                    error.kind(),
                    format!("cannot create a temporary file in the destination parent: {error}"),
                ))
            }
        };
        let staged = (|| {
            #[cfg(any(test, feature = "test-support"))]
            run_copy_before_write_hook(root, path);
            if is_script(path) {
                // Only the owner's execute permission travels; privileged and shared modes do not.
                set_script_mode(&file, mode)?;
            }
            file.write_all(&captured.bytes)?;
            file.sync_all()?;
            OwnFile::new(&file, path, &captured.bytes)
        })();
        drop(file);
        let own = match staged {
            Ok(own) => own,
            Err(error) => {
                unlink_at(&directory, &temporary);
                return Err(error);
            }
        };
        let renamed = if updating {
            replace_unchanged(
                &directory,
                &temporary,
                &name,
                launch_hash.unwrap(),
                captured.size_cap,
                &own,
                &copied.kept_id,
            )
            .map(Some)
        } else {
            rename_noreplace(&directory, &temporary, &name)
                .map(|()| None)
                .map_err(NotReplaced::from)
        };
        match renamed {
            Ok(displaced) => {
                if displaced.is_some() {
                    copied.updated.push(path.into());
                }
                copied.published.push(PublishedDoc {
                    directory,
                    name,
                    path: path.into(),
                    own,
                    displaced,
                });
                return Ok(());
            }
            Err(NotReplaced { error, staged }) => {
                if staged {
                    unlink_at(&directory, &temporary);
                }
                return Err(error);
            }
        }
    }
}

#[cfg(test)]
#[path = "internal_docs_tests.rs"]
mod tests;
