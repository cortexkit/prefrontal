//! Disk-authoritative worktree candidate discovery.
//!
//! The janitor must start from what is present on disk, not from `manager_task` rows. A
//! row can be retained, pruned, or have its pointer cleared independently of the directory
//! lifecycle. This module deliberately keeps discovery and revalidation free of store access;
//! callers annotate candidates with task and pool state and must treat lookup errors as unsafe.

use std::collections::{BTreeMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use cortexkit_paths::{IdentityError, ProjectRootId};

#[cfg(test)]
thread_local! {
    static LSTAT_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[inline]
fn lstat(path: impl AsRef<Path>) -> std::io::Result<fs::Metadata> {
    #[cfg(test)]
    LSTAT_CALLS.with(|calls| calls.set(calls.get() + 1));
    fs::symlink_metadata(path)
}

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;

/// The canonical prefix used for background-task worktree directories.
pub const BACKGROUND_TASK_PREFIX: &str = "bg_";

/// Boundary errors while building the registry's canonical-query representation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CanonicalProjectQueryError {
    InvalidOrigin,
    /// The resolver positively established that the origin is absent or is not a directory.
    OriginUnclassifiable,
    /// The resolver could not answer reliably, so callers may retry the same origin.
    CanonicalQueryFailure,
}

fn classify_metadata_error(error: std::io::Error) -> CanonicalProjectQueryError {
    if error.kind() == std::io::ErrorKind::NotFound {
        CanonicalProjectQueryError::OriginUnclassifiable
    } else {
        CanonicalProjectQueryError::CanonicalQueryFailure
    }
}

fn classify_identity_error(error: IdentityError) -> CanonicalProjectQueryError {
    match error {
        IdentityError::NonExistentPath { .. } => CanonicalProjectQueryError::OriginUnclassifiable,
        IdentityError::CanonicalizePath { .. } => CanonicalProjectQueryError::CanonicalQueryFailure,
    }
}

/// Construct the exact canonical query shared by runtime stamps and the
/// migration classifier's existing-origin branch. Empty, relative, and non-UTF-8
/// inputs are refused before filesystem access, so no caller can resolve against cwd.
pub fn canonical_project_query(input_path: &Path) -> Result<String, CanonicalProjectQueryError> {
    let origin = input_path
        .to_str()
        .ok_or(CanonicalProjectQueryError::InvalidOrigin)?;
    if origin.is_empty() || !input_path.is_absolute() {
        return Err(CanonicalProjectQueryError::InvalidOrigin);
    }

    // Absence and a completed "not a directory" answer are positive evidence that
    // the origin is unclassifiable. Every other metadata or canonicalization error
    // means the query was unreadable or unanswerable and must remain retryable.
    let input_metadata = fs::metadata(input_path).map_err(classify_metadata_error)?;
    if !input_metadata.is_dir() {
        return Err(CanonicalProjectQueryError::OriginUnclassifiable);
    }
    let root = ProjectRootId::from_path(input_path).map_err(classify_identity_error)?;
    let root_metadata = fs::metadata(root.as_path()).map_err(classify_metadata_error)?;
    if !root_metadata.is_dir() {
        return Err(CanonicalProjectQueryError::OriginUnclassifiable);
    }
    root.as_path()
        .to_str()
        .map(str::to_owned)
        .ok_or(CanonicalProjectQueryError::CanonicalQueryFailure)
}

/// Derive the provisional project id from the canonical-query bytes. Keeping
/// this at the disk boundary prevents runtime and migration fallbacks diverging.
pub fn derive_project_id(canonical_query: &str) -> String {
    let digest = blake3::hash(canonical_query.as_bytes()).to_hex();
    format!("pj-implicit1-{}", &digest[..16])
}

/// Stable filesystem identity captured with a candidate and checked again before deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileIdentity {
    pub device: u64,
    pub inode: u64,
}

/// Whether a candidate is known to be a pre-warmed pool slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolClassification {
    /// Pool lookup has not happened yet.
    Unchecked,
    /// The store lookup succeeded and no slot owns this path.
    NotPool,
    /// The store lookup succeeded and this path is a pool slot.
    PoolSlot,
}

/// A directory found by the disk-truth walk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskTruthCandidate {
    pub canonical_root: PathBuf,
    pub path: PathBuf,
    pub task_id: String,
    pub identity: FileIdentity,
    /// Age anchor: the newest mtime of the directory and its immediate entries.
    pub newest_mtime_ms: i64,
    /// Revalidation witness taken in the same pass as `newest_mtime_ms`.
    pub entries: ImmediateEntries,
    pub pool: PoolClassification,
}

/// A detached consult evidence checkout found by the disk-authoritative walk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvidenceWorktreeCandidate {
    pub canonical_root: PathBuf,
    pub path: PathBuf,
    pub consult_id: String,
    pub identity: FileIdentity,
    /// Age anchor: the newest mtime of the directory and its immediate entries.
    pub newest_mtime_ms: i64,
    /// Revalidation witness taken in the same pass as `newest_mtime_ms`.
    pub entries: ImmediateEntries,
}

impl DiskTruthCandidate {
    /// Attach a successful pool classification without changing the filesystem snapshot.
    #[cfg(test)]
    pub fn with_pool(mut self, pool: PoolClassification) -> Self {
        self.pool = pool;
        self
    }
}

/// A rate-limitable diagnostic emitted for a skipped candidate or container.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskTruthDiagnostic {
    pub path: PathBuf,
    pub task_id: Option<String>,
    pub check: String,
    pub error: String,
}

/// Result of one bounded directory walk.
#[derive(Debug, Default)]
pub struct EnumerationReport {
    pub candidates: Vec<DiskTruthCandidate>,
    pub evidence_candidates: Vec<EvidenceWorktreeCandidate>,
    pub diagnostics: Vec<DiskTruthDiagnostic>,
}

/// Strictly parse one directory basename as one background task id.
///
/// The parser does not use prefix matching. It accepts the id grammar emitted by the
/// background-task surface (`bg_` plus safe id characters), and rejects names that contain a
/// second `bg_` token because those are ambiguous rather than a reason to guess.
pub fn parse_background_task_id(name: &OsStr) -> Result<String, String> {
    let name = name
        .to_str()
        .ok_or_else(|| "basename is not valid UTF-8".to_string())?;
    let suffix = name
        .strip_prefix(BACKGROUND_TASK_PREFIX)
        .ok_or_else(|| "basename does not begin with bg_".to_string())?;
    if suffix.is_empty() {
        return Err("background task id suffix is empty".to_string());
    }
    if name.matches(BACKGROUND_TASK_PREFIX).count() != 1 {
        return Err("basename contains more than one bg_ token".to_string());
    }
    if !suffix
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-'))
    {
        return Err("background task id contains an unsafe character".to_string());
    }
    if suffix.starts_with('-') || suffix.ends_with('-') || suffix.contains("__") {
        return Err("background task id is not canonical".to_string());
    }
    Ok(name.to_string())
}

/// Reverse the deterministic `evidence-{slug(consult_id)}-{snapshot_hash}` basename.
/// Production consult ids are `ct_` plus UUID-like safe bytes, so slugging changes only
/// the first underscore to a dash and does not truncate the id.
pub fn parse_evidence_consult_id(name: &OsStr) -> Result<String, String> {
    let name = name
        .to_str()
        .ok_or_else(|| "evidence basename is not valid UTF-8".to_string())?;
    let body = name
        .strip_prefix("evidence-")
        .ok_or_else(|| "basename does not begin with evidence-".to_string())?;
    let (slug, snapshot_hash) = body
        .rsplit_once('-')
        .ok_or_else(|| "evidence basename has no snapshot hash".to_string())?;
    if snapshot_hash.len() != 16 || !snapshot_hash.chars().all(|ch| ch.is_ascii_hexdigit()) {
        return Err("evidence snapshot hash is not 16 hexadecimal characters".to_string());
    }
    let suffix = slug
        .strip_prefix("ct-")
        .ok_or_else(|| "evidence basename does not carry a consult id".to_string())?;
    if suffix.is_empty()
        || suffix.starts_with('-')
        || suffix.ends_with('-')
        || suffix.contains("--")
        || !suffix
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-')
    {
        return Err("evidence consult id is not canonical".to_string());
    }
    Ok(format!("ct_{suffix}"))
}

/// Return the filesystem identity obtained from an lstat-style metadata read.
pub fn file_identity(path: &Path) -> Result<FileIdentity, String> {
    let metadata = lstat(path).map_err(|error| error.to_string())?;
    file_identity_from_metadata(path, &metadata)
}

fn file_identity_from_metadata(
    _path: &Path,
    _metadata: &fs::Metadata,
) -> Result<FileIdentity, String> {
    #[cfg(unix)]
    {
        Ok(FileIdentity {
            device: _metadata.dev(),
            inode: _metadata.ino(),
        })
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::Storage::FileSystem::FILE_READ_ATTRIBUTES;
        let file =
            open_windows_entry(_path, FILE_READ_ATTRIBUTES).map_err(|error| error.to_string())?;
        let id = crate::worktree::platform::windows_file_identity(&file)
            .map_err(|error| error.to_string())?;
        let full = u128::from_le_bytes(id.id);
        // The stored file identity supports only 64-bit IDs. Refuse wider IDs rather than making
        // different entries look identical.
        let inode = u64::try_from(full).map_err(|_| {
            format!(
                "file identity on volume {} is wider than the 64 bits the disk witness stores, so two different files could look the same; refusing",
                id.volume
            )
        })?;
        Ok(FileIdentity {
            device: id.volume,
            inode,
        })
    }
}

#[cfg(windows)]
fn open_windows_entry(path: &Path, access: u32) -> std::io::Result<fs::File> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    };
    fs::OpenOptions::new()
        .access_mode(access)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
}

fn is_link(metadata: &fs::Metadata) -> bool {
    #[cfg(unix)]
    return metadata.file_type().is_symlink();
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    }
}

fn modified_at_ms(metadata: &fs::Metadata) -> Result<i64, String> {
    let modified = metadata
        .modified()
        .map_err(|error| format!("mtime inspection failed: {error}"))?;
    let duration = modified
        .duration_since(UNIX_EPOCH)
        .map_err(|error| format!("mtime predates Unix epoch: {error}"))?;
    i64::try_from(duration.as_millis()).map_err(|_| "mtime is outside i64 range".to_string())
}

/// Inspect the directory and its immediate entries only; avoiding recursive traversal keeps the
/// walk bounded, but activity occurring only in deeper descendants is intentionally not observed.
pub fn newest_immediate_entry_mtime_ms(path: &Path) -> Result<i64, String> {
    witness_directory(path).map(|(newest, _)| newest)
}

/// The lstat kind of one immediate entry; symlinks are never followed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryKind {
    File,
    Directory,
    Symlink,
    Other,
}

/// What one immediate entry of a candidate directory looked like when it was witnessed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryWitness {
    pub identity: FileIdentity,
    pub kind: EntryKind,
    pub modified: SystemTime,
}

/// The immediate entries of a candidate directory by name: the revalidation witness.
///
/// It deliberately leaves out the directory's own mtime. That mtime moves whenever any entry is
/// created, deleted or renamed, including an entry that is created and deleted again before
/// anyone looks: macOS Spotlight's `mds` does exactly that (`TRACK.IMPORTED.<UUID>-N-Spotlight`,
/// a name found in the `mds` binary) while it imports a freshly written directory. Every change
/// at this level that leaves something behind still shows up here as a created, deleted,
/// replaced, retyped or modified entry. A transient entry leaves nothing behind, so it changes no
/// immediate-entry state, and immediate entries are all this check ever covered.
///
/// Entries whose whole name is an `mds` tracking name are left out as well (see
/// [`is_spotlight_tracking_entry`]), so a witness taken while one briefly exists still matches
/// after `mds` deletes it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImmediateEntries(BTreeMap<OsString, EntryWitness>);

/// True only for a name of exactly the form `TRACK.IMPORTED.<UUID>-<digits>-Spotlight`, with
/// the UUID in upper-case hex and 8-4-4-4-12 groups, which Spotlight's `mds` creates and deletes
/// within milliseconds in directories it is importing. Such an entry is `mds` bookkeeping, not
/// state a worker or user creates, so leaving it out of the witness guards no less real work.
///
/// It cannot be avoided at the source: on macOS 27 `mds` still wrote these files into test
/// fixtures kept under a `.noindex` directory and under a `.metadata_never_index` marker, and
/// into a directory under the production worktree container.
pub fn is_spotlight_tracking_entry(name: &OsStr) -> bool {
    let Some(rest) = name
        .to_str()
        .and_then(|name| name.strip_prefix("TRACK.IMPORTED."))
        .and_then(|rest| rest.strip_suffix("-Spotlight"))
    else {
        return false;
    };
    let Some((uuid, sequence)) = rest.rsplit_once('-') else {
        return false;
    };
    let upper_hex = |group: &str, len: usize| {
        group.len() == len
            && group
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'A'..=b'F').contains(&byte))
    };
    let groups = uuid.split('-').collect::<Vec<_>>();
    groups.len() == 5
        && groups
            .iter()
            .zip([8, 4, 4, 4, 12])
            .all(|(group, len)| upper_hex(group, len))
        && !sequence.is_empty()
        && sequence.bytes().all(|byte| byte.is_ascii_digit())
}

fn entry_witness(path: &Path, metadata: &fs::Metadata) -> Result<EntryWitness, String> {
    let file_type = metadata.file_type();
    let kind = if is_link(metadata) {
        EntryKind::Symlink
    } else if file_type.is_dir() {
        EntryKind::Directory
    } else if file_type.is_file() {
        EntryKind::File
    } else {
        EntryKind::Other
    };
    Ok(EntryWitness {
        identity: file_identity_from_metadata(path, metadata)?,
        kind,
        modified: metadata
            .modified()
            .map_err(|error| format!("mtime inspection failed: {error}"))?,
    })
}

/// Read the age anchor (the newest mtime of the directory and its immediate entries) and the
/// immediate-entry witness in one pass, so the two describe the same moment.
fn witness_directory(path: &Path) -> Result<(i64, ImmediateEntries), String> {
    let metadata = lstat(path).map_err(|error| error.to_string())?;
    witness_directory_with_metadata(path, &metadata)
}

fn witness_directory_with_metadata(
    path: &Path,
    metadata: &fs::Metadata,
) -> Result<(i64, ImmediateEntries), String> {
    let mut newest = modified_at_ms(metadata)?;
    let mut witnessed = BTreeMap::new();
    let entries =
        fs::read_dir(path).map_err(|error| format!("immediate-entry walk failed: {error}"))?;
    for entry in entries {
        let entry =
            entry.map_err(|error| format!("immediate-entry enumeration failed: {error}"))?;
        // Checked before the lstat: `mds` may already have deleted the entry again.
        if is_spotlight_tracking_entry(&entry.file_name()) {
            continue;
        }
        let child_metadata = lstat(entry.path())
            .map_err(|error| format!("immediate-entry lstat failed: {error}"))?;
        newest = newest.max(modified_at_ms(&child_metadata)?);
        witnessed.insert(
            entry.file_name(),
            entry_witness(&entry.path(), &child_metadata)?,
        );
    }
    Ok((newest, ImmediateEntries(witnessed)))
}

/// Signed distance between two mtimes in whole milliseconds, for diagnostics only.
fn mtime_delta_ms(before: SystemTime, after: SystemTime) -> i128 {
    match after.duration_since(before) {
        Ok(forward) => forward.as_millis() as i128,
        Err(backward) => -(backward.duration().as_millis() as i128),
    }
}

/// Name every immediate entry that differs between two witnesses, so a refused reclaim says
/// which entry changed and how, not only that something did.
fn describe_entry_changes(before: &ImmediateEntries, after: &ImmediateEntries) -> String {
    let mut changes = Vec::new();
    for (name, old) in &before.0 {
        let label = name.to_string_lossy();
        match after.0.get(name) {
            None => changes.push(format!("deleted {label}")),
            Some(new) if new.kind != old.kind => changes.push(format!(
                "type changed {label} ({:?} to {:?})",
                old.kind, new.kind
            )),
            Some(new) if new.identity != old.identity => changes.push(format!(
                "replaced {label} (inode {} to {})",
                old.identity.inode, new.identity.inode
            )),
            Some(new) if new.modified != old.modified => changes.push(format!(
                "modified {label} ({:+}ms)",
                mtime_delta_ms(old.modified, new.modified)
            )),
            Some(_) => {}
        }
    }
    for name in after.0.keys().filter(|name| !before.0.contains_key(*name)) {
        changes.push(format!("created {}", name.to_string_lossy()));
    }
    changes.join(", ")
}

/// Compare the current immediate entries with a witness. The directory's own mtime is not part
/// of the comparison; see [`ImmediateEntries`] for why that loses no persisting change.
fn revalidate_immediate_entries(path: &Path, witness: &ImmediateEntries) -> Result<(), String> {
    let (_, current) = witness_directory(path)
        .map_err(|error| format!("immediate-entry witness failed: {error}"))?;
    if &current != witness {
        return Err(format!(
            "immediate entries changed since the witness: {}",
            describe_entry_changes(witness, &current)
        ));
    }
    Ok(())
}

fn is_hex_container_name(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(OsStr::to_str) else {
        return false;
    };
    name.len() == 16 && name.chars().all(|ch| ch.is_ascii_hexdigit())
}

fn canonical_container(path: &Path) -> Result<PathBuf, String> {
    let _folder = crate::worktree::project_io::enter(path);
    let metadata = lstat(path).map_err(|error| error.to_string())?;
    if !metadata.file_type().is_dir() {
        return Err("configured container is not a directory".to_string());
    }
    fs::canonicalize(path).map_err(|error| format!("canonicalization failed: {error}"))
}

fn direct_child_of(container: &Path, candidate: &Path) -> bool {
    candidate.parent().is_some_and(|parent| parent == container)
}

fn in_quick_sessions(relative: &Path) -> bool {
    relative.components().next().is_some_and(|part| {
        part.as_os_str()
            .eq_ignore_ascii_case(crate::worktree::quick_session_folders::DIR)
    })
}

fn add_container(
    containers: &mut Vec<(PathBuf, PathBuf)>,
    root: &Path,
    container: &Path,
    diagnostics: &mut Vec<DiskTruthDiagnostic>,
) {
    let canonical = match canonical_container(container) {
        Ok(path) => path,
        Err(error) => {
            diagnostics.push(DiskTruthDiagnostic {
                path: container.to_path_buf(),
                task_id: None,
                check: "container_canonicalization".to_string(),
                error,
            });
            return;
        }
    };
    let Ok(relative) = canonical.strip_prefix(root) else {
        diagnostics.push(DiskTruthDiagnostic {
            path: container.to_path_buf(),
            task_id: None,
            check: "container_containment".to_string(),
            error: "configured nested container escapes its canonical root".to_string(),
        });
        return;
    };
    if in_quick_sessions(relative) {
        return;
    }
    if !containers
        .iter()
        .any(|(_, existing)| existing == &canonical)
    {
        containers.push((container.to_path_buf(), canonical));
    }
}

fn enumerate_container(
    lexical_container: &Path,
    canonical_container: &Path,
    diagnostics: &mut Vec<DiskTruthDiagnostic>,
    should_inspect: &impl Fn(&Path) -> bool,
    deferred_task_ids: &mut HashSet<String>,
) -> Vec<DiskTruthCandidate> {
    let mut candidates = Vec::new();
    let entries = match fs::read_dir(lexical_container) {
        Ok(entries) => entries,
        Err(error) => {
            diagnostics.push(DiskTruthDiagnostic {
                path: lexical_container.to_path_buf(),
                task_id: None,
                check: "directory_walk".to_string(),
                error: error.to_string(),
            });
            return candidates;
        }
    };

    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                diagnostics.push(DiskTruthDiagnostic {
                    path: lexical_container.to_path_buf(),
                    task_id: None,
                    check: "directory_entry".to_string(),
                    error: error.to_string(),
                });
                continue;
            }
        };
        let path = entry.path();
        if !entry.file_name().to_str().is_some_and(|name| {
            // The pass over the tasks finishes what an interrupted removal left here.
            name.starts_with(BACKGROUND_TASK_PREFIX) && !crate::worktree::is_half_removed(name)
        }) {
            continue;
        }
        if !should_inspect(&path) {
            // A skipped directory still occupies its task id. Hiding it must not make
            // another directory with the same id appear safe to reclaim.
            if let Ok(task_id) = parse_background_task_id(&entry.file_name()) {
                deferred_task_ids.insert(task_id);
            }
            continue;
        }
        // Reclaim markers also start with bg_. Their directory-entry type is enough to
        // reject them without statting every historical marker on every sweep. Unknown
        // types still fall through to lstat, which remains the authority for candidates.
        if entry.file_type().is_ok_and(|kind| !kind.is_dir()) {
            continue;
        }
        let metadata = match lstat(&path) {
            Ok(metadata) => metadata,
            Err(error) => {
                diagnostics.push(DiskTruthDiagnostic {
                    path,
                    task_id: None,
                    check: "lstat".to_string(),
                    error: error.to_string(),
                });
                continue;
            }
        };
        // Sibling links, markers, and any other links are never candidates. In particular, do not
        // canonicalize a symlink and then accidentally turn an escaping target into a worktree.
        if is_link(&metadata) || !metadata.file_type().is_dir() {
            continue;
        }
        let task_id = match parse_background_task_id(entry.file_name().as_os_str()) {
            Ok(task_id) => task_id,
            Err(error) => {
                // Non-bg entries are ordinary container contents. Only names that look like a
                // malformed bg id need a diagnostic; this keeps the warning useful and bounded.
                if entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with(BACKGROUND_TASK_PREFIX))
                {
                    diagnostics.push(DiskTruthDiagnostic {
                        path,
                        task_id: None,
                        check: "canonical_name".to_string(),
                        error,
                    });
                }
                continue;
            }
        };
        let canonical_path = match fs::canonicalize(&path) {
            Ok(path) => path,
            Err(error) => {
                diagnostics.push(DiskTruthDiagnostic {
                    path,
                    task_id: Some(task_id),
                    check: "canonicalization".to_string(),
                    error: error.to_string(),
                });
                continue;
            }
        };
        if !direct_child_of(canonical_container, &canonical_path)
            || !canonical_path.starts_with(canonical_container)
        {
            diagnostics.push(DiskTruthDiagnostic {
                path,
                task_id: Some(task_id),
                check: "containment".to_string(),
                error: "candidate is not a canonical direct child of its configured container"
                    .to_string(),
            });
            continue;
        }
        let identity = match file_identity_from_metadata(&path, &metadata) {
            Ok(identity) => identity,
            Err(error) => {
                diagnostics.push(DiskTruthDiagnostic {
                    path,
                    task_id: Some(task_id),
                    check: "device_inode".to_string(),
                    error,
                });
                continue;
            }
        };
        let (newest_mtime_ms, entries) = match witness_directory_with_metadata(&path, &metadata) {
            Ok(witness) => witness,
            Err(error) => {
                diagnostics.push(DiskTruthDiagnostic {
                    path,
                    task_id: Some(task_id),
                    check: "immediate_entry_age".to_string(),
                    error,
                });
                continue;
            }
        };
        candidates.push(DiskTruthCandidate {
            canonical_root: canonical_container.to_path_buf(),
            path: canonical_path,
            task_id,
            identity,
            newest_mtime_ms,
            entries,
            pool: PoolClassification::Unchecked,
        });
    }
    candidates
}

fn enumerate_evidence_container(
    lexical_container: &Path,
    canonical_container: &Path,
    diagnostics: &mut Vec<DiskTruthDiagnostic>,
) -> Vec<EvidenceWorktreeCandidate> {
    let mut candidates = Vec::new();
    let entries = match fs::read_dir(lexical_container) {
        Ok(entries) => entries,
        Err(error) => {
            diagnostics.push(DiskTruthDiagnostic {
                path: lexical_container.to_path_buf(),
                task_id: None,
                check: "evidence_directory_walk".to_string(),
                error: error.to_string(),
            });
            return candidates;
        }
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                diagnostics.push(DiskTruthDiagnostic {
                    path: lexical_container.to_path_buf(),
                    task_id: None,
                    check: "evidence_directory_entry".to_string(),
                    error: error.to_string(),
                });
                continue;
            }
        };
        if !entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with("evidence-ct-"))
        {
            continue;
        }
        let path = entry.path();
        if entry.file_type().is_ok_and(|kind| !kind.is_dir()) {
            continue;
        }
        let metadata = match lstat(&path) {
            Ok(metadata) => metadata,
            Err(error) => {
                diagnostics.push(DiskTruthDiagnostic {
                    path,
                    task_id: None,
                    check: "evidence_lstat".to_string(),
                    error: error.to_string(),
                });
                continue;
            }
        };
        if is_link(&metadata) || !metadata.file_type().is_dir() {
            continue;
        }
        let consult_id = match parse_evidence_consult_id(entry.file_name().as_os_str()) {
            Ok(consult_id) => consult_id,
            Err(error) => {
                if entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with("evidence-ct-"))
                {
                    diagnostics.push(DiskTruthDiagnostic {
                        path,
                        task_id: None,
                        check: "evidence_canonical_name".to_string(),
                        error,
                    });
                }
                continue;
            }
        };
        let canonical_path = match fs::canonicalize(&path) {
            Ok(path) => path,
            Err(error) => {
                diagnostics.push(DiskTruthDiagnostic {
                    path,
                    task_id: Some(consult_id),
                    check: "evidence_canonicalization".to_string(),
                    error: error.to_string(),
                });
                continue;
            }
        };
        if !direct_child_of(canonical_container, &canonical_path)
            || !canonical_path.starts_with(canonical_container)
        {
            diagnostics.push(DiskTruthDiagnostic {
                path,
                task_id: Some(consult_id),
                check: "evidence_containment".to_string(),
                error: "evidence candidate is not a canonical direct child of its container"
                    .to_string(),
            });
            continue;
        }
        let identity = match file_identity_from_metadata(&path, &metadata) {
            Ok(identity) => identity,
            Err(error) => {
                diagnostics.push(DiskTruthDiagnostic {
                    path,
                    task_id: Some(consult_id),
                    check: "evidence_device_inode".to_string(),
                    error,
                });
                continue;
            }
        };
        let (newest_mtime_ms, entries) = match witness_directory_with_metadata(&path, &metadata) {
            Ok(witness) => witness,
            Err(error) => {
                diagnostics.push(DiskTruthDiagnostic {
                    path,
                    task_id: Some(consult_id),
                    check: "evidence_immediate_entry_age".to_string(),
                    error,
                });
                continue;
            }
        };
        candidates.push(EvidenceWorktreeCandidate {
            canonical_root: canonical_container.to_path_buf(),
            path: canonical_path,
            consult_id,
            identity,
            newest_mtime_ms,
            entries,
        });
    }
    candidates
}

fn reject_duplicate_ids<T>(
    candidates: &mut Vec<T>,
    mut seen: HashSet<String>,
    identity: impl Fn(&T) -> (&Path, &str),
    diagnostics: &mut Vec<DiskTruthDiagnostic>,
    check: &str,
    error: &str,
) {
    let mut duplicate_ids = HashSet::new();
    for candidate in candidates.iter() {
        let (_, id) = identity(candidate);
        if !seen.insert(id.to_string()) {
            duplicate_ids.insert(id.to_string());
        }
    }
    candidates.retain(|candidate| {
        let (path, id) = identity(candidate);
        if duplicate_ids.contains(id) {
            diagnostics.push(DiskTruthDiagnostic {
                path: path.to_path_buf(),
                task_id: Some(id.to_string()),
                check: check.to_string(),
                error: error.to_string(),
            });
            false
        } else {
            true
        }
    });
}

/// Walk configured worktree roots and their canonical one-level containers.
///
/// The worktree layouts are `<root>/<repo-hash>/<bg_id>` and
/// `<root>/<repo-hash>/<base-digest>/<bg_id>`. Direct `<root>/bg_id` children are accepted too,
/// while arbitrary deeper traversal requires an explicit nested container.
pub fn enumerate_candidates(
    configured_roots: &[PathBuf],
    explicit_nested_containers: &[PathBuf],
) -> EnumerationReport {
    enumerate_candidates_filtered(configured_roots, explicit_nested_containers, |_| true)
}

/// Enumerate only worktrees accepted by `should_inspect`, for example after a reclaim
/// retry delay expires. Skipping never authorizes deletion. Every inspected worktree
/// gets fresh device/inode metadata and a fresh record of its immediate directory entries.
pub fn enumerate_candidates_filtered(
    configured_roots: &[PathBuf],
    explicit_nested_containers: &[PathBuf],
    should_inspect: impl Fn(&Path) -> bool,
) -> EnumerationReport {
    let mut report = EnumerationReport::default();
    let containers = enumerate_containers(
        configured_roots,
        explicit_nested_containers,
        &mut report.diagnostics,
    );
    enumerate_from_containers(containers, should_inspect, report)
}

/// The known container levels only: root, repository key, and execution digest.
/// Shared with marker cleanup so markers follow the same placement rules as worktrees.
pub fn enumerate_containers(
    configured_roots: &[PathBuf],
    explicit_nested_containers: &[PathBuf],
    diagnostics: &mut Vec<DiskTruthDiagnostic>,
) -> Vec<(PathBuf, PathBuf)> {
    let mut containers = Vec::new();
    for configured_root in configured_roots {
        let root = match canonical_container(configured_root) {
            Ok(root) => root,
            Err(error) => {
                diagnostics.push(DiskTruthDiagnostic {
                    path: configured_root.clone(),
                    task_id: None,
                    check: "root_canonicalization".to_string(),
                    error,
                });
                continue;
            }
        };
        add_container(&mut containers, &root, configured_root, diagnostics);
        let entries = match {
            let _folder = crate::worktree::project_io::enter(configured_root);
            fs::read_dir(configured_root)
        } {
            Ok(entries) => entries,
            Err(error) => {
                diagnostics.push(DiskTruthDiagnostic {
                    path: configured_root.clone(),
                    task_id: None,
                    check: "root_walk".to_string(),
                    error: error.to_string(),
                });
                continue;
            }
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !is_hex_container_name(&path) {
                continue;
            }
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() && !kind.is_symlink() {
                // Existing worktree roots use a 16-hex repository key. Other nested containers
                // must be explicitly configured below; this prevents an accidental recursive walk.
                if is_hex_container_name(&path) {
                    add_container(&mut containers, &root, &path, diagnostics);
                    // Execution-bound checkouts group tasks by a 64-hex base digest. Inspect only
                    // that known level, never arbitrary descendant directories or symlink groups.
                    if let Ok(groups) = fs::read_dir(&path) {
                        for group in groups.flatten() {
                            let name = group.file_name();
                            if name.to_str().is_some_and(|name| {
                                name.len() == 64 && name.chars().all(|ch| ch.is_ascii_hexdigit())
                            }) && group
                                .file_type()
                                .is_ok_and(|kind| kind.is_dir() && !kind.is_symlink())
                            {
                                add_container(&mut containers, &root, &group.path(), diagnostics);
                            }
                        }
                    }
                }
            }
        }
        for nested in explicit_nested_containers {
            let lexical = if nested.is_absolute() {
                nested.clone()
            } else {
                configured_root.join(nested)
            };
            if lexical
                .strip_prefix(configured_root)
                .is_ok_and(in_quick_sessions)
            {
                continue;
            }
            add_container(&mut containers, &root, &lexical, diagnostics);
        }
    }
    containers
}

fn enumerate_from_containers(
    containers: Vec<(PathBuf, PathBuf)>,
    should_inspect: impl Fn(&Path) -> bool,
    mut report: EnumerationReport,
) -> EnumerationReport {
    let mut deferred_task_ids = HashSet::new();
    for (lexical, canonical) in containers {
        report.candidates.extend(enumerate_container(
            &lexical,
            &canonical,
            &mut report.diagnostics,
            &should_inspect,
            &mut deferred_task_ids,
        ));
        report
            .evidence_candidates
            .extend(enumerate_evidence_container(
                &lexical,
                &canonical,
                &mut report.diagnostics,
            ));
    }
    // Two configured containers producing the same canonical task id are ambiguous. Do not let
    // the order of directory traversal decide which one is reclaimed; reject every member of the
    // collision and leave a diagnostic for each path.
    reject_duplicate_ids(
        &mut report.candidates,
        deferred_task_ids,
        |candidate| (&candidate.path, &candidate.task_id),
        &mut report.diagnostics,
        "ambiguous_task_id",
        "task id occurs in more than one canonical worktree directory",
    );
    reject_duplicate_ids(
        &mut report.evidence_candidates,
        HashSet::new(),
        |candidate| (&candidate.path, &candidate.consult_id),
        &mut report.diagnostics,
        "ambiguous_consult_id",
        "consult id occurs in more than one canonical evidence worktree",
    );
    report
}

pub fn revalidate_candidate(candidate: &DiskTruthCandidate) -> Result<DiskTruthCandidate, String> {
    revalidate_candidate_identity(candidate)?;
    revalidate_immediate_entries(&candidate.path, &candidate.entries)?;
    // The entries are unchanged, so the witnessed age anchor still describes this directory. A
    // directory mtime moved only by a transient entry must not make the candidate look younger.
    Ok(candidate.clone())
}

/// Take a fresh witness after one of core's own deliberate writes (a terminal cache purge),
/// keeping the identity fence: the directory must still be the same inode at the same canonical
/// path before and after the read. Any later change still fails `revalidate_candidate`.
pub fn rewitness_candidate(candidate: &mut DiskTruthCandidate) -> Result<(), String> {
    revalidate_candidate_identity(candidate)?;
    let (newest_mtime_ms, entries) = witness_directory(&candidate.path)?;
    revalidate_candidate_identity(candidate)?;
    candidate.newest_mtime_ms = newest_mtime_ms;
    candidate.entries = entries;
    Ok(())
}

/// Validate one recorded cache owner without sweeping the entire fleet at every completion.
/// Consumed pool slots keep their `pool-N` pathname after adoption; their task identity comes from
/// the caller's store row, while filesystem ownership must still use a configured container.
pub fn recorded_cache_candidate(
    configured_root: &Path,
    nested_containers: &[PathBuf],
    task_id: &str,
    worktree_path: &Path,
) -> Result<DiskTruthCandidate, String> {
    let (path, parent) = recorded_checkout_container(
        configured_root,
        nested_containers,
        task_id,
        worktree_path,
        false,
    )?;
    let (newest_mtime_ms, entries) = witness_directory(&path)?;
    Ok(DiskTruthCandidate {
        canonical_root: parent,
        task_id: task_id.to_owned(),
        identity: file_identity(&path)?,
        newest_mtime_ms,
        entries,
        path,
        pool: PoolClassification::NotPool,
    })
}

/// Fence the recorded path to a direct child of a core container, even when a prior
/// removal has already deleted the checkout and only its branch remains.
pub fn recorded_checkout_container(
    configured_root: &Path,
    nested_containers: &[PathBuf],
    task_id: &str,
    worktree_path: &Path,
    checkout_absent: bool,
) -> Result<(PathBuf, PathBuf), String> {
    let root = canonical_container(configured_root)?;
    let path_to_check = if checkout_absent {
        if !matches!(lstat(worktree_path), Err(error) if error.kind() == std::io::ErrorKind::NotFound)
        {
            return Err("recorded checkout is not absent".into());
        }
        worktree_path
            .parent()
            .ok_or("recorded checkout has no container")?
    } else {
        worktree_path
    };
    let metadata = lstat(path_to_check).map_err(|error| error.to_string())?;
    if !metadata.is_dir() || is_link(&metadata) {
        return Err("cache owner is not a non-symlink directory".into());
    }
    let mut path = fs::canonicalize(path_to_check).map_err(|error| error.to_string())?;
    if checkout_absent {
        path.push(
            worktree_path
                .file_name()
                .ok_or("recorded checkout has no name")?,
        );
    }
    let name = path
        .file_name()
        .and_then(OsStr::to_str)
        .ok_or("cache owner has no name")?;
    let pool_name = name
        .strip_prefix("pool-")
        .is_some_and(|id| !id.is_empty() && id.chars().all(|ch| ch.is_ascii_digit()));
    let task_name = path
        .file_name()
        .is_some_and(|name| parse_background_task_id(name).is_ok_and(|id| id == task_id));
    if !task_name && !pool_name {
        return Err("cache owner has no task or pool directory shape".into());
    }
    let parent = path.parent().ok_or("cache owner has no container")?;
    let relative = parent
        .strip_prefix(&root)
        .map_err(|_| "cache owner is outside its configured root")?;
    if in_quick_sessions(relative) {
        return Err("quick session folders are not checkout containers".into());
    }
    let parts = relative.components().collect::<Vec<_>>();
    let built_in = parts.is_empty()
        || (parts.len() == 1 && is_hex_container_name(parent))
        || (parts.len() == 2
            && is_hex_container_name(parent.parent().unwrap())
            && parent
                .file_name()
                .and_then(OsStr::to_str)
                .is_some_and(|name| {
                    name.len() == 64 && name.chars().all(|ch| ch.is_ascii_hexdigit())
                }));
    let explicit = nested_containers.iter().any(|nested| {
        let nested = if nested.is_absolute() {
            nested.clone()
        } else {
            configured_root.join(nested)
        };
        canonical_container(&nested).is_ok_and(|nested| nested == parent)
    });
    if !built_in && !explicit {
        return Err("cache owner is outside a known container layout".into());
    }
    // Checking each lexical component prevents a pool slot or base group from borrowing another
    // container through a symlink, even when its destination is also under the configured root.
    let lexical_root = if path_to_check.starts_with(configured_root) {
        configured_root
    } else {
        root.as_path()
    };
    let lexical_relative = path_to_check
        .strip_prefix(lexical_root)
        .map_err(|_| "cache owner path cannot be fenced")?;
    let mut checked = lexical_root.to_path_buf();
    for component in lexical_relative.components() {
        checked.push(component);
        let metadata = lstat(&checked).map_err(|error| error.to_string())?;
        if !metadata.is_dir() || is_link(&metadata) {
            return Err("cache owner crosses a symlink or non-directory".into());
        }
    }
    let parent = parent.to_path_buf();
    Ok((path, parent))
}

pub fn revalidate_evidence_candidate(
    candidate: &EvidenceWorktreeCandidate,
) -> Result<EvidenceWorktreeCandidate, String> {
    revalidate_path_identity(
        &candidate.path,
        &candidate.canonical_root,
        candidate.identity,
    )?;
    revalidate_immediate_entries(&candidate.path, &candidate.entries)?;
    Ok(candidate.clone())
}

/// Revalidate only the identity and canonical containment. A successful WIP commit intentionally
/// changes immediate mtimes, so deletion after that commit uses this narrower fence while still
/// refusing inode replacement, symlink substitution, and pathname escape.
pub fn revalidate_candidate_identity(candidate: &DiskTruthCandidate) -> Result<(), String> {
    revalidate_path_identity(
        &candidate.path,
        &candidate.canonical_root,
        candidate.identity,
    )
}

fn revalidate_path_identity(
    path: &Path,
    canonical_root: &Path,
    expected_identity: FileIdentity,
) -> Result<(), String> {
    let metadata = lstat(path).map_err(|error| format!("lstat failed: {error}"))?;
    if is_link(&metadata) || !metadata.file_type().is_dir() {
        return Err("candidate is no longer a non-symlink directory".to_string());
    }
    let identity = file_identity_from_metadata(path, &metadata)?;
    if identity != expected_identity {
        return Err(format!(
            "device/inode changed from {}/{} to {}/{}",
            expected_identity.device, expected_identity.inode, identity.device, identity.inode
        ));
    }
    let canonical =
        fs::canonicalize(path).map_err(|error| format!("canonicalization failed: {error}"))?;
    if !prefrontal_process::paths_equal(&canonical, path)
        || !direct_child_of(canonical_root, &canonical)
    {
        return Err("candidate canonical path or containment changed".to_string());
    }
    Ok(())
}

/// The age fence is shared by row-present and row-absent candidates.
pub fn is_old_enough(candidate: &DiskTruthCandidate, now_ms: i64, timeout_ms: i64) -> bool {
    is_mtime_old_enough(candidate.newest_mtime_ms, now_ms, timeout_ms)
}

pub fn is_mtime_old_enough(newest_mtime_ms: i64, now_ms: i64, timeout_ms: i64) -> bool {
    timeout_ms > 0
        && now_ms >= newest_mtime_ms
        && now_ms.saturating_sub(newest_mtime_ms) >= timeout_ms
}

/// Classify a candidate against a successful pool-path snapshot. Canonicalization failures are
/// returned as errors so callers can fail closed rather than treating an unreadable slot as absent.
pub fn classify_pool_path(
    candidate: &DiskTruthCandidate,
    pool_paths: &[PathBuf],
) -> Result<PoolClassification, String> {
    for pool_path in pool_paths {
        let canonical = match fs::canonicalize(pool_path) {
            Ok(canonical) => canonical,
            // A registered pool path whose directory is GONE cannot own any live
            // candidate, so it is skipped rather than erroring the classification.
            // Erroring here would let one stale registration veto reclaim for EVERY
            // candidate. Other errors (permissions,
            // I/O) still fail closed: an UNREADABLE slot might really own the path.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(format!(
                    "pool path {} cannot be canonicalized: {error}",
                    pool_path.display()
                ));
            }
        };
        if canonical == candidate.path {
            return Ok(PoolClassification::PoolSlot);
        }
    }
    Ok(PoolClassification::NotPool)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::Path;

    fn temp_root(name: &str) -> PathBuf {
        // nanos: cross-run uniqueness under pid reuse
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let path = prefrontal_test_support::scratch_root().join(format!(
            "alfonso-disk-truth-{name}-{}-{nanos}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn quick_sessions_are_neither_checkout_candidates_nor_recorded_containers() {
        let scratch = prefrontal_test_support::ScratchDir::new("quick-sessions-containers");
        let root = scratch.path().canonicalize().unwrap();
        let reserved = root.join("quick-sessions");
        let session = reserved.join("qs_session");
        let task = session.join("bg_not_a_checkout");
        fs::create_dir_all(&task).unwrap();
        fs::create_dir(root.join("bg_real_candidate")).unwrap();

        // An explicitly configured container must still leave a chat's files out of checkout scans.
        let explicit = [PathBuf::from("quick-sessions"), session.clone()];
        let report = enumerate_candidates(std::slice::from_ref(&root), &explicit);
        assert!(report.diagnostics.is_empty());
        let ids = report
            .candidates
            .iter()
            .map(|candidate| candidate.task_id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids, ["bg_real_candidate"]);
        assert!(
            recorded_checkout_container(&root, &explicit, "bg_not_a_checkout", &task, false)
                .is_err()
        );
    }

    #[test]
    fn deferred_duplicate_still_vetoes_reclaim_of_other_directory() {
        let root = temp_root("deferred-duplicate").canonicalize().unwrap();
        let deferred = root.join("0123456789abcdef").join("bg_duplicate");
        let other = root.join("fedcba9876543210").join("bg_duplicate");
        fs::create_dir_all(&deferred).unwrap();
        fs::create_dir_all(&other).unwrap();
        let report = enumerate_candidates_filtered(std::slice::from_ref(&root), &[], |path| {
            !prefrontal_process::paths_equal(path, &deferred)
        });
        assert!(
            report.candidates.is_empty(),
            "a deferred duplicate must still veto: {:?}",
            report.candidates
        );
        assert!(report
            .diagnostics
            .iter()
            .any(|item| item.check == "ambiguous_task_id"
                && prefrontal_process::paths_equal(&item.path, &other)));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn enumeration_leaves_half_removed_checkouts_alone_and_silent() {
        let root = temp_root("half-removed");
        for name in ["bg_task.moved-aside", "bg_task.deleting", "bg_task.other"] {
            fs::create_dir(root.join(name)).unwrap();
        }
        let found = enumerate_candidates(std::slice::from_ref(&root), &[]);
        assert!(found.candidates.is_empty());
        let named: Vec<_> = found.diagnostics.iter().map(|d| d.path.clone()).collect();
        assert_eq!(named, [root.join("bg_task.other")]);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn enumeration_does_not_lstat_non_candidates_or_deferred_worktrees() {
        let root = temp_root("enumeration-cost");
        let task = root.join("bg_deferred");
        fs::create_dir(&task).unwrap();
        for n in 0..200 {
            fs::write(root.join(format!(".bg_deferred-retry-{n}")), "noise").unwrap();
            fs::write(task.join(format!("entry-{n}")), "work").unwrap();
        }
        LSTAT_CALLS.with(|calls| calls.set(0));
        let start = std::time::Instant::now();
        let cold = enumerate_candidates(std::slice::from_ref(&root), &[]);
        let cold_calls = LSTAT_CALLS.with(|calls| calls.get());
        let cold_us = start.elapsed().as_micros();
        eprintln!("enumeration cold cost: {cold_calls} lstat/{cold_us}us");
        assert_eq!(cold.candidates.len(), 1);
        assert!(
            cold_calls >= 200,
            "control must witness the immediate entries"
        );
        assert!(
            cold_calls < 210,
            "non-candidate names caused {cold_calls} lstats"
        );
        LSTAT_CALLS.with(|calls| calls.set(0));
        let start = std::time::Instant::now();
        let deferred = enumerate_candidates_filtered(std::slice::from_ref(&root), &[], |_| false);
        let deferred_calls = LSTAT_CALLS.with(|calls| calls.get());
        eprintln!("enumeration cost: cold={cold_calls} lstat/{cold_us}us deferred={deferred_calls} lstat/{}us", start.elapsed().as_micros());
        assert!(deferred.candidates.is_empty());
        assert!(
            deferred_calls < 10,
            "deferred directory caused {deferred_calls} lstats"
        );
        // A deferral carries no witness forward: the next inspection must see new activity.
        fs::write(task.join("new-entry"), "live work").unwrap();
        let fresh = enumerate_candidates_filtered(std::slice::from_ref(&root), &[], |_| true);
        assert!(fresh.candidates[0]
            .entries
            .0
            .contains_key(OsStr::new("new-entry")));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn reclaim_marker_heavy_container_keeps_candidates_without_marker_stats() {
        let root = temp_root("marker-heavy-enumeration");
        for id in ["bg_first", "bg_second"] {
            let task = root.join(id);
            fs::create_dir(&task).unwrap();
            fs::write(task.join(".git"), "gitdir: fixture").unwrap();
            fs::create_dir_all(task.join("target/debug/deep/deeper")).unwrap();
            for n in 0..100 {
                fs::write(
                    task.join(format!("target/debug/deep/deeper/object-{n}")),
                    "x",
                )
                .unwrap();
            }
        }
        for n in 0..512 {
            fs::write(root.join(format!("bg_{n:016x}.reclaimed")), "{}\n").unwrap();
        }
        let canonical = fs::canonicalize(&root).unwrap();
        LSTAT_CALLS.with(|calls| calls.set(0));
        // The previous walker statted every bg_ sibling before checking its kind,
        // then separately read candidate identity and directory age metadata.
        let mut before = Vec::new();
        canonical_container(&root).unwrap();
        canonical_container(&root).unwrap();
        for entry in fs::read_dir(&root).unwrap().flatten() {
            let path = entry.path();
            let metadata = lstat(&path).unwrap();
            if !metadata.is_dir() {
                continue;
            }
            let task_id = parse_background_task_id(&entry.file_name()).unwrap();
            let identity = file_identity(&path).unwrap();
            let (newest_mtime_ms, entries) = witness_directory(&path).unwrap();
            before.push(DiskTruthCandidate {
                canonical_root: canonical.clone(),
                path: fs::canonicalize(path).unwrap(),
                task_id,
                identity,
                newest_mtime_ms,
                entries,
                pool: PoolClassification::Unchecked,
            });
        }
        let before_calls = LSTAT_CALLS.with(|calls| calls.get());
        LSTAT_CALLS.with(|calls| calls.set(0));
        let mut after = enumerate_candidates_filtered(std::slice::from_ref(&root), &[], |_| true);
        let after_calls = LSTAT_CALLS.with(|calls| calls.get());
        before.sort_by(|a, b| a.path.cmp(&b.path));
        after.candidates.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(
            after.candidates, before,
            "identity, age and safety witnesses stay identical"
        );
        assert!(after.diagnostics.is_empty());
        assert_eq!(before_calls, 524);
        assert_eq!(
            after_calls, 8,
            "only containers, candidates and immediate entries need lstat"
        );
        eprintln!("marker-heavy enumeration: before={before_calls} lstat after={after_calls} lstat; 2 candidates, 200 deep target entries untouched");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn provisional_derivation_matches_the_registry_blake3_contract() {
        assert_eq!(
            derive_project_id("abc"),
            "pj-implicit1-6437b3ac38465133",
            "the shared fallback is BLAKE3's first sixteen lowercase hex bytes"
        );
    }

    #[test]
    fn canonical_project_query_refuses_relative_origins_before_lookup() {
        assert_eq!(
            canonical_project_query(Path::new("relative/project")),
            Err(CanonicalProjectQueryError::InvalidOrigin)
        );
    }

    #[test]
    fn mutation_proof_vanished_root_remains_positively_unclassifiable() {
        let root = temp_root("project-query-vanished");
        let origin = root.join("vanished");

        assert_eq!(
            canonical_project_query(&origin),
            Err(CanonicalProjectQueryError::OriginUnclassifiable)
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn metadata_faults_are_retryable_but_not_found_is_terminal() {
        assert_eq!(
            classify_metadata_error(std::io::Error::from(std::io::ErrorKind::NotFound)),
            CanonicalProjectQueryError::OriginUnclassifiable
        );
        assert_eq!(
            classify_metadata_error(std::io::Error::from(std::io::ErrorKind::Other)),
            CanonicalProjectQueryError::CanonicalQueryFailure
        );
    }

    #[test]
    fn canonical_project_query_rejects_a_non_directory_origin() {
        let root = temp_root("project-query-file");
        let origin = root.join("origin-file");
        fs::write(&origin, b"not a directory").unwrap();
        assert_eq!(
            canonical_project_query(&origin),
            Err(CanonicalProjectQueryError::OriginUnclassifiable)
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn parser_rejects_prefix_guessing_and_ambiguity() {
        assert_eq!(
            parse_background_task_id(OsStr::new("bg_alpha-1")).unwrap(),
            "bg_alpha-1"
        );
        assert!(parse_background_task_id(OsStr::new("bg_")).is_err());
        assert!(parse_background_task_id(OsStr::new("bg_alpha_bg_beta")).is_err());
        assert!(parse_background_task_id(OsStr::new("bg_alpha/escape")).is_err());
        assert!(parse_background_task_id(OsStr::new("not-bg_alpha")).is_err());
        assert_eq!(
            parse_evidence_consult_id(OsStr::new(
                "evidence-ct-01234567-89ab-4cde-8f01-23456789abcd-deadbeefdeadbeef"
            ))
            .unwrap(),
            "ct_01234567-89ab-4cde-8f01-23456789abcd"
        );
        assert!(parse_evidence_consult_id(OsStr::new("evidence-ct-open-short")).is_err());
    }

    #[test]
    fn enumeration_is_disk_truth_and_accepts_the_existing_hash_container_layout() {
        let root = temp_root("layout");
        let container = root.join("0123456789abcdef");
        fs::create_dir_all(container.join("bg_terminal")).unwrap();
        fs::create_dir_all(root.join("bg_direct")).unwrap();
        fs::create_dir_all(container.join("pool-1")).unwrap();
        fs::create_dir_all(
            container.join("evidence-ct-01234567-89ab-4cde-8f01-23456789abcd-feedfacefeedface"),
        )
        .unwrap();
        fs::write(container.join("bg_terminal").join("fresh"), b"x").unwrap();
        let report = enumerate_candidates(std::slice::from_ref(&root), &[]);
        let mut ids = report
            .candidates
            .iter()
            .map(|candidate| candidate.task_id.as_str())
            .collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, ["bg_direct", "bg_terminal"]);
        assert_eq!(
            report
                .evidence_candidates
                .iter()
                .map(|candidate| candidate.consult_id.as_str())
                .collect::<Vec<_>>(),
            ["ct_01234567-89ab-4cde-8f01-23456789abcd"]
        );
        assert!(report.diagnostics.is_empty(), "{:#?}", report.diagnostics);
        assert!(!report
            .candidates
            .iter()
            .any(|candidate| { candidate.path == Path::new(&container).join("pool-1") }));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn evidence_enumeration_reports_a_vanished_container() {
        let root = temp_root("vanished-evidence-container");
        let container = root.join("0123456789abcdef");
        fs::create_dir_all(&container).unwrap();
        let canonical = fs::canonicalize(&container).unwrap();
        fs::remove_dir(&container).unwrap();

        let mut diagnostics = Vec::new();
        let candidates = enumerate_evidence_container(&container, &canonical, &mut diagnostics);

        assert!(candidates.is_empty());
        assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
        assert_eq!(diagnostics[0].path, container);
        assert_eq!(diagnostics[0].task_id, None);
        assert_eq!(diagnostics[0].check, "evidence_directory_walk");
        assert!(!diagnostics[0].error.is_empty());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn gone_pool_registration_never_vetoes_classification() {
        // "Filling" pool rows can point at deleted directories. If classification failed on
        // the first registration it can't resolve, every candidate on the machine would be
        // refused reclaim. A gone registration is skipped; the candidate still classifies
        // against the remaining live slots.
        let root = temp_root("gone-pool");
        let container = root.join("0123456789abcdef");
        let live_slot = container.join("bg_pool");
        fs::create_dir_all(&live_slot).unwrap();
        let candidate_dir = container.join("bg_candidate");
        fs::create_dir_all(&candidate_dir).unwrap();
        let report = enumerate_candidates(std::slice::from_ref(&root), &[]);
        let candidate = report
            .candidates
            .iter()
            .find(|candidate| candidate.task_id == "bg_candidate")
            .unwrap();

        let gone_slot = container.join("pool-gone");
        let pools = vec![gone_slot, live_slot.clone()];
        assert_eq!(
            classify_pool_path(candidate, &pools).unwrap(),
            PoolClassification::NotPool
        );

        // And a candidate that IS the live slot still classifies as a pool slot
        // even with the gone registration listed first.
        let slot_candidate = report
            .candidates
            .iter()
            .find(|candidate| candidate.task_id == "bg_pool")
            .unwrap();
        assert_eq!(
            classify_pool_path(slot_candidate, &pools).unwrap(),
            PoolClassification::PoolSlot
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn revalidation_detects_inode_replacement_and_immediate_age_changes() {
        let root = temp_root("race");
        let container = root.join("0123456789abcdef");
        let path = container.join("bg_race");
        fs::create_dir_all(&path).unwrap();
        let report = enumerate_candidates(std::slice::from_ref(&root), &[]);
        let candidate = report
            .candidates
            .into_iter()
            .find(|candidate| candidate.task_id == "bg_race")
            .unwrap();
        fs::remove_dir_all(&path).unwrap();
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("new"), b"replacement").unwrap();
        // The replacement's newest-entry mtime must land in a different millisecond
        // than the snapshot or the age check cannot see the change: on tmpfs-backed
        // Linux CI the whole remove/create/write sequence fits inside one clock
        // tick, and the inode arm alone does not fire when the allocator reuses
        // the freed inode number (observed on ext4). Backdate instead of sleeping,
        // and backdate the DIRECTORY as well as the file: the check takes the MAX
        // over the dir and its immediate entries, so a fresh dir mtime alone masks
        // a backdated file.
        let backdated = std::time::SystemTime::now() - std::time::Duration::from_secs(5);
        let file = fs::File::options()
            .write(true)
            .open(path.join("new"))
            .unwrap();
        file.set_times(std::fs::FileTimes::new().set_modified(backdated))
            .unwrap();
        set_mtime(&path, backdated);
        assert!(revalidate_candidate(&candidate).is_err());
        let _ = fs::remove_dir_all(root);
    }

    /// A witnessed candidate with three immediate entries: a file, a subdirectory, a symlink.
    fn witnessed_candidate(name: &str) -> (PathBuf, DiskTruthCandidate) {
        let root = temp_root(name);
        let path = root.join("0123456789abcdef").join("bg_witness");
        fs::create_dir_all(path.join("src")).unwrap();
        fs::write(path.join("tracked.txt"), b"witnessed").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink("tracked.txt", path.join("link")).unwrap();
        #[cfg(windows)]
        crate::worktree::hydration_fs::windows::junction_for_test(
            &path.join("src"),
            &path.join("link"),
        );
        let candidate = enumerate_candidates(std::slice::from_ref(&root), &[])
            .candidates
            .into_iter()
            .find(|candidate| candidate.task_id == "bg_witness")
            .unwrap();
        assert_eq!(candidate.entries.0.len(), 3);
        assert!(revalidate_candidate(&candidate).is_ok());
        (root, candidate)
    }

    fn set_mtime(path: &Path, modified: SystemTime) {
        #[cfg(unix)]
        let file = fs::File::open(path).unwrap();
        #[cfg(windows)]
        let file = open_windows_entry(
            path,
            windows_sys::Win32::Storage::FileSystem::FILE_WRITE_ATTRIBUTES,
        )
        .unwrap();
        file.set_times(fs::FileTimes::new().set_modified(modified))
            .unwrap();
    }

    fn refusal(candidate: &DiskTruthCandidate) -> String {
        revalidate_candidate(candidate).expect_err("a persisting change must refuse")
    }

    #[test]
    fn revalidation_accepts_a_transient_entry_that_only_moved_the_directory_mtime() {
        let (root, candidate) = witnessed_candidate("transient");
        // Not an `mds` tracking name, so only the transient nature of the entry is exercised.
        let transient = candidate.path.join("transient-entry.tmp");
        fs::write(&transient, b"").unwrap();
        fs::remove_file(&transient).unwrap();
        set_mtime(
            &candidate.path,
            UNIX_EPOCH
                + std::time::Duration::from_millis((candidate.newest_mtime_ms + 1_000) as u64),
        );
        assert_ne!(
            newest_immediate_entry_mtime_ms(&candidate.path).unwrap(),
            candidate.newest_mtime_ms,
            "the transient entry moved the directory mtime, which the old witness refused"
        );
        let revalidated = revalidate_candidate(&candidate).expect("nothing persisted");
        assert_eq!(
            revalidated.newest_mtime_ms, candidate.newest_mtime_ms,
            "the age anchor stays the witnessed one"
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn revalidation_refuses_a_created_entry() {
        let (root, candidate) = witnessed_candidate("created");
        fs::write(candidate.path.join("new-work.txt"), b"edit").unwrap();
        assert!(refusal(&candidate).contains("created new-work.txt"));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn revalidation_refuses_a_deleted_entry() {
        let (root, candidate) = witnessed_candidate("deleted");
        fs::remove_file(candidate.path.join("tracked.txt")).unwrap();
        assert!(refusal(&candidate).contains("deleted tracked.txt"));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn revalidation_refuses_a_renamed_entry() {
        let (root, candidate) = witnessed_candidate("renamed");
        fs::rename(
            candidate.path.join("tracked.txt"),
            candidate.path.join("moved.txt"),
        )
        .unwrap();
        let error = refusal(&candidate);
        assert!(
            error.contains("deleted tracked.txt") && error.contains("created moved.txt"),
            "{error}"
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn revalidation_refuses_an_edited_entry() {
        let (root, candidate) = witnessed_candidate("edited");
        let file = candidate.path.join("tracked.txt");
        let witnessed = candidate.entries.0[OsStr::new("tracked.txt")].modified;
        fs::write(&file, b"edited in place").unwrap();
        // Guarantee a distinct mtime even when the edit lands in the same clock tick.
        set_mtime(&file, witnessed + std::time::Duration::from_secs(1));
        assert!(refusal(&candidate).contains("modified tracked.txt (+1000ms)"));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn revalidation_refuses_an_edit_inside_an_immediate_subdirectory() {
        let (root, candidate) = witnessed_candidate("nested");
        let witnessed = candidate.entries.0[OsStr::new("src")].modified;
        fs::write(candidate.path.join("src").join("lib.rs"), b"new").unwrap();
        set_mtime(
            &candidate.path.join("src"),
            witnessed + std::time::Duration::from_secs(1),
        );
        assert!(refusal(&candidate).contains("modified src (+1000ms)"));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn revalidation_refuses_a_replaced_entry_with_the_same_mtime() {
        let (root, candidate) = witnessed_candidate("replaced");
        let witnessed = candidate.entries.0[OsStr::new("tracked.txt")].modified;
        // An atomic save: the replacement exists before the rename, so it is a different inode,
        // and it carries the original mtime so only its identity differs.
        let replacement = candidate.path.join("tracked.txt.tmp");
        fs::write(&replacement, b"replaced").unwrap();
        set_mtime(&replacement, witnessed);
        fs::rename(&replacement, candidate.path.join("tracked.txt")).unwrap();
        assert!(refusal(&candidate).contains("replaced tracked.txt"));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn revalidation_refuses_an_entry_whose_type_changed() {
        let (root, candidate) = witnessed_candidate("retyped");
        #[cfg(unix)]
        fs::remove_file(candidate.path.join("link")).unwrap();
        #[cfg(windows)]
        fs::remove_dir(candidate.path.join("link")).unwrap();
        fs::create_dir(candidate.path.join("link")).unwrap();
        assert!(refusal(&candidate).contains("type changed link (Symlink to Directory)"));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn rewitness_accepts_a_deliberate_write_and_still_refuses_a_later_edit() {
        let (root, mut candidate) = witnessed_candidate("rewitness");
        fs::remove_dir_all(candidate.path.join("src")).unwrap();
        assert!(refusal(&candidate).contains("deleted src"));
        rewitness_candidate(&mut candidate).unwrap();
        assert!(revalidate_candidate(&candidate).is_ok());
        fs::write(candidate.path.join("after.txt"), b"edit").unwrap();
        assert!(refusal(&candidate).contains("created after.txt"));
        let _ = fs::remove_dir_all(root);
    }

    const MDS_TRACKING_NAME: &str =
        "TRACK.IMPORTED.AAAAAAAA-1111-4111-8111-AAAAAAAAAAAA-1-Spotlight";

    #[test]
    fn spotlight_tracking_names_match_only_the_whole_mds_form() {
        assert!(is_spotlight_tracking_entry(OsStr::new(MDS_TRACKING_NAME)));
        assert!(is_spotlight_tracking_entry(OsStr::new(
            "TRACK.IMPORTED.BBBBBBBB-2222-4222-8222-BBBBBBBBBBBB-12-Spotlight"
        )));
        for near_miss in [
            "TRACK.IMPORTED.aaaaaaaa-1111-4111-8111-aaaaaaaaaaaa-1-Spotlight",
            "TRACK.IMPORTED.AAAAAAAA-1111-4111-8111-AAAAAAAAAAAA-1-Spotlight.txt",
            "xTRACK.IMPORTED.AAAAAAAA-1111-4111-8111-AAAAAAAAAAAA-1-Spotlight",
            "TRACK.IMPORTED.AAAAAAAA-1111-4111-8111-AAAAAAAAAAA-1-Spotlight",
            "TRACK.IMPORTED.AAAAAAAA-1111-4111-8111-AAAAAAAAAAAA--Spotlight",
            "TRACK.IMPORTED.AAAAAAAA-1111-4111-8111-AAAAAAAAAAAA-1a-Spotlight",
            "TRACK.IMPORTED.AAAAAAAA111141118111AAAAAAAAAAAA-1-Spotlight",
            "TRACK.IMPORTED.AAAAAAAA-1111-4111-8111-AAAAAAAAAAAA-1-spotlight",
            "TRACK.IMPORTED.notes",
        ] {
            assert!(
                !is_spotlight_tracking_entry(OsStr::new(near_miss)),
                "{near_miss}"
            );
        }
    }

    #[test]
    fn revalidation_ignores_an_mds_tracking_entry_present_at_the_witness() {
        let root = temp_root("mds-at-witness");
        let path = root.join("0123456789abcdef").join("bg_witness");
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("tracked.txt"), b"witnessed").unwrap();
        fs::write(path.join(MDS_TRACKING_NAME), b"").unwrap();
        let candidate = enumerate_candidates(std::slice::from_ref(&root), &[])
            .candidates
            .into_iter()
            .find(|candidate| candidate.task_id == "bg_witness")
            .unwrap();
        fs::remove_file(path.join(MDS_TRACKING_NAME)).unwrap();
        assert!(revalidate_candidate(&candidate).is_ok());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn revalidation_ignores_an_mds_tracking_entry_created_after_the_witness() {
        let (root, candidate) = witnessed_candidate("mds-after-witness");
        fs::write(candidate.path.join(MDS_TRACKING_NAME), b"").unwrap();
        assert!(revalidate_candidate(&candidate).is_ok());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn revalidation_refuses_a_near_miss_of_the_mds_tracking_name() {
        let (root, candidate) = witnessed_candidate("mds-near-miss");
        let near_miss = format!("{MDS_TRACKING_NAME}.txt");
        fs::write(candidate.path.join(&near_miss), b"worker file").unwrap();
        assert!(refusal(&candidate).contains(&format!("created {near_miss}")));
        let _ = fs::remove_dir_all(root);
    }
}
