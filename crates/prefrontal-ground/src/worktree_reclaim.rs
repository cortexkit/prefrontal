//! Safety decisions for the disk-truth worktree janitor.
//!
//! This module is intentionally store-agnostic. The store annotates a filesystem candidate with
//! `Present`, `Absent`, `LookupFailed`, or a resumable-task hold; only a proven absent row is treated
//! as rowless, while a store error is never turned into absence. Repeat this decision after acquiring
//! its operation guard and immediately before destructive work.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use crate::disk_truth::{self, DiskTruthCandidate, EvidenceWorktreeCandidate};
use crate::worktree::TaskWorktree;

/// A successfully absent task row is not enough evidence to delete recent filesystem activity.
pub const ABSENT_TASK_MIN_AGE_MS: i64 = 72 * 60 * 60 * 1000;

/// Prune expired reclaim markers and orphaned hydration files in one worktree container.
pub fn prune_stale_reclaim_markers(parent_dir: &Path) {
    let mut remaining = usize::MAX;
    prune_stale_reclaim_sidecars_bounded(parent_dir, &mut remaining);
}

/// Share a deletion budget across containers; leftover files are retried on the next pass.
pub fn prune_stale_reclaim_sidecars_bounded(parent_dir: &Path, remaining: &mut usize) {
    const MARKER_TTL_MS: u128 = 7 * 24 * 60 * 60 * 1000;
    let Ok(entries) = std::fs::read_dir(parent_dir) else {
        return;
    };
    for entry in entries.flatten() {
        if *remaining == 0 {
            break;
        }
        let name = entry.file_name();
        let (ttl, checkout) = if Path::new(&name)
            .extension()
            .is_some_and(|ext| ext == "reclaimed")
        {
            (MARKER_TTL_MS, None)
        } else if let Some(checkout) = name.to_str().and_then(hydration_sidecar_checkout_name) {
            (ABSENT_TASK_MIN_AGE_MS as u128, Some(checkout))
        } else {
            continue;
        };
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        let stale = metadata
            .modified()
            .ok()
            .and_then(|mtime| mtime.elapsed().ok())
            .is_some_and(|age| age.as_millis() > ttl);
        // Check for absence immediately before unlinking, keeping even a dangling checkout link.
        if stale
            && checkout.is_none_or(|name| {
                metadata.is_file() && path_entry_is_absent(&parent_dir.join(name))
            })
            && std::fs::remove_file(entry.path()).is_ok()
        {
            *remaining -= 1;
        }
    }
}

fn hydration_sidecar_checkout_name(name: &str) -> Option<&str> {
    name.strip_suffix(".hydrated").or_else(|| {
        let (checkout, writer) = name.rsplit_once(".hydrated.tmp-")?;
        let (pid, nonce) = writer.split_once('-')?;
        (pid.parse::<u32>().is_ok() && nonce.parse::<u64>().is_ok()).then_some(checkout)
    })
}

pub fn path_entry_is_absent(path: &Path) -> bool {
    matches!(std::fs::symlink_metadata(path), Err(error) if error.kind() == std::io::ErrorKind::NotFound)
}

/// A dangling `.git` link or an inspection error is not proof of Git's absence.
pub fn git_free_reclaim_candidate(path: &Path, worktree: Option<&TaskWorktree>) -> bool {
    use std::{fs::symlink_metadata, io::ErrorKind::NotFound};

    if worktree.is_some_and(|wt| wt.recorded_execution_binding().is_some())
        || !matches!(symlink_metadata(path.join(".git")), Err(error) if error.kind() == NotFound)
    {
        return false;
    }
    match (
        symlink_metadata(path.join("HEAD")),
        symlink_metadata(path.join("objects")),
    ) {
        (Ok(_), Ok(_)) => false,
        (Err(error), _) if error.kind() != NotFound => false,
        (_, Err(error)) if error.kind() != NotFound => false,
        _ => true,
    }
}

/// A stale linked-worktree pointer is disk evidence, not proof that a task is dead. Callers must
/// still check task/pool ownership and the orphan age floor before removing the directory.
/// This form lists the repository's registrations afresh; a reclaim pass shares one listing per
/// repository through `has_missing_worktree_registration_in`.
pub fn has_missing_worktree_registration(candidate: &DiskTruthCandidate) -> bool {
    has_missing_worktree_registration_in(candidate, &mut RegistrationListings::default())
}

/// `has_missing_worktree_registration`, answered from the pass's shared registration listings.
pub fn has_missing_worktree_registration_in(
    candidate: &DiskTruthCandidate,
    listings: &mut RegistrationListings,
) -> bool {
    if disk_truth::revalidate_candidate_identity(candidate).is_err() {
        return false;
    }
    let git_file = candidate.path.join(".git");
    if !std::fs::symlink_metadata(&git_file).is_ok_and(|metadata| metadata.is_file()) {
        return false;
    }
    let Ok(contents) = std::fs::read_to_string(git_file) else {
        return false;
    };
    let Some(git_dir) = contents.trim().strip_prefix("gitdir: ") else {
        return false;
    };
    let git_dir = candidate.path.join(git_dir);
    // Ordinary repositories and malformed pointers are not linked worker checkouts.
    if git_dir.parent().and_then(Path::file_name) != Some(std::ffi::OsStr::new("worktrees")) {
        return false;
    }
    match std::fs::symlink_metadata(&git_dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {
            let Some(common) = git_dir.parent().and_then(Path::parent) else {
                return false;
            };
            // A listing git could not produce is not evidence of a lost registration.
            listings
                .registers(
                    RepositoryKey::CommonDir(common.to_path_buf()),
                    &candidate.path,
                )
                .is_ok_and(|registered| !registered)
        }
        _ => false,
    }
}

/// Which repository a registration listing describes. Keyed by the common Git directory when
/// it can be found from the filesystem, so a task row's `repoRoot` and a checkout's `.git`
/// pointer into the same repository share one listing.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum RepositoryKey {
    /// The repository's common Git directory, listed with `git --git-dir`.
    CommonDir(PathBuf),
    /// A repository root whose Git directory could not be found without git, listed with `git -C`.
    Root(PathBuf),
}

impl RepositoryKey {
    /// Find the common Git directory of the repository rooted at `repo_root` from its `.git`
    /// entry alone: a directory is the common directory itself, a `gitdir:` pointer names a
    /// linked worktree's administrative directory whose `commondir` file leads back to it.
    fn for_repo_root(repo_root: &str) -> Self {
        let root = prefrontal_core::stored_path::resolve_stored_path(repo_root);
        let dot_git = root.join(".git");
        let common = match std::fs::symlink_metadata(&dot_git) {
            Ok(metadata) if metadata.is_dir() => Some(dot_git),
            Ok(metadata) if metadata.is_file() => {
                std::fs::read_to_string(&dot_git).ok().and_then(|contents| {
                    let admin = root.join(contents.trim().strip_prefix("gitdir: ")?);
                    match std::fs::read_to_string(admin.join("commondir")) {
                        Ok(common) => Some(admin.join(common.trim())),
                        Err(_) => Some(admin),
                    }
                })
            }
            _ => None,
        };
        match common {
            Some(common) => Self::CommonDir(common),
            None => Self::Root(root),
        }
    }

    /// Canonical form, so two spellings of one repository share a listing.
    fn canonical(self) -> Self {
        match self {
            Self::CommonDir(path) => Self::CommonDir(std::fs::canonicalize(&path).unwrap_or(path)),
            Self::Root(path) => Self::Root(std::fs::canonicalize(&path).unwrap_or(path)),
        }
    }
}

/// One registered worktree path, with its canonical form resolved once per listing.
struct RegisteredPath {
    raw: PathBuf,
    canonical: Option<PathBuf>,
}

/// The parsed `git worktree list --porcelain` answers of one reclaim pass. Each repository is
/// listed at most once per pass, however many of its checkouts the pass examines; a failed
/// listing is remembered too, so a broken repository costs one git process per pass rather than
/// one per checkout. Build a fresh value for each pass: a listing is a snapshot, and a later
/// pass must see registrations added or removed since.
#[derive(Default)]
pub struct RegistrationListings {
    listings: HashMap<RepositoryKey, Result<Vec<RegisteredPath>, String>>,
}

impl RegistrationListings {
    /// Whether the repository `key` names registers `path` as any worktree.
    fn registers(&mut self, key: RepositoryKey, path: &Path) -> Result<bool, String> {
        let key = key.canonical();
        let listing = self
            .listings
            .entry(key.clone())
            .or_insert_with(|| list_registered_worktrees(&key));
        let registered = listing.as_ref().map_err(Clone::clone)?;
        let canonical = std::fs::canonicalize(path).ok();
        Ok(registered.iter().any(|entry| {
            entry.raw == path
                || (entry.canonical.is_some() && entry.canonical == canonical)
                || entry.canonical.as_deref() == Some(path)
        }))
    }
}

fn list_registered_worktrees(key: &RepositoryKey) -> Result<Vec<RegisteredPath>, String> {
    let (directory, mut command) = match key {
        RepositoryKey::CommonDir(common) => {
            let mut command = crate::worktree::core_git_command(common);
            command.arg("--git-dir").arg(if cfg!(windows) {
                Path::new(".")
            } else {
                common
            });
            (common, command)
        }
        RepositoryKey::Root(root) => (root, crate::worktree::core_git_command(root)),
    };
    crate::worktree::note_git_command(&directory.to_string_lossy(), &["worktree", "list"]);
    command.args(["worktree", "list", "--porcelain"]);
    let output = crate::worktree::run_core_git_command(command)
        .map_err(|error| format!("git worktree list: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "git worktree list: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| line.strip_prefix("worktree "))
        .map(|path| RegisteredPath {
            raw: PathBuf::from(path),
            canonical: std::fs::canonicalize(path).ok(),
        })
        .collect())
}

/// Lost registrations cannot pass Git preservation/finalization. Reclaim only the directory,
/// keeping its branch, after the same live/resume/pool checks and a full 72 hours of disk quiet.
pub fn admit_missing_registration_candidate(
    candidate: DiskTruthCandidate,
    mut task: TaskLookup,
    pool: PoolLookup,
    now_ms: i64,
    inactive_timeout_ms: i64,
    review_grace_ms: i64,
) -> Result<ReclaimAdmission, ReclaimRefusal> {
    if let TaskLookup::Present(annotation) = &mut task {
        annotation.finalized = false;
    }
    admit_candidate(
        candidate,
        task,
        pool,
        now_ms,
        if inactive_timeout_ms > 0 {
            inactive_timeout_ms.max(ABSENT_TASK_MIN_AGE_MS)
        } else {
            inactive_timeout_ms
        },
        review_grace_ms.max(ABSENT_TASK_MIN_AGE_MS),
    )
}

/// Reuse the lost-registration age floor without treating the husk as a Git checkout.
pub fn admit_finalized_husk(
    candidate: DiskTruthCandidate,
    task: TaskLookup,
    pool: PoolLookup,
    now_ms: i64,
    inactive_timeout_ms: i64,
    review_grace_ms: i64,
) -> Result<ReclaimAdmission, ReclaimRefusal> {
    let TaskLookup::FinalizedHusk(annotation) = task else {
        return Err(ReclaimRefusal::FinalizeOwnsCleanup);
    };
    admit_missing_registration_candidate(
        candidate,
        TaskLookup::Present(annotation),
        pool,
        now_ms,
        inactive_timeout_ms,
        review_grace_ms,
    )
}

/// The terminal disposition that selects a reclaim window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalClass {
    Completed,
    Other,
}

/// A task-row annotation used by the janitor. A terminal row can still be excluded when finalize
/// owns cleanup: finalize deletes the branch, while inactivity reclaim deliberately keeps it.
#[derive(Debug, Clone)]
pub struct TaskAnnotation {
    pub task_state_read: String,
    pub terminal: bool,
    pub terminal_class: Option<TerminalClass>,
    pub finalized: bool,
    pub worktree: Option<TaskWorktree>,
}

/// Choose the row-state inactivity window. Completed deliveries retain their directories through
/// human-variable review latency; other terminal work uses the shorter inactivity window, allowing
/// prompt revival before cleanup. Directories without a matching task row must also meet the minimum
/// age for orphaned directories before they can be reclaimed.
pub fn reclaim_inactivity_window_ms(
    task: Option<&TaskAnnotation>,
    inactive_timeout_ms: i64,
    review_grace_ms: i64,
) -> i64 {
    if task.is_some_and(|annotation| {
        annotation.terminal && annotation.terminal_class == Some(TerminalClass::Completed)
    }) {
        review_grace_ms
    } else {
        inactive_timeout_ms
    }
}

/// Task lookup with explicit holds for resumable work or manual recovery, and early release for carried
/// retries. `Absent` proves only that the checked store has no row and remains subject to the
/// orphan-age floor; neither a lookup failure
/// nor an unexpired resume hold can support admission.
#[derive(Debug, Clone)]
pub enum TaskLookup {
    Present(TaskAnnotation),
    /// Cleanup finished and the directory on disk contains no Git metadata.
    FinalizedHusk(TaskAnnotation),
    /// Age and ownership can be checked now; the worker's host must confirm that its session
    /// no longer exists before this checkout can be removed.
    DetachedCandidate(TaskAnnotation),
    /// The owner was notified; only a non-forced checkout removal may run.
    NotifiedCleanOverflow(TaskAnnotation),
    /// The interrupted attempt's work is already durable in its retry; directory age
    /// need not delay reclaim, but terminal-state, identity and pool fences still apply.
    CarriedRetry(TaskAnnotation),
    RetainedForResume,
    RetainedForManualRecovery,
    RetainedForUncarriedFiles,
    Absent,
    LookupFailed(String),
}

/// Three-valued consult lookup for a disk-discovered evidence checkout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvidenceConsultLookup {
    Present { terminal: bool, phase: String },
    Absent,
    LookupFailed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvidenceReclaimRefusal {
    ConsultIsOpen,
    AbsentRowTooYoung,
    ConsultLookupFailed,
}

/// Three-valued pool lookup. A pool slot must never be treated as an ordinary task directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolLookup {
    NotPool,
    PoolSlot,
    LookupFailed,
}

/// Why a disk candidate was not admitted for this pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReclaimRefusal {
    TooYoung,
    PoolSlot,
    TaskIsLive,
    ResumeRetention,
    ManualRecoveryRetention,
    UncarriedFilesRetention,
    FinalizeOwnsCleanup,
    TaskLookupFailed,
    PoolLookupFailed,
    InvalidTaskPointer,
}

/// The finalizer's cheap disk-truth decision before it re-admits a persisted cleanup row.
///
/// An absent directory or one the parent repository no longer registers cannot become removable
/// through another identical reclaim attempt, so the caller settles that row durably. In contrast,
/// a failed disk/Git lookup, a busy bridge lease, or an in-progress teardown can change and must
/// remain retryable; bridge and teardown checks happen after this pre-admission verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FinalizedReclaimPathVerdict {
    Admit,
    Settle { reason: &'static str },
    Retry { reason: String },
}

/// Classify the stable disk facts that can stop a finalized cleanup row from being re-admitted.
/// This form lists the repository's registrations afresh; a reclaim pass shares one listing per
/// repository through `finalized_reclaim_path_verdict_in`.
pub fn finalized_reclaim_path_verdict(worktree: &TaskWorktree) -> FinalizedReclaimPathVerdict {
    finalized_reclaim_path_verdict_in(worktree, &mut RegistrationListings::default())
}

/// `finalized_reclaim_path_verdict`, answered from the pass's shared registration listings.
pub fn finalized_reclaim_path_verdict_in(
    worktree: &TaskWorktree,
    listings: &mut RegistrationListings,
) -> FinalizedReclaimPathVerdict {
    match Path::new(&worktree.path).try_exists() {
        Ok(false) => {
            return FinalizedReclaimPathVerdict::Settle {
                reason: "path_absent",
            }
        }
        Ok(true) => {}
        Err(error) => {
            return FinalizedReclaimPathVerdict::Retry {
                reason: format!("path_inspection_failed: {error}"),
            }
        }
    }

    match listings.registers(
        RepositoryKey::for_repo_root(&worktree.repo_root),
        &prefrontal_core::stored_path::resolve_stored_path(&worktree.path),
    ) {
        Ok(true) => FinalizedReclaimPathVerdict::Admit,
        Ok(false) => FinalizedReclaimPathVerdict::Settle {
            reason: "not_registered_as_git_worktree",
        },
        Err(error) => FinalizedReclaimPathVerdict::Retry {
            reason: format!("worktree_registration_lookup_failed: {error}"),
        },
    }
}

/// A positive disk-truth admission. The candidate still needs a final revalidation before delete.
#[derive(Debug, Clone)]
pub struct ReclaimAdmission {
    pub candidate: DiskTruthCandidate,
    pub task: Option<TaskAnnotation>,
    pub task_state_read: String,
    pub window_applied_ms: i64,
    pub anchor_now_ms: i64,
    pub special: Option<SpecialReclaim>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpecialReclaim {
    Detached,
    CleanOverflow,
}

/// Render the evidence behind the disk-truth admission that immediately precedes cleanup.
pub fn disk_truth_admission_text(admission: &ReclaimAdmission) -> String {
    let age_ms = admission
        .anchor_now_ms
        .saturating_sub(admission.candidate.newest_mtime_ms);
    format!(
        "worktree reclaim admitted path={} task_id={} leg=disk-truth task_state_read={} window_applied_ms={} anchor_newest_mtime_ms={} anchor_now_ms={} mtime_age_ms={} store_checked=true",
        admission.candidate.path.display(),
        admission.candidate.task_id,
        admission.task_state_read,
        admission.window_applied_ms,
        admission.candidate.newest_mtime_ms,
        admission.anchor_now_ms,
        age_ms,
    )
}

/// Admit terminal consult evidence immediately; absent consult rows require the orphan age floor.
pub fn admit_evidence_candidate(
    candidate: EvidenceWorktreeCandidate,
    consult: EvidenceConsultLookup,
    now_ms: i64,
) -> Result<EvidenceWorktreeCandidate, EvidenceReclaimRefusal> {
    match consult {
        EvidenceConsultLookup::Present { terminal: true, .. } => Ok(candidate),
        EvidenceConsultLookup::Present {
            terminal: false, ..
        } => Err(EvidenceReclaimRefusal::ConsultIsOpen),
        EvidenceConsultLookup::Absent => {
            if disk_truth::is_mtime_old_enough(
                candidate.newest_mtime_ms,
                now_ms,
                ABSENT_TASK_MIN_AGE_MS,
            ) {
                Ok(candidate)
            } else {
                Err(EvidenceReclaimRefusal::AbsentRowTooYoung)
            }
        }
        EvidenceConsultLookup::LookupFailed(_) => Err(EvidenceReclaimRefusal::ConsultLookupFailed),
    }
}

/// Decide whether a candidate is conclusively eligible after the caller has performed successful
/// task and pool lookups.
pub fn admit_candidate(
    candidate: DiskTruthCandidate,
    task: TaskLookup,
    pool: PoolLookup,
    now_ms: i64,
    inactive_timeout_ms: i64,
    review_grace_ms: i64,
) -> Result<ReclaimAdmission, ReclaimRefusal> {
    let pool = match candidate.pool {
        disk_truth::PoolClassification::PoolSlot => PoolLookup::PoolSlot,
        disk_truth::PoolClassification::NotPool | disk_truth::PoolClassification::Unchecked => pool,
    };
    match pool {
        PoolLookup::NotPool => {}
        PoolLookup::PoolSlot => return Err(ReclaimRefusal::PoolSlot),
        PoolLookup::LookupFailed => return Err(ReclaimRefusal::PoolLookupFailed),
    }
    let carried_retry = matches!(&task, TaskLookup::CarriedRetry(_));
    let special = match &task {
        TaskLookup::DetachedCandidate(_) => Some(SpecialReclaim::Detached),
        TaskLookup::NotifiedCleanOverflow(_) => Some(SpecialReclaim::CleanOverflow),
        _ => None,
    };
    let (task, task_state_read) = match task {
        TaskLookup::Absent => (None, "absent".to_string()),
        TaskLookup::RetainedForResume => return Err(ReclaimRefusal::ResumeRetention),
        TaskLookup::RetainedForManualRecovery => {
            return Err(ReclaimRefusal::ManualRecoveryRetention)
        }
        TaskLookup::RetainedForUncarriedFiles => {
            return Err(ReclaimRefusal::UncarriedFilesRetention)
        }
        TaskLookup::Present(annotation)
        | TaskLookup::FinalizedHusk(annotation)
        | TaskLookup::CarriedRetry(annotation)
        | TaskLookup::DetachedCandidate(annotation)
        | TaskLookup::NotifiedCleanOverflow(annotation) => {
            if !annotation.terminal && special != Some(SpecialReclaim::Detached) {
                return Err(ReclaimRefusal::TaskIsLive);
            }
            if annotation.finalized && special != Some(SpecialReclaim::CleanOverflow) {
                return Err(ReclaimRefusal::FinalizeOwnsCleanup);
            }
            if let Some(worktree) = annotation.worktree.as_ref() {
                if worktree.path.is_empty() {
                    return Err(ReclaimRefusal::InvalidTaskPointer);
                }
            }
            let task_state_read = annotation.task_state_read.clone();
            (Some(annotation), task_state_read)
        }
        TaskLookup::LookupFailed(_) => return Err(ReclaimRefusal::TaskLookupFailed),
    };
    // The short timeout opts the whole inactivity backstop out; a zero review grace only removes
    // the extra completed-delivery delay when the backstop itself remains enabled.
    if inactive_timeout_ms <= 0 {
        return Err(ReclaimRefusal::TooYoung);
    }
    let mut timeout = if carried_retry {
        0
    } else {
        reclaim_inactivity_window_ms(task.as_ref(), inactive_timeout_ms, review_grace_ms)
    };
    if task.is_none() {
        // A missing row can mean either a retained orphan or a store pointed at the wrong fleet.
        // Fresh filesystem activity therefore refuses deletion even after the configured short
        // timeout; only a directory quiet for the conservative orphan floor may proceed.
        timeout = timeout.max(ABSENT_TASK_MIN_AGE_MS);
    }
    if !carried_retry && !disk_truth::is_old_enough(&candidate, now_ms, timeout) {
        return Err(ReclaimRefusal::TooYoung);
    }
    Ok(ReclaimAdmission {
        candidate,
        task,
        task_state_read,
        window_applied_ms: timeout,
        anchor_now_ms: now_ms,
        special,
    })
}

/// A row pointer is allowed to annotate a candidate only when it resolves to the same object. A
/// mismatched pointer is an ambiguity, not a reason to delete whichever directory shares the id.
pub fn task_pointer_matches_candidate(
    candidate: &DiskTruthCandidate,
    worktree: &TaskWorktree,
) -> Result<bool, String> {
    let pointer = Path::new(&worktree.path);
    let canonical_pointer = std::fs::canonicalize(pointer)
        .map_err(|error| format!("task worktree pointer cannot be canonicalized: {error}"))?;
    Ok(canonical_pointer == candidate.path)
}

/// A task can leave its planned directory behind when it adopts a pool slot. Require the
/// recorded slot to be absent, not merely impossible to resolve.
pub fn points_to_recycled_pool_slot(
    candidate: &DiskTruthCandidate,
    worktree: Option<&TaskWorktree>,
) -> bool {
    let Some(pointer) = worktree.map(|worktree| Path::new(&worktree.path)) else {
        return false;
    };
    candidate.task_id.starts_with("bg_")
        && pointer.is_absolute()
        && pointer
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix("pool-"))
            .is_some_and(|ordinal| {
                !ordinal.is_empty() && ordinal.bytes().all(|b| b.is_ascii_digit())
            })
        && path_entry_is_absent(pointer)
}

/// Return true when the row points to a recycled slot rather than this finalized husk.
pub fn validate_disk_reclaim_pointer(
    candidate: &DiskTruthCandidate,
    worktree: Option<&TaskWorktree>,
    finalized_husk: impl FnOnce() -> bool,
) -> Result<bool, String> {
    let Some(worktree) = worktree else {
        return Ok(false);
    };
    match task_pointer_matches_candidate(candidate, worktree) {
        Ok(true) => Ok(false),
        Ok(false) => Err("task worktree pointer names a different canonical directory".to_string()),
        Err(_) if points_to_recycled_pool_slot(candidate, Some(worktree)) && finalized_husk() => {
            Ok(true)
        }
        Err(error) => Err(error),
    }
}

pub fn git_link_is_broken(path: &Path) -> bool {
    let git = path.join(".git");
    if !std::fs::symlink_metadata(&git).is_ok_and(|metadata| metadata.is_file()) {
        return false;
    }
    std::fs::read_to_string(git).ok().and_then(|contents| {
        contents.trim().strip_prefix("gitdir: ").map(|gitdir| path.join(gitdir))
    }).is_some_and(|gitdir| matches!(std::fs::symlink_metadata(gitdir), Err(error) if error.kind() == std::io::ErrorKind::NotFound))
}

/// A broken `.git` link can't show which repository the checkout belongs to. Explicit release instead requires
/// the exact recorded path under the configured worktree root, with no symlinked path component.
/// Links inside the checkout are safe: directory removal unlinks them without following targets.
/// Refusals for releasing a checkout whose git link is broken. Every one is
/// raised before anything is removed.
pub fn broken_checkout_refusal_message(code: &str) -> &'static str {
    match code {
        "broken_checkout_recorded_path_mismatch" => "This checkout isn't at the path core recorded for the task, so core won't remove it. Nothing was removed. Check the folder, and remove it by hand if nothing in it is needed.",
        "broken_checkout_outside_container" => "This checkout is outside core's worktree folder, so core won't remove it. Nothing was removed. Check the folder, and remove it by hand if nothing in it is needed.",
        "broken_checkout_container_invalid" => "The checkout's path inside core's worktree folder isn't one core creates, so core won't remove it. Nothing was removed. Check the folder by hand.",
        "broken_checkout_path_unreadable" => "Core couldn't read a folder on the checkout's path, so it won't remove the checkout. Nothing was removed. Check that the path exists and is readable, then discard again.",
        "broken_checkout_symlink_escape" => "A folder on the checkout's path is a link, so removing it could reach outside core's worktree folder. Core won't remove it. Nothing was removed. Check the link, and remove the checkout by hand if nothing in it is needed.",
        "broken_checkout_git_link_invalid" => "Core can't confirm this checkout's git link is broken: its .git file is missing or unreadable, or the main repository still lists the checkout. Nothing was removed. Check the checkout with git, or remove it by hand if nothing in it is needed.",
        "broken_checkout_preservation_unavailable" => "Core couldn't list this checkout's uncommitted files against the task's saved commits, so it won't remove the checkout. Nothing was removed. Copy anything you need out of the folder, then remove it by hand.",
        _ => "Core won't remove this checkout. Nothing was removed. Check the folder by hand.",
    }
}

pub fn admit_broken_checkout(
    config: &crate::worktree::WorktreesConfig,
    task_id: &str,
    worktree: &TaskWorktree,
    path: &Path,
) -> Result<DiskTruthCandidate, crate::git_policy::execution_root::BindingRefusal> {
    let candidate = admit_recorded_checkout(config, task_id, worktree, path)?;
    if !git_link_is_broken(path) || !has_missing_worktree_registration(&candidate) {
        return Err(broken_checkout_refusal("broken_checkout_git_link_invalid"));
    }
    Ok(candidate)
}

fn broken_checkout_refusal(
    code: &'static str,
) -> crate::git_policy::execution_root::BindingRefusal {
    crate::git_policy::execution_root::BindingRefusal {
        code,
        message: broken_checkout_refusal_message(code).to_string(),
    }
}

/// The recorded folder of a task, only where core makes checkouts and reached through no link.
/// Nothing in such a folder tells whose it is once its Git files are gone, so a wrong path in the
/// task's row must not be enough to remove one.
pub fn admit_recorded_checkout(
    config: &crate::worktree::WorktreesConfig,
    task_id: &str,
    worktree: &TaskWorktree,
    path: &Path,
) -> Result<DiskTruthCandidate, crate::git_policy::execution_root::BindingRefusal> {
    let refuse = broken_checkout_refusal;
    if path != Path::new(&worktree.path) {
        return Err(refuse("broken_checkout_recorded_path_mismatch"));
    }
    let root = config
        .root
        .as_ref()
        .map(std::path::PathBuf::from)
        .unwrap_or_else(crate::worktree::default_worktree_root);
    let relative = path
        .strip_prefix(&root)
        .map_err(|_| refuse("broken_checkout_outside_container"))?;
    let mut checked = root.clone();
    for part in relative.components() {
        if !matches!(part, std::path::Component::Normal(_)) {
            return Err(refuse("broken_checkout_container_invalid"));
        }
        checked.push(part);
        if std::fs::symlink_metadata(&checked)
            .map_err(|_| refuse("broken_checkout_path_unreadable"))?
            .file_type()
            .is_symlink()
        {
            return Err(refuse("broken_checkout_symlink_escape"));
        }
    }
    let nested = config
        .reclaim_nested_containers
        .iter()
        .map(std::path::PathBuf::from)
        .collect::<Vec<_>>();
    disk_truth::recorded_cache_candidate(&root, &nested, task_id, path)
        .map_err(|_| refuse("broken_checkout_container_invalid"))
}

#[cfg(test)]
mod tests {
    #[test]
    fn reclaim_sidecar_sweep_spends_its_budget_only_on_old_orphans() {
        use std::{
            fs,
            time::{Duration, SystemTime},
        };

        let container = prefrontal_test_support::ScratchDir::new("worktree-reclaim-sidecars");
        let now = SystemTime::now();
        let floor = Duration::from_millis(super::ABSENT_TASK_MIN_AGE_MS as u64);
        let old = now - floor - Duration::from_secs(3600);
        let young = now - floor + Duration::from_secs(3600);
        let sidecar = |name, modified| {
            let path = container.join(name);
            fs::File::create(&path)
                .unwrap()
                .set_modified(modified)
                .unwrap();
            path
        };
        let orphan = sidecar("pool-7.hydrated", old);
        let orphan_temp = sidecar("bg_gone.hydrated.tmp-42-0", old);
        let existing = sidecar("pool-8.hydrated", old);
        let existing_temp = sidecar("pool-8.hydrated.tmp-42-1", old);
        let recent = sidecar("pool-9.hydrated", young);
        fs::create_dir(container.join("pool-8")).unwrap();

        let mut budget = 1;
        super::prune_stale_reclaim_sidecars_bounded(&container, &mut budget);
        assert_eq!(budget, 0);
        assert_ne!(
            orphan.exists(),
            orphan_temp.exists(),
            "one deletion per budget unit"
        );

        let mut budget = 2;
        super::prune_stale_reclaim_sidecars_bounded(&container, &mut budget);
        assert_eq!(budget, 1);
        assert!(!orphan.exists());
        assert!(!orphan_temp.exists());
        for path in [existing, existing_temp, recent] {
            assert!(path.is_file(), "must retain {}", path.display());
        }
    }

    use super::*;
    use crate::disk_truth::{enumerate_candidates, PoolClassification};
    use crate::worktree::TaskWorktree;
    use std::fs;

    const SHORT_TIMEOUT_MS: i64 = 60 * 60 * 1000;
    const REVIEW_GRACE_MS: i64 = 12 * 60 * 60 * 1000;

    fn completed_task(finalized: bool) -> TaskAnnotation {
        TaskAnnotation {
            task_state_read: "completed".to_string(),
            terminal: true,
            terminal_class: Some(TerminalClass::Completed),
            finalized,
            worktree: None,
        }
    }

    fn other_terminal_task() -> TaskAnnotation {
        TaskAnnotation {
            task_state_read: "cancelled".to_string(),
            terminal: true,
            terminal_class: Some(TerminalClass::Other),
            finalized: false,
            worktree: None,
        }
    }

    fn evidence_candidate(newest_mtime_ms: i64) -> EvidenceWorktreeCandidate {
        EvidenceWorktreeCandidate {
            canonical_root: std::path::PathBuf::from("/container"),
            path: std::path::PathBuf::from("/container/evidence-ct-unit-0000000000000000"),
            consult_id: "ct_unit".to_string(),
            identity: crate::disk_truth::FileIdentity {
                device: 1,
                inode: 1,
            },
            newest_mtime_ms,
            entries: Default::default(),
        }
    }

    /// The evidence sweep is three-valued on the consult lookup. A store read error
    /// must never admit a checkout: only a PROVEN absent row past the age floor, or a
    /// proven terminal consult, may. An unreadable row is not proof of absence.
    #[test]
    fn evidence_admission_refuses_open_young_absent_and_unreadable_consults() {
        let now = 10 * ABSENT_TASK_MIN_AGE_MS;
        let old = evidence_candidate(now - ABSENT_TASK_MIN_AGE_MS - 1);
        let young = evidence_candidate(now - 1);
        assert!(admit_evidence_candidate(
            old.clone(),
            EvidenceConsultLookup::Present {
                terminal: true,
                phase: "done".into()
            },
            now
        )
        .is_ok());
        assert_eq!(
            admit_evidence_candidate(
                old.clone(),
                EvidenceConsultLookup::Present {
                    terminal: false,
                    phase: "gather".into()
                },
                now
            )
            .unwrap_err(),
            EvidenceReclaimRefusal::ConsultIsOpen
        );
        assert!(admit_evidence_candidate(old.clone(), EvidenceConsultLookup::Absent, now).is_ok());
        assert_eq!(
            admit_evidence_candidate(young, EvidenceConsultLookup::Absent, now).unwrap_err(),
            EvidenceReclaimRefusal::AbsentRowTooYoung
        );
        assert_eq!(
            admit_evidence_candidate(
                old,
                EvidenceConsultLookup::LookupFailed("disk I/O error".into()),
                now
            )
            .unwrap_err(),
            EvidenceReclaimRefusal::ConsultLookupFailed
        );
    }

    fn candidate() -> (prefrontal_test_support::ScratchDir, DiskTruthCandidate) {
        let scratch = prefrontal_test_support::ScratchDir::new("alfonso-reclaim-unit");
        let root = scratch.path().to_path_buf();
        let container = root.join("0123456789abcdef");
        let path = container.join("bg_unit");
        fs::create_dir_all(&path).unwrap();
        let candidate = enumerate_candidates(std::slice::from_ref(&root), &[])
            .candidates
            .into_iter()
            .find(|candidate| candidate.task_id == "bg_unit")
            .unwrap();
        (scratch, candidate)
    }

    #[test]
    fn absent_task_requires_the_orphan_age_floor_but_lookup_failure_is_not_absence() {
        let (_scratch, candidate) = candidate();
        let candidate = candidate.with_pool(PoolClassification::NotPool);
        for now in [
            candidate.newest_mtime_ms,
            candidate.newest_mtime_ms + SHORT_TIMEOUT_MS,
        ] {
            assert!(matches!(
                admit_candidate(
                    candidate.clone(),
                    TaskLookup::Absent,
                    PoolLookup::NotPool,
                    now,
                    SHORT_TIMEOUT_MS,
                    REVIEW_GRACE_MS,
                ),
                Err(ReclaimRefusal::TooYoung)
            ));
        }

        let orphan_now = candidate.newest_mtime_ms + ABSENT_TASK_MIN_AGE_MS + 1;
        let rowless = admit_candidate(
            candidate.clone(),
            TaskLookup::Absent,
            PoolLookup::NotPool,
            orphan_now,
            SHORT_TIMEOUT_MS,
            REVIEW_GRACE_MS,
        )
        .expect("an absent directory older than the orphan floor remains reclaimable");
        assert_eq!(rowless.window_applied_ms, ABSENT_TASK_MIN_AGE_MS);
        assert!(matches!(
            admit_candidate(
                candidate,
                TaskLookup::LookupFailed("sqlite busy".to_string()),
                PoolLookup::NotPool,
                orphan_now,
                SHORT_TIMEOUT_MS,
                REVIEW_GRACE_MS,
            ),
            Err(ReclaimRefusal::TaskLookupFailed)
        ));
    }

    #[test]
    fn live_and_pool_candidates_are_refused() {
        let (_scratch, candidate) = candidate();
        let now = candidate.newest_mtime_ms + SHORT_TIMEOUT_MS;
        assert!(matches!(
            admit_candidate(
                candidate.clone(),
                TaskLookup::Present(TaskAnnotation {
                    task_state_read: "running".to_string(),
                    terminal: false,
                    terminal_class: None,
                    finalized: false,
                    worktree: None,
                }),
                PoolLookup::NotPool,
                now,
                SHORT_TIMEOUT_MS,
                REVIEW_GRACE_MS,
            ),
            Err(ReclaimRefusal::TaskIsLive)
        ));
        assert!(matches!(
            admit_candidate(
                candidate,
                TaskLookup::Absent,
                PoolLookup::PoolSlot,
                now,
                SHORT_TIMEOUT_MS,
                REVIEW_GRACE_MS,
            ),
            Err(ReclaimRefusal::PoolSlot)
        ));
    }

    #[test]
    fn completed_delivery_at_61_minutes_is_not_admitted() {
        let (_scratch, candidate) = candidate();
        let now = candidate.newest_mtime_ms + SHORT_TIMEOUT_MS + 60_000;

        assert!(matches!(
            admit_candidate(
                candidate,
                TaskLookup::Present(completed_task(false)),
                PoolLookup::NotPool,
                now,
                SHORT_TIMEOUT_MS,
                REVIEW_GRACE_MS,
            ),
            Err(ReclaimRefusal::TooYoung)
        ));
    }

    #[test]
    fn completed_delivery_past_review_grace_is_admitted() {
        let (_scratch, candidate) = candidate();
        let now = candidate.newest_mtime_ms + REVIEW_GRACE_MS + 1;

        assert!(admit_candidate(
            candidate,
            TaskLookup::Present(completed_task(false)),
            PoolLookup::NotPool,
            now,
            SHORT_TIMEOUT_MS,
            REVIEW_GRACE_MS,
        )
        .is_ok());
    }

    #[test]
    fn cancelled_or_errored_task_at_61_minutes_is_admitted() {
        let (_scratch, candidate) = candidate();
        let now = candidate.newest_mtime_ms + SHORT_TIMEOUT_MS + 60_000;

        assert!(admit_candidate(
            candidate,
            TaskLookup::Present(other_terminal_task()),
            PoolLookup::NotPool,
            now,
            SHORT_TIMEOUT_MS,
            REVIEW_GRACE_MS,
        )
        .is_ok());
    }

    #[test]
    fn carried_retry_releases_fresh_directory_without_bypassing_reclaim_fences() {
        let (_scratch, candidate) = candidate();
        let now = candidate.newest_mtime_ms;
        let annotation = other_terminal_task();
        let admitted = admit_candidate(
            candidate.clone(),
            TaskLookup::CarriedRetry(annotation.clone()),
            PoolLookup::NotPool,
            now,
            SHORT_TIMEOUT_MS,
            REVIEW_GRACE_MS,
        )
        .expect("a carrying retry releases the old directory without an inactivity wait");
        assert_eq!(admitted.window_applied_ms, 0);
        let check = |task, pool, timeout| {
            admit_candidate(
                candidate.clone(),
                TaskLookup::CarriedRetry(task),
                pool,
                now,
                timeout,
                REVIEW_GRACE_MS,
            )
            .unwrap_err()
        };
        assert_eq!(
            check(annotation.clone(), PoolLookup::NotPool, 0),
            ReclaimRefusal::TooYoung
        );
        assert_eq!(
            check(annotation.clone(), PoolLookup::PoolSlot, SHORT_TIMEOUT_MS),
            ReclaimRefusal::PoolSlot
        );
        let mut live = annotation.clone();
        live.terminal = false;
        assert_eq!(
            check(live, PoolLookup::NotPool, SHORT_TIMEOUT_MS),
            ReclaimRefusal::TaskIsLive
        );
        let mut finalized = annotation;
        finalized.finalized = true;
        assert_eq!(
            check(finalized, PoolLookup::NotPool, SHORT_TIMEOUT_MS),
            ReclaimRefusal::FinalizeOwnsCleanup
        );
    }

    #[test]
    fn finalized_task_defers_to_finalize_cleanup_regardless_of_window() {
        let (_scratch, candidate) = candidate();
        let now = candidate.newest_mtime_ms + REVIEW_GRACE_MS + 1;

        assert!(matches!(
            admit_candidate(
                candidate,
                TaskLookup::Present(completed_task(true)),
                PoolLookup::NotPool,
                now,
                0,
                0,
            ),
            Err(ReclaimRefusal::FinalizeOwnsCleanup)
        ));
    }

    #[test]
    fn orphan_directory_older_than_the_floor_is_admitted() {
        let (_scratch, candidate) = candidate();
        let now = candidate.newest_mtime_ms + ABSENT_TASK_MIN_AGE_MS + 1;

        assert!(admit_candidate(
            candidate,
            TaskLookup::Absent,
            PoolLookup::NotPool,
            now,
            SHORT_TIMEOUT_MS,
            REVIEW_GRACE_MS,
        )
        .is_ok());
    }

    #[test]
    fn finalized_path_verdict_settles_absence_and_missing_registration() {
        let (_scratch, candidate) = candidate();
        let root = candidate
            .canonical_root
            .parent()
            .expect("candidate container has a reclaim root");
        let git_available = std::process::Command::new("git")
            .arg("init")
            .arg("--quiet")
            .arg(root)
            .status()
            .map(|status| status.success())
            .unwrap_or(false);
        if !git_available {
            return;
        }
        let worktree = TaskWorktree {
            path: candidate.path.to_string_lossy().into_owned(),
            branch: "alfonso/task/bg_unit".to_string(),
            base_sha: "base".to_string(),
            repo_root: root.to_string_lossy().into_owned(),
            hydrated_paths: Vec::new(),
            hydration_errors: Vec::new(),
            launch_hydration_omissions: Vec::new(),
            hydration_pending: false,
            pending_create: false,
            project_id_hint: None,
            execution_binding: None,
            uncommitted_parent_entries: Vec::new(),
            build_output_removed: None,
            checkout_sha: None,
            git_admin_id: None,
        };
        assert_eq!(
            finalized_reclaim_path_verdict(&worktree),
            FinalizedReclaimPathVerdict::Settle {
                reason: "not_registered_as_git_worktree"
            },
            "a present directory that Git does not register cannot be made reclaimable by retrying"
        );

        let absent = TaskWorktree {
            path: candidate
                .path
                .with_file_name("bg_unit_gone")
                .to_string_lossy()
                .into_owned(),
            ..worktree
        };
        assert_eq!(
            finalized_reclaim_path_verdict(&absent),
            FinalizedReclaimPathVerdict::Settle {
                reason: "path_absent"
            }
        );
    }

    #[test]
    fn pointer_mismatch_is_not_silently_repaired() {
        let (_scratch, candidate) = candidate();
        let other = candidate.path.with_file_name("bg_other");
        assert!(task_pointer_matches_candidate(
            &candidate,
            &TaskWorktree {
                path: other.to_string_lossy().to_string(),
                branch: String::new(),
                base_sha: String::new(),
                repo_root: String::new(),
                hydrated_paths: Vec::new(),
                hydration_errors: Vec::new(),
                launch_hydration_omissions: Vec::new(),
                hydration_pending: false,
                pending_create: false,
                project_id_hint: None,
                execution_binding: None,
                uncommitted_parent_entries: Vec::new(),
                build_output_removed: None,
                checkout_sha: None,
                git_admin_id: None,
            }
        )
        .is_err());
    }
}
