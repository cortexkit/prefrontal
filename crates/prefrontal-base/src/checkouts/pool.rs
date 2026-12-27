//! Pool checkout ownership, retention, and recovery.

use super::reclaim::{
    task_is_terminal_for_worktree_reclaim, worktree_resume_retention_active,
    worktree_retained_for_task,
};
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::manager::store::{ManagerTaskStore, WorktreePoolRecord, WorktreePoolState};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use std::collections::HashSet;
use std::path::{Path, PathBuf};

/// The pool owner is a project/root pair, with the same checkout lifetime that
/// launch admission uses. Legacy single-root projects retain unbound slots.
#[derive(Debug, Clone)]
pub struct PoolRoot {
    pub project_id: String,
    pub root: String,
    pub binding: Option<crate::projects_consumer::ExecutionBinding>,
    pub eligible: bool,
}

impl PoolRoot {
    pub fn matches_slot(&self, slot: &WorktreePoolRecord) -> bool {
        let binding = slot
            .execution_binding_json
            .as_deref()
            .map(serde_json::from_str::<crate::projects_consumer::ExecutionBinding>);
        slot.repo_root == self.root
            && (slot.project_id.as_deref() == Some(self.project_id.as_str())
                || (slot.project_id.is_none() && self.binding.is_none()))
            && match binding {
                Some(Ok(binding)) => self.binding.as_ref() == Some(&binding),
                Some(Err(_)) => false,
                None => self.binding.is_none(),
            }
    }
}

/// Do not rely solely on a store query's root filter: every candidate must agree
/// with the launch's selected root before any checkout or ownership transfer.
pub fn pool_slot_matches_task(
    slot: &WorktreePoolRecord,
    planned: &crate::worktree::TaskWorktree,
    owner: &PoolRoot,
) -> bool {
    slot.repo_root == planned.repo_root
        && owner.matches_slot(slot)
        && planned
            .project_id_hint
            .as_ref()
            .is_none_or(|id| id == &owner.project_id)
        && planned.execution_binding == owner.binding
}

pub fn pool_slot_checkout_is_current(slot: &WorktreePoolRecord) -> bool {
    let Some(json) = slot.execution_binding_json.as_deref() else {
        return true;
    };
    let Ok(binding) = serde_json::from_str::<crate::projects_consumer::ExecutionBinding>(json)
    else {
        return false;
    };
    let _folder = crate::worktree_runtime::janitor::project_io::enter(&slot.repo_root);
    binding.root == slot.repo_root
        && slot.project_id.as_deref() == Some(binding.project_id.as_str())
        && crate::task_lifecycle::launch_admission::read_checkout_identity(&slot.repo_root)
            .is_ok_and(|(common, incarnation)| {
                common == binding.common_dir && incarnation == binding.incarnation
            })
}

/// A fill flight may be slow, but an absent directory after a day proves the persisted filling row
/// is a zombie rather than an active materialization. Existing paths remain with normal fill recovery.
pub const WORKTREE_POOL_FILL_ZOMBIE_AGE_MS: i64 = 24 * 60 * 60 * 1_000;

/// Periodically audit stable repositories for leftover pool refs and directories without
/// running Git on every maintenance tick.
pub const WORKTREE_POOL_AUDIT_INTERVAL_MS: i64 = 10 * 60_000;
/// Bound the Git/filesystem pressure when a fleet-wide boot or backstop audit becomes due.
pub const POOL_AUDIT_CONCURRENCY: usize = 4;

#[derive(Debug, Clone, Copy)]
pub struct PoolAuditState {
    pub audit_due: bool,
    pub audit_in_flight: bool,
    pub last_audit_at: Option<i64>,
    pub remaining_orphan_directories: usize,
}

prefrontal_core::held_bytes!(none: PoolAuditState);

impl Default for PoolAuditState {
    fn default() -> Self {
        Self {
            audit_due: true,
            audit_in_flight: false,
            last_audit_at: None,
            remaining_orphan_directories: 0,
        }
    }
}

/// If recovery cannot obtain the task and slot locks for this long, it records that recovery
/// is waiting for the guards without touching the directory. The original Git/filesystem
/// operation remains the only owner until its blocking job finishes and releases both locks.
pub const POOL_GUARD_ESCALATION_MS: i64 = 10 * 60_000;

/// Ready slots beyond the global `size` cap. Slots are kept in `order` of their repositories
/// (newest slot first within one repository); slots of a repository missing from `order`, or
/// failing `keepable` (for example a retired root, drained anyway), are never kept.
pub fn excess_ready_pool_slots(
    rows: &[prefrontal_core::manager::store::WorktreePoolRecord],
    order: &[String],
    size: i64,
    keepable: impl Fn(&prefrontal_core::manager::store::WorktreePoolRecord) -> bool,
) -> HashSet<i64> {
    let mut ready = rows
        .iter()
        .filter(|row| row.state == WorktreePoolState::Ready)
        .map(|row| {
            let rank = keepable(row)
                .then(|| order.iter().position(|repo| repo == &row.repo_root))
                .flatten();
            (rank, row)
        })
        .collect::<Vec<_>>();
    ready.sort_by_key(|(rank, row)| {
        (
            rank.unwrap_or(usize::MAX),
            std::cmp::Reverse(row.created_at),
            row.pool_id,
        )
    });
    let keep = usize::try_from(size.max(0)).unwrap_or(usize::MAX);
    ready
        .into_iter()
        .enumerate()
        .filter(|(index, (rank, _))| rank.is_none() || *index >= keep)
        .map(|(_, (_, row))| row.pool_id)
        .collect()
}

/// True when the directory named by the task's `worktree.path` belongs to a pool slot that has
/// not been handed to a task (any state but consumed, for example ready or filling). Pool slot names are
/// never reused, so a task row naming such a slot can only be left over from an earlier state;
/// either way the slot's files are not the task's to delete. When the pool rows cannot be read,
/// ownership is unknown, so this answers true and the directory is left alone.
pub(crate) fn worktree_path_held_by_live_pool_slot(
    store: &AlfonsoCoreStore,
    worktree: &crate::worktree::TaskWorktree,
) -> bool {
    store
        .list_worktree_pool_slots(Some(&worktree.repo_root))
        .map(|slots| {
            slots
                .iter()
                .any(|slot| slot.path == worktree.path && slot.state != WorktreePoolState::Consumed)
        })
        .unwrap_or(true)
}

pub fn reclaim_pool_path_owners(
    store: &AlfonsoCoreStore,
    candidate: &crate::disk_truth::DiskTruthCandidate,
    now: i64,
    review_grace_ms: i64,
) -> Result<Option<Vec<ManagerTaskRecord>>, String> {
    reclaim_pool_owner_records(
        store,
        &candidate.task_id,
        &candidate.path,
        now,
        review_grace_ms,
    )
}

pub fn reclaim_pool_owner_records(
    store: &AlfonsoCoreStore,
    task_id: &str,
    path: &Path,
    now: i64,
    review_grace_ms: i64,
) -> Result<Option<Vec<ManagerTaskRecord>>, String> {
    if !path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix("pool-"))
        .is_some_and(|id| !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()))
    {
        return Ok(None);
    }
    if matches!(path.try_exists(), Ok(false)) {
        return Ok(None);
    }
    let owners = store
        .worktree_reclaim_path_owners(path)
        .map_err(|error| error.to_string())?;
    if !owners
        .first()
        .is_some_and(|owner| owner.background_task_id == task_id)
        || owners.iter().any(|owner| {
            !task_is_terminal_for_worktree_reclaim(owner)
                || store
                    .is_task_paused(&owner.background_task_id)
                    .unwrap_or(true)
                || worktree_retained_for_task(store, owner, now)
                || worktree_resume_retention_active(store, owner, now, review_grace_ms)
        })
    {
        return Err("another task still owns this worktree path, so it stays until that task is done with it".into());
    }
    Ok(Some(owners))
}

/// The pool slot paths of one reclaim pass, listed and canonicalized once, for the first pool
/// check of every disk candidate. It classifies exactly as `disk_truth_pool_lookup` does: a slot
/// whose directory is gone owns nothing, and any other unreadable slot fails every lookup closed.
/// A removal still re-reads the slot rows with `disk_truth_pool_lookup` before deleting.
pub struct PoolPathSnapshot {
    canonical: Result<HashSet<PathBuf>, String>,
}

impl PoolPathSnapshot {
    pub fn load(store: &AlfonsoCoreStore) -> Self {
        let slots = match store.list_worktree_pool_slots(None) {
            Ok(slots) => slots,
            Err(error) => return Self::failed(format!("pool slot listing failed: {error}")),
        };
        let mut canonical = HashSet::new();
        for slot in slots {
            match std::fs::canonicalize(&slot.path) {
                Ok(path) => {
                    canonical.insert(path);
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Self::failed(format!(
                        "pool path {} cannot be canonicalized: {error}",
                        slot.path
                    ));
                }
            }
        }
        Self {
            canonical: Ok(canonical),
        }
    }

    pub fn failed(error: String) -> Self {
        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: disk-truth pool lookup failed for this reclaim pass: {error}");
        Self {
            canonical: Err(error),
        }
    }

    pub fn lookup(
        &self,
        candidate: &crate::disk_truth::DiskTruthCandidate,
    ) -> crate::worktree_reclaim::PoolLookup {
        match &self.canonical {
            Ok(paths) if paths.contains(&candidate.path) => {
                crate::worktree_reclaim::PoolLookup::PoolSlot
            }
            Ok(_) => crate::worktree_reclaim::PoolLookup::NotPool,
            Err(_) => crate::worktree_reclaim::PoolLookup::LookupFailed,
        }
    }
}

pub fn disk_truth_pool_lookup(
    store: &AlfonsoCoreStore,
    candidate: &crate::disk_truth::DiskTruthCandidate,
) -> crate::worktree_reclaim::PoolLookup {
    let slots = match store.list_worktree_pool_slots(None) {
        Ok(slots) => slots,
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: disk-truth pool lookup failed for {}: {error}",
                candidate.path.display()
            );
            return crate::worktree_reclaim::PoolLookup::LookupFailed;
        }
    };
    let pool_paths = slots
        .into_iter()
        .map(|slot| PathBuf::from(slot.path))
        .collect::<Vec<_>>();
    match crate::disk_truth::classify_pool_path(candidate, &pool_paths) {
        Ok(crate::disk_truth::PoolClassification::PoolSlot) => {
            crate::worktree_reclaim::PoolLookup::PoolSlot
        }
        Ok(crate::disk_truth::PoolClassification::NotPool) => {
            crate::worktree_reclaim::PoolLookup::NotPool
        }
        Ok(crate::disk_truth::PoolClassification::Unchecked) => {
            crate::worktree_reclaim::PoolLookup::LookupFailed
        }
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: disk-truth pool path inspection failed for {}: {error}",
                candidate.path.display()
            );
            crate::worktree_reclaim::PoolLookup::LookupFailed
        }
    }
}

// Adopted pool checkouts keep pool-N names, so disk enumeration cannot infer their
// task ids. recorded_cache_candidate checks configured-root containment and captures directory
// identity and mtimes; disk reclaim still checks age, task/pool ownership, liveness and preservation.
pub fn append_terminal_pool_reclaim_candidates(
    store: &AlfonsoCoreStore,
    root: &Path,
    nested: &[PathBuf],
    now: i64,
    report: &mut crate::disk_truth::EnumerationReport,
) {
    let ids = match store.terminal_pool_worktree_cache_task_ids() {
        Ok(ids) => ids,
        Err(error) => {
            report
                .diagnostics
                .push(crate::disk_truth::DiskTruthDiagnostic {
                    path: root.to_path_buf(),
                    task_id: None,
                    check: "pool_task_lookup".into(),
                    error: error.to_string(),
                });
            return;
        }
    };
    for id in ids {
        let Ok(Some(task)) = store.get_task(&id) else {
            continue;
        };
        let Some(worktree) = parse_worktree(&task) else {
            continue;
        };
        let path = Path::new(&worktree.path);
        let _folder = crate::worktree_runtime::janitor::project_io::enter(path);
        if crate::worktree_runtime::reclaim_retry::cooling_down(
            path,
            crate::worktree_runtime::reclaim_retry::Leg::Disk,
            now,
        ) {
            continue;
        }
        match crate::disk_truth::recorded_cache_candidate(root, nested, &id, path) {
            Ok(candidate) => {
                if !store
                    .worktree_reclaim_path_owners(&candidate.path)
                    .ok()
                    .and_then(|owners| owners.into_iter().next())
                    .is_some_and(|owner| owner.background_task_id == id)
                {
                    continue;
                }
                if !report
                    .candidates
                    .iter()
                    .any(|existing| existing.path == candidate.path)
                {
                    report.candidates.push(candidate);
                }
            }
            Err(error) => {
                if !matches!(path.try_exists(), Ok(false)) {
                    report
                        .diagnostics
                        .push(crate::disk_truth::DiskTruthDiagnostic {
                            path: path.to_path_buf(),
                            task_id: Some(id),
                            check: "pool_task_path".into(),
                            error,
                        });
                }
            }
        }
    }
}

#[derive(Debug, serde::Deserialize)]
pub struct PoolAcquireIntent {
    pub task_id: String,
    pub target_task_branch: String,
    pub expected_pool_branch: String,
    pub expected_pool_sha: String,
    pub expected_base_sha: String,
    pub task_worktree_version: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolRecoveryClassification {
    Unmutated,
    Restored,
    Forward,
    Quarantine,
}

pub fn pool_recovery_can_forward_adopt(
    repo_root: &str,
    path: &str,
    target_branch: &str,
    expected_base_sha: &str,
) -> bool {
    let Ok(_git) = crate::worktree::pool_git_scope(repo_root, path, expected_base_sha) else {
        return false;
    };
    crate::worktree::branch_head_sha(repo_root, target_branch).as_deref() == Some(expected_base_sha)
        && crate::worktree::registered_worktree_on_branch_at(
            repo_root,
            path,
            target_branch,
            expected_base_sha,
        )
        && crate::worktree::read_worktree_dirty_status(path)
            .as_deref()
            .is_some_and(str::is_empty)
}
