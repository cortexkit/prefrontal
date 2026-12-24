//! Durable negative admission cache for the maintenance janitor, not an authority
//! to delete anything. Explicit settlement/finalization still runs its safety gates.

use crate::worktree::{self, TaskWorktree};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

const HOUR_MS: i64 = 60 * 60 * 1_000;

#[derive(Clone, Copy)]
// A row's identity refusal must not suppress the independent, age-fenced
// filesystem cleanup of an orphan whose Git registration has disappeared.
pub enum Leg {
    Finalized,
    Disk,
}

impl Leg {
    fn label(self) -> &'static str {
        match self {
            Self::Finalized => "finalized",
            Self::Disk => "disk",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Inputs {
    directory_identity: (u64, u64),
    repo: String,
    branch: String,
    branch_tip: Option<String>,
    integrated_tip: Option<String>,
    recorded_base: String,
    accepted_tip: Option<String>,
    settled_tip: Option<String>,
    status: Option<String>,
    liveness: (Option<bool>, Option<bool>),
    activity: Option<String>,
    task_state: String,
    // Entry name, byte length and modification time distinguish edits even when
    // porcelain status continues to report the same dirty file names.
    entries: Vec<(String, u64, u128)>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Retained {
    #[serde(default)]
    core_build: String,
    inputs: Inputs,
    refusal: String,
    failures: u32,
    not_before_ms: i64,
    /// True when the removal itself failed (a Git or filesystem error, or work that could not
    /// be preserved). The finalized leg backs off only for such records. Records written before
    /// this field existed deserialize as false, so a finalized row held by an older transient
    /// deferral is retried on the next pass.
    #[serde(default)]
    removal_failed: bool,
    /// True for a finalized cleanup that was deferred (a recent build, a live process, a bridge,
    /// a teardown claim, an identity outage, a failed registration lookup) rather than failed.
    /// Such a record delays only until the next reclaim pass at first, doubling with each
    /// consecutive deferral, so a checkout that stays deferred is not probed at full rate forever.
    #[serde(default)]
    deferred: bool,
    /// Consecutive deferrals of a finalized cleanup; picks the deferral backoff.
    #[serde(default)]
    deferrals: u32,
}
prefrontal_core::held_bytes!(serialized: Retained);

fn retained() -> &'static Mutex<std::collections::HashMap<PathBuf, Retained>> {
    static CACHE: OnceLock<Mutex<std::collections::HashMap<PathBuf, Retained>>> = OnceLock::new();
    prefrontal_core::held_memory::once("worktree.retained_reclaims", &CACHE)
}

fn core_build() -> &'static str {
    static BUILD: OnceLock<String> = OnceLock::new();
    BUILD.get_or_init(|| {
        let revision = env!("PREFRONTAL_BUILD_GIT_SHA");
        if revision != "unknown" && env!("PREFRONTAL_BUILD_GIT_DIRTY") == "false" {
            return format!("{revision}:{}", env!("PREFRONTAL_BUILD_LOCK_DIGEST"));
        }
        // Dirty and unversioned builds need a binary identity, not a process identity:
        // restarting the same executable must not reset a failed cleanup's cooldown.
        use sha2::{Digest, Sha256};
        let digest = (|| -> std::io::Result<String> {
            let mut executable = std::fs::File::open(std::env::current_exe()?)?;
            let mut hash = Sha256::new();
            std::io::copy(&mut executable, &mut hash)?;
            Ok(format!("binary:{:x}", hash.finalize()))
        })();
        digest.unwrap_or_else(|_| format!("{revision}:{}", env!("PREFRONTAL_BUILD_LOCK_DIGEST")))
    })
}

fn record_path(path: &Path, leg: Leg) -> PathBuf {
    path.with_file_name(format!(
        ".{}.reclaim-retry-{}.json",
        path.file_name().unwrap_or_default().to_string_lossy(),
        leg.label()
    ))
}

fn load(path: &Path, leg: Leg) -> Option<Retained> {
    saved(path, leg)
        // A deploy can repair the cause even when all checkout inputs are unchanged.
        // The next failed attempt writes this build, restoring the ordinary backoff.
        .filter(|record| record.core_build == core_build())
        // A finalized task's owner has already decided its worktree goes. A failed removal
        // backs off for hours; a deferral backs off from one reclaim pass upward. Records
        // written before deferrals were recorded carry neither flag and are not honoured, so
        // a finalized row held by an older transient deferral is retried on the next pass.
        .filter(|record| matches!(leg, Leg::Disk) || record.removal_failed || record.deferred)
}

fn saved(path: &Path, leg: Leg) -> Option<Retained> {
    retained()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&record_path(path, leg))
        .cloned()
        .or_else(|| serde_json::from_slice(&std::fs::read(record_path(path, leg)).ok()?).ok())
}

fn save(path: &Path, leg: Leg, record: &Retained) {
    let mut cache = retained().lock().unwrap_or_else(|e| e.into_inner());
    if cache.len() >= 4096 {
        if let Some(oldest) = cache
            .iter()
            .min_by_key(|(_, value)| value.not_before_ms)
            .map(|(key, _)| key.clone())
        {
            cache.remove(&oldest);
        }
    }
    cache.insert(record_path(path, leg), record.clone());
    drop(cache);
    // Keep the record outside the checkout so git status and age witnesses do
    // not change merely because maintenance retained the directory.
    let destination = record_path(path, leg);
    static NONCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let temporary = destination.with_extension(format!(
        "json.{}.{}.tmp",
        std::process::id(),
        NONCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let result = serde_json::to_vec(record)
        .map_err(std::io::Error::other)
        .and_then(|bytes| {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)?;
            let result = file
                .write_all(&bytes)
                .and_then(|_| std::fs::rename(&temporary, &destination));
            if result.is_ok() {
                crate::tracked_io::credit(
                    prefrontal_core::write_ledger::Domain::Other,
                    "worktree_reclaim_retry",
                    bytes.len() as u64,
                    0,
                );
            } else {
                let _ = std::fs::remove_file(&temporary);
            }
            result
        });
    if let Err(error) = result {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: reclaim retry state is memory-only path={} error={error}",
            path.display()
        );
    }
}

fn delay(failures: u32) -> i64 {
    (2 * HOUR_MS).saturating_mul(1_i64 << failures.saturating_sub(1).min(4))
}

/// The longest any retained refusal waits: the refusal backoff after five failures.
const RETRY_CAP_MS: i64 = 2 * HOUR_MS * 16;

/// The maintenance reclaim cadence: one pass every ten minutes.
pub const RECLAIM_PASS_MS: i64 = 10 * 60 * 1_000;

/// Wait before retrying work a periodic pass deferred `consecutive` times in a row: the first
/// retry is due on the next pass (`pass_ms` later), and each further deferral doubles the wait,
/// up to the same cap as the refusal backoff.
pub fn pass_backoff_ms(pass_ms: i64, consecutive: u32) -> i64 {
    pass_ms
        .saturating_mul(1_i64 << consecutive.saturating_sub(1).min(32))
        .min(RETRY_CAP_MS)
}

/// No git processes, even if the parent branch advances on every maintenance tick.
pub fn cooling_down(path: &Path, leg: Leg, now: i64) -> bool {
    load(path, leg).is_some_and(|record| now < record.not_before_ms)
}

pub fn task_state(task: Option<&ManagerTaskRecord>, settled_ref: Option<&str>) -> String {
    format!(
        "{:?}|{:?}|{:?}|{:?}|{:?}|{:?}",
        task.and_then(|t| t.task_state.as_deref()),
        task.map(|t| t.status_snapshot.as_str()),
        task.and_then(|t| t.terminal_reason.as_deref()),
        task.and_then(|t| t.started_at),
        task.and_then(|t| t.finalized_at),
        settled_ref
    )
}

fn inputs(
    path: &Path,
    wt: Option<&TaskWorktree>,
    task_id: &str,
    task_state: &str,
    settled_ref: Option<&str>,
    now: i64,
) -> Inputs {
    let mut entries: Vec<_> = std::fs::read_dir(path)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let metadata = entry.metadata().ok()?;
            let modified = metadata
                .modified()
                .ok()?
                .duration_since(std::time::UNIX_EPOCH)
                .ok()?
                .as_nanos();
            Some((
                entry.file_name().to_string_lossy().into_owned(),
                metadata.len(),
                modified,
            ))
        })
        .collect();
    entries.sort();
    let tip =
        |reference: &str| wt.and_then(|wt| worktree::reclaim_ref_tip(&wt.repo_root, reference));
    Inputs {
        directory_identity: directory_identity(path),
        repo: wt.map(|wt| wt.repo_root.clone()).unwrap_or_default(),
        branch: wt.map(|wt| wt.branch.clone()).unwrap_or_default(),
        branch_tip: wt.and_then(|wt| tip(&format!("refs/heads/{}", wt.branch))),
        integrated_tip: tip("HEAD"),
        recorded_base: wt.map(|wt| wt.base_sha.clone()).unwrap_or_default(),
        accepted_tip: tip(&worktree::accepted_delivery_ref(task_id)),
        settled_tip: settled_ref.and_then(tip),
        status: wt.and_then(|wt| {
            let _git = worktree::task_git_scope(wt, task_id).ok()?;
            worktree::reclaim_status(&path.to_string_lossy())
        }),
        liveness: worktree::reclaim_liveness_inputs(&path.to_string_lossy()),
        activity: super::activity::in_use_reason(path, now),
        task_state: task_state.to_string(),
        entries,
    }
}

fn directory_identity(path: &Path) -> (u64, u64) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        std::fs::symlink_metadata(path)
            .map(|m| (m.dev(), m.ino()))
            .unwrap_or_default()
    }
    #[cfg(not(unix))]
    {
        std::fs::symlink_metadata(path)
            .map(|m| {
                (
                    m.len(),
                    m.modified()
                        .ok()
                        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                        .map_or(0, |d| d.as_secs()),
                )
            })
            .unwrap_or_default()
    }
}

/// Record a refused cleanup's inputs after any commit saving uncommitted files.
/// Recording the old branch tip instead would make that save appear to be new
/// worker activity and trigger another cleanup of the same retained directory.
pub struct Attempt {
    path: PathBuf,
    leg: Leg,
    wt: Option<TaskWorktree>,
    task_id: String,
    task_state: String,
    settled_ref: Option<String>,
    failures: u32,
    deferrals: u32,
    now: i64,
    refusal: std::sync::Arc<Mutex<String>>,
    removal_failed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    git_unavailable: bool,
    preservation_owned: bool,
    abandoned: bool,
}

impl Attempt {
    pub fn begin(
        path: &Path,
        wt: Option<&TaskWorktree>,
        task_id: &str,
        task_state: String,
        settled_ref: Option<String>,
        now: i64,
        leg: Leg,
    ) -> Option<Self> {
        let previous = load(path, leg);
        if previous
            .as_ref()
            .is_some_and(|record| now < record.not_before_ms)
        {
            return None;
        }
        let failures = previous
            .as_ref()
            .map_or(1, |record| record.failures.saturating_add(1));
        let deferrals = previous
            .as_ref()
            .map_or(1, |record| record.deferrals.saturating_add(1));
        if let Some(previous) = previous {
            let current = refusal_uses_inputs(&previous.refusal)
                .then(|| inputs(path, wt, task_id, &task_state, settled_ref.as_deref(), now));
            if let Some(current) = current.filter(|current| previous.inputs == *current) {
                save(
                    path,
                    leg,
                    &Retained {
                        core_build: core_build().into(),
                        inputs: current,
                        refusal: previous.refusal,
                        failures,
                        not_before_ms: now.saturating_add(delay(failures)),
                        removal_failed: previous.removal_failed,
                        deferred: previous.deferred,
                        deferrals: previous.deferrals,
                    },
                );
                return None;
            }
        }
        Some(Self {
            path: path.to_path_buf(),
            leg,
            wt: wt.cloned(),
            task_id: task_id.to_string(),
            task_state,
            settled_ref,
            failures,
            deferrals,
            now,
            refusal: std::sync::Arc::new(Mutex::new("cleanup_deferred".into())),
            removal_failed: Default::default(),
            git_unavailable: false,
            preservation_owned: false,
            abandoned: false,
        })
    }

    pub fn refusal_handle(&self) -> std::sync::Arc<Mutex<String>> {
        self.refusal.clone()
    }

    /// Shared flag the cleanup worker sets when the removal itself failed. Only then does the
    /// finalized leg record the escalating backoff; the disk leg records it for every refusal.
    pub fn removal_failed_handle(&self) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
        self.removal_failed.clone()
    }

    /// Keep a checkout for the normal deferral window if Git cannot run. A missing
    /// prerequisite is not a failure to preserve the checkout's data.
    pub fn defer_if_git_unavailable(&mut self, filesystem_only: bool) -> bool {
        self.defer_if_git_unavailable_with(
            filesystem_only,
            prefrontal_process::Command::check_default_git_availability,
        )
    }

    fn defer_if_git_unavailable_with(
        &mut self,
        filesystem_only: bool,
        check: impl FnOnce() -> std::io::Result<()>,
    ) -> bool {
        self.git_unavailable = !filesystem_only && check().is_err();
        self.git_unavailable
    }

    /// Hand the retry timing of this directory to the WIP-preservation failure row.
    ///
    /// A failed preservation is recorded in the health snapshot with its own bounded
    /// schedule: retries on the next sweeps until it surfaces as degraded health after a
    /// few consecutive failures, then backs off to at most an hour. Stacking the multi-hour
    /// refusal backoff on top would delay that surfacing by hours and keep a repaired
    /// checkout (for example, one whose task branch was checked out again) from being
    /// preserved and reclaimed on the next due pass. So no refusal record is kept for this
    /// leg; the preservation row's next retry time gates the next attempt instead.
    pub fn defer_to_preservation_retry(&mut self) {
        self.preservation_owned = true;
    }

    /// End an attempt whose removal never started because another operation held the task's
    /// worktree slot. The removal was neither tried nor refused, so no backoff is recorded and
    /// the next pass tries again. Recording one here would hold the checkout for at least two
    /// hours merely because, say, a cache purge of the same task was running at that moment.
    pub fn abandon(mut self) {
        self.abandoned = true;
    }
}

fn forget(path: &Path, leg: Leg) {
    retained()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&record_path(path, leg));
    let _ = std::fs::remove_file(record_path(path, leg));
}

/// Retry sidecars have no consumer and outlive attempts that never run again.
/// Keep an unresolved owner's backoff, but drop decisions that no longer apply.
pub fn prune_containers(
    store: &AlfonsoCoreStore,
    containers: &[(PathBuf, PathBuf)],
    remaining: &mut usize,
) {
    for (_, path) in containers {
        crate::worktree_reclaim::prune_stale_reclaim_sidecars_bounded(path, remaining);
        if *remaining == 0 {
            return;
        }
    }
    let Some((_, root)) = containers.first() else {
        return;
    };
    let mut markers = containers
        .iter()
        .filter_map(|(_, path)| std::fs::read_dir(path).ok())
        .flatten()
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let name = entry.file_name();
            let name = name.to_str()?.strip_prefix('.')?;
            let (name, leg) = name
                .strip_suffix(".reclaim-retry-disk.json")
                .map(|name| (name, Leg::Disk))
                .or_else(|| {
                    name.strip_suffix(".reclaim-retry-finalized.json")
                        .map(|name| (name, Leg::Finalized))
                })?;
            if matches!(name, "" | "." | "..") || !entry.file_type().ok()?.is_file() {
                return None;
            }
            let marker = entry.path();
            let path = marker.with_file_name(name);
            Some((marker, path, leg))
        })
        .collect::<Vec<_>>();
    if markers.is_empty() {
        return;
    }
    markers.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    // A backlog of valid live markers must not block the rest of the scan forever.
    static CURSORS: OnceLock<Mutex<std::collections::HashMap<PathBuf, PathBuf>>> = OnceLock::new();
    let mut cursors = prefrontal_core::held_memory::once("worktree.reclaim_cursors", &CURSORS)
        .lock()
        .unwrap();
    let start = cursors.get(root).map_or(0, |cursor| {
        markers.partition_point(|item| &item.0 <= cursor)
    });
    let selected = markers[start..]
        .iter()
        .chain(&markers[..start])
        .take(*remaining);
    if let Some((last, _, _)) = selected.clone().last() {
        if cursors.len() >= 128 && !cursors.contains_key(root) {
            cursors.clear();
        }
        cursors.insert(root.clone(), last.clone());
    }
    drop(cursors);
    for (_, path, leg) in selected {
        let stale = match std::fs::symlink_metadata(path) {
            Err(error) => error.kind() == std::io::ErrorKind::NotFound,
            Ok(meta) if meta.is_dir() => retry_owner_is_settled(store, path, *leg),
            Ok(_) => false,
        };
        if stale {
            forget(path, *leg);
        }
    }
}

fn retry_owner_is_settled(store: &AlfonsoCoreStore, path: &Path, leg: Leg) -> bool {
    let settled = |task: &ManagerTaskRecord| {
        crate::worktree_runtime::service_items::worktree_cleanup_completed(task)
            || matches!(
                store.worktree_reclaimed_at(&task.background_task_id),
                Ok(Some(_))
            )
            || saved(path, leg).is_some_and(|marker| {
                marker.refusal == "task_is_live"
                    && marker.inputs.task_state != task_state(Some(task), None)
            })
    };
    let Some(name) = path.file_name() else {
        return false;
    };
    if let Ok(id) = crate::disk_truth::parse_background_task_id(name) {
        return match store.get_task(&id) {
            Ok(Some(task)) => settled(&task),
            Ok(None) => true,
            Err(_) => false,
        };
    }
    name.to_str().is_some_and(|name| name.starts_with("pool-"))
        && store
            .worktree_reclaim_path_owners(path)
            .is_ok_and(|owners| owners.iter().all(settled))
}

fn refusal_uses_inputs(refusal: &str) -> bool {
    // Other refusals can clear without a fingerprint change; retry them after cooldown.
    matches!(
        refusal,
        "commits_not_integrated" | "uncommitted_changes" | "task_is_live"
    )
}

impl Drop for Attempt {
    fn drop(&mut self) {
        if self.abandoned {
            return;
        }
        if matches!(self.path.try_exists(), Ok(false)) {
            for leg in [Leg::Finalized, Leg::Disk] {
                forget(&self.path, leg);
            }
            return;
        }
        if self.preservation_owned {
            forget(&self.path, self.leg);
            return;
        }
        let removal_failed = self
            .removal_failed
            .load(std::sync::atomic::Ordering::SeqCst);
        let refusal = self
            .refusal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if self.git_unavailable || (matches!(self.leg, Leg::Finalized) && !removal_failed) {
            // A deferred cleanup is retried on the next pass, then at doubling
            // intervals while it keeps being deferred. Its inputs are never compared (a deferral
            // is not an immutable refusal), so none are collected and no git runs here. The
            // removal-failure count carries over unchanged.
            save(
                &self.path,
                self.leg,
                &Retained {
                    core_build: core_build().into(),
                    inputs: Inputs::default(),
                    refusal,
                    failures: self.failures.saturating_sub(1),
                    not_before_ms: self
                        .now
                        .saturating_add(pass_backoff_ms(RECLAIM_PASS_MS, self.deferrals)),
                    removal_failed: false,
                    deferred: true,
                    deferrals: self.deferrals,
                },
            );
            return;
        }
        let inputs = if refusal_uses_inputs(&refusal) {
            inputs(
                &self.path,
                self.wt.as_ref(),
                &self.task_id,
                &self.task_state,
                self.settled_ref.as_deref(),
                self.now,
            )
        } else {
            Inputs::default()
        };
        save(
            &self.path,
            self.leg,
            &Retained {
                core_build: core_build().into(),
                inputs,
                refusal,
                failures: self.failures,
                not_before_ms: self.now.saturating_add(delay(self.failures)),
                removal_failed,
                deferred: false,
                deferrals: 0,
            },
        );
    }
}

#[cfg(test)]
#[path = "reclaim_retry_probe_tests.rs"]
mod probe_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unavailable_git_defers_disk_reclaim_without_a_removal_failure() {
        let scratch = prefrontal_test_support::ScratchDir::new("reclaim-git-unavailable");
        let path = scratch.join("bg_retained");
        std::fs::create_dir(&path).unwrap();
        let begin = |now| {
            Attempt::begin(
                &path,
                None,
                "bg_retained",
                "closed".into(),
                None,
                now,
                Leg::Disk,
            )
        };
        let mut attempt = begin(0).unwrap();
        assert!(!attempt.defer_if_git_unavailable_with(true, || panic!(
            "filesystem-only cleanup does not need git"
        )));
        assert!(attempt
            .defer_if_git_unavailable_with(false, || Err(std::io::ErrorKind::NotFound.into())));
        drop(attempt);
        let record = load(&path, Leg::Disk).unwrap();
        assert!(record.deferred);
        assert!(!record.removal_failed);
        assert_eq!(record.failures, 0);
        assert_eq!(record.inputs, Inputs::default());
        assert!(begin(RECLAIM_PASS_MS - 1).is_none());
        begin(RECLAIM_PASS_MS).unwrap().abandon();
    }

    #[test]
    fn a_new_build_retries_old_and_legacy_cooldowns_once_then_backs_off() {
        for leg in [Leg::Disk, Leg::Finalized] {
            for legacy in [false, true] {
                let scratch = prefrontal_test_support::ScratchDir::new("reclaim-retry-build");
                let path = scratch.path().join("bg_retained");
                std::fs::create_dir(&path).unwrap();
                let begin = |now| {
                    Attempt::begin(&path, None, "bg_retained", "closed".into(), None, now, leg)
                };
                let failed = begin(0).unwrap();
                *failed.refusal_handle().lock().unwrap() = "uncommitted_changes".into();
                failed
                    .removal_failed_handle()
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                drop(failed);
                let record_file = record_path(&path, leg);
                let mut record: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(&record_file).unwrap()).unwrap();
                if legacy {
                    record.as_object_mut().unwrap().remove("core_build");
                } else {
                    record["core_build"] = "previous-build".into();
                }
                std::fs::write(&record_file, serde_json::to_vec(&record).unwrap()).unwrap();
                retained().lock().unwrap().remove(&record_file);
                assert!(!cooling_down(&path, leg, 1));
                let retried =
                    begin(1).expect("a deploy must retry even an unchanged immutable refusal");
                retried
                    .removal_failed_handle()
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                drop(retried);
                retained().lock().unwrap().remove(&record_file);
                assert_eq!(load(&path, leg).unwrap().core_build, core_build());
                assert!(cooling_down(&path, leg, 2));
                assert!(
                    begin(2).is_none(),
                    "the build bypass is consumed by the first attempt"
                );
                assert!(!cooling_down(&path, leg, 1 + 2 * HOUR_MS));
            }
        }
    }

    #[test]
    fn refusal_requires_changed_inputs_and_growing_hours_backoff_across_restart() {
        let scratch = prefrontal_test_support::ScratchDir::new("reclaim-retry");
        let path = scratch.path().join("bg_retained");
        std::fs::create_dir(&path).unwrap();
        let start = |state: &str, now| {
            let attempt = Attempt::begin(
                &path,
                None,
                "bg_retained",
                state.into(),
                None,
                now,
                Leg::Disk,
            );
            if let Some(attempt) = &attempt {
                *attempt.refusal_handle().lock().unwrap() = "task_is_live".into();
            }
            attempt
        };
        drop(start("live", 0).unwrap());
        assert!(
            start("completed", HOUR_MS).is_none(),
            "even changed inputs must respect the backoff"
        );
        retained()
            .lock()
            .unwrap()
            .remove(&record_path(&path, Leg::Disk));
        assert!(
            cooling_down(&path, Leg::Disk, HOUR_MS),
            "the refusal must survive an empty process cache"
        );
        assert!(
            start("live", 2 * HOUR_MS).is_none(),
            "elapsed time alone must not re-admit unchanged inputs"
        );
        assert!(start("completed", 3 * HOUR_MS).is_none());
        drop(start("completed", 6 * HOUR_MS).unwrap());
        let record = load(&path, Leg::Disk).unwrap();
        assert_eq!(record.failures, 3);
        assert_eq!(record.not_before_ms, 14 * HOUR_MS);
        assert!(start("main moved again", 7 * HOUR_MS).is_none());
        drop(start("main moved again", 14 * HOUR_MS).unwrap());
        assert_eq!(load(&path, Leg::Disk).unwrap().not_before_ms, 30 * HOUR_MS);
    }

    #[test]
    fn the_finalized_leg_retries_a_deferral_next_pass_and_backs_off_a_failed_removal() {
        let scratch = prefrontal_test_support::ScratchDir::new("reclaim-retry-finalized");
        let path = scratch.path().join("bg_finalized");
        std::fs::create_dir(&path).unwrap();
        let begin = |now| {
            Attempt::begin(
                &path,
                None,
                "bg_finalized",
                "completed".into(),
                None,
                now,
                Leg::Finalized,
            )
        };
        // A deferral (the default outcome) is retried on the next reclaim pass.
        drop(begin(0).unwrap());
        assert!(cooling_down(&path, Leg::Finalized, 1));
        assert!(!cooling_down(&path, Leg::Finalized, RECLAIM_PASS_MS));
        // A record written before deferrals or removal failures were distinguished is not honoured.
        save(
            &path,
            Leg::Finalized,
            &Retained {
                core_build: core_build().into(),
                inputs: inputs(&path, None, "bg_finalized", "completed", None, 0),
                refusal: "cleanup_deferred".into(),
                failures: 3,
                not_before_ms: 30 * HOUR_MS,
                removal_failed: false,
                deferred: false,
                deferrals: 0,
            },
        );
        assert!(!cooling_down(&path, Leg::Finalized, 1));
        // A failed removal still backs off for hours.
        let attempt = begin(1).unwrap();
        attempt
            .removal_failed_handle()
            .store(true, std::sync::atomic::Ordering::SeqCst);
        drop(attempt);
        assert!(cooling_down(&path, Leg::Finalized, 1 + HOUR_MS));
        assert!(!cooling_down(&path, Leg::Finalized, 1 + 2 * HOUR_MS));
    }

    #[test]
    fn consecutive_finalized_deferrals_double_their_wait_up_to_the_cap() {
        let scratch = prefrontal_test_support::ScratchDir::new("reclaim-retry-deferrals");
        let path = scratch.path().join("bg_deferred");
        std::fs::create_dir(&path).unwrap();
        let mut now = 0;
        let mut waits = Vec::new();
        for _ in 0..12 {
            let attempt = Attempt::begin(
                &path,
                None,
                "bg_deferred",
                "completed".into(),
                None,
                now,
                Leg::Finalized,
            )
            .expect("a due deferral is attempted again");
            drop(attempt);
            let not_before = load(&path, Leg::Finalized).unwrap().not_before_ms;
            assert!(
                Attempt::begin(
                    &path,
                    None,
                    "bg_deferred",
                    "completed".into(),
                    None,
                    not_before - 1,
                    Leg::Finalized
                )
                .is_none(),
                "a deferral is not retried before its backoff ends"
            );
            waits.push(not_before - now);
            now = not_before;
        }
        assert_eq!(
            &waits[..4],
            &[
                RECLAIM_PASS_MS,
                2 * RECLAIM_PASS_MS,
                4 * RECLAIM_PASS_MS,
                8 * RECLAIM_PASS_MS
            ]
        );
        assert_eq!(
            *waits.last().unwrap(),
            RETRY_CAP_MS,
            "the doubling stops at the refusal cap"
        );
        assert!(waits
            .windows(2)
            .all(|pair| pair[1] == (2 * pair[0]).min(RETRY_CAP_MS)));
        // A removal failure after deferrals still starts at the ordinary two-hour backoff.
        let attempt = Attempt::begin(
            &path,
            None,
            "bg_deferred",
            "completed".into(),
            None,
            now,
            Leg::Finalized,
        )
        .unwrap();
        attempt
            .removal_failed_handle()
            .store(true, std::sync::atomic::Ordering::SeqCst);
        drop(attempt);
        assert_eq!(
            load(&path, Leg::Finalized).unwrap().not_before_ms,
            now + 2 * HOUR_MS
        );
    }

    #[test]
    fn a_preservation_owned_attempt_leaves_no_refusal_backoff() {
        let scratch = prefrontal_test_support::ScratchDir::new("reclaim-retry-preservation");
        let path = scratch.path().join("bg_preservation");
        std::fs::create_dir(&path).unwrap();
        let begin = |now| {
            Attempt::begin(
                &path,
                None,
                "bg_preservation",
                "completed".into(),
                None,
                now,
                Leg::Disk,
            )
        };
        drop(begin(0).unwrap());
        assert!(
            cooling_down(&path, Leg::Disk, HOUR_MS),
            "an ordinary refusal backs off"
        );
        let mut attempt = begin(2 * HOUR_MS).unwrap();
        attempt.defer_to_preservation_retry();
        drop(attempt);
        assert!(
            load(&path, Leg::Disk).is_none(),
            "the earlier refusal record is dropped too"
        );
        assert!(!cooling_down(&path, Leg::Disk, 2 * HOUR_MS + 1));
        assert!(
            begin(2 * HOUR_MS + 1).is_some(),
            "the next due preservation retry is admitted"
        );
    }
}
