use super::{
    retention_path, task_outputs, ArtifactPruneSchedule, PREFRONTAL_MODULE_ID,
    TASK_OUTPUT_PRUNE_CHUNK, TASK_OUTPUT_RETENTION_MS,
};
use crate::worktree::hydration_fs::{ArtifactDirectory, Kind};
use futures_util::{stream, StreamExt};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

const FOLDER_DEADLINE: Duration = Duration::from_secs(10);
const FOLDER_WARN_INTERVAL: Duration = Duration::from_secs(3600);
const FOLDER_CONCURRENCY: usize = 4;

#[derive(Default)]
pub(super) struct FolderProbes {
    active: BTreeMap<PathBuf, Instant>,
    last_warning: BTreeMap<PathBuf, Instant>,
}

struct FolderFlight {
    schedule: Arc<ArtifactPruneSchedule>,
    path: PathBuf,
}

impl Drop for FolderFlight {
    fn drop(&mut self) {
        self.schedule
            .probes
            .lock()
            .unwrap()
            .active
            .remove(&self.path);
        #[cfg(test)]
        self.schedule.folder_finished.notify_one();
    }
}

impl ArtifactPruneSchedule {
    fn claim_folder(self: &Arc<Self>, path: &Path, started: Instant) -> Option<FolderFlight> {
        let mut probes = self.probes.lock().unwrap();
        if probes.active.contains_key(path) {
            return None;
        }
        probes.active.insert(path.to_path_buf(), started);
        Some(FolderFlight {
            schedule: self.clone(),
            path: path.to_path_buf(),
        })
    }

    /// Share the warning budget between artifact pruning and worktree pool/reclaim.
    pub fn admit_folder_warning(&self, path: &Path, now: Instant) -> bool {
        let mut probes = self.probes.lock().unwrap();
        probes
            .last_warning
            .retain(|_, last| now.saturating_duration_since(*last) < FOLDER_WARN_INTERVAL);
        if probes.last_warning.contains_key(path) {
            return false;
        }
        probes.last_warning.insert(path.to_path_buf(), now);
        true
    }

    fn warn_if_blocked(&self, path: &Path, now: Instant, bound: Duration) {
        let started = self.probes.lock().unwrap().active.get(path).copied();
        let Some(started) = started else {
            return;
        };
        let elapsed = now.saturating_duration_since(started);
        if elapsed < bound || !self.admit_folder_warning(path, now) {
            return;
        }
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: worktree maintenance: project folder I/O has waited {}ms; skipping folder: {}",
            elapsed.as_millis(), path.display(),
        );
    }
}

#[derive(Default)]
struct FolderJob {
    scan_outputs: bool,
    prune_refs: bool,
    finalized: Vec<String>,
}

#[derive(Default)]
struct Pruned {
    outputs: task_outputs::Counts,
    refs: usize,
    transcripts: usize,
}

pub async fn run_artifact_prune_pass(
    store: Arc<AlfonsoCoreStore>,
    schedule: Arc<ArtifactPruneSchedule>,
    project_root: PathBuf,
    now: i64,
    project_prune_interval_ms: i64,
) {
    run_pass(
        store,
        schedule,
        project_root,
        now,
        project_prune_interval_ms,
        FOLDER_DEADLINE,
    )
    .await;
}

async fn run_pass(
    store: Arc<AlfonsoCoreStore>,
    schedule: Arc<ArtifactPruneSchedule>,
    project_root: PathBuf,
    now: i64,
    project_prune_interval_ms: i64,
    folder_deadline: Duration,
) {
    let planning_store = Arc::clone(&store);
    let planning_schedule = Arc::clone(&schedule);
    let hourly = schedule.claim_project_prune(now, project_prune_interval_ms);
    let jobs = tokio::task::spawn_blocking(move || {
        crate::worktree_runtime::timing::blocking("worktree_prune_outputs", || {
            plan(
                &planning_store,
                &planning_schedule,
                project_root,
                now,
                hourly,
            )
        })
    })
    .await;
    let jobs = match jobs {
        Ok(jobs) => jobs,
        Err(error) => {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: artifact prune planning failed: {error}");
            return;
        }
    };
    let repositories = Arc::new(Mutex::new(BTreeSet::new()));
    let mut jobs = stream::iter(jobs.into_iter().map(|(folder, job)| {
        run_folder(
            folder,
            job,
            store.clone(),
            schedule.clone(),
            repositories.clone(),
            now,
            folder_deadline,
        )
    }))
    .buffer_unordered(FOLDER_CONCURRENCY);
    let mut totals = Pruned::default();
    while let Some(pruned) = jobs.next().await {
        if let Some(pruned) = pruned {
            totals.outputs.add(pruned.outputs);
            totals.refs += pruned.refs;
            totals.transcripts += pruned.transcripts;
        }
    }
    if hourly {
        totals.outputs.report();
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] INFO: reclaimed ref pruning deleted {} ref(s)",
            totals.refs
        );
    }
    if totals.transcripts > 0 {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] INFO: finalized task output pruning deleted {} transcript(s)",
            totals.transcripts
        );
    }
}

fn plan(
    store: &AlfonsoCoreStore,
    schedule: &ArtifactPruneSchedule,
    project_root: PathBuf,
    now: i64,
    hourly: bool,
) -> BTreeMap<PathBuf, FolderJob> {
    let mut jobs = BTreeMap::<_, FolderJob>::new();
    if hourly {
        let mut projects = BTreeSet::from([project_root]);
        // The agent placement snapshot includes roots without task rows. Planning reads paths from
        // the store but leaves canonicalization and Git discovery to each folder's worker.
        match store.agent_placement_snapshot() {
            Ok(Some(placement)) => projects.extend(placement.projects.into_iter().flat_map(|project| {
                project.roots.into_iter().map(|root| prefrontal_core::stored_path::resolve_stored_path(&root))
            })),
            Ok(None) => {}
            Err(error) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not read project roots for retention: {error}"),
        }
        projects.retain(|path| path.is_absolute());
        for folder in schedule
            .output_folders
            .lock()
            .unwrap()
            .next(store, &projects)
        {
            jobs.entry(folder).or_default().scan_outputs = true;
        }
        for folder in projects {
            jobs.entry(folder).or_default().prune_refs = true;
        }
    }
    let cutoff = now.saturating_sub(TASK_OUTPUT_RETENTION_MS);
    match store.list_task_output_prune_candidates(cutoff, TASK_OUTPUT_PRUNE_CHUNK) {
        Ok(candidates) => {
            for candidate in candidates {
                jobs.entry(candidate.parent_directory.into())
                    .or_default()
                    .finalized
                    .push(candidate.background_task_id);
            }
        }
        Err(error) => {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: task output candidate scan failed: {error}")
        }
    }
    jobs
}

async fn run_folder(
    folder: PathBuf,
    job: FolderJob,
    store: Arc<AlfonsoCoreStore>,
    schedule: Arc<ArtifactPruneSchedule>,
    repositories: Arc<Mutex<BTreeSet<PathBuf>>>,
    now: i64,
    bound: Duration,
) -> Option<Pruned> {
    let started = Instant::now();
    let Some(flight) = schedule.claim_folder(&folder, started) else {
        schedule.warn_if_blocked(&folder, started, bound);
        return None;
    };
    let deadline = started + bound;
    let (done, completion) = oneshot::channel();
    // A suspended macOS open cannot be interrupted. Keep its ownership in the thread,
    // not in the timed wait, and don't spend a thread from Tokio's shared blocking pool.
    if let Err(error) = std::thread::Builder::new()
        .name("artifact-prune-folder".into())
        .spawn(move || {
            let pruned =
                crate::worktree_runtime::timing::blocking("worktree_prune_outputs", || {
                    prune_folder(&store, &flight, job, &repositories, now, deadline)
                });
            drop(flight);
            let _ = done.send(pruned);
        })
    {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: could not start project folder pruning for {}: {error}",
            folder.display()
        );
        return None;
    }
    match tokio::time::timeout_at(deadline.into(), completion).await {
        Ok(Ok(pruned)) => Some(pruned),
        Ok(Err(_)) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: project folder pruning worker stopped: {}",
                folder.display()
            );
            None
        }
        Err(_) => {
            schedule.warn_if_blocked(&folder, Instant::now().max(deadline), bound);
            None
        }
    }
}

fn prune_folder(
    store: &AlfonsoCoreStore,
    flight: &FolderFlight,
    job: FolderJob,
    repositories: &Mutex<BTreeSet<PathBuf>>,
    now: i64,
    deadline: Instant,
) -> Pruned {
    let mut pruned = Pruned::default();
    if Instant::now() >= deadline {
        return pruned;
    }
    let folder = match retention_path(&flight.path) {
        Ok(folder) => folder,
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: could not resolve retention folder {}: {error}",
                flight.path.display()
            );
            return pruned;
        }
    };
    if Instant::now() >= deadline {
        return pruned;
    }
    if job.scan_outputs || !job.finalized.is_empty() {
        let directory = match &folder {
            Some(folder) => {
                #[cfg(any(test, feature = "test-support"))]
                flight.schedule.before_folder_open(folder);
                if Instant::now() >= deadline {
                    return pruned;
                }
                ArtifactDirectory::open(folder)
            }
            None => Ok(None),
        };
        // A late open is not permission to start pruning after the pass skipped this folder.
        if Instant::now() >= deadline {
            return pruned;
        }
        match directory {
            Ok(directory) => {
                if let (true, Some(folder), Some(directory)) =
                    (job.scan_outputs, &folder, &directory)
                {
                    if let Err(error) = task_outputs::prune_folder(
                        store,
                        folder,
                        directory,
                        now,
                        deadline,
                        &mut pruned.outputs,
                    ) {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: task output pruning failed folder={} error={error}", folder.display());
                    }
                }
                for id in job.finalized {
                    if Instant::now() >= deadline {
                        return pruned;
                    }
                    let result = directory.as_ref().map_or(Ok(false), |directory| {
                        directory.remove(OsStr::new(&format!("{id}.md")), Kind::File, None)
                    });
                    match result {
                        // Deleted or already gone: either way the row leaves the candidate set.
                        Ok(removed) => {
                            pruned.transcripts += usize::from(removed);
                            if let Err(error) = store.record_task_output_reclaimed(&id, now) {
                                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: task output reclaim disposition failed task_id={id} error={error}");
                            }
                        }
                        Err(error) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: task output prune failed task_id={id} error={error}"),
                    }
                }
            }
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: task output open failed folder={} error={error}",
                flight.path.display()
            ),
        }
    }
    if job.prune_refs && Instant::now() < deadline {
        let repo = folder
            .as_deref()
            .and_then(Path::to_str)
            .and_then(crate::worktree::git_discovery::local_common_dir)
            .and_then(|path| retention_path(&path).ok().flatten());
        if let Some(repo) = repo {
            let first = repositories.lock().unwrap().insert(repo.clone());
            if first && Instant::now() < deadline {
                match super::super::reclaimed_refs::prune(&repo) {
                    Ok(count) => pruned.refs = count,
                    Err(error) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: reclaimed ref pruning failed repo={} error={error}", repo.display()),
                }
            }
        }
    }
    pruned
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};
    use std::fs::{self, File, FileTimes};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn old_patch(folder: &Path) -> PathBuf {
        let output = folder.join(crate::task_output::OUTPUT_DIR);
        fs::create_dir_all(&output).unwrap();
        let path = output.join(crate::worktree::leftovers_patch_file_name("bg_retained"));
        File::create(&path)
            .unwrap()
            .set_times(FileTimes::new().set_modified(UNIX_EPOCH))
            .unwrap();
        path
    }

    #[tokio::test]
    async fn a_timed_out_folder_does_not_stop_pruning_other_roots_or_start_a_second_probe() {
        let scratch = prefrontal_core_store::ScratchDir::new("artifact-prune-folders");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "artifact-prune-test",
                scratch
                    .path()
                    .join("store.db")
                    .to_string_lossy()
                    .into_owned(),
            ))
            .unwrap(),
        );
        let schedule = Arc::new(ArtifactPruneSchedule::default());
        let blocked = scratch.path().join("a-blocked");
        let healthy = scratch.path().join("z-healthy");
        let blocked_patch = old_patch(&blocked);
        let healthy_patch = old_patch(&healthy);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        store
            .replace_agent_placement(&PlacementSnapshot {
                watermark: "artifact-prune-folders".into(),
                last_success_ms: now,
                lag_ms: 0,
                projects: vec![Placement {
                    rootless: false,
                    project_id: "prune-test".into(),
                    workspace_id: None,
                    roots: vec![
                        blocked.to_string_lossy().into_owned(),
                        healthy.to_string_lossy().into_owned(),
                    ],
                }],
            })
            .unwrap();
        let (entered, opening) = oneshot::channel();
        let (release, stalled) = std::sync::mpsc::channel::<()>();
        let gate = Mutex::new(Some((entered, stalled)));
        let calls = Arc::new(AtomicUsize::new(0));
        let opener_calls = Arc::clone(&calls);
        let blocked_path = blocked.canonicalize().unwrap();
        schedule.set_before_folder_open(move |path| {
            if path == blocked_path {
                opener_calls.fetch_add(1, Ordering::SeqCst);
                let gate = gate.lock().unwrap().take();
                if let Some((entered, stalled)) = gate {
                    let _ = entered.send(());
                    let _ = stalled.recv();
                }
            }
        });
        let folder_deadline = Duration::from_secs(1);
        let test_bound = Duration::from_secs(10);
        let first = tokio::spawn(run_pass(
            store.clone(),
            schedule.clone(),
            healthy.clone(),
            now,
            1,
            folder_deadline,
        ));
        tokio::time::timeout(test_bound, opening)
            .await
            .expect("blocked root reached the opener")
            .unwrap();
        tokio::time::timeout(test_bound, first)
            .await
            .expect("pruning pass must finish despite the opener")
            .unwrap();
        assert!(blocked_patch.exists());
        assert!(
            !healthy_patch.exists(),
            "healthy root must be pruned while the opener is blocked"
        );
        let first_warning = schedule.probes.lock().unwrap().last_warning[&blocked];

        let second_patch = old_patch(&healthy);
        run_pass(
            store.clone(),
            schedule.clone(),
            healthy.clone(),
            now + 1,
            1,
            folder_deadline,
        )
        .await;
        assert!(
            !second_patch.exists(),
            "later passes must still prune healthy roots"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the timed-out root already owns a probe"
        );
        assert_eq!(
            schedule.probes.lock().unwrap().last_warning[&blocked],
            first_warning
        );
        release.send(()).unwrap();
        tokio::time::timeout(test_bound, async {
            while schedule
                .probes
                .lock()
                .unwrap()
                .active
                .contains_key(&blocked)
            {
                schedule.folder_finished.notified().await;
            }
        })
        .await
        .expect("a returned opener must release the folder's flight");
        assert!(
            blocked_patch.exists(),
            "a late opener must not prune for the expired pass"
        );
        run_pass(store, schedule, healthy, now + 2, 1, folder_deadline).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(
            !blocked_patch.exists(),
            "a new pass may prune the released folder"
        );
    }
}
