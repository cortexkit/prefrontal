//! Blocking maintenance of artifacts kept beside worker checkouts.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Mutex;

mod artifact_pass;
pub use crate::worktree::project_io;
mod task_outputs;
pub use artifact_pass::run_artifact_prune_pass;

const TASK_OUTPUT_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1_000;
const TASK_OUTPUT_PRUNE_CHUNK: usize = 200;

#[derive(Default)]
pub struct ArtifactPruneSchedule {
    last_marker_prune_started: AtomicI64,
    last_pool_prune_started: AtomicI64,
    last_project_prune_started: AtomicI64,
    last_artifact_pass_started: AtomicI64,
    output_folders: Mutex<task_outputs::FolderCursors>,
    probes: Mutex<artifact_pass::FolderProbes>,
    #[cfg(test)]
    folder_finished: tokio::sync::Notify,
    #[cfg(any(test, feature = "test-support"))]
    before_folder_open: Mutex<Option<FolderOpenHook>>,
}

#[cfg(any(test, feature = "test-support"))]
type FolderOpenHook = std::sync::Arc<dyn Fn(&Path) + Send + Sync>;

impl ArtifactPruneSchedule {
    pub fn markers_due(&self, now: i64, interval_ms: i64) -> bool {
        Self::due(&self.last_marker_prune_started, now, interval_ms)
    }

    pub fn record_marker_prune_start(&self, now: i64) {
        self.last_marker_prune_started.store(now, Ordering::Relaxed);
    }

    pub fn pool_due(&self, now: i64, interval_ms: i64) -> bool {
        Self::due(&self.last_pool_prune_started, now, interval_ms)
    }

    pub fn record_pool_prune_start(&self, now: i64) {
        self.last_pool_prune_started.store(now, Ordering::Relaxed);
    }

    pub fn claim_artifact_pass(&self, now: i64, interval_ms: i64) -> bool {
        Self::claim(&self.last_artifact_pass_started, now, interval_ms)
    }

    fn claim_project_prune(&self, now: i64, interval_ms: i64) -> bool {
        Self::claim(&self.last_project_prune_started, now, interval_ms)
    }

    fn claim(clock: &AtomicI64, now: i64, interval_ms: i64) -> bool {
        clock
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
                Self::is_due(last, now, interval_ms).then_some(now)
            })
            .is_ok()
    }

    fn due(last: &AtomicI64, now: i64, interval_ms: i64) -> bool {
        Self::is_due(last.load(Ordering::Relaxed), now, interval_ms)
    }

    fn is_due(last: i64, now: i64, interval_ms: i64) -> bool {
        last == 0 || now.saturating_sub(last) >= interval_ms
    }

    #[cfg(feature = "test-support")]
    pub fn make_artifact_pass_due_for_test(&self) {
        self.last_artifact_pass_started.store(0, Ordering::Relaxed);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_before_folder_open(&self, hook: impl Fn(&Path) + Send + Sync + 'static) {
        *self.before_folder_open.lock().unwrap() = Some(std::sync::Arc::new(hook));
    }

    #[cfg(any(test, feature = "test-support"))]
    fn before_folder_open(&self, folder: &Path) {
        let hook = self.before_folder_open.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(folder);
        }
    }
}

pub async fn admit_closed_older_executions(
    work: &std::sync::Arc<crate::task_lifecycle::work_service::WorkService>,
    ports: &dyn crate::task_lifecycle::work_ports::WorkPorts,
    now: i64,
) {
    use prefrontal_core::manager::store::ManagerTaskStore;
    let store = &work.ctx.store;
    let ids = match store.closed_older_reclaim_candidates() {
        Ok(ids) => ids,
        Err(error) => {
            eprintln!("[prefrontal] WARN: could not list closed older worktrees: {error}");
            return;
        }
    };
    for id in ids {
        let Ok(Some(task)) = store.get_task(&id) else {
            continue;
        };
        if store.is_closed_older_execution(&id) != Ok(true) {
            continue;
        }
        let result = if crate::task_lifecycle::work_prompt_items::is_terminal_state_token(
            task.task_state.as_deref().unwrap_or(&task.status_snapshot),
        ) {
            post_closed_overflow_notice(store, &task, now);
            work.schedule_closed_execution_reclaim(ports, &task)
                .map(|_| ())
        } else {
            // The janitor does not wait on an unresponsive runner. Cancel records
            // its stop effects durably; a later pass schedules reclaim after stop is confirmed.
            work.cancel_op_with_reply_budget(
                ports.clone_work_ports(),
                serde_json::json!({"backgroundTaskId":id}),
                0,
            )
            .await
            .map(|_| ())
        };
        if let Err(error) = result {
            eprintln!(
                "[prefrontal] WARN: could not close older execution {id}: {}",
                error.message
            );
        }
    }
}

pub fn post_closed_overflow_notice(
    store: &AlfonsoCoreStore,
    task: &prefrontal_core::manager::ManagerTaskRecord,
    now: i64,
) {
    use prefrontal_core::manager::store::ManagerTaskStore;
    if super::reclaim_proof::overflow_retained(task)
        && store.execution_has_closed_work_item(&task.background_task_id) == Ok(true)
    {
        if let Ok(Some(fresh)) = store.get_task(&task.background_task_id) {
            super::reclaim_proof::post_missing_overflow_notice(store, &fresh, now);
        }
    }
}
pub fn prune_container_markers(
    store: &AlfonsoCoreStore,
    root: &Path,
    nested: &[PathBuf],
    now: i64,
    mut marker_budget: usize,
) {
    let containers =
        crate::disk_truth::enumerate_containers(&[root.to_path_buf()], nested, &mut Vec::new());
    super::reclaim_retry::prune_containers(store, &containers, &mut marker_budget);
    crate::git_policy::worker::prune_orphan_seals(store, now);
}

pub fn prune_pool_and_seed_artifacts(
    store: &AlfonsoCoreStore,
    config: &crate::worktree::WorktreesConfig,
    root: &Path,
    nested: &[PathBuf],
    now: i64,
) {
    let containers =
        crate::disk_truth::enumerate_containers(&[root.to_path_buf()], nested, &mut Vec::new());
    crate::worktree::orphan_pool::sweep(store, config, root, &containers, now);
    crate::worktree::rust_seed::sweep(root, &containers, now);
    crate::worktree::package_sets::sweep(&containers, now);
}

#[cfg(test)]
mod quick_session_tests {
    use super::*;

    #[test]
    fn quick_sessions_are_outside_worktree_marker_and_seed_pruning() {
        let scratch = prefrontal_test_support::ScratchDir::new("quick-sessions-janitor");
        let root = scratch.path().canonicalize().unwrap();
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "prefrontal",
                root.join("store.db").to_string_lossy(),
            ))
            .unwrap();
        let chat = root.join("quick-sessions/qs_session");
        let checkout_container = root.join("0123456789abcdef");
        for dir in [&chat, &checkout_container] {
            let seed = dir.join(".rust-build-seeds/0123456789abcdef.retired-7");
            std::fs::create_dir_all(&seed).unwrap();
            std::fs::write(seed.join("data"), b"content").unwrap();
            let packages = dir.join(".package-sets/0123456789abcdef/incoming-crash");
            std::fs::create_dir_all(&packages).unwrap();
            std::fs::write(packages.join("data"), b"content").unwrap();
            std::fs::File::create(dir.join("bg_fixture.reclaimed"))
                .unwrap()
                .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(86_400))
                .unwrap();
        }
        let now = crate::clock::now_ms();
        let nested = std::slice::from_ref(&chat);
        prune_container_markers(&store, &root, nested, now, 10);
        prune_pool_and_seed_artifacts(&store, &Default::default(), &root, nested, now);
        for suffix in [
            "bg_fixture.reclaimed",
            ".rust-build-seeds/0123456789abcdef.retired-7/data",
            ".package-sets/0123456789abcdef/incoming-crash/data",
        ] {
            assert!(chat.join(suffix).exists(), "{suffix}");
            assert!(!checkout_container.join(suffix).exists(), "{suffix}");
        }
    }
}

fn retention_path(path: &Path) -> std::io::Result<Option<PathBuf>> {
    if !path.is_absolute() {
        return Ok(None);
    }
    let path = match path.canonicalize() {
        Ok(path) => path,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if let Some(scratch) = crate::test_paths::scratch_path("retention-fence") {
        let Some(root) = scratch.parent().and_then(Path::parent) else {
            return Ok(None);
        };
        let root = root.canonicalize()?;
        if !path.starts_with(root) {
            return Ok(None);
        }
    }
    Ok(Some(path))
}
