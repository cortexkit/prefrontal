use prefrontal_core::manager::ManagerTaskRecord;
use std::collections::HashMap;
use std::path::Path;
use std::sync::{LazyLock, Mutex};
use std::time::SystemTime;

/// What a build-output scan depended on, read without Git: the task's terminal run and
/// modification times of the checkout and its target. A scan that kept dependencies cannot
/// rule out work once the idle window closes.
#[derive(PartialEq, Eq)]
pub struct Fingerprint {
    includes_dependencies: bool,
    path: String,
    run_anchor: i64,
    completed_at: Option<i64>,
    task_state: Option<String>,
    terminal_reason: Option<String>,
    checkout_modified: Option<SystemTime>,
    target_modified: Option<SystemTime>,
}
prefrontal_core::held_bytes!(Fingerprint {
    path,
    task_state,
    terminal_reason
});

// Reuse a clean scan to avoid spawning Git on each sweep. The cache can only skip a deletion,
// never authorize one. Forgetting an entry (or restarting the daemon) just costs a rescan.
static CLEAN_SCANS: LazyLock<Mutex<HashMap<String, Fingerprint>>> =
    LazyLock::new(|| prefrontal_core::held_memory::lazy("worktree.clean_scans", &CLEAN_SCANS));
const CLEAN_SCAN_LIMIT: usize = 4096;

impl Fingerprint {
    pub fn new(task: &ManagerTaskRecord, path: &str, includes_dependencies: bool) -> Self {
        let modified = |path: &Path| {
            path.symlink_metadata()
                .and_then(|meta| meta.modified())
                .ok()
        };
        Self {
            includes_dependencies,
            path: path.into(),
            run_anchor: task.started_at.unwrap_or(task.time_created),
            completed_at: task.completed_at,
            task_state: task.task_state.clone(),
            terminal_reason: task.terminal_reason.clone(),
            checkout_modified: modified(Path::new(path)),
            target_modified: modified(&Path::new(path).join("target")),
        }
    }

    pub fn was_clean(&self, task_id: &str) -> bool {
        CLEAN_SCANS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(task_id)
            == Some(self)
    }

    pub fn record_clean(self, task_id: &str) {
        let mut clean = CLEAN_SCANS.lock().unwrap_or_else(|p| p.into_inner());
        if clean.len() >= CLEAN_SCAN_LIMIT && !clean.contains_key(task_id) {
            if let Some(evicted) = clean.keys().next().cloned() {
                clean.remove(&evicted);
            }
        }
        clean.insert(task_id.into(), self);
    }
}

pub fn unchanged(task: &ManagerTaskRecord, path: &str, includes_dependencies: bool) -> bool {
    let clean = CLEAN_SCANS.lock().unwrap_or_else(|p| p.into_inner());
    // Avoid even the filesystem stats when no clean scan has been recorded.
    clean
        .get(&task.background_task_id)
        .is_some_and(|recorded| *recorded == Fingerprint::new(task, path, includes_dependencies))
}
