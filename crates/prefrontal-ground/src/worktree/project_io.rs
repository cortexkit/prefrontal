//! Tracks folder I/O in a detached maintenance pass, including concurrent worktree-pool audits.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

tokio::task_local! {
    static PROGRESS: Arc<FolderProgress>;
}

#[derive(Default)]
pub struct FolderProgress {
    active: Mutex<ActiveFolders>,
}

#[derive(Default)]
struct ActiveFolders {
    next_id: u64,
    folders: BTreeMap<u64, (Instant, PathBuf)>,
}

impl FolderProgress {
    pub fn track<F: Future>(self: Arc<Self>, work: F) -> impl Future<Output = F::Output> {
        PROGRESS.scope(self, work)
    }

    pub fn oldest_wait(&self, now: Instant) -> Option<(Duration, PathBuf)> {
        let active = self.active.lock().unwrap();
        let (_, (since, path)) = active.folders.first_key_value()?;
        Some((now.saturating_duration_since(*since), path.clone()))
    }
}

/// Track the folder for the duration of a filesystem call or its blocking-worker await.
pub fn enter(folder: impl AsRef<Path>) -> Option<FolderAccess> {
    let progress = PROGRESS.try_with(Arc::clone).ok()?;
    let id = {
        let mut active = progress.active.lock().unwrap();
        let id = active.next_id;
        active.next_id += 1;
        active
            .folders
            .insert(id, (Instant::now(), folder.as_ref().to_path_buf()));
        id
    };
    Some(FolderAccess { progress, id })
}

pub struct FolderAccess {
    progress: Arc<FolderProgress>,
    id: u64,
}

impl Drop for FolderAccess {
    fn drop(&mut self) {
        self.progress
            .active
            .lock()
            .unwrap()
            .folders
            .remove(&self.id);
    }
}

/// Blocking workers do not inherit task locals. Capture progress before spawning one that
/// visits several folders, so it can report the actual folder instead of the whole batch.
pub fn wrap_blocking<F: FnOnce() -> T, T>(work: F) -> impl FnOnce() -> T {
    let progress = PROGRESS.try_with(Arc::clone).ok();
    move || match progress {
        Some(progress) => PROGRESS.sync_scope(progress, work),
        None => work(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn progress_follows_blocking_workers_and_reports_the_oldest_active_folder() {
        let progress = Arc::new(FolderProgress::default());
        progress
            .clone()
            .track(async {
                let progress = Arc::clone(&progress);
                tokio::task::spawn_blocking(wrap_blocking(move || {
                    let first = enter("first");
                    let second = enter("second");
                    assert_eq!(
                        progress.oldest_wait(Instant::now()).unwrap().1,
                        Path::new("first")
                    );
                    drop(first);
                    assert_eq!(
                        progress.oldest_wait(Instant::now()).unwrap().1,
                        Path::new("second")
                    );
                    drop(second);
                    assert!(progress.oldest_wait(Instant::now()).is_none());
                }))
                .await
                .unwrap();
            })
            .await;
        assert!(enter("outside maintenance").is_none());
    }
}
