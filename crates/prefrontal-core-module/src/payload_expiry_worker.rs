//! Deletes the instructions, run records and model choices of finished workers
//! when their chats go, and the briefs of their closed work items with them.
//! The store decides which of them may go; this loop asks each project's
//! settings how long they are kept, and sets the pace.

use std::{
    collections::{hash_map::Entry, HashMap},
    path::Path,
    sync::Arc,
    time::Duration,
};

use prefrontal_base::{
    agent_details::title_for_deleted_brief,
    llm_runner_consumer::session_retention::worker_keep_days,
};
use prefrontal_core_module::{core_config::applied::RegisteredRoots, relay_custody::now_ms};
use prefrontal_core_store::{payload_archive::TextCursor, CoreStoreError};
use tokio::{task::JoinHandle, time};

use crate::{ManagerRuntime, SharedStore};

/// The pause after a page that deleted something, so other writers get their
/// turn. A backlog of 30,000 tasks takes about 16 minutes at this pace.
const PAGE_PAUSE: Duration = Duration::from_secs(1);
/// The index builder runs after startup.
const RETRY_PAUSE: Duration = Duration::from_secs(5 * 60);
/// Between two visits of every folder. Nothing wakes the loop sooner, so a text
/// can outlive its chat by this much.
const LAP_PAUSE: Duration = Duration::from_secs(60 * 60);

/// Where the current lap stands. A restart begins a new lap; the tasks already
/// done are no longer found.
#[derive(Default)]
pub(crate) struct Lap {
    attempts: Option<String>,
    checked_attempts: bool,
    root: Option<String>,
    /// Set while `root` has more due tasks, with the days its chats are kept.
    page: Option<(u32, TextCursor)>,
    /// Set once every folder was visited: where the search for the briefs of
    /// closed items goes on.
    items: Option<TextCursor>,
    /// Says which project a folder belonged to that no longer exists.
    registered: RegisteredRoots,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step {
    CheckedAttempts,
    Deleted(usize),
    LapDone,
    NotReady,
}

pub(super) fn spawn(manager: &Arc<ManagerRuntime>, store: SharedStore) -> JoinHandle<()> {
    let manager = Arc::clone(manager);
    tokio::spawn(async move {
        let mut lap = Lap::default();
        loop {
            let step = manager
                .run_cadence_pass("payload_expiry", step(&store, &mut lap, now_ms()))
                .await;
            let pause = match step {
                Some(Ok(Step::Deleted(_) | Step::CheckedAttempts)) => PAGE_PAUSE,
                Some(Ok(Step::LapDone)) => LAP_PAUSE,
                Some(Ok(Step::NotReady)) => RETRY_PAUSE,
                Some(Err(error)) => {
                    tracing::error!(%error, "deleting the texts of finished workers failed; trying again later");
                    lap = Lap::default();
                    RETRY_PAUSE
                }
                // The panic is logged by the cadence pass.
                None => {
                    lap = Lap::default();
                    RETRY_PAUSE
                }
            };
            time::sleep(pause).await;
        }
    })
}

/// Goes on from `lap` until a page deleted something or every folder was visited.
pub(crate) async fn step(
    store: &SharedStore,
    lap: &mut Lap,
    now: i64,
) -> Result<Step, CoreStoreError> {
    if !read(store, |store| store.finished_task_texts_ready()).await? {
        return Ok(Step::NotReady);
    }
    if !lap.checked_attempts {
        let after = lap.attempts.clone().unwrap_or_default();
        let (finished, next) = read(store, move |store| {
            store.finish_old_attempts_page(&after, now)
        })
        .await?;
        lap.checked_attempts = next.is_none();
        lap.attempts = next;
        if finished != 0 || !lap.checked_attempts {
            return Ok(Step::CheckedAttempts);
        }
    }
    while lap.items.is_none() {
        let Some((days, after)) = lap.page.take() else {
            let after = lap.root.take();
            let Some(root) = read(store, move |store| {
                store.next_finished_task_root(after.as_deref())
            })
            .await?
            else {
                read(store, |store| store.delete_pause_texts_of_finished_tasks()).await?;
                lap.items = Some(TextCursor::default());
                break;
            };
            // Without a number of days the folder is left for the next lap.
            lap.page = worker_keep_days(Path::new(&root), &mut lap.registered)
                .await
                .map(|days| (days, TextCursor::default()));
            lap.root = Some(root);
            continue;
        };
        let root = lap.root.clone().unwrap_or_default();
        let page = read(store, move |store| {
            store.delete_finished_task_texts(&root, days, &after, now, title_for_deleted_brief)
        })
        .await?;
        lap.page = page.next.map(|next| (days, next));
        if page.deleted > 0 {
            return Ok(Step::Deleted(page.deleted));
        }
    }
    delete_item_briefs(store, lap, now).await
}

/// The tasks come first, because an item's brief goes only after their texts.
async fn delete_item_briefs(
    store: &SharedStore,
    lap: &mut Lap,
    now: i64,
) -> Result<Step, CoreStoreError> {
    let mut keep_days: HashMap<String, Option<u32>> = HashMap::new();
    while let Some(after) = lap.items.take() {
        let (found, next) = read(store, move |store| store.closed_item_briefs(&after, now)).await?;
        lap.items = next;
        let mut due = Vec::new();
        for item in found {
            let Some(root) = &item.root else {
                due.push(item);
                continue;
            };
            let days = match keep_days.entry(root.clone()) {
                Entry::Occupied(days) => *days.get(),
                Entry::Vacant(days) => {
                    *days.insert(worker_keep_days(Path::new(root), &mut lap.registered).await)
                }
            };
            if days.is_some_and(|days| item.due(days, now)) {
                due.push(item);
            }
        }
        if due.is_empty() {
            continue;
        }
        let (deleted, resume) = read(store, move |store| {
            let (deleted, done) =
                store.delete_closed_item_briefs(&due, now, title_for_deleted_brief)?;
            // Out of writer time: go on after the last item dealt with.
            let resume = (done < due.len()).then(|| due[done - 1].at.clone());
            Ok((deleted, resume))
        })
        .await?;
        if resume.is_some() {
            lap.items = resume;
        }
        if deleted > 0 {
            // An empty page after the last one ends the lap.
            lap.items.get_or_insert_with(TextCursor::after_all);
            return Ok(Step::Deleted(deleted));
        }
    }
    *lap = Lap::default();
    Ok(Step::LapDone)
}

async fn read<T: Send + 'static>(
    store: &SharedStore,
    run: impl FnOnce(&SharedStore) -> Result<T, CoreStoreError> + Send + 'static,
) -> Result<T, CoreStoreError> {
    let store = Arc::clone(store);
    match tokio::task::spawn_blocking(move || run(&store)).await {
        Ok(result) => result,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(CoreStoreError::new(error.to_string())),
    }
}

#[cfg(test)]
#[path = "payload_expiry_worker_tests.rs"]
mod tests;
