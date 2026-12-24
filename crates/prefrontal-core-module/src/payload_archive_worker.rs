use std::{future::Future, sync::Arc, time::Duration};

use prefrontal_core_store::{
    change_feed::ChangeSubscription,
    payload_archive::{BatchReport, PayloadArchiveMover, CANDIDATE_INPUTS, MOVEMENT_ENABLED},
};
use tokio::{sync::Notify, task::JoinHandle, time};

use crate::{ManagerRuntime, SharedStore};

#[path = "payload_expiry_worker.rs"]
pub(crate) mod expiry;

const WORK_PERIOD: Duration = Duration::from_secs(1);
const SAFETY_PERIOD: Duration = Duration::from_secs(5 * 60);

/// Moves the texts of finished work to the archive, and deletes those of
/// workers whose chats are gone.
pub(super) fn spawn(manager: &Arc<ManagerRuntime>, store: SharedStore) -> Vec<JoinHandle<()>> {
    let expiry = expiry::spawn(manager, Arc::clone(&store));
    spawn_mover(manager, store)
        .into_iter()
        .chain([expiry])
        .collect()
}

fn spawn_mover(manager: &Arc<ManagerRuntime>, store: SharedStore) -> Option<JoinHandle<()>> {
    MOVEMENT_ENABLED.then(|| {
        let commits = store.change_feed().subscribe(Some(CANDIDATE_INPUTS));
        let mover = Arc::new(PayloadArchiveMover::new(store));
        let manager = Arc::clone(manager);
        tokio::spawn(run(commits, move |read_candidates| {
            let manager = Arc::clone(&manager);
            let mover = Arc::clone(&mover);
            async move {
                manager
                    .run_cadence_pass("payload_archive", async move {
                        match tokio::task::spawn_blocking(move || {
                            mover.run_scheduled(read_candidates)
                        })
                        .await
                        {
                            Ok(Ok(report)) => Some(report),
                            Ok(Err(error)) => {
                                tracing::error!(%error, "archive_batch_failed");
                                None
                            }
                            Err(error) if error.is_panic() => {
                                std::panic::resume_unwind(error.into_panic())
                            }
                            Err(error) => {
                                tracing::error!(%error, "archive_batch_join_failed");
                                None
                            }
                        }
                    })
                    .await
                    .flatten()
            }
        }))
    })
}

async fn run<F: Future<Output = Option<BatchReport>>>(
    commits: ChangeSubscription,
    mut pass: impl FnMut(bool) -> F,
) {
    let changed = Arc::new(Notify::new());
    let wake = Arc::clone(&changed);
    commits.set_waker(Arc::new(move || wake.notify_one()));
    let mut tick = time::interval_at(time::Instant::now() + WORK_PERIOD, WORK_PERIOD);
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut next_candidate_read = time::Instant::now();
    let mut read_candidates = true;
    loop {
        // The pass sees commits already published. Keep anything that arrives
        // during the pass, since its reads may have missed those commits.
        let inputs_changed = commits.take().is_some();
        read_candidates |= inputs_changed || time::Instant::now() >= next_candidate_read;
        let Some(report) = pass(read_candidates).await else {
            // A failed pass must not lose a candidate read requested by a commit.
            tick.tick().await;
            continue;
        };
        if read_candidates {
            next_candidate_read = time::Instant::now() + SAFETY_PERIOD;
        }
        read_candidates = report.selected != 0;
        if !read_candidates && !report.maintenance_pending {
            // A Notify permit may outlive the event taken above. Only pending
            // commits should end the wait early; the timer covers other writers.
            let _ = time::timeout_at(next_candidate_read, async {
                while commits.take().is_none() {
                    changed.notified().await;
                }
            })
            .await;
            read_candidates = true;
            tick.reset();
        } else {
            tick.tick().await;
        }
    }
}

#[cfg(test)]
#[path = "payload_archive_worker_tests.rs"]
mod tests;
