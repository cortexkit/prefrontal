use std::{ops::ControlFlow, sync::Arc};

use super::{ManagerRuntime, SharedStore};

pub(super) fn spawn(manager: &ManagerRuntime, store: SharedStore) -> tokio::task::JoinHandle<()> {
    manager.spawn_startup_cadence("work_score_scorer_backfill", move || {
        let store = Arc::clone(&store);
        async move {
            match tokio::task::spawn_blocking(move || store.backfill_work_score_scorers()).await {
                Ok(Ok(false)) => return ControlFlow::Break(()),
                Ok(Ok(true)) => {}
                Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                error => tracing::warn!(
                    ?error,
                    "work score scorer backfill failed; it resumes on the next pass"
                ),
            }
            ControlFlow::Continue(())
        }
    })
}
