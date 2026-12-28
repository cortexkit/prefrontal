//! What starts an inbox pass: runner wakes, session activity and, while a
//! withdrawn model catalog holds a head's input, a change of the catalog's trust.
//! The same change makes waiting review seats due.

use std::{path::Path, sync::Arc};

use prefrontal_core_store::background_pass::PassOwner;

use super::{now_ms, ManagerRuntime};
use crate::{
    inbox::runner_head::RunnerHeadAdapter,
    llm_runner_consumer::catalog_policy::{
        CatalogContinuationTexts, CatalogPolicy, CatalogTrustFile,
    },
};

#[cfg(test)]
mod tests;

pub(crate) type SharedCatalogPolicy = Option<Arc<CatalogPolicy>>;

impl ManagerRuntime {
    /// Compose unattended catalog recovery with its reader and continuation texts.
    pub fn with_catalog_policy(mut self, policy: Arc<CatalogPolicy>) -> Self {
        self.inbox.set_catalog_policy(Arc::clone(&policy));
        self.work.set_catalog_policy(Arc::clone(&policy));
        self.campaign.set_catalog_policy(Arc::clone(&policy));
        self.catalog_policy = Some(policy);
        self
    }

    /// Follow the trust file in the CortexKit data directory that holds the store.
    /// Call this before the runtime is shared: the inbox owner looks for the
    /// policy only when it starts.
    pub fn with_catalog_trust_file(self, sqlite_path: &Path) -> Self {
        // Core's store is in its own folder in CortexKit's data directory.
        let Some(data_dir) = sqlite_path.parent().and_then(Path::parent) else {
            return self;
        };
        self.with_catalog_policy(Arc::new(CatalogPolicy::new(
            Arc::new(CatalogTrustFile::in_data_dir(data_dir)),
            CatalogContinuationTexts::standard(),
        )))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn catalog_policy_for_tests(&self) -> SharedCatalogPolicy {
        self.catalog_policy.clone()
    }

    pub(super) async fn serve_runner_head_inbox_wakes(self: &Arc<Self>) {
        let listener = self.inbox.runner_inbox_listener();
        loop {
            let targets = match listener.next_targets().await {
                Ok(targets) => targets,
                Err(error) => {
                    tracing::warn!(%error, "runner inbox wake lookup failed");
                    continue;
                }
            };
            self.run_cadence_pass("runner_inbox_wakes", async {
                self.run_runner_head_inbox_wake_pass(&targets);
            })
            .await;
        }
    }

    pub(super) fn run_runner_head_inbox_wake_pass(
        self: &Arc<Self>,
        targets: &[prefrontal_core_store::inbox::InboxTarget],
    ) {
        if self.store.automatic_work_wait_until(now_ms()).is_some() {
            return;
        }
        if !self.ensure_inbox_recovered(true) {
            return;
        }
        let scheduler = crate::inbox::scheduler::InboxScheduler::new(
            Arc::clone(&self.store),
            Arc::new(self.inbox_observer()),
            Arc::new(crate::inbox::family_a::CoreTemplates::new(Arc::clone(
                &self.store,
            ))),
            Arc::new(crate::inbox::family_f::OperationalReadiness::new(
                Arc::clone(&self.store),
                Arc::clone(&self.core_ctx.session_activity),
            )),
        )
        .with_adapter(
            crate::inbox::scheduler::TargetKind::Head,
            crate::inbox::runner_head::RUNNER_HEAD_ADAPTER,
            Arc::new(
                crate::inbox::runner_head::RunnerHeadAdapter::new(
                    Arc::clone(&self.store),
                    Arc::new(crate::runner_head_runtime::RuntimeRunnerHeadSender(
                        Arc::clone(self),
                    )),
                )
                .with_queue_state(self.inbox.runner_queue_state())
                .with_head_catalog(self.catalog_policy.clone()),
            ),
        )
        .with_head_catalog(self.catalog_policy.clone());
        crate::inbox::runner_wake::drive_targets(&scheduler, targets, now_ms());
    }

    /// Own inbox recovery independently of the residual recovery cadence.
    /// Translate activity changes into an owner wake without invalidating
    /// parked targets whose own activity has not changed.
    pub fn spawn_inbox_owner(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let rt = Arc::clone(self);
        tokio::spawn(async move {
            let mut activity = rt.subscribe_session_activity_changes();
            let activity_store = Arc::clone(&rt.store);
            let activity_wakes = async move {
                while activity.changed().await.is_ok() {
                    activity_store.wake_inbox_pass();
                }
            };
            let trust_wakes = Arc::clone(&rt).wake_inbox_on_catalog_changes();
            let held_sidekicks = Arc::clone(&rt).serve_held_sidekick_lanes();
            let store = Arc::clone(&rt.store);
            let summary_runtime = Arc::clone(&rt);
            let owner = crate::background_owner::serve_with_summary(
                store,
                PassOwner::Inbox,
                move || {
                    let rt = Arc::clone(&rt);
                    async move {
                        match rt
                            .run_cadence_pass(
                                "inbox_scheduler",
                                rt.run_inbox_scheduler_pass_checked(),
                            )
                            .await
                        {
                            Some((_, next, false)) => Ok(next),
                            Some((_, _, true)) => {
                                Err("inbox pass failed; input revision remains unacknowledged"
                                    .into())
                            }
                            None => {
                                Err("inbox pass panicked; input revision remains unacknowledged"
                                    .into())
                            }
                        }
                    }
                },
                move || {
                    let metrics = summary_runtime
                        .inbox
                        .scheduler_state()
                        .take_parking_metrics();
                    format!(
                    " scheduler_passes={} targets_pending={} targets_visited={} named={} everybody={} deadline={} safety_net={} never_parked={} missed_wakes={}",
                    metrics.passes, metrics.pending, metrics.visited(), metrics.named, metrics.everybody,
                    metrics.deadline, metrics.safety_net, metrics.never_parked, metrics.missed_wakes,
                )
                },
            );
            tokio::select! { _ = activity_wakes => {}, _ = trust_wakes => {}, _ = held_sidekicks => {}, _ = owner => {} }
        })
    }

    /// Runs until the process ends, also when no policy is composed.
    async fn wake_inbox_on_catalog_changes(self: Arc<Self>) {
        let hints = self
            .catalog_policy
            .as_ref()
            .map(|policy| policy.subscribe_hints());
        if let Some(mut hints) = hints {
            while hints.changed().await.is_ok() {
                self.campaign.wake_catalog_seats(&self.store);
                if let Err(error) = self.store.background_pass_changed(PassOwner::Inbox) {
                    tracing::warn!(%error, "head catalog trust change could not wake the inbox owner");
                }
            }
        }
        std::future::pending::<()>().await;
    }

    /// Check the holds that are due. Returns when the next one is, and whether
    /// this check succeeded.
    pub(super) async fn check_catalog_holds(
        self: &Arc<Self>,
        queues: &RunnerHeadAdapter,
    ) -> (Option<i64>, bool) {
        let hint = self
            .catalog_policy
            .as_ref()
            .and_then(|policy| *policy.subscribe_hints().borrow());
        let now = now_ms();
        let (input, stopped) = tokio::join!(queues.reconcile_catalog_input(now, hint), async {
            let stopped = self.stopped_catalog_candidates(now).await?;
            self.check_stopped_catalog_turns(stopped, hint, now).await
        },);
        let mut ok = true;
        let mut due = None;
        let mut released = false;
        for result in [input.map_err(|error| error.to_string()), stopped] {
            match result {
                Ok((next, wake)) => {
                    due = due.into_iter().chain(next).min();
                    released |= wake;
                }
                Err(error) => {
                    tracing::warn!(%error, "head catalog holds could not be checked");
                    ok = false;
                }
            }
        }
        if released {
            if let Err(error) = self.store.background_pass_changed(PassOwner::Inbox) {
                tracing::warn!(%error, "catalog release could not wake the inbox owner");
                ok = false;
            }
        }
        (due, ok)
    }
}
