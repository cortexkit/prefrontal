use std::sync::Arc;

#[cfg(test)]
use super::inbox_receipt_overlap_tests;
use super::{now_ms, ManagerRuntime};

impl ManagerRuntime {
    pub(super) async fn run_inbox_scheduler_pass_checked(
        self: &Arc<Self>,
    ) -> (usize, Option<i64>, bool) {
        use crate::inbox::{runner_head::RunnerHeadAdapter, scheduler::TargetKind};
        use prefrontal_core::write_ledger::{
            current_store_label, store_labelled, with_store_label,
        };
        struct ClearOnFailure<'a> {
            state: &'a crate::inbox::scheduler::SchedulerState,
            succeeded: bool,
        }
        impl Drop for ClearOnFailure<'_> {
            fn drop(&mut self) {
                if !self.succeeded {
                    self.state.invalidate_parking();
                }
            }
        }
        let started_at = now_ms();
        let mut parking = ClearOnFailure {
            state: self.inbox.scheduler_state(),
            succeeded: false,
        };
        let parent_label = current_store_label().unwrap_or_else(|| "inbox_scheduler".into());
        let subphase = |step: &str| format!("{parent_label}:{step}");
        if let Some(deadline) = self.store.automatic_work_wait_until(now_ms()) {
            return (0, Some(deadline), false);
        }
        if !self.recover_inbox_on_boot() {
            return (0, None, true);
        }
        let mut failed = false;
        let mut next_due = None;
        // Connect to Broca only when a worker has inbox work, so a core with no
        // Broca does not pay a connect attempt every pass.
        let worker_work = self.inbox.prepare_worker_work(now_ms());
        failed |= worker_work.is_err();
        let worker_work = worker_work.unwrap_or(false);
        let mut worker_ready = false;
        if worker_work {
            let placements = self.store.inbox_worker_placements().unwrap_or_else(|_| {
                failed = true;
                Vec::new()
            });
            for placement in placements {
                let ready = self
                    .prepare_inbox_worker(&placement, subphase("worker_prepare"))
                    .await;
                worker_ready |= ready;
                failed |= !ready;
            }
        }
        let broca = self.inbox.inbox_broca_adapter();
        let observer: Arc<dyn crate::inbox::scheduler::InboxObserver> =
            broca.observer(Arc::new(self.inbox_observer()));
        // Heads moved onto an llm-runner are delivered to through that runner.
        let runner_sender: Arc<dyn crate::inbox::runner_head::RunnerHeadSender> = Arc::new(
            crate::runner_head_runtime::RuntimeRunnerHeadSender(Arc::clone(self)),
        );
        #[cfg(any(test, feature = "test-support"))]
        let runner_sender = self
            .test_head_sender
            .lock()
            .unwrap()
            .clone()
            .map(|sender| sender as Arc<dyn crate::inbox::runner_head::RunnerHeadSender>)
            .unwrap_or(runner_sender);
        #[cfg(test)]
        let runner_sender = inbox_receipt_overlap_tests::HEAD_SENDER
            .try_with(Arc::clone)
            .unwrap_or(runner_sender);
        let runner_head_queues = Arc::new(
            RunnerHeadAdapter::new(Arc::clone(&self.store), runner_sender)
                .with_recovered_sends(self.inbox.recovered_sends())
                .with_queue_state(self.inbox.runner_queue_state())
                .with_head_catalog(self.catalog_policy.clone()),
        );
        let (due, checked) = self.check_catalog_holds(&runner_head_queues).await;
        next_due = next_due.into_iter().chain(due).min();
        failed |= !checked;
        let recovered = runner_head_queues.recover_unreturned(now_ms()).await;
        if let Err(error) = &recovered {
            failed = true;
            tracing::warn!(%error, "checking sends left by the previous process failed; the next pass retries");
        }
        let (receipt_heads, receipts) =
            runner_head_queues.queued_reconciliation_for_scheduler(now_ms());
        tokio::pin!(receipts);
        let overlap: Option<crate::inbox_account_gate::ReceiptOverlap<'_>> = match &receipt_heads {
            Some(heads) => Some((heads, receipts.as_mut())),
            None => {
                if let Err(error) = receipts.as_mut().await {
                    failed = true;
                    tracing::warn!(%error, "runner head queued notices could not be reconciled");
                }
                None
            }
        };
        let runner_heads =
            Arc::clone(&runner_head_queues) as Arc<dyn crate::inbox::scheduler::InboxAdapter>;
        let releases = crate::inbox::release::ReleaseDriver::new(
            Arc::clone(&self.store),
            Arc::clone(&observer),
            Arc::new(crate::inbox::family_a::CoreTemplates::new(Arc::clone(
                &self.store,
            ))),
            Arc::new(crate::inbox::release::WakePolicyQuietHours::new(
                Arc::clone(&self.store),
            )),
        )
        .with_adapter(
            crate::inbox::runner_head::RUNNER_HEAD_ADAPTER,
            Arc::clone(&runner_heads),
        )
        .with_head_catalog(self.catalog_policy.clone());
        let scheduler = crate::inbox::scheduler::InboxScheduler::new(
            Arc::clone(&self.store),
            observer,
            Arc::new(crate::inbox::family_a::CoreTemplates::new(Arc::clone(
                &self.store,
            ))),
            Arc::new(crate::inbox::family_f::OperationalReadiness::new(
                Arc::clone(&self.store),
                Arc::clone(&self.core_ctx.session_activity),
            )),
        )
        .with_adapter(
            TargetKind::Head,
            crate::inbox::runner_head::RUNNER_HEAD_ADAPTER,
            runner_heads,
        )
        .with_adapter(
            TargetKind::Worker,
            crate::inbox::broca::BROCA_ADAPTER,
            Arc::clone(&broca) as Arc<dyn crate::inbox::scheduler::InboxAdapter>,
        )
        .with_head_catalog(self.catalog_policy.clone());
        // Adopted legacy notices follow the durable intent that still owns
        // their delivery, until that intent settles.
        let adopted = match self.store.inbox_reconcile_adopted_group_a(now_ms()) {
            Ok(changed) => changed,
            Err(error) => {
                failed = true;
                eprintln!("[inbox] adopted notice settlement failed: {error}");
                0
            }
        } + match self.store.inbox_reconcile_adopted_group_d(now_ms()) {
            Ok(changed) => changed,
            Err(error) => {
                failed = true;
                eprintln!("[inbox] adopted room notice settlement failed: {error}");
                0
            }
        };
        let scheduler = Arc::new(scheduler);
        let (scheduled, pass_deadline, due, schedule_failed, receipts) =
            crate::inbox_account_gate::run_pass(
                &self.store,
                self.inbox.scheduler_state(),
                &self.core_ctx.session_activity,
                &scheduler,
                Arc::new(releases),
                &subphase,
                overlap,
            )
            .await;
        if let Err(error) = receipts {
            failed = true;
            tracing::warn!(%error, "runner head queued notices could not be reconciled");
        }
        let mut rows = adopted + scheduled;
        failed |= schedule_failed;
        next_due = next_due.into_iter().chain(due).min();
        // Without a connection no follow-up is launched: a launch whose request
        // cannot be built counts as failed and records a cutoff, after which the
        // same items cannot start a run until a newer item or a later timer comes due.
        if worker_work && worker_ready {
            let wire = self.inbox.broca_wire();
            let launcher = crate::inbox::follow_up::FollowUpLauncher::new(
                Arc::clone(&self.store),
                wire,
                Arc::clone(&broca),
                Arc::new(crate::inbox::family_a::CoreTemplates::new(Arc::clone(
                    &self.store,
                ))),
                Arc::new(crate::inbox::family_f::OperationalReadiness::new(
                    Arc::clone(&self.store),
                    Arc::clone(&self.core_ctx.session_activity),
                )),
            );
            match with_store_label(subphase("follow_up"), || launcher.run_pass(now_ms())) {
                Ok(report) => rows += report.claimed + report.launched,
                Err(error) => {
                    failed = true;
                    eprintln!("[inbox] follow-up launch pass failed: {error}");
                }
            }
        }
        match store_labelled(subphase("worker_receipts"), broca.tick(now_ms())).await {
            Ok(report) => rows += report.sent + report.polled,
            Err(error) => {
                failed = true;
                eprintln!("[inbox] Broca adapter tick failed: {error}");
            }
        }
        match runner_head_queues.next_action_after_recovery(now_ms(), recovered.ok().flatten()) {
            Ok(at) => next_due = next_due.into_iter().chain(at).min(),
            Err(_) => failed = true,
        }
        let (next_due, clock_failed) = self.inbox_pass_clocks(
            &scheduler,
            &broca,
            started_at,
            pass_deadline,
            next_due,
            subphase,
        );
        failed |= clock_failed;
        parking.succeeded = !failed;
        (rows, next_due, failed)
    }
}
