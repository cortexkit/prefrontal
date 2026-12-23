use super::ManagerRuntime;
use crate::inbox::broca::BrocaWorkerAdapter;
use crate::inbox::scheduler::{InboxError, InboxScheduler};
use prefrontal_core::write_ledger::with_store_label;

impl ManagerRuntime {
    pub(super) fn inbox_pass_clocks(
        &self,
        scheduler: &InboxScheduler,
        broca: &BrocaWorkerAdapter,
        pass_deadline: Option<Result<Option<i64>, String>>,
        mut next_due: Option<i64>,
        subphase: impl Fn(&str) -> String,
    ) -> (Option<i64>, bool) {
        let now = super::now_ms();
        // A completed pass already computed the policy and activity deadlines
        // from its readiness results. Only the fallback rereads pending items.
        let schedule_deadlines = match pass_deadline {
            Some(deadline) => vec![deadline.map_err(InboxError)],
            None => with_store_label(subphase("policy_activity_clocks"), || {
                scheduler.next_actions_with_activity(
                    self.inbox.activity_recovery(),
                    &self.core_ctx.session_activity,
                    now,
                )
            })
            .into_iter()
            .collect(),
        };
        let mut failed = false;
        for deadline in schedule_deadlines.into_iter().chain([
            with_store_label(subphase("worker_receipt_clock"), || {
                broca.next_action_at(now)
            }),
            self.store
                .inbox_scheduler_next_action_at(now)
                .map_err(Into::into),
        ]) {
            match deadline {
                Ok(at) => next_due = next_due.into_iter().chain(at).min(),
                Err(error) => {
                    failed = true;
                    eprintln!("[inbox] next action unavailable: {error}");
                }
            }
        }
        (next_due, failed)
    }
}
