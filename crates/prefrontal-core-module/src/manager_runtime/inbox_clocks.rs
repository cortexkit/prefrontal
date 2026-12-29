use super::ManagerRuntime;
use crate::inbox::broca::BrocaWorkerAdapter;
use crate::inbox::scheduler::{InboxError, InboxScheduler};
use prefrontal_core::write_ledger::with_store_label;

impl ManagerRuntime {
    pub(super) fn inbox_pass_clocks(
        &self,
        scheduler: &InboxScheduler,
        broca: &BrocaWorkerAdapter,
        started_at: i64,
        pass_deadline: Option<Result<Option<i64>, String>>,
        mut next_due: Option<i64>,
        subphase: impl Fn(&str) -> String,
    ) -> (Option<i64>, bool) {
        let now = super::now_ms();
        // A completed pass already computed the policy deadline. Only the
        // fallback rereads pending items.
        let schedule_deadline = match pass_deadline {
            Some(deadline) => deadline.map_err(InboxError),
            None => with_store_label(subphase("policy_clocks"), || scheduler.next_action_at(now)),
        };
        let mut failed = false;
        for deadline in [
            schedule_deadline,
            with_store_label(subphase("worker_receipt_clock"), || {
                broca.next_action_at(now)
            }),
            // The end of a hold that passed while this pass waited for a
            // receipt was still ahead when the pass chose what goes out. It
            // needs one more pass, which starts after it.
            self.store
                .inbox_scheduler_next_action_at(started_at)
                .map_err(Into::into),
        ] {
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
