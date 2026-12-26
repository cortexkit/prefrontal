//! Inbox recovery at module start. It runs before the first scheduler pass.
//!
//! The store transaction first commits every overdue DND expiry, in `until_ms`
//! order, and then moves attempts the previous process left `claimed` or
//! `ready` to `abandoned`, returning their items to `pending`. Nothing is lost
//! by a crash before bytes commit: the items are delivered by a later claim,
//! and a renderer or launcher that is somehow still alive is fenced by the
//! bytes-commit and `sending` compare-and-sets.

use prefrontal_core_store::inbox::{InboxAttempt, RUNNER_HEAD_ADAPTER};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};

/// What startup recovery left for the delivery adapters.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RecoveryReport {
    /// Attempts that had reached `sending`. Their wire identity may already be
    /// in adapter custody, so only their own adapter may follow them up.
    pub sending: Vec<InboxAttempt>,
    /// Settled Broca attempts still owning an unconfirmed awaited-work result.
    pub unconfirmed_worker_notices: Vec<String>,
}

impl RecoveryReport {
    /// Runner head sends that the previous process started and never saw return.
    /// Recovery runs before this process sends anything, so all of them are orphans.
    pub fn unreturned_runner_sends(&self) -> Vec<String> {
        self.sending
            .iter()
            .filter(|attempt| {
                attempt.adapter == RUNNER_HEAD_ADAPTER && attempt.send_returned_at_ms.is_none()
            })
            .map(|attempt| attempt.attempt_id.clone())
            .collect()
    }
}

pub fn recover_on_boot(
    store: &AlfonsoCoreStore,
    now_ms: i64,
) -> Result<RecoveryReport, CoreStoreError> {
    Ok(RecoveryReport {
        sending: store.inbox_recover_attempts(now_ms)?,
        unconfirmed_worker_notices: store.inbox_unconfirmed_worker_notice_attempts()?,
    })
}
