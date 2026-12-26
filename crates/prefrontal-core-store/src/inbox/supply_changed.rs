//! What waits here for an account or a sign-in is looked at again as soon as routing says that
//! the providers and accounts it can use have changed.

use rusqlite::{Transaction, TransactionBehavior};

use crate::{background_pass::PassOwner, AlfonsoCoreStore, CoreStoreError};

/// The runner's codes for a message it refused because nobody is signed in at the model's
/// provider, or because that sign-in has ended.
const SIGN_IN_REFUSALS: [&str; 3] = ["provider_not_signed_in", "auth_required", "needs_reauth"];

pub fn sign_in_refusal(code: &str) -> bool {
    SIGN_IN_REFUSALS.contains(&code)
}

impl AlfonsoCoreStore {
    /// `at` is when routing's notice arrived.
    pub fn inbox_supply_changed(&self, at: i64) -> Result<(), CoreStoreError> {
        let codes = SIGN_IN_REFUSALS.map(|code| format!("'{code}'")).join(",");
        self.with_inbox_writer("supply_changed", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            tx.execute(
                "UPDATE runner_head_observation SET observation_json=json_set(observation_json,
                    '$.account_wait_continuation.supply_changed_at_ms',?1)
                 WHERE json_type(observation_json,'$.account_wait_continuation')='object'
                   AND NOT COALESCE(
                    json_extract(observation_json,'$.account_wait_continuation.outage'),0)
                   AND MAX(json_extract(observation_json,'$.account_wait_continuation.due_at_ms'),
                    COALESCE(json_extract(observation_json,
                        '$.account_wait_continuation.account_resets_at_ms'),0))>?1",
                [at],
            )?;
            tx.execute(
                "UPDATE runner_head_delivery_refusals SET account_retry_at_ms=?1
                 WHERE account_retry_at_ms>?1",
                [at],
            )?;
            // Only these holds end with a sign-in. For any other refusal, the notice says nothing.
            let refused = format!(
                "SELECT i.item_id,i.target_id FROM inbox_item i JOIN inbox_target_refusal r
                    USING(item_id)
                 WHERE i.target_kind='head' AND i.state='pending' AND r.code IN ({codes})"
            );
            tx.execute(
                &format!(
                    "UPDATE runner_head_delivery_refusals SET retry_at_ms=?1
                     WHERE retry_at_ms>?1
                       AND agent_id IN (SELECT target_id FROM ({refused}))"
                ),
                [at],
            )?;
            tx.execute(
                &format!(
                    "UPDATE inbox_claim_block SET retry_at_ms=?1
                     WHERE kind='backoff' AND retry_at_ms>?1
                       AND item_id IN (SELECT item_id FROM ({refused}))"
                ),
                [at],
            )?;
            tx.commit()
        })?;
        self.background_pass_changed(PassOwner::Inbox)
    }
}
