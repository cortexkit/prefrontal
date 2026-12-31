//! Changes outside the inbox can make a refused delivery worth trying again.

use rusqlite::{Transaction, TransactionBehavior};

use crate::{background_pass::PassOwner, AlfonsoCoreStore, CoreStoreError};

pub(crate) fn restored_chat_ready(
    tx: &Transaction<'_>,
    agent: &str,
    at: i64,
) -> rusqlite::Result<()> {
    let blocked = "SELECT i.item_id FROM inbox_item i JOIN inbox_target_refusal r USING(item_id)
                   WHERE i.target_kind='head' AND i.target_id=?1 AND i.state='pending'
                   AND r.code IN ('session_left','session_unknown')";
    tx.execute(
        &format!(
            "UPDATE runner_head_delivery_refusals SET retry_at_ms=?2
        WHERE agent_id=?1 AND retry_at_ms>?2 AND EXISTS ({blocked})"
        ),
        rusqlite::params![agent, at],
    )?;
    tx.execute(
        &format!(
            "UPDATE inbox_claim_block SET retry_at_ms=?2
        WHERE kind='backoff' AND retry_at_ms>?2 AND item_id IN ({blocked})"
        ),
        rusqlite::params![agent, at],
    )?;
    Ok(())
}

/// The runner's codes for a message it refused because nobody is signed in at the model's
/// provider, or because that sign-in has ended.
const SIGN_IN_REFUSALS: [&str; 3] = ["provider_not_signed_in", "auth_required", "needs_reauth"];
pub const FOLDER_NOT_APPROVED: &str = "folder_not_approved";
pub const PROJECT_FOLDER_CHANGING: &str = "project_folder_changing";

pub fn sign_in_refusal(code: &str) -> bool {
    SIGN_IN_REFUSALS.contains(&code)
}

impl AlfonsoCoreStore {
    /// `at` is when routing's notice arrived.
    pub fn inbox_supply_changed(&self, at: i64) -> Result<(), CoreStoreError> {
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
                  WHERE account_retry_at_ms>?1 AND json_extract(notice_account_codes,'$[0]') IS NOT ?2",
                rusqlite::params![at, super::SPEND_LIMIT_DECLINED],
            )?;
            pull_forward_refusals(&tx, at, &SIGN_IN_REFUSALS)?;
            tx.commit()
        })?;
        self.background_pass_changed(PassOwner::Inbox)
    }

    /// The project replica changed. Only a fresh resolve can lift the hold;
    /// bring the retry forward without otherwise clearing any refusal state.
    pub fn inbox_project_placement_changed(&self, at: i64) -> Result<(), CoreStoreError> {
        let changed = self.with_inbox_writer("project_placement_changed", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let changed = pull_forward_refusals(&tx, at, &[FOLDER_NOT_APPROVED])?;
            tx.commit()?;
            Ok(changed)
        })?;
        if changed {
            self.background_pass_changed(PassOwner::Inbox)?;
        }
        Ok(())
    }
}

fn pull_forward_refusals(tx: &Transaction<'_>, at: i64, codes: &[&str]) -> rusqlite::Result<bool> {
    let codes = serde_json::json!(codes).to_string();
    let refused = "SELECT i.item_id,i.target_id FROM inbox_item i JOIN inbox_target_refusal r
                    USING(item_id)
                 WHERE i.target_kind='head' AND i.state='pending'
                   AND r.code IN (SELECT value FROM json_each(?2))";
    let agents = tx.execute(
        &format!(
            "UPDATE runner_head_delivery_refusals SET retry_at_ms=?1
             WHERE retry_at_ms>?1 AND agent_id IN (SELECT target_id FROM ({refused}))"
        ),
        rusqlite::params![at, &codes],
    )?;
    let items = tx.execute(
        &format!(
            "UPDATE inbox_claim_block SET retry_at_ms=?1
             WHERE kind='backoff' AND retry_at_ms>?1 AND item_id IN (SELECT item_id FROM ({refused}))"
        ),
        rusqlite::params![at, &codes],
    )?;
    Ok(agents + items != 0)
}
