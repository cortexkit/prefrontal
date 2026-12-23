//! Consults whose phase has stopped moving with nothing named to wait for, and
//! the one owner notice each such stall gets.
//!
//! Phase transitions bump `consult.updated_at` together with `phase_epoch`;
//! other consult writes bump it too, so `updated_at` is the latest time the
//! consult could have advanced, never earlier than its last real advance. A
//! stall is therefore never reported early, only (rarely) late.

use rusqlite::{params, Transaction, TransactionBehavior};

use crate::inbox::{campaign_notice, CoreNoticeOutcome};
use crate::spec_decision::OWNER_PARK_ASK_SQL;
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const NAMESPACE: &str = "consult_stall";

/// A consult that has not advanced since `last_progress_at` and names no wait
/// the store can see.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StalledConsult {
    pub consult_id: String,
    pub phase_epoch: i64,
    pub consult_phase: String,
    pub caller_session: Option<String>,
    pub last_progress_at: i64,
}

/// SQL over `consult c`: the consult names something it waits for, so it is
/// not stalled. `?1` is now.
///
/// - an open ask about it (an owner-loop, clarify or ruling ask names the
///   consult as its task or asker);
/// - an open review model hold, or a routing retry that is not yet due;
/// - an attempt waiting to send, running, or canceling.
const NAMED_WAIT: &str = "(
     EXISTS (SELECT 1 FROM consult_pause p WHERE p.consult_id=c.consult_id AND p.resumed_at IS NULL)
  OR
     EXISTS (SELECT 1 FROM ask_requests r
             WHERE (r.task_id = c.consult_id OR r.asker_session_id = c.consult_id)
               AND r.answered_at IS NULL AND r.canceled_at IS NULL
               AND r.auto_proceeded_at IS NULL)
   OR (c.routing_retry_at IS NOT NULL AND c.routing_retry_at > ?1)
   OR (CASE WHEN json_valid(c.routing_wait_json)
       THEN json_type(c.routing_wait_json,'$.routingWait.review_hold')='object' END) IS TRUE
  OR EXISTS (SELECT 1 FROM llm_attempt a
             WHERE a.consult_id = c.consult_id
               AND a.state IN ('prepared', 'sent', 'canceling'))
)";

// Used by the sweep and by the posting transaction. `?2` is the latest time
// the candidate could have made progress and still qualify for this notice.
//
// The first phase test repeats the condition of the partial index of live
// consults (`ownership_live_consults`), so SQLite scans that index and never
// visits a finished consult. Without it the read visited every consult ever
// stored, and since the row stores `phase` after `prompt_json`, it read every
// stored prompt.
const STALL_CANDIDATE: &str =
    "FROM consult c LEFT JOIN campaign cp ON cp.campaign_id = c.consult_id
    WHERE c.phase NOT IN ('done','failed','superseded')
      AND c.phase NOT IN ('dispatch', 'await_children')
      AND NOT EXISTS (SELECT 1 FROM work_owner o WHERE o.kind='consult' AND o.id=c.consult_id)
      AND (cp.campaign_id IS NULL OR cp.phase NOT IN ('done', 'failed', 'superseded', 'dispatch'))
      AND c.updated_at <= ?2";

/// `stalled_consults`' read. `?1` is now, `?2` the stall cutoff, `?3` the limit.
fn stalled_consults_sql() -> String {
    format!(
        "SELECT c.consult_id, c.phase_epoch, c.phase, c.caller_session, c.updated_at
         {STALL_CANDIDATE}
           AND NOT {NAMED_WAIT}
           AND NOT EXISTS ({OWNER_PARK_ASK_SQL})
           AND NOT EXISTS (SELECT 1 FROM consult_stall_notice s
                           WHERE s.consult_id = c.consult_id
                             AND s.phase_epoch = c.phase_epoch)
         ORDER BY c.updated_at, c.consult_id
         LIMIT +?3"
    )
}

impl AlfonsoCoreStore {
    /// Running consults that have not advanced since `stalled_before`, name no
    /// wait (including an owner's park answer) and have no stall notice for
    /// their current phase epoch yet, oldest first.
    ///
    /// Left out: consults dispatching or executing slices, and consults
    /// waiting for child consults. Their work runs in workers or other
    /// consults, which carry their own progress checks.
    pub fn stalled_consults(
        &self,
        now: i64,
        stalled_before: i64,
        limit: usize,
    ) -> Result<Vec<StalledConsult>, CoreStoreError> {
        let limit = i64::try_from(limit).map_err(|e| CoreStoreError::new(e.to_string()))?;
        let sql = stalled_consults_sql();
        self.with_read(|conn| {
            conn.prepare_cached(&sql)?
                .query_map(params![now, stalled_before, limit], |row| {
                    Ok(StalledConsult {
                        consult_id: row.get(0)?,
                        phase_epoch: row.get(1)?,
                        consult_phase: row.get(2)?,
                        caller_session: row.get(3)?,
                        last_progress_at: row.get(4)?,
                    })
                })?
                .collect()
        })
    }

    /// Post the stall notice for `stalled` to its owner session in the
    /// campaign notice family, and record that it was sent, in one
    /// transaction. Returns `None` if the stall no longer qualifies or the
    /// phase epoch already has a notice.
    pub fn record_consult_stall_notice(
        &self,
        stalled: &StalledConsult,
        notice_id: &str,
        payload_json: &str,
        now: i64,
    ) -> Result<Option<CoreNoticeOutcome>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let still_stalled: bool = tx.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 {STALL_CANDIDATE}
                         AND NOT {NAMED_WAIT} AND NOT EXISTS ({OWNER_PARK_ASK_SQL})
                         AND c.consult_id=?3 AND c.phase_epoch=?4)"
                ),
                params![
                    now,
                    stalled.last_progress_at,
                    stalled.consult_id,
                    stalled.phase_epoch
                ],
                |row| row.get(0),
            )?;
            if !still_stalled {
                return Ok(None);
            }
            let claimed = tx.execute(
                "INSERT OR IGNORE INTO consult_stall_notice
                   (consult_id, phase_epoch, notice_id, outcome, sent_at)
                 VALUES (?1, ?2, ?3, 'pending', ?4)",
                params![stalled.consult_id, stalled.phase_epoch, notice_id, now],
            )?;
            if claimed == 0 {
                return Ok(None);
            }
            let notice = campaign_notice(&stalled.consult_id, notice_id, payload_json);
            let outcome = crate::inbox::insert_for_session_tx(
                &tx,
                None,
                stalled.caller_session.as_deref().unwrap_or(""),
                &notice,
                now,
            )?;
            let recorded = match &outcome {
                CoreNoticeOutcome::Inserted { .. } => "inserted".to_string(),
                CoreNoticeOutcome::Unresolved { reason } => format!("unresolved:{reason}"),
                CoreNoticeOutcome::Refused { code } => format!("refused:{code}"),
            };
            tx.execute(
                "UPDATE consult_stall_notice SET outcome = ?3
                 WHERE consult_id = ?1 AND phase_epoch = ?2",
                params![stalled.consult_id, stalled.phase_epoch, recorded],
            )?;
            tx.commit()?;
            Ok(Some(outcome))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::work_graph_fixtures::spec_test::{SeedSpecCampaign, SpecCampaignFixture};

    fn campaign(id: &str) -> SpecCampaignFixture {
        SpecCampaignFixture {
            campaign_id: id.into(),
            caller_kind: "task".into(),
            caller_session: Some("parent".into()),
            caller_directory: "/tmp/project".into(),
            prompt_json: "{}".into(),
            resolved_scope_json: "{}".into(),
            roster_json: "[]".into(),
            selection_mode: "roster".into(),
            effective_config_json: None,
            available_models_json: "[]".into(),
            exclude_route_keys_json: "[]".into(),
            subscription_keys_json: "[]".into(),
            caller_provider_id: "provider".into(),
            panel_context: None,
            caller_harness: None,
            caller_identity: None,
        }
    }

    #[test]
    fn stall_sweep_reads_only_live_consults() {
        let scratch = crate::ScratchDir::new("consult-stall-live-scan");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "consult-stall-live-scan",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let details = store
            .with_read(|c| {
                let mut statement =
                    c.prepare(&format!("EXPLAIN QUERY PLAN {}", stalled_consults_sql()))?;
                let nulls = vec![rusqlite::types::Null; statement.parameter_count()];
                let details = statement
                    .query_map(rusqlite::params_from_iter(nulls), |row| {
                        row.get::<_, String>(3)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(details)
            })
            .unwrap();
        assert!(
            details
                .iter()
                .any(|line| line.starts_with("SCAN c USING INDEX ownership_live_consults")),
            "{details:?}"
        );
        assert!(!details.iter().any(|line| line == "SCAN c"), "{details:?}");

        for (id, phase) in [
            ("ct_stalled", "fanout"),
            ("ct_done", "done"),
            ("ct_dispatch", "dispatch"),
        ] {
            store.seed_spec_campaign(&campaign(id), 1).unwrap();
            store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "UPDATE consult SET phase=?2, updated_at=0 WHERE consult_id=?1",
                        params![id, phase],
                    )?;
                    c.execute(
                        "DELETE FROM work_owner WHERE kind='consult' AND id=?1",
                        [id],
                    )
                })
                .unwrap();
        }
        let stalled: Vec<String> = store
            .stalled_consults(10_000, 1_000, 500)
            .unwrap()
            .into_iter()
            .map(|consult| consult.consult_id)
            .collect();
        assert_eq!(stalled, ["ct_stalled"]);
    }
}
