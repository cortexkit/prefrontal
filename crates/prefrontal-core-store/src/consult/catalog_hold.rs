//! Holds on review seats while the runner's model catalog is withdrawn.
//!
//! A hold lives in the attempt's registry context under `$.catalogTurn`, and the later
//! send that a release puts out lives beside it under `$.catalogSend`. The caller decides
//! what a hold says; this module only makes each change conditional on the attempt, the
//! send and the hold the caller read.

use super::{attempt_fence, attempt_reads, err, AlfonsoCoreStore, ConsultStoreResult};
use prefrontal_core::consult::LlmAttemptState;
use rusqlite::{params, Transaction, TransactionBehavior};
use serde_json::Value;

/// Where an attempt keeps its hold and the history behind it.
pub const CATALOG_TURN_KEY: &str = "catalogTurn";
/// Where an attempt keeps the newest request sent in place of a refused or stopped one.
pub const CATALOG_SEND_KEY: &str = "catalogSend";

/// The registry-context keys of the later turns an attempt can start in its own session.
pub(super) const TURN_KEYS: [&str; 5] = [
    "replyRepair",
    "runnerContinuation",
    "pauseResume",
    "mergeReplyContinuation",
    CATALOG_SEND_KEY,
];

/// The newest same-session turn an attempt has claimed. Without one, the attempt's own
/// send is still the current one. A successor attempt inherits its predecessor's context,
/// so a marker counts only for the attempt it names.
pub fn active_turn<'a>(attempt_id: &str, context: &'a Value) -> Option<(&'static str, &'a Value)> {
    TURN_KEYS
        .into_iter()
        .filter_map(|key| {
            let marker = context.get(key)?;
            (marker["attemptId"] == attempt_id).then_some((key, marker))
        })
        .max_by_key(|(_, marker)| {
            (
                marker["continuationSeq"].as_u64().unwrap_or(0),
                marker["claimedAt"].as_i64().unwrap_or(0),
            )
        })
}

/// One change of a seat's catalog record. It applies only while the attempt still is what
/// the caller read.
pub struct SeatCatalogWrite<'a> {
    pub attempt_id: &'a str,
    /// `prepared` or `sent`; an attempt that is being canceled never matches.
    pub state: LlmAttemptState,
    /// The send the attempt currently waits on.
    pub active_send: &'a str,
    /// ID and revision of the recorded hold, or `None` when there must be no hold.
    pub hold: Option<(&'a str, u64)>,
    /// The new `$.catalogTurn`.
    pub record: &'a Value,
    pub next_action_at: i64,
}

/// What a release sends, claimed in the same write that binds the hold to it.
pub struct SeatCatalogClaim<'a> {
    /// The new `$.catalogSend`. A repeat of the same request under its own ID has none.
    pub send: Option<&'a Value>,
    /// The run a continuation picks up. Requires a `sent` attempt held for that run.
    pub stopped_run: Option<&'a str>,
}

impl AlfonsoCoreStore {
    /// Record a hold change. False when the attempt, its send or its hold has changed.
    pub fn write_seat_catalog(&self, write: &SeatCatalogWrite<'_>) -> ConsultStoreResult<bool> {
        self.write_seat_catalog_turn(write, None)
    }

    /// Claim the one send of a released hold before it goes out. The claim leaves the
    /// attempt's state and cancellation fields alone, and a paused consult claims nothing.
    pub fn claim_seat_catalog_send(
        &self,
        write: &SeatCatalogWrite<'_>,
        claim: &SeatCatalogClaim<'_>,
    ) -> ConsultStoreResult<bool> {
        self.write_seat_catalog_turn(write, Some(claim))
    }

    fn write_seat_catalog_turn(
        &self,
        write: &SeatCatalogWrite<'_>,
        claim: Option<&SeatCatalogClaim<'_>>,
    ) -> ConsultStoreResult<bool> {
        if !matches!(
            write.state,
            LlmAttemptState::Prepared | LlmAttemptState::Sent
        ) {
            return Ok(false);
        }
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let Some(row) = attempt_reads::lean(&tx, write.attempt_id)? else {
                return Ok(false);
            };
            if row.state != write.state || !attempt_fence(&tx, &row)? {
                return Ok(false);
            }
            let mut context: Value = row
                .registry_context_json
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .filter(Value::is_object)
                .unwrap_or_else(|| serde_json::json!({}));
            let active = active_turn(write.attempt_id, &context)
                .and_then(|(_, marker)| marker["sendId"].as_str())
                .unwrap_or(&row.send_id);
            let turn = &context[CATALOG_TURN_KEY];
            let hold = (turn["attemptId"] == write.attempt_id)
                .then(|| &turn["hold"])
                .filter(|hold| !hold.is_null());
            let same_hold = match (hold, write.hold) {
                (None, None) => true,
                (Some(hold), Some((id, revision))) => {
                    hold["id"] == id && hold["revision"].as_u64() == Some(revision)
                }
                _ => false,
            };
            if active != write.active_send || !same_hold {
                return Ok(false);
            }
            if let Some(claim) = claim {
                let paused = tx
                    .prepare(
                        "SELECT 1 FROM consult_pause WHERE consult_id=?1 AND resumed_at IS NULL",
                    )?
                    .exists([&row.consult_id])?;
                let released = hold.is_some_and(|hold| hold["state"] == "released");
                let continues = claim.stopped_run.is_none_or(|run| {
                    row.state == LlmAttemptState::Sent
                        && hold.is_some_and(|hold| hold["kind"]["stopped_run_id"] == run)
                });
                if paused || !released || !continues {
                    return Ok(false);
                }
                if let Some(send) = claim.send {
                    context[CATALOG_SEND_KEY] = send.clone();
                }
            }
            context[CATALOG_TURN_KEY] = write.record.clone();
            let changed = tx.execute(
                "UPDATE llm_attempt SET registry_context_json=?2,next_action_at=?3,probe_attempts=0
                 WHERE attempt_id=?1 AND state=?4 AND cancel_requested_at IS NULL
                   AND registry_context_json IS ?5",
                params![
                    write.attempt_id,
                    context.to_string(),
                    write.next_action_at,
                    write.state.token(),
                    row.registry_context_json,
                ],
            )? == 1;
            tx.commit()?;
            Ok(changed)
        })
        .map_err(err)
    }

    /// Make every waiting seat due now, after the catalog's trust may have changed. Being
    /// due only lets the seat ask again; it releases nothing.
    pub fn wake_waiting_catalog_seats(&self, now: i64) -> ConsultStoreResult<usize> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt SET next_action_at=?1
                 WHERE state IN ('prepared','sent') AND next_action_at>?1
                   AND CASE WHEN json_valid(registry_context_json)
                       THEN json_extract(registry_context_json,'$.catalogTurn.hold.state')='waiting'
                        AND json_extract(registry_context_json,'$.catalogTurn.attemptId')=attempt_id END",
                [now],
            )
        })
        .map_err(err)
    }
}
