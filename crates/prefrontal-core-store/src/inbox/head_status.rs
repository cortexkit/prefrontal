//! Heads receive inbox deliveries through the existing host-effect path: the
//! `sending` compare-and-set inserts one `prompt_session` effect intent whose
//! `effect_id` is the attempt id, and the effect path (OpenCode dispatch and
//! reconciler, Pi plugin routing and acknowledgements) owns it from there.
//!
//! Many store functions write an intent's status, each in its own transaction,
//! so the inbox hooks none of them. Instead [`AlfonsoCoreStore::inbox_head_apply_intent`]
//! reads the intent's current row and applies the head intent-status table to
//! the attempt. Discovery uses a reader; a mapping that can change members is
//! checked again in the write transaction. Running it again changes nothing,
//! and it covers every writer.

use cortexkit_role_agent_inbox::read::ItemState;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::attempt::{self, get_attempt, AttemptPhase, ReceiptOutcome, ReturnCause};
use super::delivery_retention::{index_present, MEMBER_INDEX_NAME};
use super::{encode, load_item, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// Members of a head attempt still `in_flight` this long after `sending` are
/// `unconfirmed`. A Pi-routed intent is re-armed without bound by its own
/// redrive, so the inbox needs its own clock; the redrive continues, and a
/// later `completed` still lands the items.
pub const HEAD_CLOCK_MS: i64 = 10 * 60_000;

/// The key under which a head attempt's stored wire request carries its
/// effect route. A wire request without it inserts no intent.
pub const HEAD_EFFECT_KEY: &str = "head_effect";

/// Where a head attempt's `prompt_session` intent is routed: the head's
/// session, the owner that dispatches it and the epoch the route records
/// (the OpenCode provider's current epoch, 0 for a Pi route).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeadEffectRoute {
    pub target_session: String,
    pub owner_provider: String,
    pub transport: String,
    pub intent_epoch: i64,
}

/// The wire request a head adapter stores at bytes commit: the route and the
/// exact `prompt_session` payload the intent will carry.
pub fn head_wire_request(route: &HeadEffectRoute, payload: Value) -> Value {
    json!({ HEAD_EFFECT_KEY: route, "payload": payload })
}

fn stored_route(request: Option<&Value>) -> Option<(HeadEffectRoute, &Value)> {
    let request = request?;
    let route = serde_json::from_value(request.get(HEAD_EFFECT_KEY)?.clone()).ok()?;
    Some((route, request.get("payload")?))
}

/// Called inside the `sending` compare-and-set. Inserts the head attempt's
/// intent with `effect_id = attempt_id`, the stored payload and status
/// `sent_pending`. Returns false, so the caller rolls the compare-and-set
/// back, when an intent with that id already exists.
pub(super) fn on_sending(
    tx: &Transaction<'_>,
    attempt_id: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    let Some(attempt) = get_attempt(tx, attempt_id)? else {
        return Ok(true);
    };
    if !matches!(attempt.target, InboxTarget::Head(_)) {
        return Ok(true);
    }
    let Some((route, payload)) = stored_route(attempt.wire_request.as_ref()) else {
        return Ok(true);
    };
    let inserted = tx.execute(
        "INSERT INTO effect_intent (
             effect_id, task_id, effect_type, target_session, owner_provider,
             intent_epoch, transport, payload_json, status, next_reconcile_at,
             reconcile_deadline, created_at
         ) VALUES (?1, NULL, 'prompt_session', ?2, ?3, ?4, ?5, ?6, 'sent_pending', ?7, NULL, ?8)
         ON CONFLICT(effect_id) DO NOTHING",
        params![
            attempt_id,
            route.target_session,
            route.owner_provider,
            route.intent_epoch,
            route.transport,
            encode(payload)?,
            now.saturating_add(crate::effects::RECORD_INTENT_RECONCILE_GRACE_MS),
            now,
        ],
    )?;
    if inserted != 0 {
        let mut stub = payload.clone();
        if let Some(fields) = stub.as_object_mut() {
            fields.remove("parts");
            fields.remove("prompt");
            fields.insert("original_bytes".into(), json!(encode(payload)?.len()));
            fields.insert("body_cleared".into(), json!(true));
        }
        tx.execute(
            "UPDATE effect_intent SET body_stub_json=?2 WHERE effect_id=?1
            AND EXISTS(SELECT 1 FROM inbox_attempt WHERE attempt_id=?1 AND held_result=1)",
            params![attempt_id, stub.to_string()],
        )?;
    }
    Ok(inserted == 1)
}

/// The columns of an intent's current row the mapping reads.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct HeadIntentRow {
    pub status: String,
    pub terminal_reason: Option<String>,
    pub error_code: Option<String>,
    pub error_json: Option<String>,
}

pub(super) fn intent_row(
    c: &Connection,
    effect_id: &str,
) -> rusqlite::Result<Option<HeadIntentRow>> {
    c.query_row(
        "SELECT status,terminal_reason,error_code,error_json FROM effect_intent WHERE effect_id=?1",
        [effect_id],
        |r| {
            Ok(HeadIntentRow {
                status: r.get(0)?,
                terminal_reason: r.get(1)?,
                error_code: r.get(2)?,
                error_json: r.get(3)?,
            })
        },
    )
    .optional()
}

/// The claim block an unsent return records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadBlock {
    /// The host was busy; cleared by a later idle reading.
    Busy,
    /// The host lacks a capability; cleared by an epoch or capability change.
    Capability,
    /// The target session is gone; cleared when the residence epoch advances.
    SessionMissing,
    /// Any other definite not-sent; 5 s doubling to 5 min.
    Backoff,
}

/// What an intent's current row means for its attempt's items.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadVerdict {
    Landed,
    /// Stays `in_flight`, under the head clock.
    InFlight,
    /// Unsent return with this block; the next claim mints a new attempt.
    Unsent(HeadBlock),
    /// `retired(undeliverable)`.
    Undeliverable,
    /// A Pi `refused_precondition` with no reason (an old Pi journal kept the
    /// refusal but not its reason). It proves nothing was injected, so the
    /// members get one retry under a fresh attempt; a second one retires them.
    ReasonlessRefusal,
    /// `unconfirmed`: never re-sent, still landed by a later `completed`.
    Unconfirmed,
}

/// The head intent-status table. `adapter` is the residence the attempt was
/// claimed for (`opencode` or `pi`); `None` means the attempt has no intent,
/// which only happens when its wire request carried no route, so nothing was
/// ever dispatched.
pub fn head_verdict(adapter: &str, row: Option<&HeadIntentRow>) -> HeadVerdict {
    let Some(row) = row else {
        return HeadVerdict::Unsent(HeadBlock::Backoff);
    };
    let pi = adapter == "pi";
    match row.status.as_str() {
        // Includes a Pi `injected` accepted late, which rewrites the row to completed.
        "completed" => HeadVerdict::Landed,
        // Only `dispatch_armed`'s own dispatch writes this reason. A reconciler
        // redrive answered not_sent is an unresolved probe and writes nothing.
        "superseded" if row.terminal_reason.as_deref() == Some("effect_not_sent") => {
            HeadVerdict::Unsent(HeadBlock::Backoff)
        }
        // A Pi `not_sent` or `dropped_stale` acknowledgement defers the intent
        // for redrive under the same effect id; a dropped_stale may follow an
        // acceptance the host journaled, so it proves nothing.
        "not_sent" if pi => HeadVerdict::InFlight,
        // Includes a dispatch error such as OpenCode `capability_refused`,
        // which leaves the intent reconcile-owned.
        "sent_pending" => HeadVerdict::InFlight,
        "terminal" => terminal_verdict(pi, row),
        // outcome_unknown, superseded for another reason, and any other status.
        _ => HeadVerdict::Unconfirmed,
    }
}

fn terminal_verdict(pi: bool, row: &HeadIntentRow) -> HeadVerdict {
    match row.error_code.as_deref() {
        Some("refused_precondition") if pi => {
            let reason = row
                .error_json
                .as_deref()
                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                .and_then(|value| {
                    value
                        .get("reason")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                });
            match reason.as_deref() {
                Some("not_idle") => HeadVerdict::Unsent(HeadBlock::Busy),
                Some("capability_absent") => HeadVerdict::Unsent(HeadBlock::Capability),
                None => HeadVerdict::ReasonlessRefusal,
                _ => HeadVerdict::Undeliverable,
            }
        }
        Some("capability_absent") => HeadVerdict::Unsent(HeadBlock::Capability),
        Some("target_session_missing") => HeadVerdict::Unsent(HeadBlock::SessionMissing),
        Some("claim_unavailable") => HeadVerdict::Unsent(HeadBlock::Backoff),
        Some(prefrontal_core::effects::UNDELIVERED_RECONCILE_EXHAUSTED) => HeadVerdict::Unconfirmed,
        // Another clean host rejection.
        _ => HeadVerdict::Undeliverable,
    }
}

/// The module's reading of the head when the mapping runs. A busy block
/// records it, so it clears at a later idle reading; a capability block
/// records the capabilities.
#[derive(Clone, Debug, PartialEq)]
pub struct HeadObservation {
    pub boot_id: String,
    pub activity_seq: i64,
    pub capabilities: Value,
}

/// What one mapping run found and changed.
#[derive(Clone, Debug, PartialEq)]
pub struct HeadStatusReport {
    /// The verdict for the intent's current row, or `None` when the attempt is
    /// not a head attempt that reached `sending`.
    pub verdict: Option<HeadVerdict>,
    /// Members whose state this run changed.
    pub changed_items: usize,
    /// True when the head clock, not the row, made the members `unconfirmed`.
    pub head_clock: bool,
}

/// Members this attempt still owns: (any `in_flight`, any `unconfirmed`).
fn owned_members(c: &Connection, attempt_id: &str) -> rusqlite::Result<(bool, bool)> {
    c.query_row(OWNED_MEMBERS_SQL, [attempt_id], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })
}

const OWNED_MEMBERS_SQL: &str = "SELECT EXISTS(SELECT 1 FROM inbox_attempt_member m
       JOIN inbox_item i ON i.item_id=m.item_id
       WHERE m.attempt_id=?1 AND i.attempt_id=?1 AND i.state='in_flight'),
     EXISTS(SELECT 1 FROM inbox_attempt_member m
       JOIN inbox_item i ON i.item_id=m.item_id
       WHERE m.attempt_id=?1 AND i.attempt_id=?1 AND i.state='unconfirmed')";

enum HeadAction {
    Receipt(ReceiptOutcome, i64),
    Retire,
}

fn apply_plan(
    c: &Connection,
    attempt_id: &str,
    observation: &HeadObservation,
    now: i64,
) -> rusqlite::Result<(HeadStatusReport, Option<HeadAction>)> {
    let none = HeadStatusReport {
        verdict: None,
        changed_items: 0,
        head_clock: false,
    };
    let Some(attempt) = get_attempt(c, attempt_id)? else {
        return Ok((none, None));
    };
    // Runner-hosted heads have per-send receipts, not host effect intents.
    // A missing effect intent says nothing about whether their send landed.
    if !matches!(attempt.adapter.as_str(), "opencode" | "pi") {
        return Ok((none, None));
    }
    if attempt.body_cleared {
        // A missing cleared route is result_no_longer_held, not evidence that
        // the old send failed and should be returned to pending.
        return Ok((none, None));
    }
    let (InboxTarget::Head(_), Some(sending_at)) = (&attempt.target, attempt.sending_at_ms) else {
        return Ok((none, None));
    };
    if !matches!(attempt.phase, AttemptPhase::Sending | AttemptPhase::Settled) {
        return Ok((none, None));
    }
    let row = intent_row(c, attempt_id)?;
    // An attempt with a route always has its intent: both were written by the
    // sending transaction. Missing it would mean the row was pruned, which
    // proves nothing about delivery, so nothing changes.
    if row.is_none() && stored_route(attempt.wire_request.as_ref()).is_some() {
        return Ok((
            HeadStatusReport {
                verdict: Some(HeadVerdict::InFlight),
                ..none
            },
            None,
        ));
    }
    let mut verdict = head_verdict(&attempt.adapter, row.as_ref());
    // A user's own message to a session the host no longer has is a clean
    // failure: it is retired (and the phone told) rather than held for a
    // residence change the user is not waiting for.
    if verdict == HeadVerdict::Unsent(HeadBlock::SessionMissing)
        && user_turn_attempt(c, attempt_id)?
    {
        verdict = HeadVerdict::Undeliverable;
    }
    let (in_flight, unconfirmed) = owned_members(c, attempt_id)?;
    let mut report = HeadStatusReport {
        verdict: Some(verdict),
        changed_items: 0,
        head_clock: false,
    };
    let outcome = match verdict {
        // A landing also settles unconfirmed members (a late landing).
        HeadVerdict::Landed if in_flight || unconfirmed => Some(ReceiptOutcome::Landed),
        HeadVerdict::Landed => None,
        // Everything below changes only members still in flight: once a member
        // is unconfirmed, only a later completed row changes it.
        _ if !in_flight => None,
        HeadVerdict::InFlight if now.saturating_sub(sending_at) >= HEAD_CLOCK_MS => {
            report.head_clock = true;
            Some(ReceiptOutcome::Unknown)
        }
        HeadVerdict::InFlight => None,
        HeadVerdict::Unconfirmed => Some(ReceiptOutcome::Unknown),
        HeadVerdict::Unsent(block) => Some(ReceiptOutcome::Unsent(match block {
            HeadBlock::Busy => ReturnCause::Busy {
                boot_id: observation.boot_id.clone(),
                activity_seq: observation.activity_seq,
            },
            HeadBlock::Capability => ReturnCause::Capability {
                residence_epoch: attempt.residence_epoch,
                capabilities: observation.capabilities.clone(),
            },
            HeadBlock::SessionMissing => ReturnCause::SessionMissing {
                residence_epoch: attempt.residence_epoch,
            },
            HeadBlock::Backoff => ReturnCause::Backoff,
        })),
        HeadVerdict::Undeliverable => {
            return Ok((report, Some(HeadAction::Retire)));
        }
        HeadVerdict::ReasonlessRefusal => {
            // The retry decision looks up prior attempts by item ID. Leave the
            // item in flight for the next poll if this snapshot lacks the index.
            if !index_present(c, MEMBER_INDEX_NAME)? {
                return Ok((report, None));
            }
            if reasonless_refusal_retried(c, attempt_id)? {
                return Ok((report, Some(HeadAction::Retire)));
            }
            Some(ReceiptOutcome::Unsent(ReturnCause::Backoff))
        }
    };
    if let Some(outcome) = outcome {
        // Presentation happened when the effect settled, not when a later
        // scheduler pass observed it. Ask delivery stamps and reminder clocks
        // must retain that evidence time across polling delays and restarts.
        let receipt_at = if matches!(outcome, ReceiptOutcome::Landed) {
            c.query_row(
                "SELECT settled_at FROM effect_intent WHERE effect_id=?1",
                [attempt_id],
                |row| row.get::<_, Option<i64>>(0),
            )?
            .unwrap_or(now)
        } else {
            now
        };
        return Ok((report, Some(HeadAction::Receipt(outcome, receipt_at))));
    }
    Ok((report, None))
}

fn apply_tx(
    tx: &Transaction<'_>,
    attempt_id: &str,
    observation: &HeadObservation,
    now: i64,
) -> rusqlite::Result<HeadStatusReport> {
    // Recompute from current rows, not the reader's plan: an intent receipt or
    // a newer claim may have changed the verdict or ownership while we waited.
    let (mut report, action) = apply_plan(tx, attempt_id, observation, now)?;
    report.changed_items = match action {
        Some(HeadAction::Retire) => retire_undeliverable(tx, attempt_id, now)?,
        Some(HeadAction::Receipt(outcome, receipt_at)) => {
            attempt::receipt_tx(tx, attempt_id, &outcome, receipt_at, "head_reconcile")?
                .changed_items
        }
        None => 0,
    };
    Ok(report)
}

/// Whether this attempt carries a user's own message (a phone or desktop send).
fn user_turn_attempt(c: &Connection, attempt_id: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i ON i.item_id=m.item_id
          WHERE m.attempt_id=?1 AND i.family='user_message' AND i.principal='user')",
        [attempt_id],
        |row| row.get(0),
    )
}

/// Whether a member of this attempt already had an earlier attempt end in a
/// reasonless Pi refusal, i.e. its single retry has been used.
fn reasonless_refusal_retried(c: &Connection, attempt_id: &str) -> rusqlite::Result<bool> {
    c.query_row(REASONLESS_REFUSAL_RETRIED_SQL, [attempt_id], |row| {
        row.get(0)
    })
}

// Start with the known attempt's members, then seek their other attempts by item ID.
const REASONLESS_REFUSAL_RETRIED_SQL: &str = "SELECT EXISTS(SELECT 1 FROM inbox_attempt_member m
   CROSS JOIN inbox_attempt_member earlier INDEXED BY inbox_attempt_member_by_item
     ON earlier.item_id=m.item_id AND earlier.attempt_id<>m.attempt_id
   CROSS JOIN effect_intent e ON e.effect_id=earlier.attempt_id
   WHERE m.attempt_id=?1 AND e.status='terminal' AND e.error_code='refused_precondition'
     AND json_extract(e.error_json,'$.reason') IS NULL)";

/// A clean host rejection retires the attempt's in-flight members. Their
/// notice line returns to the next delivery, as on any end without a landing.
fn retire_undeliverable(
    tx: &Transaction<'_>,
    attempt_id: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    let mut changed = 0;
    for item_id in attempt::member_ids(tx, attempt_id)? {
        let Some(item) = load_item(tx, &item_id)? else {
            continue;
        };
        if item.state == ItemState::InFlight && item.attempt_id.as_deref() == Some(attempt_id) {
            attempt::retire(tx, &item, "undeliverable", now)?;
            changed += 1;
        }
    }
    tx.execute(
        "UPDATE inbox_item SET notice_state='unnamed',notice_attempt_id=NULL
        WHERE notice_state='frozen' AND notice_attempt_id=?1",
        [attempt_id],
    )?;
    attempt::settle_if_finished(tx, attempt_id, now)?;
    super::release::on_undeliverable(tx, attempt_id, now)?;
    Ok(changed)
}

// Start with undelivered items, not the retained history of settled attempts.
// The partial index covers attempt ids for active head items without reading
// their bodies. CROSS JOIN keeps that small set first even without statistics.
const HEAD_ATTEMPTS_TO_RECONCILE_SQL: &str =
    "SELECT DISTINCT a.attempt_id FROM inbox_item i INDEXED BY inbox_head_receipt_candidates
     CROSS JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
     WHERE i.target_kind='head' AND i.state IN ('in_flight','unconfirmed')
       AND a.target_kind='head' AND a.phase IN ('sending','settled') AND a.created_at_ms>=?1
       AND a.adapter IN ('opencode','pi')
     ORDER BY a.created_at_ms,a.attempt_id";

impl AlfonsoCoreStore {
    /// Apply the head intent-status table to `attempt_id` from its intent's
    /// current row, the supplied observation and `now`. Only actionable attempts
    /// take the writer; their verdict and members are rechecked in the transaction.
    /// No-op reports describe the reader snapshot: a receipt committed afterwards
    /// is picked up by the next poll. Idempotent.
    pub fn inbox_head_apply_intent(
        &self,
        attempt_id: &str,
        observation: &HeadObservation,
        now: i64,
    ) -> Result<HeadStatusReport, CoreStoreError> {
        let (report, action) = self.with_read(|c| apply_plan(c, attempt_id, observation, now))?;
        if action.is_none() {
            return Ok(report);
        }
        self.with_inbox_writer("head_apply_intent", |c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                TransactionBehavior::Immediate,
            )?;
            let report = apply_tx(&tx, attempt_id, observation, now)?;
            tx.commit_input()?;
            Ok(report)
        })
    }

    /// Head attempts whose items the mapping may still change: some member is
    /// still `in_flight` or `unconfirmed` under the attempt. Attempts older
    /// than the 7-day attempt retention are left alone.
    pub fn inbox_head_attempts_to_reconcile(
        &self,
        now: i64,
    ) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare(HEAD_ATTEMPTS_TO_RECONCILE_SQL)?
                .query_map([now.saturating_sub(7 * 24 * 60 * 60_000)], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<String>>>()
        })
    }
}

#[cfg(test)]
mod scheduler_tests {
    use super::*;

    #[test]
    fn reasonless_pi_refusal_waits_for_the_reverse_member_index() {
        let dir = crate::ScratchDir::new("head-refusal-index");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "head-refusal-index",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let item = store
            .inbox_insert(
                &super::super::InboxContext::core(
                    "test",
                    cortexkit_role_agent_inbox::post::Attention::Wake,
                ),
                &InboxTarget::Head("head".into()),
                &cortexkit_role_agent_inbox::post::Notice::new(
                    "head-refusal",
                    cortexkit_role_agent_inbox::post::Content::text("retry then retire"),
                    cortexkit_role_agent_inbox::post::Attention::Wake,
                ),
                &[],
                1,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap();
        store.with_conn(|c| {
            c.execute_batch("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms,sending_at_ms)
             VALUES('inbox-first','inbox-first','head','head','wake','pi','{}',1,'steer','settled',1,10),
                   ('inbox-retry','inbox-retry','head','head','wake','pi','{}',1,'steer','sending',11,20);
             INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,transport,payload_json,status,created_at,settled_at,error_code)
             SELECT attempt_id,'prompt_session','head','pi:head',0,'pi_plugin','{}','terminal',sending_at_ms,sending_at_ms,'refused_precondition' FROM inbox_attempt;")?;
            c.execute("INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,kept,classification)
                       VALUES('inbox-first',?1,0,1,'body'),('inbox-retry',?1,0,1,'body')", [&item])?;
            c.execute("UPDATE inbox_item SET state='in_flight',attempt_id='inbox-retry' WHERE item_id=?1", [&item])?;
            Ok(())
        }).unwrap();
        let observation = HeadObservation {
            boot_id: "test".into(),
            activity_seq: 1,
            capabilities: json!({}),
        };
        let report = store
            .inbox_head_apply_intent("inbox-retry", &observation, 30)
            .unwrap();
        assert_eq!(report.verdict, Some(HeadVerdict::ReasonlessRefusal));
        assert_eq!(report.changed_items, 0);

        store.prepare_inbox_delivery_retention_indexes().unwrap();
        store.with_read(|c| {
            let plan = c.prepare(&format!("EXPLAIN QUERY PLAN {REASONLESS_REFUSAL_RETRIED_SQL}"))?
                .query_map(["inbox-retry"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?.join("\n");
            assert!(plan.contains("SEARCH earlier USING COVERING INDEX inbox_attempt_member_by_item (item_id=?)"), "{plan}");
            Ok(())
        }).unwrap();
        let report = store
            .inbox_head_apply_intent("inbox-retry", &observation, 31)
            .unwrap();
        assert_eq!(report.changed_items, 1);
        store
            .with_read(|c| {
                assert_eq!(load_item(c, &item)?.unwrap().state, ItemState::Retired);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn head_apply_rechecks_intent_and_member_ownership_after_discovery() {
        let dir = crate::ScratchDir::new("head-apply-recheck");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "head-apply-recheck",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let notice = cortexkit_role_agent_inbox::post::Notice::new(
            "head-recheck",
            cortexkit_role_agent_inbox::post::Content::text("head recheck"),
            cortexkit_role_agent_inbox::post::Attention::Wake,
        );
        let item = store
            .inbox_insert(
                &super::super::InboxContext::core(
                    "test",
                    cortexkit_role_agent_inbox::post::Attention::Wake,
                ),
                &InboxTarget::Head("head".into()),
                &notice,
                &[],
                1,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap();
        let observation = HeadObservation {
            boot_id: "test".into(),
            activity_seq: 1,
            capabilities: json!({}),
        };
        store.with_conn(|c| {
            for id in ["inbox-recheck", "inbox-new-owner"] {
                c.execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms,sending_at_ms)
                    VALUES(?1,?1,'head','head','wake','pi','{}',1,'steer','sending',1,10)", [id])?;
            }
            c.execute("INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,kept,classification) VALUES('inbox-recheck',?1,0,1,'body')", [&item])?;
            c.execute("UPDATE inbox_item SET state='in_flight',attempt_id='inbox-recheck' WHERE item_id=?1", [&item])?;
            let plan = c.prepare(&format!("EXPLAIN QUERY PLAN {OWNED_MEMBERS_SQL}"))?
                .query_map(["inbox-recheck"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?.join("\n");
            assert!(plan.contains("SEARCH i USING INDEX inbox_item_attempt (attempt_id=? AND state=?)"), "{plan}");
            assert!(plan.contains("SEARCH m USING COVERING INDEX sqlite_autoindex_inbox_attempt_member_1 (attempt_id=? AND item_id=?)"), "{plan}");
            Ok(())
        }).unwrap();
        assert!(matches!(
            store
                .with_read(|c| apply_plan(c, "inbox-recheck", &observation, 100))
                .unwrap()
                .1,
            Some(HeadAction::Receipt(ReceiptOutcome::Unsent(_), _))
        ));
        store.with_conn(|c| {
            c.execute("INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,transport,payload_json,status,created_at,settled_at)
                VALUES('inbox-recheck','prompt_session','head','pi:head',0,'pi_plugin','{}','completed',10,50)", [])?;
            c.execute("UPDATE inbox_item SET state='unconfirmed' WHERE item_id=?1", [&item])?;
            let attempts = c.prepare(HEAD_ATTEMPTS_TO_RECONCILE_SQL)?
                .query_map([0], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(attempts, ["inbox-recheck"]);
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let report = apply_tx(&tx, "inbox-recheck", &observation, 100)?;
            assert_eq!(report.verdict, Some(HeadVerdict::Landed));
            assert_eq!(report.changed_items, 1);
            let landed: (String, i64) = tx.query_row("SELECT state,terminal_at_ms FROM inbox_item WHERE item_id=?1", [&item], |r| Ok((r.get(0)?, r.get(1)?)))?;
            assert_eq!(landed, ("landed".into(), 50));
            tx.commit()
        }).unwrap();
        assert!(store
            .inbox_head_attempts_to_reconcile(100)
            .unwrap()
            .is_empty());
        store.with_conn(|c| {
            c.execute("UPDATE inbox_item SET state='in_flight' WHERE item_id=?1", [&item])?;
            c.execute("UPDATE effect_intent SET status='terminal',error_code='other' WHERE effect_id='inbox-recheck'", [])?;
            Ok(())
        }).unwrap();
        assert!(matches!(
            store
                .with_read(|c| apply_plan(c, "inbox-recheck", &observation, 101))
                .unwrap()
                .1,
            Some(HeadAction::Retire)
        ));
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE inbox_item SET attempt_id='inbox-new-owner' WHERE item_id=?1",
                    [&item],
                )?;
                let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
                assert_eq!(
                    apply_tx(&tx, "inbox-recheck", &observation, 101)?.changed_items,
                    0
                );
                let current = load_item(&tx, &item)?.unwrap();
                assert_eq!(current.state, ItemState::InFlight);
                assert_eq!(current.attempt_id.as_deref(), Some("inbox-new-owner"));
                tx.commit()
            })
            .unwrap();
    }

    #[test]
    fn head_reconcile_plan_covers_active_head_items_and_keeps_exact_order() {
        let dir = crate::ScratchDir::new("head-reconcile-plan");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "head-reconcile-plan",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let now = 8 * 24 * 60 * 60_000;
        let cutoff = now - 7 * 24 * 60 * 60_000;
        store.with_conn(|c| {
            for (id, kind, phase, created, states) in [
                ("inbox-b", "head", "settled", cutoff, vec!["in_flight", "unconfirmed"]),
                ("inbox-a", "head", "sending", cutoff, vec!["unconfirmed", "landed"]),
                ("inbox-new", "head", "settled", now, vec!["in_flight"]),
                ("inbox-opencode", "head", "sending", now, vec!["in_flight", "unconfirmed"]),
                ("inbox-runner-sending", "head", "sending", now, vec!["in_flight"]),
                ("inbox-runner-settled", "head", "settled", now, vec!["unconfirmed"]),
                ("inbox-old", "head", "sending", cutoff - 1, vec!["in_flight"]),
                ("inbox-worker", "worker", "sending", now, vec!["in_flight"]),
                ("inbox-ready", "head", "ready", now, vec!["in_flight"]),
                ("inbox-done", "head", "settled", now, vec!["landed", "retired", "pending"]),
            ] {
                c.execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms)
                    VALUES(?1,?1,?2,'head','wake','pi','{}',1,'steer',?3,?4)", params![id,kind,phase,created])?;
                if id.starts_with("inbox-runner-") {
                    c.execute("UPDATE inbox_attempt SET adapter=?2 WHERE attempt_id=?1", params![id,super::super::RUNNER_HEAD_ADAPTER])?;
                }
                if id == "inbox-opencode" {
                    c.execute("UPDATE inbox_attempt SET adapter='opencode' WHERE attempt_id=?1", [id])?;
                }
                for (n,state) in states.iter().enumerate() {
                    let item_id = format!("{id}-{n}");
                    c.execute("INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms,attempt_id)
                        VALUES(?1,'core','core',?2,'head','test',?1,'{}','wake',0,?3,?4,?5)", params![item_id,kind,state,created,id])?;
                }
            }
            let plan = c.prepare(&format!("EXPLAIN QUERY PLAN {HEAD_ATTEMPTS_TO_RECONCILE_SQL}"))?
                .query_map([cutoff], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?.join("\n");
            assert!(plan.lines().any(|step| step.starts_with("SCAN i USING ") && step.contains("INDEX inbox_head_receipt_candidates")), "{plan}");
            assert!(!plan.contains("inbox_item_undelivered_created_idx"), "{plan}");
            assert!(plan.contains("SEARCH a USING INDEX sqlite_autoindex_inbox_attempt_1 (attempt_id=?)"), "{plan}");
            assert!(!plan.contains("inbox_attempt_recovery"), "{plan}");
            // SQLite may omit COVERING for a partial index even when no table
            // columns are read. Check the bytecode to keep wide item rows out.
            let root: i64 = c.query_row("SELECT rootpage FROM sqlite_master WHERE name='inbox_item'", [], |r| r.get(0))?;
            let ops = c.prepare(&format!("EXPLAIN {HEAD_ATTEMPTS_TO_RECONCILE_SQL}"))?
                .query_map([cutoff], |r| Ok((r.get::<_, String>(1)?, r.get::<_, i64>(2)?, r.get::<_, i64>(3)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let item_cursors = ops.iter().filter_map(|(op, cursor, page)|
                (op == "OpenRead" && *page == root).then_some(*cursor)).collect::<Vec<_>>();
            assert!(!ops.iter().any(|(op, cursor, _)| op == "Column" && item_cursors.contains(cursor)), "{ops:?}");
            Ok(())
        }).unwrap();
        assert_eq!(
            store.inbox_head_attempts_to_reconcile(now).unwrap(),
            ["inbox-a", "inbox-b", "inbox-new", "inbox-opencode"]
        );
    }
}
