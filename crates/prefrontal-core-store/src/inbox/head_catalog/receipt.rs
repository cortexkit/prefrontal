use super::{lifecycle::retire, *};
use crate::inbox::{attempt, AttemptPhase, ReceiptOutcome, ReturnCause};
use rusqlite::{Transaction, TransactionBehavior};

/// A refusal of the send itself, or a terminal, matched not-delivered status.
/// The caller supplies the original error or status body, not a reconstruction
/// from the run error. Transport-specific decoding belongs to the caller.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HeadCatalogRefusalProof {
    Direct {
        error: Value,
    },
    Queued {
        receipt: Value,
        submission_id: Option<String>,
        run_id: Option<String>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct HeadCatalogRefusal {
    pub send_id: String,
    pub proof: HeadCatalogRefusalProof,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HeadCatalogDisposition {
    DeliveredTurn {
        run_id: String,
        episode: HeadCatalogPolicyRecord,
        /// A stopped-turn row this independent run superseded, as judged by
        /// the caller's saved run order. Never overwrite a newer occupant.
        superseded: Option<Box<HeadCatalogHold>>,
    },
    DeliveredStep,
    Unknown,
    FinalUnknown,
    TerminalRefusal,
}

fn owns_live_members(tx: &Transaction<'_>, attempt: &InboxAttempt) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i USING(item_id)
            WHERE m.attempt_id=?1 AND m.kept=1 AND i.attempt_id=?1 AND i.state IN ('in_flight','unconfirmed'))",
        [&attempt.attempt_id],
        |r| r.get(0),
    )
}

fn same_run(a: Option<&str>, b: Option<&str>) -> bool {
    a.zip(b).is_none_or(|(a, b)| a == b)
}

pub(super) fn bound_hold(
    tx: &Connection,
    scope: &HeadCatalogScope,
    attempt: &InboxAttempt,
) -> rusqlite::Result<Option<HeadCatalogHold>> {
    bound_hold_for_send(tx, scope, &attempt.attempt_id, &actual_send(attempt))
}

pub(super) fn bound_hold_for_send(
    tx: &Connection,
    scope: &HeadCatalogScope,
    id: &str,
    send: &str,
) -> rusqlite::Result<Option<HeadCatalogHold>> {
    for kind in [HeadCatalogKind::StoppedTurn, HeadCatalogKind::PendingInbox] {
        if let Some(hold) = scoped(tx, scope, kind)?.filter(|hold| hold.bound_to_send(id, send)) {
            return Ok(Some(hold));
        }
    }
    Ok(None)
}

fn usable_receipt_attempt(
    tx: &Transaction<'_>,
    id: &str,
    send: &str,
) -> rusqlite::Result<Option<(InboxAttempt, HeadCatalogScope)>> {
    let Some(attempt) = attempt::get_attempt(tx, id)? else {
        return Ok(None);
    };
    let Some(scope) = HeadCatalogScope::of_attempt(&attempt) else {
        return Ok(None);
    };
    if attempt.sending_at_ms.is_none() || actual_send(&attempt) != send || !scope.is_current(tx)? {
        return Ok(None);
    }
    Ok(Some((attempt, scope)))
}

impl AlfonsoCoreStore {
    /// List only holds that still belong to the head's current residence.
    pub fn inbox_head_catalog_holds(&self) -> Result<Vec<HeadCatalogHold>, CoreStoreError> {
        self.with_inbox_reader("head_catalog_holds", |c| {
            let mut query =
                c.prepare("SELECT agent_id, kind FROM head_catalog_hold ORDER BY agent_id, kind")?;
            let rows = query.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            let mut holds = Vec::new();
            for row in rows {
                let (agent, kind) = row?;
                let kind = if kind == "stopped_turn" {
                    HeadCatalogKind::StoppedTurn
                } else {
                    HeadCatalogKind::PendingInbox
                };
                if let Some(hold) = load(c, &agent, kind)? {
                    if hold.scope.is_current(c)? {
                        holds.push(hold);
                    }
                }
            }
            Ok(holds)
        })
    }

    pub fn inbox_runner_head_submission(&self, id: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_inbox_reader("runner_head_submission", |c| submission_id(c, id))
    }

    /// The most recent catalog-refused request with exactly this kept cohort.
    /// A differently bundled delivery is new content and cannot reuse its key.
    pub fn inbox_head_catalog_prior_request(
        &self,
        id: &str,
    ) -> Result<Option<Value>, CoreStoreError> {
        self.with_inbox_reader("head_catalog_prior_request", |c| {
            c.query_row(
                "SELECT a.wire_request_json FROM inbox_attempt b JOIN inbox_attempt a
                    ON a.catalog_hold_id=b.catalog_hold_id AND a.residence_epoch=b.residence_epoch
                 WHERE b.attempt_id=?1 AND a.catalog_refusal_json IS NOT NULL AND a.wire_request_json IS NOT NULL
                    AND NOT EXISTS (SELECT item_id FROM inbox_attempt_member WHERE attempt_id=b.attempt_id
                        EXCEPT SELECT item_id FROM inbox_attempt_member WHERE attempt_id=a.attempt_id AND kept=1)
                    AND NOT EXISTS (SELECT item_id FROM inbox_attempt_member WHERE attempt_id=a.attempt_id AND kept=1
                        EXCEPT SELECT item_id FROM inbox_attempt_member WHERE attempt_id=b.attempt_id)
                 ORDER BY a.created_at_ms DESC, a.attempt_id DESC LIMIT 1",
                [id], |r| crate::inbox::decode(r.get(0)?),
            ).optional()
        })
    }

    /// Repeating an unresolved call must not repeat retracted or expired content.
    pub fn inbox_runner_head_attempt_live(
        &self,
        id: &str,
        send: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_inbox_reader("runner_head_attempt_live", |c| {
            let Some(sent) = attempt::get_head_send_attempt(c, id)? else {
                return Ok(false);
            };
            let Some(scope) = HeadCatalogScope::of_send(&sent) else {
                return Ok(false);
            };
            if sent.phase != AttemptPhase::Sending
                || sent.body_cleared
                || sent.actual_send_id != send
                || !scope.is_current(c)?
                || claim::move_hold_active(c, &sent.target)?
                || claim::target_terminal(c, &sent.target)?
            {
                return Ok(false);
            }
            super::members_sendable(c, id, now, Some(&self.head_availability))
        })
    }

    /// Save only runner-confirmed correlation; an intended run is not admission.
    pub fn inbox_runner_head_record_admission(
        &self,
        id: &str,
        send_id: &str,
        submission: Option<&str>,
        run: Option<&str>,
    ) -> Result<bool, CoreStoreError> {
        self.with_inbox_writer("runner_head_admission", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some((sent, _)) = usable_receipt_attempt(&tx, id, send_id)? else {
                return Ok(false);
            };
            if proven_refused(&tx, id)? || !owns_live_members(&tx, &sent)? {
                return Ok(false);
            }
            let matched = record_admission(&tx, id, submission, run)?;
            tx.commit()?;
            Ok(matched)
        })
    }

    /// Pin the projected request before the RPC leaves core. Media fallback
    /// has its own entry; recording it does not overwrite the photo request.
    pub fn inbox_pin_head_catalog_dispatch(
        &self,
        id: &str,
        send: &str,
        projected: &Value,
        same_id_repeat: bool,
        checked_stop: Option<&HeadCatalogHold>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_inbox_writer("head_catalog_pin_rpc", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(sent) = attempt::get_head_send_attempt(&tx, id)? else { return Ok(false); };
            let HeadSendEligibility::Ready(bound) = send_eligibility(&tx, &sent, send, now, &self.head_availability)? else { return Ok(false); };
            // A different stopped turn needs its own observation from the runner.
            if sent.sending_at_ms.is_none()
                || bound.as_deref().filter(|hold| hold.kind == HeadCatalogKind::StoppedTurn) != checked_stop
            {
                return Ok(false);
            }
            if same_id_repeat && (sent.runner_run_id.is_some() || submission_id(&tx, id)?.is_some()) {
                return Ok(false);
            }
            let path = format!("$._core_catalog_rpc.\"{send}\"");
            tx.execute("UPDATE inbox_attempt SET wire_request_json=json_set(wire_request_json, ?2, json(?3)) WHERE attempt_id=?1",
                params![id, path, crate::inbox::encode(projected)?])?;
            tx.commit()?;
            Ok(true)
        })
    }

    /// Retire the members of an expired frozen request without creating a new
    /// send identity. Do not affect items already claimed by another attempt.
    pub fn inbox_head_catalog_expire_request(
        &self,
        id: &str,
        send: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_inbox_writer("head_catalog_request_expired", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(sent) = attempt::get_head_send_attempt(&tx, id)? else { return Ok(false); };
            let Some(scope) = HeadCatalogScope::of_send(&sent) else { return Ok(false); };
            if sent.sending_at_ms.is_none() || sent.actual_send_id != send || !scope.is_current(&tx)?
                || sent.expires_at_ms.is_none_or(|expires| expires > now) {
                return Ok(false);
            }
            let hold = bound_hold_for_send(&tx, &scope, id, send)?;
            let pending = scoped(&tx, &scope, HeadCatalogKind::PendingInbox)?;
            let owns_pending = pending.as_ref().is_some_and(|row| row.triggering_attempt_id.as_deref() == Some(id));
            let mut query = tx.prepare("SELECT item_id FROM inbox_attempt_member WHERE attempt_id=?1 AND kept=1 ORDER BY ordinal")?;
            let members = query.query_map([id], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            drop(query);
            for item in members {
                if let Some(item) = crate::inbox::load_item(&tx, &item)? {
                    if (item.state == cortexkit_role_agent_inbox::read::ItemState::Pending && owns_pending && item.attempt_id.is_none())
                        || (item.attempt_id.as_deref() == Some(id) && item.state == cortexkit_role_agent_inbox::read::ItemState::InFlight)
                    {
                        attempt::retire(&tx, &item, "expired", now)?;
                    }
                }
            }
            if let Some(hold) = hold {
                retire(&tx, &hold, now)?;
            }
            super::prune_pending(&tx, &scope.agent_id)?;
            attempt::settle_if_finished(&tx, id, now)?;
            tx.commit()?;
            Ok(true)
        })
    }

    /// The caller stopped before calling session.send. This is not a receipt
    /// and must never be used for a repeat of an unresolved call.
    pub fn inbox_head_catalog_defer_unsent(
        &self,
        id: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.defer_head_catalog_unsent(id, now, false)
    }

    /// Delay admission of a continuation when the final read before dispatch
    /// could not establish that the stopped run is still current.
    pub fn inbox_head_catalog_defer_continuation(
        &self,
        id: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.defer_head_catalog_unsent(id, now, true)
    }

    fn defer_head_catalog_unsent(
        &self,
        id: &str,
        now: i64,
        delay_continuation: bool,
    ) -> Result<(), CoreStoreError> {
        self.with_inbox_writer("head_catalog_defer_unsent", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if let Some(sent) = attempt::get_attempt(&tx, id)?.filter(|sent| {
                sent.phase == AttemptPhase::Sending
                && sent.send_returned_at_ms.is_none()
                && sent.runner_run_id.is_none()
            }) {
                if submission_id(&tx, id)?.is_some() {
                    return Ok(());
                }
                let mut cause = ReturnCause::Unblocked;
                if delay_continuation {
                    if let Some(scope) = HeadCatalogScope::of_attempt(&sent) {
                        if let Some(item) = bound_hold(&tx, &scope, &sent)?
                            .filter(|row| row.kind == HeadCatalogKind::StoppedTurn && row.policy.state == HeadCatalogState::Released)
                            .and_then(|row| row.continuation_item_id) {
                            let count: i64 = tx.query_row(
                                "SELECT refusal_count FROM inbox_claim_block WHERE item_id=?1 AND kind='backoff'",
                                [&item], |row| row.get(0),
                            ).optional()?.unwrap_or(0);
                            let delay = (5_000_i64 << count.clamp(0, 4)).min(60_000);
                            cause = ReturnCause::RetryAt { retry_at_ms: now.saturating_add(delay) };
                        }
                    }
                }
                super::abandon(&tx, id, now)?;
                attempt::receipt_tx(
                    &tx,
                    id,
                    &ReceiptOutcome::Unsent(cause),
                    now,
                    "catalog_before_dispatch",
                )?;
                attempt::stamp_returned_with_outcome(&tx, id, now);
                tx.commit()?;
            }
            Ok(())
        })
    }

    /// Settle positive evidence and keep the original attempt's proof. A
    /// refusal of a repeat using the original send ID does not settle the earlier call.
    /// A concurrent, unbound refusal returns its items without advancing the
    /// occupant. The bound send always needs an exact expected hold token.
    pub fn inbox_head_catalog_refused(
        &self,
        attempt_id: &str,
        refusal: &HeadCatalogRefusal,
        expected: Option<&HeadCatalogHold>,
        waiting: &HeadCatalogPolicyRecord,
        earlier_call_unresolved: bool,
        now: i64,
    ) -> Result<HeadCatalogChange, CoreStoreError> {
        use HeadCatalogChange::*;
        self.with_inbox_writer("head_catalog_refusal", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some((sent, scope)) = usable_receipt_attempt(&tx, attempt_id, &refusal.send_id)? else {
                return Ok(Stale);
            };
            let run = match refused_run(&tx, &sent, refusal, earlier_call_unresolved)? {
                Ok(run) => run,
                Err(change) => return Ok(change),
            };
            let bound = bound_hold(&tx, &scope, &sent)?;
            if bound.as_ref().is_some_and(|hold| Some(hold) != expected)
                || expected.is_some_and(|hold| hold.claimed_attempt_id.as_deref() == Some(attempt_id)
                    && Some(hold) != bound.as_ref())
            {
                return Ok(Stale);
            }
            let already = scoped(&tx, &scope, HeadCatalogKind::PendingInbox)?;
            let changes_hold = bound.is_some() || already.is_none();
            let delayed_queued = bound.as_ref().is_some_and(|hold| {
                hold.policy.state == HeadCatalogState::Waiting
                    && hold.policy.blocked_send_id.as_deref() == Some(refusal.send_id.as_str())
                    && matches!(&refusal.proof, HeadCatalogRefusalProof::Queued { .. })
            });
            if !delayed_queued && changes_hold
                && !transition_valid(bound.as_ref().map(|hold| &hold.policy), waiting, refusal, run)
                || bound.as_ref().is_some_and(|hold| !hold.snapshot_supported())
                || (earlier_call_unresolved && bound.is_none() && already.is_some())
            {
                return Ok(Ineligible);
            }
            let owner = bound.as_ref().or(already.as_ref()).map_or(&waiting.hold_id, |hold| &hold.policy.hold_id);
            if !settle_refusal(&tx, attempt_id, refusal, owner, earlier_call_unresolved, now)? {
                return Ok(Stale);
            }
            if let Some(hold) = bound.filter(|_| delayed_queued) {
                tx.execute(
                    "UPDATE head_catalog_hold SET claimed_attempt_id=NULL, claimed_send_id=NULL, updated_at_ms=?4
                     WHERE hold_id=?1 AND revision=?2 AND state=?3",
                    params![hold.policy.hold_id, hold.policy.revision, hold.policy.state.token(), now],
                )?;
            } else if let Some(hold) = expected.filter(|hold| hold.bound_to(&sent)) {
                let (claimed_attempt, claimed_send) = if earlier_call_unresolved {
                    (hold.claimed_attempt_id.as_deref(), hold.claimed_send_id.as_deref())
                } else {
                    (None, None)
                };
                tx.execute(
                    "UPDATE head_catalog_hold SET revision=?4,state='waiting',blocked_send_id=?5,
                        blocked_run_id=?6,snapshot_version=?7,policy_snapshot_json=?8,updated_at_ms=?9,
                        claimed_attempt_id=?10,claimed_send_id=?11 WHERE hold_id=?1 AND revision=?2 AND state=?3",
                    params![hold.policy.hold_id, hold.policy.revision, hold.policy.state.token(), waiting.revision,
                        waiting.blocked_send_id, waiting.blocked_run_id, waiting.snapshot_version, waiting.snapshot, now,
                        claimed_attempt, claimed_send],
                )?;
            } else if already.is_none() {
                if let Some(old) = load(&tx, &scope.agent_id, HeadCatalogKind::PendingInbox)? {
                    retire(&tx, &old, now)?;
                }
                insert(&tx, &HeadCatalogHold {
                    scope: scope.clone(), kind: HeadCatalogKind::PendingInbox, policy: waiting.clone(),
                    triggering_attempt_id: Some(attempt_id.into()), triggering_run_id: run.map(str::to_owned),
                    claimed_attempt_id: earlier_call_unresolved.then(|| attempt_id.into()),
                    claimed_send_id: earlier_call_unresolved.then(|| refusal.send_id.clone()),
                    continuation_item_id: None, created_at_ms: now, updated_at_ms: now,
                })?;
            }
            super::prune_pending(&tx, &scope.agent_id)?;
            tx.commit()?;
            Ok(Applied)
        })
    }

    /// Resolve a bound release with the exact receipt or terminal refusal.
    /// Ordinary `Landed` is not enough to transfer or clear its episode.
    pub fn inbox_head_catalog_dispose(
        &self,
        expected: &HeadCatalogHold,
        send_id: &str,
        disposition: &HeadCatalogDisposition,
        now: i64,
    ) -> Result<HeadCatalogChange, CoreStoreError> {
        use HeadCatalogChange::*;
        self.with_inbox_writer("head_catalog_receipt", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(id) = &expected.claimed_attempt_id else {
                return Ok(Stale);
            };
            let Some((sent, scope)) = usable_receipt_attempt(&tx, id, send_id)? else {
                return Ok(Stale);
            };
            if scope != expected.scope || bound_hold(&tx, &scope, &sent)?.as_ref() != Some(expected)
            {
                return Ok(Stale);
            }
            if !expected.snapshot_supported()
                && !(expected.policy.state == HeadCatalogState::Released
                    && matches!(
                        disposition,
                        HeadCatalogDisposition::Unknown | HeadCatalogDisposition::FinalUnknown
                    ))
            {
                return Ok(Ineligible);
            }
            // A delayed original can be accepted while a direct refusal of its
            // repeat is held. Settle the attempt from that receipt without
            // waiting for another trust check.
            let outcome = match disposition {
                HeadCatalogDisposition::DeliveredTurn {
                    run_id,
                    episode,
                    superseded,
                } => {
                    if episode.state != HeadCatalogState::Episode
                        || !episode.supported()
                        || episode.hold_id != expected.policy.hold_id
                        || episode.revision <= expected.policy.revision
                        || episode.blocked_send_id != expected.policy.blocked_send_id
                        || episode.blocked_run_id != expected.policy.blocked_run_id
                        || episode.stopped_run_id != expected.policy.stopped_run_id
                        || !same_run(sent.runner_run_id.as_deref(), Some(run_id))
                    {
                        return Ok(Ineligible);
                    }
                    if expected.kind == HeadCatalogKind::PendingInbox {
                        if let Some(other) =
                            load(&tx, &scope.agent_id, HeadCatalogKind::StoppedTurn)?
                        {
                            let same_run_candidate = other.policy.state
                                == HeadCatalogState::Unverified
                                && other.triggering_run_id.as_deref() == Some(run_id);
                            if other.scope == scope
                                && (!other.snapshot_supported()
                                    || (!same_run_candidate
                                        && superseded.as_deref() != Some(&other)))
                            {
                                return Ok(Stale);
                            }
                            retire(&tx, &other, now)?;
                        } else if superseded.is_some() {
                            return Ok(Stale);
                        }
                    }
                    tx.execute(
                        "UPDATE inbox_attempt SET runner_run_id=?2 WHERE attempt_id=?1",
                        params![id, run_id],
                    )?;
                    ReceiptOutcome::Landed
                }
                HeadCatalogDisposition::DeliveredStep => ReceiptOutcome::Landed,
                HeadCatalogDisposition::Unknown | HeadCatalogDisposition::FinalUnknown => {
                    ReceiptOutcome::Unknown
                }
                HeadCatalogDisposition::TerminalRefusal => {
                    ReceiptOutcome::Unsent(ReturnCause::Unblocked)
                }
            };
            if !delete(&tx, expected)? {
                return Ok(Stale);
            }
            if matches!(disposition, HeadCatalogDisposition::FinalUnknown) {
                attempt::final_unknown_send_tx(&tx, id, now)?;
            } else {
                attempt::receipt_tx(&tx, id, &outcome, now, "catalog_receipt")?;
                attempt::stamp_returned_with_outcome(&tx, id, now);
            }
            if let HeadCatalogDisposition::DeliveredTurn {
                run_id, episode, ..
            } = disposition
            {
                insert(
                    &tx,
                    &HeadCatalogHold {
                        scope,
                        kind: HeadCatalogKind::StoppedTurn,
                        policy: episode.clone(),
                        triggering_attempt_id: Some(id.clone()),
                        triggering_run_id: Some(run_id.clone()),
                        claimed_attempt_id: None,
                        claimed_send_id: None,
                        continuation_item_id: None,
                        created_at_ms: expected.created_at_ms,
                        updated_at_ms: now,
                    },
                )?;
            } else if matches!(
                disposition,
                HeadCatalogDisposition::Unknown
                    | HeadCatalogDisposition::FinalUnknown
                    | HeadCatalogDisposition::TerminalRefusal
            ) {
                if let Some(item) = &expected.continuation_item_id {
                    if let Some(item) = crate::inbox::load_item(&tx, item)? {
                        attempt::retire(&tx, &item, "obsolete", now)?;
                    }
                }
            }
            tx.commit()?;
            Ok(Applied)
        })
    }

    pub fn inbox_head_catalog_attempt_proof(
        &self,
        attempt_id: &str,
    ) -> Result<Option<HeadCatalogRefusal>, CoreStoreError> {
        self.with_inbox_reader("head_catalog_proof", |c| {
            c.query_row(
                "SELECT catalog_refusal_json FROM inbox_attempt WHERE attempt_id=?1",
                [attempt_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten()
            .map(crate::inbox::decode)
            .transpose()
        })
    }
}

pub(in crate::inbox) fn proven_refused(c: &Connection, attempt_id: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT catalog_refusal_json IS NOT NULL FROM inbox_attempt WHERE attempt_id=?1",
        [attempt_id],
        |r| r.get(0),
    )
    .optional()
    .map(|value| value.unwrap_or(false))
}

pub(in crate::inbox) fn submission_id(
    c: &Connection,
    id: &str,
) -> rusqlite::Result<Option<String>> {
    c.query_row(
        "SELECT runner_submission_id FROM inbox_attempt WHERE attempt_id=?1",
        [id],
        |r| r.get(0),
    )
    .optional()
    .map(Option::flatten)
}

/// Save what the runner confirmed about a send. Values that contradict an
/// earlier answer change nothing and return false.
pub(in crate::inbox) fn record_admission(
    c: &Connection,
    attempt_id: &str,
    submission: Option<&str>,
    run: Option<&str>,
) -> rusqlite::Result<bool> {
    Ok(c.execute(
        "UPDATE inbox_attempt SET runner_submission_id=coalesce(runner_submission_id,?2),
         runner_run_id=coalesce(runner_run_id,?3) WHERE attempt_id=?1
         AND (?2 IS NULL OR runner_submission_id IS NULL OR runner_submission_id=?2)
         AND (?3 IS NULL OR runner_run_id IS NULL OR runner_run_id=?3)",
        params![attempt_id, submission, run],
    )? == 1)
}

/// Match a refusal to the attempt that sent it, and return the run it names.
/// A repeat can only be refused directly: any queued answer is about the send
/// itself, so it settles the earlier call as well.
pub(in crate::inbox) fn refused_run<'a>(
    tx: &Transaction<'_>,
    sent: &InboxAttempt,
    refusal: &'a HeadCatalogRefusal,
    earlier_call_unresolved: bool,
) -> rusqlite::Result<Result<Option<&'a str>, HeadCatalogChange>> {
    let run = match &refusal.proof {
        HeadCatalogRefusalProof::Direct { .. } => None,
        HeadCatalogRefusalProof::Queued { .. } if earlier_call_unresolved => {
            return Ok(Err(HeadCatalogChange::Ineligible))
        }
        HeadCatalogRefusalProof::Queued {
            run_id,
            submission_id: incoming,
            ..
        } => {
            let recorded = submission_id(tx, &sent.attempt_id)?;
            if !same_run(recorded.as_deref(), incoming.as_deref()) {
                return Ok(Err(HeadCatalogChange::Stale));
            }
            run_id.as_deref()
        }
    };
    if (earlier_call_unresolved && sent.phase != AttemptPhase::Sending)
        || !same_run(run, sent.runner_run_id.as_deref())
        || !owns_live_members(tx, sent)?
    {
        return Ok(Err(HeadCatalogChange::Stale));
    }
    Ok(Ok(run))
}

/// Whether `waiting` is the state this refusal leads to: a new input hold, or
/// the next revision of the released hold the attempt was bound to.
pub(in crate::inbox) fn transition_valid(
    bound: Option<&HeadCatalogPolicyRecord>,
    waiting: &HeadCatalogPolicyRecord,
    refusal: &HeadCatalogRefusal,
    run: Option<&str>,
) -> bool {
    waiting.state == HeadCatalogState::Waiting
        && waiting.supported()
        && waiting.blocked_send_id.as_deref() == Some(&refusal.send_id)
        && same_run(run, waiting.blocked_run_id.as_deref())
        && match bound {
            None => waiting.stopped_run_id.is_none(),
            Some(bound) => {
                bound.state == HeadCatalogState::Released
                    && waiting.hold_id == bound.hold_id
                    && waiting.revision > bound.revision
                    && waiting.stopped_run_id == bound.stopped_run_id
            }
        }
}

/// Keep the proof with its own attempt and return that attempt's items. While
/// an earlier call under the same send ID is unresolved, only note the hold.
pub(in crate::inbox) fn settle_refusal(
    tx: &Transaction<'_>,
    attempt_id: &str,
    refusal: &HeadCatalogRefusal,
    hold_id: &str,
    earlier_call_unresolved: bool,
    now: i64,
) -> rusqlite::Result<bool> {
    if earlier_call_unresolved {
        return Ok(tx.execute(
            "UPDATE inbox_attempt SET catalog_hold_id=?2 WHERE attempt_id=?1",
            params![attempt_id, hold_id],
        )? == 1);
    }
    let (submission, run) = match &refusal.proof {
        HeadCatalogRefusalProof::Queued {
            submission_id,
            run_id,
            ..
        } => (submission_id.as_deref(), run_id.as_deref()),
        HeadCatalogRefusalProof::Direct { .. } => (None, None),
    };
    if tx.execute(
        "UPDATE inbox_attempt SET catalog_hold_id=?2,catalog_refusal_json=?3,
             runner_submission_id=coalesce(runner_submission_id,?4),
             runner_run_id=coalesce(runner_run_id,?5)
             WHERE attempt_id=?1 AND catalog_refusal_json IS NULL",
        params![
            attempt_id,
            hold_id,
            crate::inbox::encode(refusal)?,
            submission,
            run
        ],
    )? == 0
    {
        return Ok(false);
    }
    attempt::receipt_tx(
        tx,
        attempt_id,
        &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
        now,
        "catalog_refusal",
    )?;
    attempt::stamp_returned_with_outcome(tx, attempt_id, now);
    Ok(true)
}
