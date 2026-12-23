//! Account continuation identity and state, independent of inbox admission.

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

use crate::runner_head::{RunnerHeadAccountWait, RunnerHeadObservation};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const FAMILY: &str = "runner_head_account_wait";

pub fn key(native_session: &str, run: &str) -> String {
    format!("account-wait:{native_session}:{run}")
}

const OBSERVATION_SQL: &str = "SELECT b.native_session,o.observation_json
    FROM runner_head_binding b JOIN runner_head_observation o USING(agent_id)
    WHERE b.agent_id=?1";

// The receipt can exist even if the row is not a valid continuation. Keep the
// receipt result distinct from the item result so replay cannot repair that row.
const RESERVED_SQL: &str = "SELECT i.item_id,i.state,i.attempt_id,i.source_json
    FROM inbox_receipt r
    JOIN runner_head_binding b ON b.agent_id=r.target_id AND b.native_session=?2
    LEFT JOIN inbox_item i ON i.item_id=r.item_id
      AND i.principal=r.principal AND i.delegated_source=r.delegated_source
      AND i.family=r.delegated_source AND i.target_kind=r.target_kind AND i.target_id=r.target_id
      AND i.idempotency_key=r.idempotency_key
    WHERE r.principal='core' AND r.delegated_source=?4 AND r.target_kind='head'
      AND r.target_id=?1 AND r.idempotency_key=?3";

const PENDING_SQL: &str = "SELECT item_id,principal,delegated_source,idempotency_key,source_json
    FROM inbox_item WHERE target_kind='head' AND target_id=?1 AND state='pending' AND family=?2";

const WITHDRAW_SQL: &str = "UPDATE inbox_item
    SET state='retired', retired_reason='withdrawn', terminal_at_ms=?2
    WHERE item_id=?1 AND state='pending'";

struct ReservedItem {
    id: String,
    state: String,
    attempt: Option<String>,
}

enum ReservationReceipt {
    Missing,
    Contradictory,
    Matched(ReservedItem),
}

impl ReservationReceipt {
    fn matched(&self) -> Option<&ReservedItem> {
        match self {
            Self::Matched(item) => Some(item),
            _ => None,
        }
    }
}

fn source_run(source_json: &str) -> Option<String> {
    let payload: serde_json::Value = serde_json::from_str(source_json).ok()?;
    payload["run_id"]
        .as_str()
        .filter(|run| !run.is_empty())
        .map(str::to_owned)
}

fn reserved_item(
    c: &Connection,
    agent: &str,
    session: &str,
    run: &str,
) -> rusqlite::Result<ReservationReceipt> {
    Ok(c.prepare_cached(RESERVED_SQL)?
        .query_row(params![agent, session, key(session, run), FAMILY], |r| {
            let Some(id) = r.get(0)? else {
                return Ok(ReservationReceipt::Contradictory);
            };
            let json: String = r.get(3)?;
            if source_run(&json).as_deref() != Some(run) {
                return Ok(ReservationReceipt::Contradictory);
            }
            Ok(ReservationReceipt::Matched(ReservedItem {
                id,
                state: r.get(1)?,
                attempt: r.get(2)?,
            }))
        })
        .optional()?
        .unwrap_or(ReservationReceipt::Missing))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PendingContinuation {
    Current,
    ProvenSuperseded,
    Inert,
}

/// A head's continuation evidence from a single store snapshot. Load again at
/// each write boundary; an earlier read is not permission to claim or send.
pub struct AccountContinuations {
    agent: String,
    observation: Option<(String, RunnerHeadObservation)>,
    receipt: ReservationReceipt,
}

impl AccountContinuations {
    /// Use the store reader's snapshot or the caller's write transaction so
    /// the observation and item lookup read the same durable state.
    pub fn load(c: &Connection, agent: &str) -> rusqlite::Result<Self> {
        let observation = c
            .prepare_cached(OBSERVATION_SQL)?
            .query_row([agent], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .optional()?
            .and_then(|(session, json)| {
                let reading = serde_json::from_str::<RunnerHeadObservation>(&json).ok()?;
                if session.is_empty()
                    || reading
                        .account_wait_continuation
                        .as_ref()
                        .is_some_and(|wait| {
                            wait.run_id.is_empty()
                                || wait
                                    .native_session
                                    .as_ref()
                                    .is_some_and(|recorded| recorded != &session)
                                || reading
                                    .latest_started_run
                                    .as_ref()
                                    .is_some_and(|run| run != &wait.run_id)
                                || reading
                                    .last_account_wait_run
                                    .as_ref()
                                    .is_some_and(|run| run != &wait.run_id)
                        })
                {
                    return None;
                }
                Some((session, reading))
            });
        let receipt = match &observation {
            Some((session, reading)) => match &reading.account_wait_continuation {
                Some(wait) => reserved_item(c, agent, session, &wait.run_id)?,
                None => ReservationReceipt::Missing,
            },
            None => ReservationReceipt::Missing,
        };
        Ok(Self {
            agent: agent.into(),
            observation,
            receipt,
        })
    }

    pub fn reservation(&self) -> Option<&RunnerHeadAccountWait> {
        self.observation
            .as_ref()?
            .1
            .account_wait_continuation
            .as_ref()
    }

    pub fn reservation_receipt_exists(&self) -> bool {
        !matches!(self.receipt, ReservationReceipt::Missing)
    }

    pub(super) fn matched_reservation(&self) -> bool {
        self.receipt.matched().is_some()
    }

    pub fn pending_claimable(&self) -> Option<&str> {
        let item = self.receipt.matched()?;
        (item.state == "pending").then_some(item.id.as_str())
    }

    pub fn owned_for_send(&self, item_id: &str, attempt_id: &str) -> bool {
        self.receipt.matched().is_some_and(|item| {
            item.id == item_id
                && item.state == "in_flight"
                && item.attempt.as_deref() == Some(attempt_id)
        })
    }

    pub fn outstanding(&self) -> Option<&str> {
        let item = self.receipt.matched()?;
        matches!(item.state.as_str(), "in_flight" | "unconfirmed").then_some(item.id.as_str())
    }

    fn classify(
        &self,
        id: &str,
        principal: &str,
        source: &str,
        stored_key: &str,
        source_json: &str,
    ) -> PendingContinuation {
        use PendingContinuation::*;

        let Some((session, reading)) = &self.observation else {
            return Inert;
        };
        let Some(run) = source_run(source_json) else {
            return Inert;
        };
        if principal != "core" || source != FAMILY || stored_key != key(session, &run) {
            return Inert;
        }
        if let Some(wait) = &reading.account_wait_continuation {
            return if run != wait.run_id {
                ProvenSuperseded
            } else if self.pending_claimable() == Some(id) {
                Current
            } else {
                Inert
            };
        }
        // The end guard reserved this exact run, and the start guard cleared
        // that reservation on accepting a different run. The IDs are opaque;
        // neither their spelling nor absence from finished history orders them.
        if reading.last_account_wait_run.as_deref() == Some(run.as_str())
            && reading
                .latest_started_run
                .as_deref()
                .is_some_and(|started| !started.is_empty() && started != run)
        {
            ProvenSuperseded
        } else {
            Inert
        }
    }

    /// Classify only this head's pending account-family rows, not their peers
    /// or history. Use the same snapshot that loaded the observation.
    pub fn pending_classifications(
        &self,
        c: &Connection,
    ) -> rusqlite::Result<Vec<(String, PendingContinuation)>> {
        c.prepare_cached(PENDING_SQL)?
            .query_map(params![self.agent, FAMILY], |r| {
                let id: String = r.get(0)?;
                let classification = self.classify(
                    &id,
                    &r.get::<_, String>(1)?,
                    &r.get::<_, String>(2)?,
                    &r.get::<_, String>(3)?,
                    &r.get::<_, String>(4)?,
                );
                Ok((id, classification))
            })?
            .collect()
    }
}

/// Re-read the proof in the caller's writer transaction. Move-owned rows are
/// left to the move path, as are all non-pending or not-proven rows.
pub fn withdraw_superseded(tx: &Transaction<'_>, agent: &str, now: i64) -> rusqlite::Result<usize> {
    let evidence = AccountContinuations::load(tx, agent)?;
    evidence.withdraw_proven(tx, now)
}

/// Withdraw what would have continued a turn of a session the head left for good.
/// Its key names that session, so no claim in the new one can ever take it.
pub(crate) fn withdraw_for_left_session(
    c: &Connection,
    agent: &str,
    native_session: &str,
    now: i64,
) -> rusqlite::Result<()> {
    c.execute(
        "UPDATE inbox_item SET state='retired', retired_reason='withdrawn', terminal_at_ms=?4
         WHERE target_kind='head' AND target_id=?1 AND state='pending' AND family=?2
           AND substr(idempotency_key,1,length(?3))=?3",
        params![agent, FAMILY, key(native_session, ""), now],
    )?;
    Ok(())
}

impl AccountContinuations {
    pub(super) fn withdraw_proven(
        &self,
        tx: &Transaction<'_>,
        now: i64,
    ) -> rusqlite::Result<usize> {
        let mut withdrawn = 0;
        for (id, status) in self.pending_classifications(tx)? {
            if status == PendingContinuation::ProvenSuperseded
                && !crate::agent_move::protected_item(tx, &id)?
                && !crate::agent_move::kept_item(tx, &id)?
            {
                withdrawn += tx.prepare_cached(WITHDRAW_SQL)?.execute(params![id, now])?;
            }
        }
        Ok(withdrawn)
    }
}

impl AlfonsoCoreStore {
    /// Evaluate only this head's pending continuations. Take the writer only
    /// when the reader found supersession to recheck before withdrawing a row.
    pub fn inbox_evaluate_account_continuations(
        &self,
        agent: &str,
        now: i64,
    ) -> Result<AccountContinuations, CoreStoreError> {
        let (evidence, has_superseded) =
            self.with_inbox_reader("evaluate_account_continuations", |c| {
                let evidence = AccountContinuations::load(c, agent)?;
                let has_superseded = evidence
                    .pending_classifications(c)?
                    .iter()
                    .any(|(_, status)| *status == PendingContinuation::ProvenSuperseded);
                Ok((evidence, has_superseded))
            })?;
        if !has_superseded {
            return Ok(evidence);
        }
        self.with_inbox_writer("evaluate_account_continuations", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let evidence = AccountContinuations::load(&tx, agent)?;
            evidence.withdraw_proven(&tx, now)?;
            tx.commit()?;
            Ok(evidence)
        })
    }

    pub fn inbox_account_continuations(
        &self,
        agent: &str,
    ) -> Result<AccountContinuations, CoreStoreError> {
        self.with_inbox_reader("account_continuations", |c| {
            AccountContinuations::load(c, agent)
        })
    }

    /// Withdraw the pending reservation a confirmed new start retired. A
    /// matching receipt key alone is insufficient: verify its owned row and
    /// source run under the same writer transaction as the state change.
    pub fn inbox_withdraw_account_continuation(
        &self,
        agent: &str,
        native_session: &str,
        run: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_inbox_writer("withdraw_account_continuation", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let receipt = if native_session.is_empty() || run.is_empty() {
                ReservationReceipt::Missing
            } else {
                reserved_item(&tx, agent, native_session, run)?
            };
            let withdrawn = match receipt {
                ReservationReceipt::Matched(item) if item.state == "pending" => {
                    crate::agent_move::refuse_kept_item(&tx, &item.id)?;
                    if crate::agent_move::protected_item(&tx, &item.id)? {
                        return Err(crate::StoreRefusal::AgentMoveFrozen.error());
                    }
                    tx.prepare_cached(WITHDRAW_SQL)?
                        .execute(params![item.id, now])?
                        != 0
                }
                _ => false,
            };
            tx.commit()?;
            Ok(withdrawn)
        })
    }
}

#[cfg(test)]
mod tests;
