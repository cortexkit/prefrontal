use prefrontal_core::consult::store::ConsultStoreResult;
use prefrontal_core::consult::types::{
    ConsultKind, ConsultPhase, LlmAttemptRecord, LlmAttemptState, PrepareLlmAttemptInput,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::Value;

use super::{attempt_fence, err, get_attempt_conn, invariant, is_panel_member_subject};
use crate::AlfonsoCoreStore;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartialMemberVerdictOutcome {
    /// The verdict was saved, or the same attempt had already saved a partial.
    Recorded,
    /// Reload the panel before deciding whether to save any partial verdicts.
    PanelNotSettled,
}

impl AlfonsoCoreStore {
    /// Save a failed seat's partial verdict without settling the attempt again.
    pub fn record_partial_member_verdict(
        &self,
        attempt_id: &str,
        member_key: &str,
        verdict_json: &str,
        ingest_flags_json: &str,
        now: i64,
    ) -> ConsultStoreResult<PartialMemberVerdictOutcome> {
        use PartialMemberVerdictOutcome::*;

        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let Some(attempt) = get_attempt_conn(&tx, attempt_id)? else {
                return Ok(PanelNotSettled);
            };
            if !eligible_attempt(&attempt)
                || !is_panel_member_subject(member_key)
                || attempt.subject_key != member_key
                || !attempt_fence(&tx, &attempt)?
                || panel_has_waiting_or_replacement(&tx, &attempt)?
            {
                return Ok(PanelNotSettled);
            }
            let (kind, watermark): (String, i64) = tx.query_row(
                "SELECT a.consult_kind,p.evidence_watermark FROM llm_attempt a
                 JOIN panel_round p USING (consult_id,round) WHERE a.attempt_id=?1",
                [attempt_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let stored: Option<(String, String, String)> = tx.query_row(
                "SELECT attempt_id,verdict_json,ingest_flags_json FROM member_verdict
                 WHERE consult_id=?1 AND round=?2 AND member_key=?3",
                params![attempt.consult_id, attempt.round, member_key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            ).optional()?;
            if let Some((owner, verdict, flags)) = &stored {
                if owner == attempt_id {
                    if is_partial(&kind, verdict, flags) {
                        return Ok(Recorded);
                    }
                    if !json_field_is(verdict, "dead_member", &Value::Bool(true)) {
                        return Err(invariant("member_verdict_conflict: existing verdict is not a dead member marker"));
                    }
                } else {
                    return Err(invariant("member_verdict_conflict: verdict belongs to a different attempt"));
                }
            }
            if !is_partial(&kind, verdict_json, ingest_flags_json) {
                return Err(invariant("partial member verdict is missing its partial designation"));
            }
            // Admission above permits an update only to this attempt's own dead marker.
            tx.execute(
                "INSERT INTO member_verdict
                   (consult_id,round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json,created_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
                 ON CONFLICT(consult_id,round,member_key) DO UPDATE SET
                   verdict_json=excluded.verdict_json,based_on=excluded.based_on,
                   ingest_flags_json=excluded.ingest_flags_json,created_at=excluded.created_at",
                params![attempt.consult_id, attempt.round, member_key, attempt_id, verdict_json, watermark, ingest_flags_json, now],
            )?;
            tx.commit()?;
            Ok(Recorded)
        })
        .map_err(err)
    }
}

fn eligible_attempt(attempt: &LlmAttemptRecord) -> bool {
    attempt.phase == ConsultPhase::Fanout
        && matches!(
            attempt.state,
            LlmAttemptState::Failed | LlmAttemptState::Dead
        )
}

fn is_partial(kind: &str, verdict: &str, flags: &str) -> bool {
    match ConsultKind::parse(kind) {
        Some(ConsultKind::Verdict) => {
            json_field_is(verdict, "verdict_status", &Value::String("partial".into()))
        }
        Some(ConsultKind::Spec) => json_field_is(flags, "partial", &Value::Bool(true)),
        None => false,
    }
}

fn json_field_is(json: &str, field: &str, expected: &Value) -> bool {
    serde_json::from_str::<Value>(json)
        .ok()
        .is_some_and(|value| value.get(field) == Some(expected))
}

fn panel_has_waiting_or_replacement(
    tx: &Transaction<'_>,
    attempt: &LlmAttemptRecord,
) -> rusqlite::Result<bool> {
    // A reseat changes the subject key, while a provider retry can keep the same
    // attempt number without superseding the failed row. Check both kinds of replacement.
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM llm_attempt a
         WHERE a.consult_id=?1 AND a.phase='fanout' AND a.round=?2 AND a.phase_epoch=?3
           AND a.attempt_id<>?4 AND (
             a.state IN ('prepared','sent','canceling')
             OR (a.subject_key=?5 AND a.attempt_n=?6 AND a.replacement_n>
                   (SELECT replacement_n FROM llm_attempt WHERE attempt_id=?4))
             OR CASE WHEN json_valid(a.registry_context_json)
                     THEN json_extract(a.registry_context_json,'$.replaces_subject')=?5 END
           ))",
        params![
            attempt.consult_id,
            attempt.round,
            attempt.phase_epoch,
            attempt.attempt_id,
            attempt.subject_key,
            attempt.attempt_n
        ],
        |row| row.get(0),
    )
}

fn partial_owner(
    tx: &Connection,
    consult_id: &str,
    round: i64,
    phase_epoch: i64,
    member_key: &str,
) -> rusqlite::Result<Option<String>> {
    let stored: Option<(String, String, String, String)> = tx
        .query_row(
            "SELECT a.attempt_id,a.consult_kind,v.verdict_json,v.ingest_flags_json
         FROM member_verdict v JOIN llm_attempt a ON a.attempt_id=v.attempt_id
         WHERE v.consult_id=?1 AND v.round=?2 AND v.member_key=?3
           AND a.consult_id=v.consult_id AND a.round=v.round AND a.subject_key=v.member_key
           AND a.phase='fanout' AND a.phase_epoch=?4 AND a.state IN ('failed','dead')",
            params![consult_id, round, member_key, phase_epoch],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    Ok(stored.and_then(|(owner, kind, verdict, flags)| {
        is_partial(&kind, &verdict, &flags).then_some(owner)
    }))
}

pub(super) fn owns_partial(tx: &Connection, attempt: &LlmAttemptRecord) -> rusqlite::Result<bool> {
    Ok(eligible_attempt(attempt)
        && partial_owner(
            tx,
            &attempt.consult_id,
            attempt.round,
            attempt.phase_epoch,
            &attempt.subject_key,
        )?
        .as_deref()
            == Some(&attempt.attempt_id))
}

pub(super) fn recovery_refusal() -> rusqlite::Error {
    invariant("member already has a partial verdict")
}

pub(super) fn guard_replacing_subject(
    tx: &Connection,
    input: &PrepareLlmAttemptInput,
    phase_epoch: i64,
) -> rusqlite::Result<()> {
    if input.phase == ConsultPhase::Fanout {
        let context = input
            .registry_context_json
            .as_deref()
            .and_then(|json| serde_json::from_str::<Value>(json).ok());
        if let Some(subject) = context
            .as_ref()
            .and_then(|value| value["replaces_subject"].as_str())
        {
            if partial_owner(tx, &input.consult_id, input.round, phase_epoch, subject)?.is_some() {
                return Err(recovery_refusal());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
