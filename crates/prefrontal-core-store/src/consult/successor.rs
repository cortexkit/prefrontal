use prefrontal_core::consult::store::ConsultStoreResult;
use prefrontal_core::consult::transitions::{
    llm_attempt_transition, AttemptTransition, AttemptTrigger,
};
use prefrontal_core::consult::types::{
    ConsultPhase, FenceOutcome, LlmAttemptRecord, LlmAttemptState, PrepareLlmAttemptInput,
    WriteOnceOutcome,
};
use rusqlite::{params, Transaction, TransactionBehavior};

use super::{
    apply_phase_fallback, attempt_fence, attempt_phase_matches, err, get_attempt_conn,
    get_consult_conn, inherit_route_outcome_report_tx, invariant, partial_member_verdict,
    prepare_attempt_tx, MAX_ATTEMPT_N,
};
use crate::AlfonsoCoreStore;

impl AlfonsoCoreStore {
    /// Replace an unsent seat without incrementing its attempt number, or
    /// retire it without a successor when panelist composition is refused.
    pub fn supersede_unsent_panelist_attempt(
        &self,
        expected: &LlmAttemptRecord,
        replacement: Option<&PrepareLlmAttemptInput>,
        error_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let id = &expected.attempt_id;
            let Some(current) = get_attempt_conn(&tx, id)? else {
                return Ok(FenceOutcome::Lost);
            };
            if current.phase != ConsultPhase::Fanout
                || current.state != LlmAttemptState::Prepared
                || current.sent_at.is_some()
                || current.send_id != expected.send_id
                || current.payload_digest != expected.payload_digest
                || !attempt_fence(&tx, &current)?
                || partial_member_verdict::owns_partial(&tx, &current)?
            {
                return Ok(FenceOutcome::Lost);
            }
            if !matches!(
                llm_attempt_transition(current.state, AttemptTrigger::BeginCancellation),
                AttemptTransition::Advance(LlmAttemptState::Canceling)
            ) || !matches!(
                llm_attempt_transition(LlmAttemptState::Canceling, AttemptTrigger::CancelingGraceReaped),
                AttemptTransition::Advance(LlmAttemptState::Superseded)
            ) {
                return Err(invariant("illegal unsent attempt supersession"));
            }
            // A journaled request without a refusal may already be on the runner.
            // Leave it for status recovery even when the acknowledgment stamp is missing.
            let began = tx.execute(
                "UPDATE llm_attempt SET state='canceling',cancel_requested_at=?2,next_action_at=?2
                 WHERE attempt_id=?1 AND state='prepared' AND sent_at IS NULL
                 AND (json_extract(registry_context_json,'$.brocaSend.sendId') IS NOT send_id
                      OR (json_extract(registry_context_json,'$.brocaSend.receipt') IS NULL
                          AND json_extract(registry_context_json,'$.brocaSend.refusal') IS NOT NULL))
                 AND CASE WHEN json_valid(error_json)
                     THEN json_extract(error_json,'$.send_outcome') IS NOT 'unknown' ELSE 1 END",
                params![id, now],
            )?;
            if began == 0 {
                return Ok(FenceOutcome::Lost);
            }
            if let Some(replacement) = replacement {
                if replacement.attempt_id == *id
                    || replacement.send_id == current.send_id
                    || replacement.consult_id != current.consult_id
                    || replacement.phase != current.phase
                    || replacement.round != current.round
                    || replacement.subject_key != current.subject_key
                    || replacement.attempt_n != current.attempt_n
                    || replacement.input_evidence_watermark != current.input_evidence_watermark
                {
                    return Err(invariant("unsent replacement must preserve its ladder strike"));
                }
                let replacement_n: i64 = tx.query_row(
                    "SELECT replacement_n FROM llm_attempt WHERE attempt_id=?1",
                    [id],
                    |row| row.get(0),
                )?;
                let WriteOnceOutcome::Inserted(row) =
                    prepare_attempt_tx(&tx, replacement, replacement_n.saturating_add(1), now)?
                else {
                    return Err(invariant("unsent replacement identity is already in use"));
                };
                inherit_route_outcome_report_tx(&tx, id, replacement)?;
                super::seat_recording::carry_live_items(&tx, id, &row.attempt_id)?;
            }
            // No in-flight request needs a grace period.
            tx.execute(
                "UPDATE llm_attempt SET state='superseded',error_json=?2,settled_at=?3,next_action_at=?3
                 WHERE attempt_id=?1 AND state='canceling'",
                params![id, error_json, now],
            )?;
            tx.execute(super::RETIRE_CONSULT_STAGING_SQL, params![id, now])?;
            tx.commit()?;
            Ok(FenceOutcome::Applied(()))
        })
        .map_err(err)
    }
}

pub(super) fn create(
    store: &AlfonsoCoreStore,
    predecessor_id: &str,
    successor: &PrepareLlmAttemptInput,
    carry_recorded_items: bool,
    now: i64,
) -> ConsultStoreResult<Option<LlmAttemptRecord>> {
    store
        .with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let predecessor = get_attempt_conn(&tx, predecessor_id)?
                .ok_or_else(|| invariant("predecessor does not exist"))?;
            // A replay of the same deterministic successor finds its predecessor superseded.
            if !matches!(
                predecessor.state,
                LlmAttemptState::Failed | LlmAttemptState::Dead | LlmAttemptState::Superseded
            ) {
                return Err(invariant("successor requires terminal predecessor"));
            }
            if successor.consult_id != predecessor.consult_id
                || successor.phase != predecessor.phase
                || successor.round != predecessor.round
                || successor.subject_key != predecessor.subject_key
                || successor.attempt_n != predecessor.attempt_n + 1
            {
                return Err(invariant(
                    "successor identity does not continue predecessor",
                ));
            }
            if partial_member_verdict::owns_partial(&tx, &predecessor)? {
                return Err(partial_member_verdict::recovery_refusal());
            }
            let spend_refused = predecessor.error_json.as_deref()
                .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                .is_some_and(|error| error["consultSpendLimit"].is_object());
            if predecessor.attempt_n >= MAX_ATTEMPT_N && !spend_refused {
                let consult = get_consult_conn(&tx, &predecessor.consult_id)?
                    .ok_or_else(|| invariant("consult does not exist"))?;
                if !consult.phase.is_terminal()
                    && attempt_phase_matches(
                        &consult,
                        predecessor.phase,
                        predecessor.round,
                        predecessor.phase_epoch,
                    )
                {
                    apply_phase_fallback(&tx, &predecessor, now)?;
                }
                tx.commit()?;
                return Ok(None);
            }
            if predecessor.state != LlmAttemptState::Superseded
                && !matches!(
                    llm_attempt_transition(predecessor.state, AttemptTrigger::SuccessorInserted),
                    AttemptTransition::Advance(LlmAttemptState::Superseded)
                )
            {
                return Err(invariant("illegal successor transition"));
            }
            let replacement_n: i64 = tx.query_row(
                "SELECT replacement_n FROM llm_attempt WHERE attempt_id=?1",
                [predecessor_id],
                |row| row.get(0),
            )?;
            let inserted = prepare_attempt_tx(&tx, successor, replacement_n, now)?;
            inherit_route_outcome_report_tx(&tx, predecessor_id, successor)?;
            let stored = match inserted {
                WriteOnceOutcome::Inserted(row) => {
                    if spend_refused {
                        // Keep the predecessor's authorized sections and tool budget
                        // even if the runner session changed.
                        tx.execute(
                            "UPDATE llm_attempt SET (spec_merge_authorized_sections_json,spec_merge_tool_budget) =
                                (SELECT spec_merge_authorized_sections_json,spec_merge_tool_budget
                                 FROM llm_attempt WHERE attempt_id=?2) WHERE attempt_id=?1",
                            params![row.attempt_id, predecessor_id],
                        )?;
                    }
                    if carry_recorded_items {
                        super::seat_recording::carry_live_items(
                            &tx,
                            predecessor_id,
                            &row.attempt_id,
                        )?;
                    }
                    row
                }
                WriteOnceOutcome::ExistingIdentical(row)
                | WriteOnceOutcome::ExistingMismatch(row) => row,
            };
            tx.execute(
                "UPDATE llm_attempt SET state='superseded',settled_at=?2,next_action_at=?2
              WHERE attempt_id=?1 AND state IN ('failed','dead')",
                params![predecessor_id, now],
            )?;
            tx.execute(
            "UPDATE evidence_staging SET retired_at=?2 WHERE attempt_id=?1 AND retired_at IS NULL",
            params![predecessor_id, now],
        )?;
            tx.commit()?;
            Ok(Some(stored))
        })
        .map_err(err)
}

#[cfg(test)]
mod tests {
    use prefrontal_core::consult::store::ConsultStore;
    use prefrontal_core::consult::PanelRoundInput;

    use super::*;
    use crate::consult::tests::{attempt, create, TestDb};

    fn prepare(store: &AlfonsoCoreStore, id: &str) -> LlmAttemptRecord {
        let consult = create(store, id, 1);
        store
            .enter_fanout(
                ConsultPhase::Classify,
                consult.phase_epoch,
                &PanelRoundInput {
                    consult_id: id.into(),
                    round: 0,
                    panel_json: "[]".into(),
                    runner_up_json: "[]".into(),
                    admission_snapshot_ref: "replacement-test".into(),
                    shortfall_json: None,
                    selection_meta_json: None,
                },
                2,
            )
            .unwrap();
        let input = attempt(id, id, ConsultPhase::Fanout, 0, "slot0:mock/model", 1, 0);
        store.prepare_llm_attempt(&input, 3).unwrap();
        store.get_llm_attempt(id).unwrap().unwrap()
    }

    #[test]
    fn panelist_supersession_preserves_strike_and_rolls_back_invalid_replacement() {
        let db = TestDb::new("panelist-replacement");
        let store = db.open();
        let old = prepare(&store, "panelist");
        let mut replacement = attempt(
            "replacement",
            "panelist",
            ConsultPhase::Fanout,
            0,
            &old.subject_key,
            2,
            0,
        );
        assert!(store
            .supersede_unsent_panelist_attempt(&old, Some(&replacement), "{}", 4)
            .is_err());
        assert_eq!(
            store.get_llm_attempt(&old.attempt_id).unwrap().unwrap(),
            old
        );

        replacement.attempt_n = 1;
        assert!(matches!(
            store
                .supersede_unsent_panelist_attempt(&old, Some(&replacement), "{}", 4)
                .unwrap(),
            FenceOutcome::Applied(())
        ));
        let predecessor = store.get_llm_attempt(&old.attempt_id).unwrap().unwrap();
        assert_eq!(predecessor.state, LlmAttemptState::Superseded);
        assert_eq!(predecessor.cancel_requested_at, Some(4));
        assert_eq!(predecessor.sent_at, None);
        let successor = store
            .get_llm_attempt(&replacement.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(successor.state, LlmAttemptState::Prepared);
        assert_eq!(successor.attempt_n, old.attempt_n);
        let replacement_n: i64 = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT replacement_n FROM llm_attempt WHERE attempt_id=?1",
                    [&replacement.attempt_id],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(replacement_n, 1);
        assert!(matches!(
            store
                .supersede_unsent_panelist_attempt(&old, Some(&replacement), "{}", 5)
                .unwrap(),
            FenceOutcome::Lost
        ));
    }

    #[test]
    fn panelist_supersession_loses_to_acknowledgment_or_delivery_journal() {
        let db = TestDb::new("panelist-delivery-fence");
        let store = db.open();
        for id in ["acked", "receipt", "pending"] {
            let old = prepare(&store, id);
            match id {
                "acked" => {
                    store
                        .transition_llm_attempt(id, AttemptTrigger::SendAcknowledged, 4)
                        .unwrap();
                }
                "receipt" => {
                    assert!(store
                        .record_attempt_broca_receipt(
                            id,
                            &old.send_id,
                            r#"{"state":"active","run_id":"run"}"#,
                            None
                        )
                        .unwrap());
                }
                _ => {
                    assert!(store
                        .record_attempt_pending_broca_request(&old.session_id, &old.send_id, "{}")
                        .unwrap());
                }
            }
            let replacement = attempt(
                "replacement",
                id,
                ConsultPhase::Fanout,
                0,
                &old.subject_key,
                1,
                0,
            );
            let current = store.get_llm_attempt(id).unwrap().unwrap();
            assert!(matches!(
                store
                    .supersede_unsent_panelist_attempt(&old, Some(&replacement), "{}", 5)
                    .unwrap(),
                FenceOutcome::Lost
            ));
            assert_eq!(store.get_llm_attempt(id).unwrap().unwrap(), current);
            assert!(store
                .get_llm_attempt(&replacement.attempt_id)
                .unwrap()
                .is_none());
        }
    }
}
