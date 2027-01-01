use super::{
    attempt_fence, attempt_reads, err, invariant, is_panel_member_subject, AlfonsoCoreStore,
    ConsultPhase, ConsultStoreError, ConsultStoreResult,
};
use prefrontal_core::consult::evidence::payload_digest;
use prefrontal_core::consult::{ConsultRecord, LlmAttemptRecord};
use rusqlite::Transaction;
use rusqlite::{params, OptionalExtension};
use serde_json::{json, Value};

#[cfg(feature = "test-support")]
thread_local! {
    static PENDING_SEND_REQUEST_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) fn unknown_attempt_code(attempt: &LlmAttemptRecord) -> &'static str {
    if attempt.phase == ConsultPhase::Fanout && is_panel_member_subject(&attempt.subject_key) {
        "member_outcome_unknown"
    } else {
        "outcome_unknown_active"
    }
}

pub(super) fn apply_phase_fallback(
    tx: &Transaction<'_>,
    attempt: &LlmAttemptRecord,
    now: i64,
) -> rusqlite::Result<()> {
    match attempt.phase {
        ConsultPhase::Classify => {
            tx.execute(
                "INSERT OR IGNORE INTO classify_attempt
                 (consult_id, failure_json, applied_default, attempt_id, created_at)
                 VALUES (?1,'{\"code\":\"attempts_exhausted\"}',1,?2,?3)",
                params![attempt.consult_id, attempt.attempt_id, now],
            )?;
            tx.execute(
                "UPDATE consult SET classified_plan_json=NULL, updated_at=?2 WHERE consult_id=?1",
                params![attempt.consult_id, now],
            )?;
        }
        ConsultPhase::Gather => {
            tx.execute(
                "UPDATE consult SET gatherer_failed=1, updated_at=?2 WHERE consult_id=?1",
                params![attempt.consult_id, now],
            )?;
        }
        ConsultPhase::Fanout => {
            // Only a panel seat has a verdict to stand in for. The pass that updates
            // a spec from the panel's rulings also runs in fanout; a dead-member row for it would
            // read as a member verdict of round 0.
            if !is_panel_member_subject(&attempt.subject_key) {
                return Ok(());
            }
            let watermark: i64 = tx
                .query_row(
                    "SELECT evidence_watermark FROM panel_round WHERE consult_id=?1 AND round=?2",
                    params![attempt.consult_id, attempt.round],
                    |row| row.get(0),
                )
                .optional()?
                .unwrap_or(0);
            tx.execute(
                "INSERT OR IGNORE INTO member_verdict
                 (consult_id,round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json,created_at)
                 VALUES (?1,?2,?3,?4,'{\"dead_member\":true}',?5,'{}',?6)",
                params![
                    attempt.consult_id,
                    attempt.round,
                    attempt.subject_key,
                    attempt.attempt_id,
                    watermark,
                    now
                ],
            )?;
        }
        ConsultPhase::Merge => {
            if !attempt.subject_key.is_empty() {
                tx.execute(
                    "UPDATE request_execution SET state='failed', error_json='{\"code\":\"attempts_exhausted\"}', settled_at=?4
                     WHERE consult_id=?1 AND round=?2 AND request_key=?3 AND state='pending'",
                    params![attempt.consult_id, attempt.round, attempt.subject_key, now],
                )?;
            }
        }
        ConsultPhase::Synthesize => {
            let verdict_refs = {
                let mut stmt = tx.prepare(
                    "SELECT attempt_id FROM member_verdict WHERE consult_id=?1 ORDER BY round,member_key",
                )?;
                let rows = stmt
                    .query_map(params![attempt.consult_id], |row| row.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                rows
            };
            let mut fallback = attempt
                .registry_context_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .filter(Value::is_object)
                .unwrap_or_else(|| {
                    json!({
                        "matrix": {
                            "stance_edges": [],
                            "evidence_overlap": [],
                            "citation_health": []
                        },
                        "sentinels": [],
                        "verdict_refs": verdict_refs,
                    })
                });
            let object = fallback
                .as_object_mut()
                .ok_or_else(|| invariant("mechanical synthesis payload is not an object"))?;
            object.insert("mechanical".into(), Value::Bool(true));
            object.insert("aggregator_failed".into(), Value::Bool(true));
            object
                .entry("verdict_refs")
                .or_insert_with(|| json!(verdict_refs));
            let fallback_json = serde_json::to_string(&fallback).map_err(invariant)?;
            tx.execute(
                "INSERT OR IGNORE INTO synthesis_result
                 (consult_id,attempt_id,result_json,mechanical,created_at)
                 VALUES (?1,?2,?3,1,?4)",
                params![attempt.consult_id, attempt.attempt_id, fallback_json, now],
            )?;
        }
        ConsultPhase::Clarify
        | ConsultPhase::Discuss
        | ConsultPhase::Plan
        | ConsultPhase::AwaitChildren
        | ConsultPhase::Approval
        | ConsultPhase::Acquire
        | ConsultPhase::MintPending
        | ConsultPhase::Mint
        | ConsultPhase::Dispatch
        | ConsultPhase::Close
        | ConsultPhase::Done
        | ConsultPhase::Failed
        | ConsultPhase::Superseded => {}
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// The runner cannot prove delivery. End the seat as dead but do not attempt its prompt again.
    pub fn settle_final_unknown_consult_send(
        &self,
        id: &str,
        now: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let Some(attempt) = attempt_reads::lean(&tx, id)? else { return Ok(false); };
            let error = json!({"code":unknown_attempt_code(&attempt),"runner_code":"outcome_unknown"});
            if tx.execute(
                "UPDATE llm_attempt SET state='dead',error_json=?2,settled_at=?3,next_action_at=?3
                   WHERE attempt_id=?1 AND state IN ('prepared','sent','canceling')",
                params![id, error.to_string(), now],
            )? == 0 { return Ok(false); }
            tx.execute(
                "UPDATE evidence_staging SET retired_at=?2 WHERE attempt_id=?1 AND retired_at IS NULL",
                params![id, now],
            )?;
            if attempt_fence(&tx, &attempt)? {
                apply_phase_fallback(&tx, &attempt, now)?;
            }
            tx.commit()?;
            Ok(true)
        }).map_err(err)
    }
}

pub(super) fn inherit_merge_authorization(
    conn: &rusqlite::Connection,
    predecessor: &str,
    replacement: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE llm_attempt SET (spec_merge_authorized_sections_json,spec_merge_tool_budget)=(
            SELECT spec_merge_authorized_sections_json,spec_merge_tool_budget FROM llm_attempt WHERE attempt_id=?1
         ) WHERE attempt_id=?2 AND phase='merge'",
        params![predecessor, replacement],
    )?;
    Ok(())
}

fn write_prepared_payload(
    conn: &rusqlite::Connection,
    attempt: &str,
    payload: &str,
) -> rusqlite::Result<()> {
    let updated = conn.execute(
        "UPDATE llm_attempt_body SET send_payload_json=?2
         WHERE attempt_id=?1 AND send_payload_json IS NOT ?2",
        params![attempt, payload],
    )?;
    let has_body = updated == 1
        || conn
            .prepare("SELECT 1 FROM llm_attempt_body WHERE attempt_id=?1")?
            .exists([attempt])?;
    if !has_body {
        return Err(invariant("prepared attempt is missing its frozen body"));
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// A media refusal on the idle adopted chat consumes neither a run nor the
    /// first send id. Discard the refused wire request but keep the adoption record
    /// so the retry sends text to the same open chat.
    pub fn retry_prepared_picture_send_without_uploads(
        &self,
        expected: &LlmAttemptRecord,
        now: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            if !attempt_fence(&tx, expected)? {
                return Ok(false);
            }
            let changed = tx.execute(
                "UPDATE llm_attempt SET next_action_at=?3,
                   registry_context_json=json_set(json_remove(registry_context_json, '$.brocaSend'),
                       '$.pictureDelivery.abandoned', json('true'),
                       '$.pictureDelivery.revision', json_extract(registry_context_json, '$.pictureDelivery.revision') + 1)
                 WHERE attempt_id=?1 AND send_id=?2 AND state='prepared' AND cancel_requested_at IS NULL
                   AND json_extract(registry_context_json, '$.pictureDelivery.opened')=1
                   AND json_extract(registry_context_json, '$.pictureDelivery.abandoned')=0
                   AND json_extract(registry_context_json, '$.brocaSend.sendId')=?2
                   AND json_extract(registry_context_json, '$.brocaSend.receipt') IS NULL",
                params![expected.attempt_id, expected.send_id, now],
            )? == 1;
            if changed {
                tx.execute("DELETE FROM llm_attempt_send_journal WHERE session_id=?1 AND send_id=?2", params![expected.session_id, expected.send_id])?;
            }
            tx.commit()?;
            Ok(changed)
        })
        .map_err(err)
    }

    /// Keep pre-send media progress separate from the exact first-send journal.
    /// Once the send is journaled, recovery must repeat that request unchanged.
    pub fn record_prepared_attempt_pictures(
        &self,
        expected: &LlmAttemptRecord,
        revision: Option<i64>,
        progress: &str,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            if !attempt_fence(&tx, expected)? {
                return Ok(false);
            }
            let changed = tx.execute(
                "UPDATE llm_attempt SET registry_context_json=json_set(COALESCE(registry_context_json,'{}'),
                   '$.pictureDelivery',json(?4))
                 WHERE attempt_id=?1 AND send_id=?2 AND state='prepared'
                   AND cancel_requested_at IS NULL
                   AND json_extract(registry_context_json,'$.pictureDelivery.revision') IS ?3
                   AND NOT EXISTS (SELECT 1 FROM llm_attempt_send_journal WHERE send_id=?2)",
                params![expected.attempt_id, expected.send_id, revision, progress],
            )? == 1;
            tx.commit()?;
            Ok(changed)
        })
        .map_err(err)
    }

    /// Change the chair of a parked retry before its first send, and keep that
    /// pin for future rounds. The old payload must never enter the send journal.
    pub fn switch_parked_synthesizer(
        &self,
        expected: &LlmAttemptRecord,
        payload: &str,
        context: &str,
        pin: &serde_json::Value,
        now: i64,
    ) -> ConsultStoreResult<bool> {
        let digest = payload_digest(payload).map_err(ConsultStoreError)?;
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            if !attempt_fence(&tx, expected)? {
                return Ok(false);
            }
            let changed = tx.execute(
                "UPDATE llm_attempt SET registry_context_json=?2,payload_digest=?3,next_action_at=?4,
                   route_outcome_reported_at=NULL
                 WHERE attempt_id=?1 AND state='prepared' AND payload_digest=?5
                   AND NOT EXISTS (SELECT 1 FROM llm_attempt_send_journal j WHERE j.send_id=llm_attempt.send_id)",
                params![expected.attempt_id, context, digest, now, expected.payload_digest],
            )?;
            if changed == 0 {
                return Ok(false);
            }
            write_prepared_payload(&tx, &expected.attempt_id, payload)?;
            tx.execute(
                "UPDATE consult SET effective_config_json=json_set(COALESCE(effective_config_json,'{}'),
                   '$.providerWallSynthesizerPin',json(?2)) WHERE consult_id=?1",
                params![expected.consult_id, pin.to_string()],
            )?;
            tx.commit()?;
            Ok(true)
        })
        .map_err(err)
    }

    /// Save a spending-limit recovery before preparing any successor sends.
    /// Compare the frozen config so another write cannot replace a saved decision.
    pub fn record_consult_spend_recovery(
        &self,
        expected: &ConsultRecord,
        recovery: Option<&serde_json::Value>,
    ) -> ConsultStoreResult<bool> {
        let recovery = recovery.map(serde_json::Value::to_string);
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE consult SET effective_config_json=CASE
                    WHEN ?4 IS NULL THEN json_remove(effective_config_json,'$.spendRecovery')
                    ELSE json_set(COALESCE(effective_config_json,'{}'),'$.spendRecovery',json(?4))
                  END
                  WHERE consult_id=?1 AND phase_epoch=?2 AND effective_config_json IS ?3
                    AND phase NOT IN ('done','failed','superseded')",
                params![
                    expected.consult_id,
                    expected.phase_epoch,
                    expected.effective_config_json,
                    recovery,
                ],
            )
        })
        .map(|changed| changed == 1)
        .map_err(err)
    }

    /// Name the models that took over, not the refused models or unused spares.
    pub fn consult_spend_switches(&self, consult: &str) -> ConsultStoreResult<Vec<Value>> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT a.phase,a.round,a.subject_key,json_extract(a.registry_context_json,'$.routeKey'),
                    json_extract(c.effective_config_json,'$.spendRecovery.restriction.limit_id'),a.state
                 FROM llm_attempt a JOIN consult c USING(consult_id)
                 WHERE a.consult_id=?1 AND a.state IN ('sent','replied')
                   AND json_valid(c.effective_config_json) AND json_valid(a.registry_context_json)
                   AND json_extract(a.registry_context_json,'$.restrictedSpendSeat')=1
                   AND json_extract(a.registry_context_json,'$.routeKey') IS NOT NULL
                 ORDER BY a.round,a.phase,a.subject_key,a.attempt_n",
            )?;
            let rows = query.query_map([consult], |row| {
                Ok(json!({"phase":row.get::<_, String>(0)?, "round":row.get::<_, i64>(1)?,
                    "subject":row.get::<_, String>(2)?, "model":row.get::<_, String>(3)?,
                    "limitID":row.get::<_, Option<String>>(4)?, "state":row.get::<_, String>(5)?}))
            })?;
            rows.collect()
        })
        .map_err(err)
    }

    /// Keep the blocked-send history on the same row as its next retry.
    pub fn defer_prepared_attempt_for_send_block(
        &self,
        expected: &LlmAttemptRecord,
        block_json: &str,
        retry_at: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt SET next_action_at=?2,probe_attempts=probe_attempts+1,
                 registry_context_json=json_set(COALESCE(registry_context_json,'{}'),
                   '$.preparedSendBlock',json(?3))
                 WHERE attempt_id=?1 AND state='prepared' AND send_id=?4
                 AND next_action_at=?5 AND probe_attempts=?6",
                params![
                    expected.attempt_id,
                    retry_at,
                    block_json,
                    expected.send_id,
                    expected.next_action_at,
                    expected.probe_attempts,
                ],
            )
        })
        .map(|changed| changed == 1)
        .map_err(err)
    }

    /// Bind a previously decisionless frozen attempt before its first send.
    pub fn set_prepared_attempt_report_decision(
        &self,
        attempt: &str,
        decision: &str,
        surface: &str,
        project: Option<&str>,
    ) -> ConsultStoreResult<bool> {
        self.set_prepared_attempt_route_admission(attempt, decision, surface, project, None)
    }

    /// A pinned route can refresh its credentials once, before the original
    /// request and decision become part of the send journal.
    pub fn set_prepared_attempt_route_admission(
        &self,
        attempt: &str,
        decision: &str,
        surface: &str,
        project: Option<&str>,
        payload: Option<&str>,
    ) -> ConsultStoreResult<bool> {
        let digest = payload
            .map(payload_digest)
            .transpose()
            .map_err(ConsultStoreError)?;
        let placement = payload
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
            .and_then(|body| {
                prefrontal_core::manager::substrate::WorkerPlacement::from_model(&body["model"])
            })
            .map(|placement| serde_json::to_string(&placement).expect("placement serializes"));
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute(
                "UPDATE llm_attempt SET registry_context_json=json_patch(
                    json_set(COALESCE(registry_context_json,'{}'), '$.decisionId',?2,'$.decisionSurface',?3,'$.project_id',?4),
                    CASE WHEN ?6 IS NULL THEN '{}' ELSE json_object('workerPlacement',json(?6)) END),
                 payload_digest=COALESCE(?5,payload_digest)
                 WHERE attempt_id=?1 AND state='prepared'
                 AND (registry_context_json IS NULL OR json_valid(registry_context_json))
                 AND json_extract(COALESCE(registry_context_json,'{}'),'$.decisionId') IS NULL
                 AND json_extract(COALESCE(registry_context_json,'{}'),'$.decisionID') IS NULL
                 AND json_extract(COALESCE(registry_context_json,'{}'),'$.brocaSend') IS NULL
                 AND NOT EXISTS (SELECT 1 FROM llm_attempt_send_journal j WHERE j.send_id=llm_attempt.send_id)",
                params![attempt, decision, surface, project, digest, placement],
            )? == 1;
            if changed {
                if let Some(payload) = payload {
                    write_prepared_payload(&tx, attempt, payload)?;
                }
            }
            tx.commit()?;
            Ok(changed)
        })
        .map_err(err)
    }

    /// Persist the exact request before I/O, leaving only the send marker on the attempt.
    pub fn record_attempt_pending_broca_request(
        &self,
        session: &str,
        send_id: &str,
        request_json: &str,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute(
                "UPDATE llm_attempt SET registry_context_json=json_set(COALESCE(registry_context_json,'{}'),
                 '$.brocaSend',json_object('sendId',?2))
                 WHERE session_id=?1 AND send_id=?2 AND state='prepared'
                 AND json_extract(COALESCE(registry_context_json,'{}'),'$.brocaSend.sendId') IS NOT ?2
                 AND NOT EXISTS (SELECT 1 FROM llm_attempt_send_journal WHERE send_id=?2)",
                params![session, send_id],
            )? == 1;
            if changed {
                tx.execute(
                    "INSERT INTO llm_attempt_send_journal(session_id,send_id,request_json) VALUES (?1,?2,?3)",
                    params![session, send_id, request_json],
                )?;
                let attempt: String = tx.query_row(
                    "SELECT attempt_id FROM llm_attempt WHERE send_id=?1",
                    [send_id],
                    |row| row.get(0),
                )?;
                crate::attribution::jobs::start_seat(&tx, &attempt, crate::now_ms())?;
            }
            tx.commit()?;
            Ok(changed)
        })
        .map_err(err)
    }

    pub fn pending_attempt_broca_request(
        &self,
        session: &str,
        send_id: &str,
    ) -> ConsultStoreResult<Option<String>> {
        self.with_read(|conn| {
            #[cfg(feature = "test-support")]
            PENDING_SEND_REQUEST_READS.with(|count| count.set(count.get() + 1));
            conn.query_row(
                "SELECT request_json FROM llm_attempt_send_journal WHERE session_id=?1 AND send_id=?2",
                params![session, send_id],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(err)
    }

    #[cfg(feature = "test-support")]
    pub fn pending_send_request_reads_for_test() -> usize {
        PENDING_SEND_REQUEST_READS.with(std::cell::Cell::get)
    }

    pub fn record_attempt_broca_receipt(
        &self,
        attempt_id: &str,
        send_id: &str,
        receipt_json: &str,
        pending_request_json: Option<&str>,
    ) -> ConsultStoreResult<bool> {
        self.record_attempt_broca_receipt_with_admission_holder(
            attempt_id,
            send_id,
            receipt_json,
            pending_request_json,
            None,
        )
    }

    /// Save the receipt and admission-reporting holder atomically with the journal.
    /// A later receipt retains the same holder and drops the request once admission resolves.
    /// Keep the spending detail that distinguishes a person's refusal to pay
    /// from a limit hit without a decision; both have the same receipt reason.
    pub fn record_attempt_broca_receipt_with_admission_holder(
        &self,
        attempt_id: &str,
        send_id: &str,
        receipt_json: &str,
        pending_request_json: Option<&str>,
        admission_holder_json: Option<&str>,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute(
                "WITH next(broca_send) AS MATERIALIZED (
                   SELECT json_patch(json_object('sendId',?2,'receipt',json(?3)),
                     json_object('admissionHolder',json(COALESCE(?4,CASE WHEN json_extract(registry_context_json,'$.brocaSend.sendId')=?2
                       THEN json_extract(registry_context_json,'$.brocaSend.admissionHolder') END)),
                       'refusal',json(CASE WHEN json_extract(registry_context_json,'$.brocaSend.sendId')=?2
                         AND json_extract(?3,'$.state')='not_delivered'
                         AND json_extract(?3,'$.reason')='spend_limit_reached'
                         AND json_extract(registry_context_json,'$.brocaSend.refusal.code')='spend_limit_reached'
                         THEN json_extract(registry_context_json,'$.brocaSend.refusal') END)))
                   FROM llm_attempt WHERE attempt_id=?1 AND send_id=?2)
                 UPDATE llm_attempt SET payload_aging_complete=CASE WHEN ?5 THEN 0 ELSE payload_aging_complete END,
                   registry_context_json=json_set(COALESCE(registry_context_json,'{}'),
                     '$.brocaSend',json((SELECT broca_send FROM next)))
                 WHERE attempt_id=?1 AND send_id=?2
                   AND ((?5 AND payload_aging_complete<>0)
                     OR json_extract(registry_context_json,'$.brocaSend') IS NOT (SELECT broca_send FROM next))",
                params![attempt_id, send_id, receipt_json, admission_holder_json, pending_request_json.is_some()],
            )? == 1;
            if !changed && !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM llm_attempt WHERE attempt_id=?1 AND send_id=?2)",
                params![attempt_id, send_id], |row| row.get::<_, bool>(0),
            )? {
                return Ok(false);
            }
            if let Some(request) = pending_request_json {
                tx.execute(
                    "INSERT INTO llm_attempt_send_journal(session_id,send_id,request_json)
                     SELECT session_id,send_id,?3 FROM llm_attempt WHERE attempt_id=?1 AND send_id=?2
                     ON CONFLICT(session_id,send_id) DO UPDATE SET request_json=excluded.request_json
                     WHERE request_json IS NOT excluded.request_json",
                    params![attempt_id, send_id, request],
                )?;
            } else {
                tx.execute("DELETE FROM llm_attempt_send_journal WHERE send_id=?1", [send_id])?;
            }
            if changed {
                let receipt: serde_json::Value = serde_json::from_str(receipt_json)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                if let Some(run) = receipt["run_id"].as_str() {
                    let now = crate::now_ms();
                    if let Some(fact) = crate::attribution::attempt_fact(&tx, attempt_id, now)? {
                        crate::attribution::record_run(&tx, fact, run, now)?;
                    }
                }
            }
            tx.commit()?;
            Ok(true)
        }).map_err(err)
    }
}
