use super::*;

pub(super) fn row_to_attempt_lean(row: &Row<'_>) -> rusqlite::Result<LlmAttemptRecord> {
    Ok(LlmAttemptRecord {
        attempt_id: row.get(0)?,
        consult_id: row.get(1)?,
        phase: parse_attempt_phase(row.get(2)?)?,
        round: row.get(3)?,
        subject_key: row.get(4)?,
        attempt_n: row.get(5)?,
        phase_epoch: row.get(6)?,
        input_evidence_watermark: row.get(7)?,
        send_payload_json: String::new(),
        payload_digest: row.get(8)?,
        registry_context_json: row.get(9)?,
        usage_json: row.get(10)?,
        session_id: row.get(11)?,
        send_id: row.get(12)?,
        state: parse_attempt_state(row.get(13)?)?,
        next_action_at: row.get(14)?,
        probe_attempts: row.get(15)?,
        cancel_requested_at: row.get(16)?,
        cancel_grace_at: row.get(17)?,
        result_ref: row.get(18)?,
        rejected_text: row.get(19)?,
        error_json: row.get(20)?,
        late_recovery_status: row.get(21)?,
        created_at: row.get(22)?,
        sent_at: row.get(23)?,
        settled_at: row.get(24)?,
    })
}

pub(crate) fn snapshot_attempts_sql(prepared: bool, current_phase_only: bool) -> String {
    let (select, suffix) = match (prepared, current_phase_only) {
        (true, true) => (SELECT_SNAPSHOT_ATTEMPTS, DRIVE_SNAPSHOT_ATTEMPTS_SUFFIX),
        (true, false) => (SELECT_SNAPSHOT_ATTEMPTS, SNAPSHOT_ATTEMPTS_SUFFIX),
        (false, _) => (
            SELECT_ATTEMPT_LEAN,
            "WHERE consult_id=?1 ORDER BY created_at,attempt_n,rowid",
        ),
    };
    format!("{select} {suffix}")
}

pub(super) fn consult_snapshot_conn(
    conn: &Connection,
    consult_id: &str,
    current_phase_only: bool,
    mut prepared: bool,
) -> rusqlite::Result<Option<ConsultSnapshot>> {
    #[cfg(test)]
    read_cache::SNAPSHOT_LOADS.with(|n| n.set(n.get() + 1));
    let Some(consult) = get_consult_conn(conn, consult_id)? else {
        return Ok(None);
    };
    let panel_round = conn
        .query_row(
            "SELECT round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,
                shortfall_json,selection_meta_json FROM panel_round
         WHERE consult_id=?1 AND round=?2",
            params![consult_id, consult.round],
            |row| {
                Ok(PanelRoundRecord {
                    round: row.get(0)?,
                    panel_json: row.get(1)?,
                    runner_up_json: row.get(2)?,
                    admission_snapshot_ref: row.get(3)?,
                    evidence_watermark: row.get(4)?,
                    shortfall_json: row.get(5)?,
                    selection_meta_json: row.get(6)?,
                })
            },
        )
        .optional()?;
    // The old consult/created_at/attempt_n index broke ties by rowid. Preserve
    // that order when the covering index has additional metadata keys.
    let mut sql = snapshot_attempts_sql(prepared, current_phase_only);
    let mut attempt_stmt = match conn.prepare(&sql) {
        Ok(statement) => statement,
        Err(rusqlite::Error::SqliteFailure(_, Some(message)))
            if prepared && message.starts_with("no such index: llm_attempt_snapshot_") =>
        {
            // A reader may still hold a snapshot from before the build committed.
            prepared = false;
            sql = snapshot_attempts_sql(false, current_phase_only);
            conn.prepare(&sql)?
        }
        Err(error) => return Err(error),
    };
    let mut attempts = if prepared && current_phase_only {
        attempt_stmt
            .query_map(
                params![
                    consult_id,
                    consult.phase.token(),
                    consult.round,
                    consult.phase_epoch
                ],
                row_to_attempt_lean,
            )?
            .collect::<Result<Vec<_>, _>>()?
    } else {
        attempt_stmt
            .query_map([consult_id], row_to_attempt_lean)?
            .collect::<Result<Vec<_>, _>>()?
    };
    drop(attempt_stmt);
    if !prepared && current_phase_only {
        attempts.retain(|attempt| {
            attempt_phase_matches(&consult, attempt.phase, attempt.round, attempt.phase_epoch)
        });
    }
    let mut verdict_stmt = conn.prepare(
        "SELECT round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json
         FROM member_verdict WHERE consult_id=?1 ORDER BY round,member_key",
    )?;
    let member_verdicts = verdict_stmt
        .query_map(params![consult_id], |row| {
            Ok(MemberVerdictRecord {
                round: row.get(0)?,
                member_key: row.get(1)?,
                attempt_id: row.get(2)?,
                verdict_json: row.get(3)?,
                based_on: row.get(4)?,
                ingest_flags_json: row.get(5)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(verdict_stmt);
    let synthesis_result = conn
        .query_row(
            "SELECT attempt_id,result_json,mechanical FROM synthesis_result WHERE consult_id=?1",
            params![consult_id],
            |row| {
                Ok(SynthesisResultRecord {
                    attempt_id: row.get(0)?,
                    result_json: row.get(1)?,
                    mechanical: row.get::<_, i64>(2)? != 0,
                })
            },
        )
        .optional()?;
    let plan_view = consult_plan_view_conn(conn, &consult)?;
    Ok(Some(ConsultSnapshot {
        consult,
        plan_view,
        panel_round,
        attempts,
        member_verdicts,
        synthesis_result,
    }))
}

pub(super) fn get_consult_conn(
    conn: &Connection,
    consult_id: &str,
) -> rusqlite::Result<Option<ConsultRecord>> {
    conn.query_row(
        &format!("{SELECT_CONSULT} WHERE consult_id=?1"),
        params![consult_id],
        row_to_consult,
    )
    .optional()
}

pub(super) fn get_attempt_by_session_conn(
    conn: &Connection,
    session_id: &str,
) -> rusqlite::Result<Option<LlmAttemptRecord>> {
    conn.prepare_cached(GET_LLM_ATTEMPT_BY_SESSION_SQL)?
        .query_row([session_id], row_to_attempt_lean)
        .optional()
}
