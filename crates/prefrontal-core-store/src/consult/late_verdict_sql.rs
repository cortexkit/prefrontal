use super::{err, AlfonsoCoreStore, ConsultStoreResult, SELECT_ATTEMPT};
use crate::startup_indexes::LATE_VERDICT;
use rusqlite::{params, Connection};
use std::borrow::Cow;
use std::sync::LazyLock;

impl AlfonsoCoreStore {
    /// Move an unavailable runner's probe off the front of the due page without
    /// spending any of the retries used to read a reachable runner.
    pub fn defer_unavailable_late_verdict_probe(
        &self,
        attempt_id: &str,
        retry_at: i64,
    ) -> ConsultStoreResult<()> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt SET late_recovery_status=NULL, late_recovery_retry_at=?2
                 WHERE attempt_id=?1 AND late_recovery_status='probing'",
                params![attempt_id, retry_at],
            )?;
            Ok(())
        })
        .map_err(err)
    }
}

// Match the partial index's attempt predicates. Recovery only validates and saves
// Athena verdicts, so require a terminal verdict consult within the recovery window.
const ELIGIBLE: &str = "FROM llm_attempt a INDEXED BY idx_llm_attempt_late_verdict_eligible
    JOIN consult c ON c.consult_id=a.consult_id
    WHERE c.consult_kind='verdict' AND c.phase IN ('done','failed','superseded') AND c.updated_at>=?1-?2
      AND a.phase='fanout' AND a.subject_key GLOB 'slot[0-9]*:*' AND a.state='dead'
      AND a.error_json LIKE '%member_outcome_unknown%'
      AND a.error_json NOT LIKE '%\"runner_code\":\"outcome_unknown\"%'
      AND (a.late_recovery_status IS NULL OR a.late_recovery_status='probing')";

pub(super) fn candidates(conn: &Connection) -> rusqlite::Result<Cow<'static, str>> {
    LATE_VERDICT.sql(conn, indexed_candidates())
}

fn indexed_candidates() -> &'static str {
    static SQL: LazyLock<String> = LazyLock::new(|| {
        format!(
            "{SELECT_ATTEMPT}
        WHERE attempt_id IN (
            SELECT a.attempt_id {ELIGIBLE}
              AND (a.late_recovery_retry_at IS NULL OR a.late_recovery_retry_at<=?1)
            ORDER BY a.created_at, a.attempt_id LIMIT ?3
        ) ORDER BY created_at, attempt_id"
        )
    });
    &SQL
}

pub(super) fn next_action(conn: &Connection) -> rusqlite::Result<Cow<'static, str>> {
    LATE_VERDICT.sql(conn, indexed_next_action())
}

fn indexed_next_action() -> &'static str {
    static SQL: LazyLock<String> = LazyLock::new(|| {
        format!("SELECT MIN(due) FROM (
        SELECT next_action_at AS due FROM llm_attempt WHERE state IN ('prepared','sent','canceling')
          AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=llm_attempt.consult_id AND p.resumed_at IS NULL)
        UNION ALL SELECT routing_retry_at AS due FROM consult
          WHERE routing_retry_at IS NOT NULL AND phase NOT IN ('done','failed','superseded')
            AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=consult.consult_id AND p.resumed_at IS NULL)
        UNION ALL SELECT COALESCE(a.late_recovery_retry_at,?1) {ELIGIBLE})
        WHERE due>?1")
    });
    &SQL
}

#[cfg(test)]
pub(crate) fn forced_index_plans() -> Vec<String> {
    vec![
        indexed_candidates().to_owned(),
        indexed_next_action().to_owned(),
    ]
}
