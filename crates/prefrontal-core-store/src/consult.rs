use prefrontal_core::consult::assessment::{BuiltPartitionAssessment, PartitionAssessmentV1};
use prefrontal_core::consult::evidence::{
    evidence_record_to_unit, evidence_source_fingerprint, payload_digest,
};
use prefrontal_core::consult::plan_view::ConsultPlanView;
use prefrontal_core::consult::splitter::PartitionPlanningDecision;
use prefrontal_core::consult::store::{
    ConsultStore, ConsultStoreError, ConsultStoreResult, SpecValidationStore,
};
use prefrontal_core::consult::transitions::{
    consult_transition, llm_attempt_transition, AttemptTransition, AttemptTrigger,
    ConsultTransition, LifecyclePhase,
};
use prefrontal_core::consult::types::*;
use prefrontal_core::consult::{fold_ordered_candidates, BudgetFoldOutcome};
use prefrontal_core::evidence::render::render_member_view_parts;
use prefrontal_core::evidence::types::EvidenceUnit;
use prefrontal_core::{directory_key, MODULE_ID as PREFRONTAL_MODULE_ID};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};

use crate::consult_usage::materialize_terminal_usage;
use crate::{AlfonsoCoreStore, ProjectIdentitySnapshot};

mod attempt_reads;
mod attempt_writes;
pub mod catalog_hold;
mod chair_reselection;
mod draft_reads;
use draft_reads::find_consult_fire_conn;
mod evidence_reads;
mod evidence_staging;
pub(crate) mod head_session;
pub(crate) mod late_verdict_sql;
pub(crate) mod list;
pub(super) mod merge_reads;
use evidence_staging::{staged_row, unit_matches_existing};
mod package_budget;
use package_budget::package_budget_omission_json;
pub(crate) mod partial_member_verdict;
pub(crate) mod partition_display;
mod recovery_census;
mod runner_outage;
pub(crate) mod seat_recording;
mod successor;
mod synthesis;
/// Durable caller scope used to rehome consult notifications after a restart.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ConsultNotifyScope {
    pub directory: String,
    pub project_id: String,
}

const RETIRE_CONSULT_STAGING_SQL: &str =
    "UPDATE evidence_staging SET retired_at=?2 WHERE consult_id=?1 AND retired_at IS NULL";
const MAX_TERMINAL_CONSULT_PRUNE_ROOTS: usize = 128;

#[cfg(test)]
thread_local! {
    static AFTER_CONSULT_PRUNE_TX: std::cell::RefCell<Option<Box<dyn FnMut(&AlfonsoCoreStore)>>> = Default::default();
}

// Ordering is load-bearing: the edition rebuild (095) must run while
// spec_decision is still empty - its emptiness guard aborts otherwise - and the
// gate excision (096) inserts legacy decision rows that need the edition column
// the rebuild adds. Reversing these crash-loops any store carrying legacy gates.
const MAX_ATTEMPT_N: i64 = 3;

/// How many unreported terminal attempts one route-outcome reporter pass may claim.
/// Each row costs an outbound call to prefrontal-routing, so the page is bounded and
/// the remainder waits for the next pass rather than holding up recovery.
const UNREPORTED_ROUTE_OUTCOME_PAGE: usize = 200;

// With absent or stale statistics the state index wins over the much smaller
// reportable queue. Pin the queue index so empty recovery passes never decode
// historical registry_context_json values. Tests exercise this production statement.
pub(crate) const UNREPORTED_ROUTE_OUTCOMES_SQL: &str =
    "SELECT attempt_id, consult_id, state, error_json,
            CASE WHEN json_valid(registry_context_json)
                 THEN NULLIF(json_extract(registry_context_json,'$.decisionId'),'') END AS decision_id,
            CASE WHEN json_valid(registry_context_json)
                 THEN CASE WHEN json_type(registry_context_json,'$.routeKey')='text'
                           THEN NULLIF(json_extract(registry_context_json,'$.routeKey'),'') END END AS route_key,
            CASE WHEN json_valid(registry_context_json)
                 THEN CASE WHEN json_type(registry_context_json,'$.member.promptParams.variant')='text'
                           THEN NULLIF(json_extract(registry_context_json,'$.member.promptParams.variant'),'') END END AS seat_variant
     FROM llm_attempt INDEXED BY llm_attempt_route_outcome_idx
     WHERE state IN ('replied','failed','dead','canceled')
       AND route_outcome_reported_at IS NULL
       AND CASE WHEN json_valid(registry_context_json)
                THEN NULLIF(json_extract(registry_context_json,'$.decisionId'),'') END IS NOT NULL
     ORDER BY settled_at DESC, attempt_id DESC LIMIT ?1";

/// Notify status reported for a consult whose caller wake row the retention prune removed.
/// The row existed and settled before it was pruned; its absence is not a delivery failure.
pub const NOTIFY_STATUS_NO_LONGER_RETAINED: &str = "no_longer_retained";

/// A panel seat's subject names its member slot (`slot<N>:<route>`), the same
/// rule the module's fanout drive uses. Other fanout-phase attempts, such as the
/// spec ruling application pass, are not members and must not be labelled or
/// recovered as one.
pub(crate) fn is_panel_member_subject(subject_key: &str) -> bool {
    subject_key
        .strip_prefix("slot")
        .and_then(|rest| rest.split_once(':'))
        .is_some_and(|(slot, _)| !slot.is_empty() && slot.bytes().all(|b| b.is_ascii_digit()))
}

fn err(value: impl std::error::Error + 'static) -> ConsultStoreError {
    let message = value.to_string();
    if let Some(message) = ConsultStoreError::take_transport_invariant_marker(&message) {
        ConsultStoreError::invariant(message)
    } else {
        ConsultStoreError(message)
    }
}

fn invariant(message: impl std::fmt::Display) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(ConsultStoreError::invariant_for_transport(
        message.to_string(),
    )))
}

fn parse_lifecycle_phase(value: String) -> rusqlite::Result<LifecyclePhase> {
    LifecyclePhase::parse(&value)
        .ok_or_else(|| invariant(format!("invalid consult lifecycle phase {value}")))
}

fn parse_attempt_phase(value: String) -> rusqlite::Result<ConsultPhase> {
    ConsultPhase::parse(&value)
        .ok_or_else(|| invariant(format!("invalid llm attempt phase {value}")))
}

fn attempt_kind_matches(
    conn: &Connection,
    attempt: &LlmAttemptRecord,
    kind: ConsultKind,
) -> rusqlite::Result<bool> {
    let matches: i64 = conn.query_row(
        "SELECT COUNT(*) FROM consult WHERE consult_id=?1 AND consult_kind=?2",
        params![attempt.consult_id, kind.token()],
        |row| row.get(0),
    )?;
    Ok(matches == 1)
}

fn attempt_phase_matches(
    consult: &ConsultRecord,
    phase: ConsultPhase,
    round: i64,
    phase_epoch: i64,
) -> bool {
    consult.phase.token() == phase.token()
        && consult.round == round
        && consult.phase_epoch == phase_epoch
}

fn parse_attempt_state(value: String) -> rusqlite::Result<LlmAttemptState> {
    LlmAttemptState::parse(&value)
        .ok_or_else(|| invariant(format!("invalid llm attempt state {value}")))
}

fn row_to_consult(row: &Row<'_>) -> rusqlite::Result<ConsultRecord> {
    #[cfg(test)]
    read_cache::CONSULT_DECODES.with(|n| n.set(n.get() + 1));
    Ok(ConsultRecord {
        consult_id: row.get("consult_id")?,
        kind: ConsultKind::parse(&row.get::<_, String>("consult_kind")?)
            .ok_or_else(|| invariant("invalid consult kind"))?,
        role: ConsultRole::parse(&row.get::<_, String>("consult_role")?)
            .ok_or_else(|| invariant("invalid consult role"))?,
        parent_consult_id: row.get("parent_consult_id")?,
        partition_id: row.get("partition_id")?,
        partition_generation: row.get("partition_generation")?,
        caller_kind: row.get("caller_kind")?,
        caller_session: row.get("caller_session")?,
        caller_directory: row.get("caller_directory")?,
        prompt_json: row.get("prompt_json")?,
        panel_context: row.get("panel_context")?,
        resolved_scope_json: row.get("resolved_scope_json")?,
        roster_json: row.get("roster_json")?,
        selection_mode: row.get("selection_mode")?,
        effective_config_json: row.get("effective_config_json")?,
        available_models_json: row.get("available_models_json")?,
        exclude_route_keys_json: row.get("exclude_route_keys_json")?,
        subscription_keys_json: row.get("subscription_keys_json")?,
        caller_provider_id: row.get("caller_provider_id")?,
        caller_harness: row.get("caller_harness")?,
        phase: parse_lifecycle_phase(row.get("phase")?)?,
        phase_epoch: row.get("phase_epoch")?,
        round: row.get("round")?,
        gather_done_at: row.get("gather_done_at")?,
        gatherer_failed: row.get::<_, i64>("gatherer_failed")? != 0,
        evidence_head_sha: row.get("evidence_head_sha")?,
        evidence_ref: row.get("evidence_ref")?,
        evidence_includes_json: row.get("evidence_includes_json")?,
        evidence_mixed_snapshot: row.get("evidence_mixed_snapshot")?,
        fanout_started_at: row.get("fanout_started_at")?,
        next_unit_seq: row.get("next_unit_seq")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
        terminal_reason: row.get("terminal_reason")?,
    })
}

fn row_to_attempt(row: &Row<'_>) -> rusqlite::Result<LlmAttemptRecord> {
    Ok(LlmAttemptRecord {
        attempt_id: row.get("attempt_id")?,
        consult_id: row.get("consult_id")?,
        phase: parse_attempt_phase(row.get("phase")?)?,
        round: row.get("round")?,
        subject_key: row.get("subject_key")?,
        attempt_n: row.get("attempt_n")?,
        phase_epoch: row.get("phase_epoch")?,
        input_evidence_watermark: row.get("input_evidence_watermark")?,
        // Payload aging stores NULL after its digest remains as the durable attribution proof.
        send_payload_json: row
            .get::<_, Option<String>>("send_payload_json")?
            .unwrap_or_default(),
        payload_digest: row.get("payload_digest")?,
        registry_context_json: row.get("registry_context_json")?,
        usage_json: row.get("usage_json")?,
        session_id: row.get("session_id")?,
        send_id: row.get("send_id")?,
        state: parse_attempt_state(row.get("state")?)?,
        next_action_at: row.get("next_action_at")?,
        probe_attempts: row.get("probe_attempts")?,
        cancel_requested_at: row.get("cancel_requested_at")?,
        cancel_grace_at: row.get("cancel_grace_at")?,
        result_ref: row.get("result_ref")?,
        rejected_text: row.get("rejected_text")?,
        error_json: row.get("error_json")?,
        late_recovery_status: row.get("late_recovery_status")?,
        created_at: row.get("created_at")?,
        sent_at: row.get("sent_at")?,
        settled_at: row.get("settled_at")?,
    })
}

fn row_to_attempt_lean(row: &Row<'_>) -> rusqlite::Result<LlmAttemptRecord> {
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

const FIRE_READY_PREDICATE: &str = "fire_state='ready' AND (
    phase IN ('done','failed','superseded','dispatch')
    OR NOT EXISTS(SELECT 1 FROM spec_draft_snapshot WHERE consult_id=consult.consult_id)
    OR (SELECT count(*) FROM campaign_role_pin WHERE campaign_id=consult.consult_id
        AND role_id IN ('spec.gather','spec.member','spec.aggregator'))=3)";

const SELECT_CONSULT: &str = "SELECT consult_id, consult_kind, consult_role, parent_consult_id, partition_id, partition_generation, caller_kind, caller_session, caller_directory, \
 prompt_json, panel_context, resolved_scope_json, roster_json, selection_mode, effective_config_json, available_models_json, \
  exclude_route_keys_json, subscription_keys_json, caller_provider_id, caller_harness, phase, phase_epoch, round, gather_done_at, gatherer_failed, \
  evidence_head_sha, evidence_ref, evidence_includes_json, evidence_mixed_snapshot, fanout_started_at, next_unit_seq, created_at, updated_at, terminal_reason FROM consult";
const SELECT_ATTEMPT: &str =
    "SELECT attempt_id, consult_id, phase, round, subject_key, attempt_n, \
  phase_epoch, input_evidence_watermark, \
  (SELECT b.send_payload_json FROM llm_attempt_body b WHERE b.attempt_id=llm_attempt.attempt_id) AS send_payload_json, \
  payload_digest, registry_context_json, usage_json, \
   session_id, send_id, state, next_action_at, probe_attempts, cancel_requested_at, \
    cancel_grace_at, result_ref, rejected_text, error_json, late_recovery_status, created_at, sent_at, settled_at FROM llm_attempt";

// Sort only identities. Frozen send bodies can be megabytes each and would
// otherwise be copied into SQLite's temporary sorter on every recovery pass.
const RECOVERY_ATTEMPT_IDS_SQL: &str = "SELECT attempt_id FROM llm_attempt
    WHERE consult_id IN (SELECT value FROM json_each(?1))
    AND state IN ('prepared','sent','canceling') AND next_action_at<=?2
    ORDER BY consult_id,next_action_at,created_at,attempt_id";

/// The exact projection used by transcript-route session lookups. Keeping the
/// index pin in this shared constant lets the query-plan regression exercise the
/// statement that production executes, rather than a test-only approximation.
///
/// One session can hold several attempts: a seat round that continues its
/// answered session, and a same-model reseat after a pre-start refusal, both
/// prepare a new attempt on the earlier attempt's session id. The lookup returns
/// the session's current attempt: the newest one still prepared, sent or
/// canceling, or the newest settled one when none is open. A session holds only
/// a few rows, so the sort after the index search stays small.
pub const GET_LLM_ATTEMPT_BY_SESSION_SQL: &str =
    "SELECT attempt_id, consult_id, phase, round, subject_key, attempt_n, \
  phase_epoch, input_evidence_watermark, payload_digest, registry_context_json, usage_json, \
   session_id, send_id, state, next_action_at, probe_attempts, cancel_requested_at, \
    cancel_grace_at, result_ref, rejected_text, error_json, late_recovery_status, created_at, sent_at, settled_at FROM llm_attempt INDEXED BY idx_llm_attempt_session WHERE session_id=?1 \
    ORDER BY CASE WHEN state IN ('prepared','sent','canceling') THEN 0 ELSE 1 END, \
    created_at DESC, round DESC, attempt_n DESC, replacement_n DESC, rowid DESC LIMIT 1";
// Snapshot readers carry every attempt field except the potentially multi-megabyte
// frozen send body. The lean mapper fills that field with an empty string after the
// query, preserving the existing record shape without materializing payload bytes.
pub(crate) const SELECT_ATTEMPT_LEAN: &str =
    "SELECT attempt_id, consult_id, phase, round, subject_key, attempt_n, \
  phase_epoch, input_evidence_watermark, payload_digest, registry_context_json, usage_json, \
   session_id, send_id, state, next_action_at, probe_attempts, cancel_requested_at, \
    cancel_grace_at, result_ref, rejected_text, error_json, late_recovery_status, created_at, sent_at, settled_at FROM llm_attempt";

pub(crate) fn overdue_canceling_attempts_sql() -> String {
    format!("{SELECT_ATTEMPT} WHERE state='canceling' AND (
               (sent_at IS NULL AND cancel_requested_at IS NOT NULL AND cancel_requested_at <= ?2)
               OR (sent_at IS NOT NULL AND cancel_grace_at IS NOT NULL AND cancel_grace_at <= ?1)
             )
              AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=llm_attempt.consult_id AND p.resumed_at IS NULL)
              ORDER BY COALESCE(cancel_grace_at,cancel_requested_at),created_at,attempt_id")
}
pub(crate) const PARENT_TERMINAL_CANCEL_SUFFIX: &str = "INDEXED BY llm_attempt_parent_cancel_idx
    WHERE cancel_grace_at IS NULL AND settled_at>=?1
      AND ((state='canceled' AND sent_at IS NOT NULL
            AND json_extract(error_json,'$.code') IN ('parent_terminal','parent_parked'))
        OR (state='superseded' AND json_extract(error_json,'$.phase_advanced')=1))
    ORDER BY settled_at, attempt_id LIMIT ?2";

pub(crate) const SELECT_SNAPSHOT_ATTEMPTS: &str = "SELECT
    a.attempt_id,a.consult_id,a.phase,a.round,a.subject_key,a.attempt_n,
    a.phase_epoch,a.input_evidence_watermark,a.payload_digest,a.registry_context_json,
    hot.usage_json,a.session_id,a.send_id,hot.state,hot.next_action_at,
    hot.probe_attempts,hot.cancel_requested_at,hot.cancel_grace_at,hot.result_ref,
    a.rejected_text,a.error_json,hot.late_recovery_status,a.created_at,hot.sent_at,hot.settled_at
    FROM llm_attempt a INDEXED BY llm_attempt_snapshot_static_idx
    CROSS JOIN llm_attempt hot INDEXED BY llm_attempt_snapshot_state_idx
      ON hot.attempt_id=a.attempt_id";

pub(crate) const SNAPSHOT_ATTEMPTS_SUFFIX: &str = "WHERE a.consult_id=?1
    ORDER BY a.created_at,a.attempt_n,a.rowid";

pub(crate) const DRIVE_SNAPSHOT_ATTEMPTS_SUFFIX: &str =
    "WHERE a.consult_id=?1 AND a.phase=?2 AND a.round=?3 AND a.phase_epoch=?4
    ORDER BY a.created_at,a.attempt_n,a.rowid";

pub(crate) const REFRESH_ATTEMPT_SQL: &str =
    "UPDATE llm_attempt SET next_action_at=?2,probe_attempts=0
    WHERE attempt_id=?1 AND state=?3 AND state IN ('prepared','sent')
      AND next_action_at=?4 AND probe_attempts=?5";

pub(crate) const REFRESH_ATTEMPT_CLOCK_SQL: &str =
    "SELECT state,next_action_at,probe_attempts FROM llm_attempt WHERE attempt_id=?1";
pub(crate) const REFRESH_ATTEMPT_CLOCK_COVERING_SQL: &str =
    "SELECT state,next_action_at,probe_attempts FROM llm_attempt
     INDEXED BY llm_attempt_snapshot_state_idx WHERE attempt_id=?1";

fn attempt_refresh_clock(
    conn: &Connection,
    sql: &str,
    attempt_id: &str,
) -> rusqlite::Result<Option<(String, i64, i64)>> {
    conn.prepare_cached(sql)?
        .query_row([attempt_id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()
}

fn refresh_attempt_after_preflight(
    conn: &Connection,
    attempt_id: &str,
    next_action_at: i64,
    (state, previous_next, previous_probes): &(String, i64, i64),
) -> rusqlite::Result<bool> {
    Ok(conn.prepare_cached(REFRESH_ATTEMPT_SQL)?.execute(params![
        attempt_id,
        next_action_at,
        state,
        previous_next,
        previous_probes
    ])? == 1)
}

pub(crate) const SNAPSHOT_INDEXES_SQL: &str = include_str!("consult_snapshot_indexes.sql");

#[path = "consult_read_cache.rs"]
mod read_cache;
pub(crate) use read_cache::ConsultReadCache;
#[cfg(any(test, feature = "test-support"))]
pub(crate) use read_cache::CAMPAIGN_DECODES;

#[cfg(test)]
#[path = "consult_snapshot_index_tests.rs"]
mod snapshot_index_tests;

#[cfg(test)]
#[path = "consult_refresh_tests.rs"]
mod refresh_tests;

impl AlfonsoCoreStore {
    fn consult_snapshot_indexes_ready_conn(&self, conn: &Connection) -> rusqlite::Result<bool> {
        let mut ready = self
            .consult_snapshot_index_readiness
            .lock()
            .expect("consult snapshot index readiness poisoned");
        if let Some(ready) = *ready {
            return Ok(ready);
        }
        let present = conn.query_row(
            "SELECT count(*)=2 FROM sqlite_schema WHERE type='index'
             AND name IN ('llm_attempt_snapshot_static_idx','llm_attempt_snapshot_state_idx')",
            [],
            |row| row.get(0),
        )?;
        *ready = Some(present);
        Ok(present)
    }

    pub fn consult_snapshot_indexes_ready(&self) -> Result<bool, crate::CoreStoreError> {
        if let Some(ready) = *self
            .consult_snapshot_index_readiness
            .lock()
            .expect("consult snapshot index readiness poisoned")
        {
            return Ok(ready);
        }
        self.with_read(|conn| self.consult_snapshot_indexes_ready_conn(conn))
    }

    /// Prepare on a background blocking worker, just like archive index preparation.
    /// Publish readiness only after both indexes commit; failed builds are retried.
    pub fn prepare_consult_snapshot_indexes(
        &self,
    ) -> Result<std::time::Duration, crate::CoreStoreError> {
        if self.consult_snapshot_indexes_ready()? {
            return Ok(std::time::Duration::ZERO);
        }
        let elapsed = self.with_conn(|conn| {
            tracing::info!("preparing consult snapshot indexes after startup; the store writer is held until the build commits");
            let started = std::time::Instant::now();
            let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            tx.execute_batch(SNAPSHOT_INDEXES_SQL)?;
            tx.commit()?;
            Ok(started.elapsed())
        })?;
        *self
            .consult_snapshot_index_readiness
            .lock()
            .expect("consult snapshot index readiness poisoned") = Some(true);
        tracing::info!(
            duration_seconds = elapsed.as_secs_f64(),
            "consult snapshot indexes prepared; the store writer was held while they were built"
        );
        Ok(elapsed)
    }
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

fn consult_snapshot_conn(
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

fn get_consult_conn(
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

pub(crate) use attempt_reads::get_attempt_conn;

fn get_attempt_by_session_conn(
    conn: &Connection,
    session_id: &str,
) -> rusqlite::Result<Option<LlmAttemptRecord>> {
    conn.prepare_cached(GET_LLM_ATTEMPT_BY_SESSION_SQL)?
        .query_row([session_id], row_to_attempt_lean)
        .optional()
}

pub(crate) fn finish_consult_pauses_and_asks_tx(
    tx: &rusqlite::Transaction<'_>,
    consult_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    crate::consult_pause::close_terminal_consult_pauses_tx(tx, consult_id, now)?;
    crate::ask::resolve_finished_campaign_asks_tx(tx, consult_id, now)?;
    Ok(())
}

/// Settle every `canceling` attempt of a consult INSIDE the transaction that terminalizes
/// it (state -> `canceled`, terminal reason `parent_terminal`). A terminal consult can never
/// harvest the attempt's output, so the grace-probe lane has nothing left to prove; without
/// this fence such rows would sit canceling forever while their probe_attempts
/// kept growing. Returns the settled attempt ids so the caller logs them after commit.
pub(crate) fn settle_canceling_attempts_parent_terminal_tx(
    tx: &rusqlite::Transaction<'_>,
    consult_id: &str,
    now: i64,
) -> rusqlite::Result<Vec<String>> {
    // Validate the edge against the canonical fold so this SQL call site cannot invent an
    // extra transition on its own.
    if !matches!(
        llm_attempt_transition(LlmAttemptState::Canceling, AttemptTrigger::ParentTerminal),
        AttemptTransition::Advance(LlmAttemptState::Canceled)
    ) {
        return Err(invariant(
            "parent-terminal settle lost its canonical attempt edge",
        ));
    }
    let mut stmt = tx.prepare(
        "SELECT attempt_id FROM llm_attempt WHERE consult_id=?1 AND state='canceling'
         ORDER BY created_at, attempt_id",
    )?;
    let attempt_ids: Vec<String> = stmt
        .query_map(params![consult_id], |row| row.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(stmt);
    if attempt_ids.is_empty() {
        return Ok(attempt_ids);
    }
    let error_json = serde_json::json!({"code": "parent_terminal"}).to_string();
    for attempt_id in &attempt_ids {
        tx.execute(
            "UPDATE llm_attempt SET state='canceled',error_json=COALESCE(error_json,?3),
              settled_at=?2,next_action_at=?2
              WHERE attempt_id=?1 AND state='canceling'",
            params![attempt_id, now, error_json],
        )?;
        tx.execute(
            "UPDATE evidence_staging SET retired_at=?2 WHERE attempt_id=?1 AND retired_at IS NULL",
            params![attempt_id, now],
        )?;
    }
    Ok(attempt_ids)
}

/// Parking retires the current generation, even though the consult may later
/// resume. No late output from these attempts belongs to that future generation.
/// The canceled rows retain custody of provider cancellation in the same sweep
/// used for terminal parents, so a crash cannot leave a sent run forgotten.
pub(crate) fn settle_spec_parked_attempts_tx(
    tx: &rusqlite::Transaction<'_>,
    consult_id: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    if !matches!(
        llm_attempt_transition(LlmAttemptState::Canceling, AttemptTrigger::ParentParked),
        AttemptTransition::Advance(LlmAttemptState::Canceled)
    ) {
        return Err(invariant(
            "parent-parked settle lost its canonical attempt edge",
        ));
    }
    tx.execute(
        "UPDATE evidence_staging SET retired_at=?2 WHERE retired_at IS NULL AND attempt_id IN
         (SELECT attempt_id FROM llm_attempt WHERE consult_id=?1 AND state IN ('prepared','sent','canceling'))",
        params![consult_id, now],
    )?;
    tx.execute(
        "UPDATE llm_attempt SET state='canceling',cancel_requested_at=COALESCE(cancel_requested_at,?2)
         WHERE consult_id=?1 AND state IN ('prepared','sent')",
        params![consult_id, now],
    )?;
    tx.execute(
        "UPDATE llm_attempt SET state='canceled',settled_at=?2,next_action_at=?2,
         cancel_grace_at=NULL,error_json=?3
         WHERE consult_id=?1 AND state='canceling'",
        params![
            consult_id,
            now,
            serde_json::json!({"code": "parent_parked"}).to_string()
        ],
    )
}

#[derive(Debug)]
struct RawClassifyOutcome {
    plan_json: Option<String>,
    applied_default: bool,
}

fn raw_classify_outcome_conn(
    conn: &Connection,
    consult_id: &str,
) -> rusqlite::Result<Option<RawClassifyOutcome>> {
    conn.query_row(
        "SELECT plan_json,applied_default FROM classify_attempt WHERE consult_id=?1",
        params![consult_id],
        |row| {
            Ok(RawClassifyOutcome {
                plan_json: row.get(0)?,
                applied_default: row.get::<_, i64>(1)? != 0,
            })
        },
    )
    .optional()
}

pub(crate) fn consult_plan_view_conn(
    conn: &Connection,
    consult: &ConsultRecord,
) -> rusqlite::Result<Option<ConsultPlanView>> {
    list::consult_plan_view_for(conn, &consult.consult_id, consult.role)
}

fn planning_decision_conn(
    conn: &Connection,
    consult_id: &str,
) -> rusqlite::Result<Option<PartitionPlanningDecisionRecord>> {
    conn.query_row(
        "SELECT outcome_json,outcome_digest,created_at FROM partition_planning_decision WHERE consult_id=?1",
        params![consult_id],
        |row| {
            let raw: String = row.get(0)?;
            Ok(PartitionPlanningDecisionRecord {
                consult_id: consult_id.to_string(),
                decision: serde_json::from_str(&raw).map_err(invariant)?,
                digest: row.get(1)?,
                created_at: row.get(2)?,
            })
        },
    )
    .optional()
}

fn partition_child_conn(
    conn: &Connection,
    child_consult_id: &str,
) -> rusqlite::Result<Option<PartitionChildRecord>> {
    let Some(consult) = get_consult_conn(conn, child_consult_id)? else {
        return Ok(None);
    };
    conn.query_row(
        "SELECT p.active,p.fence_json,p.fence_digest,p.estimated_input_tokens,
                e.envelope_json,e.envelope_digest
         FROM consult_partition p
         JOIN seeded_plan_envelope e
           ON e.parent_consult_id=p.parent_consult_id
          AND e.partition_id=p.partition_id AND e.generation=p.generation
         WHERE p.child_consult_id=?1 AND e.child_consult_id=?1",
        params![child_consult_id],
        |row| {
            let envelope_json: String = row.get(4)?;
            let tokens: i64 = row.get(3)?;
            Ok(PartitionChildRecord {
                consult: consult.clone(),
                active: row.get::<_, i64>(0)? != 0,
                fence_json: row.get(1)?,
                fence_digest: row.get(2)?,
                estimated_input_tokens: u64::try_from(tokens)
                    .map_err(|_| invariant("negative partition token estimate"))?,
                envelope: serde_json::from_str(&envelope_json).map_err(invariant)?,
                envelope_digest: row.get(5)?,
            })
        },
    )
    .optional()
}

fn partition_assessment_conn(
    conn: &Connection,
    child_consult_id: &str,
) -> rusqlite::Result<Option<PartitionAssessmentRecord>> {
    conn.query_row(
        "SELECT parent_consult_id,partition_id,generation,assessment_json,
                assessment_digest,created_at
         FROM partition_assessment WHERE child_consult_id=?1",
        params![child_consult_id],
        |row| {
            let assessment_json: String = row.get(3)?;
            Ok(PartitionAssessmentRecord {
                child_consult_id: child_consult_id.to_string(),
                parent_consult_id: row.get(0)?,
                partition_id: row.get(1)?,
                generation: row.get(2)?,
                assessment: serde_json::from_str::<PartitionAssessmentV1>(&assessment_json)
                    .map_err(invariant)?,
                digest: row.get(4)?,
                created_at: row.get(5)?,
            })
        },
    )
    .optional()
}

fn attempt_fence(conn: &Connection, attempt: &LlmAttemptRecord) -> rusqlite::Result<bool> {
    let Some(consult) = get_consult_conn(conn, &attempt.consult_id)? else {
        return Ok(false);
    };
    if !attempt_phase_matches(&consult, attempt.phase, attempt.round, attempt.phase_epoch)
        || consult.phase.is_terminal()
    {
        return Ok(false);
    }
    // The pending-execution guard is a VERDICT-merge invariant: those merge attempts
    // execute arbitration requests, and a send acknowledgement must lose once its
    // request row settled elsewhere (dedup protection). Spec merges carry a subject
    // key too ("spec-aggregator") but have NO request_execution rows, so demanding
    // one here lost every spec-aggregator send acknowledgement: the attempt never
    // reached 'sent', the sent-state status probe never ran for it, and the only
    // harvest left was the deadline's cancellation grace probe. Mirror
    // prepare_attempt_tx and require the pending row only where request rows exist.
    let execution_guard_exempt = consult.kind != ConsultKind::Verdict;
    let matches: i64 = conn.query_row(
        "SELECT COUNT(*) FROM consult c
         WHERE c.consult_id=?1 AND c.phase=?2 AND c.round=?3 AND c.phase_epoch=?4
           AND c.phase NOT IN ('done','failed','superseded')
           AND NOT EXISTS (
             SELECT 1 FROM llm_attempt newer
             WHERE newer.consult_id=?1 AND newer.phase=?2 AND newer.round=?3
               AND newer.subject_key=?5 AND newer.attempt_n>?6
           )
           AND (?2!='merge' OR ?5='' OR ?7 OR EXISTS (
             SELECT 1 FROM request_execution r
             WHERE r.consult_id=?1 AND r.round=?3 AND r.request_key=?5 AND r.state='pending'
           ))",
        params![
            attempt.consult_id,
            attempt.phase.token(),
            attempt.round,
            attempt.phase_epoch,
            attempt.subject_key,
            attempt.attempt_n,
            execution_guard_exempt
        ],
        |row| row.get(0),
    )?;
    Ok(matches == 1)
}

fn require_reply_transition(attempt: &LlmAttemptRecord) -> rusqlite::Result<()> {
    if matches!(
        llm_attempt_transition(attempt.state, AttemptTrigger::ReplyAccepted),
        AttemptTransition::Advance(LlmAttemptState::Replied)
    ) {
        Ok(())
    } else {
        Err(invariant(
            "result settlement attempted an illegal llm transition",
        ))
    }
}

/// The unit already committed under this consult, producer, and stored fingerprint.
fn existing_evidence_id(
    tx: &Transaction<'_>,
    consult_id: &str,
    producer_key: &str,
    fingerprint: &str,
) -> rusqlite::Result<Option<String>> {
    tx.query_row(
        "SELECT unit_id FROM consult_evidence
         WHERE consult_id=?1 AND producer_key=?2 AND source_fingerprint=?3",
        params![consult_id, producer_key, fingerprint],
        |row| row.get(0),
    )
    .optional()
}

fn evidence_publication_fingerprint(source_fingerprint: &str, draft_json: &str) -> String {
    // A source can produce several distinct drafts. Hash the bytes before permanent
    // unit IDs are assigned and references rewritten, so exact replays find their row.
    format!(
        "{source_fingerprint}:{:x}",
        Sha256::digest(draft_json.as_bytes())
    )
}

fn strict_mismatch(label: &str, key: &str) {
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] WARN: strict first-write mismatch for {label} key={key}; preserving original"
    );
}

fn prepare_attempt_tx(
    tx: &Transaction<'_>,
    input: &PrepareLlmAttemptInput,
    replacement_n: i64,
    now: i64,
) -> rusqlite::Result<WriteOnceOutcome<LlmAttemptRecord>> {
    if replacement_n < 0 {
        return Err(invariant("replacement_n must be non-negative"));
    }
    if input.attempt_n < 1 || input.attempt_n > MAX_ATTEMPT_N {
        return Err(invariant("attempt_n exceeds the uniform cap"));
    }
    let consult = get_consult_conn(tx, &input.consult_id)?
        .ok_or_else(|| invariant("consult does not exist"))?;
    if tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM consult_pause WHERE consult_id=?1 AND resumed_at IS NULL)",
        [&input.consult_id],
        |row| row.get::<_, bool>(0),
    )? {
        return Err(invariant(
            "The consult is paused, so it can't start a new seat until it resumes.",
        ));
    }
    if !attempt_phase_matches(&consult, input.phase, input.round, consult.phase_epoch)
        || consult.phase.is_terminal()
    {
        return Err(invariant(
            "attempt prepare does not match live consult phase",
        ));
    }
    partial_member_verdict::guard_replacing_subject(tx, input, consult.phase_epoch)?;
    let calculated_digest = payload_digest(&input.send_payload_json).map_err(invariant)?;
    if calculated_digest != input.payload_digest {
        return Err(invariant("frozen payload digest does not match its bytes"));
    }
    // The pending request_execution lookup is a VERDICT-merge invariant: those merge
    // attempts execute arbitration requests and must fail loudly when the request row
    // is gone (dedup protection). Spec merges carry a subject key too ("spec-aggregator")
    // but have no request_execution rows; routing them through the strict lookup made
    // every spec aggregator prepare die "Query returned no rows" (the knowhow consult,
    // 20 strikes to terminal).
    let captured_watermark = if input.phase == ConsultPhase::Merge
        && !input.subject_key.is_empty()
        && consult.kind == ConsultKind::Verdict
    {
        tx.query_row(
            "SELECT input_evidence_watermark FROM request_execution
             WHERE consult_id=?1 AND round=?2 AND request_key=?3 AND state='pending'",
            params![input.consult_id, input.round, input.subject_key],
            |row| row.get(0),
        )?
    } else if input.phase == ConsultPhase::Gather {
        0
    } else {
        input.input_evidence_watermark
    };
    let inserted = tx.execute(
        "INSERT OR IGNORE INTO llm_attempt
         (attempt_id, consult_id, consult_kind, phase, round, subject_key, attempt_n, phase_epoch,
           input_evidence_watermark, payload_digest, registry_context_json,
           session_id, send_id, state, next_action_at, created_at, model_key,
           replacement_n)
           VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?11,?12,?13,?14,'prepared',?15,?16,
                    COALESCE(
                        CASE WHEN json_valid(?12) THEN NULLIF(json_extract(?12,'$.route_key'),'') END,
                        CASE WHEN json_valid(?12) THEN NULLIF(json_extract(?12,'$.routeKey'),'') END,
                        CASE WHEN json_valid(?10) THEN NULLIF(json_extract(?10,'$.model'),'') END
                    ),?17)",
        params![
            input.attempt_id,
            input.consult_id,
            consult.kind.token(),
            input.phase.token(),
            input.round,
            input.subject_key,
            input.attempt_n,
            consult.phase_epoch,
            captured_watermark,
            input.send_payload_json,
            input.payload_digest,
            input.registry_context_json,
            input.session_id,
            input.send_id,
            input.next_action_at,
            now,
            replacement_n
        ],
    )?;
    if inserted == 1 {
        chair_reselection::insert_attempt_body(tx, input)?;
    }
    let stored = get_attempt_conn(tx, &input.attempt_id)?
        .ok_or_else(|| invariant("attempt identity collided with a different row"))?;
    let stored_replacement_n: i64 = tx.query_row(
        "SELECT replacement_n FROM llm_attempt WHERE attempt_id=?1",
        params![input.attempt_id],
        |row| row.get(0),
    )?;
    let identical = stored_replacement_n == replacement_n
        && stored.consult_id == input.consult_id
        && stored.phase == input.phase
        && stored.round == input.round
        && stored.subject_key == input.subject_key
        && stored.attempt_n == input.attempt_n
        && stored.phase_epoch == consult.phase_epoch
        && stored.input_evidence_watermark == captured_watermark
        && stored.send_payload_json == input.send_payload_json
        && stored.payload_digest == input.payload_digest
        && stored.registry_context_json == input.registry_context_json
        && stored.session_id == input.session_id
        && stored.send_id == input.send_id;
    if inserted == 1 && identical {
        if let Some(fact) = crate::attribution::attempt_launch_fact(tx, &input.attempt_id, now)? {
            crate::attribution::insert(tx, fact)?;
        }
        Ok(WriteOnceOutcome::Inserted(stored))
    } else if identical {
        Ok(WriteOnceOutcome::ExistingIdentical(stored))
    } else {
        strict_mismatch("llm_attempt", &input.attempt_id);
        Ok(WriteOnceOutcome::ExistingMismatch(stored))
    }
}

/// The routing decision id stamped on an attempt's frozen route metadata, if any.
/// Absent for a route that skipped selection (a roster or operator pin) and for
/// attempts that predate the stamp.
fn route_decision_id(registry_context_json: Option<&str>) -> Option<String> {
    registry_context_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|context| {
            context
                .get("decisionId")
                .and_then(Value::as_str)
                .filter(|decision_id| !decision_id.trim().is_empty())
                .map(str::to_owned)
        })
}

/// Carry a predecessor's route-outcome receipt onto a replacement that reuses the
/// SAME routing decision.
///
/// A replacement that did not reselect (a cancel-grace replay, a successor built on
/// the frozen route) inherits the predecessor's route metadata, decision id
/// included. Without this the replacement would look unreported and settle a
/// decision its predecessor already settled. A replacement carrying a DIFFERENT
/// decision id (a reroute selected a new route) inherits nothing, so its own
/// decision still gets reported.
fn inherit_route_outcome_report_tx(
    tx: &Transaction<'_>,
    predecessor_id: &str,
    successor: &PrepareLlmAttemptInput,
) -> rusqlite::Result<()> {
    let Some(successor_decision) = route_decision_id(successor.registry_context_json.as_deref())
    else {
        return Ok(());
    };
    let (predecessor_context, reported_at): (Option<String>, Option<i64>) = tx.query_row(
        "SELECT registry_context_json, route_outcome_reported_at
           FROM llm_attempt WHERE attempt_id=?1",
        params![predecessor_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let Some(reported_at) = reported_at else {
        return Ok(());
    };
    if route_decision_id(predecessor_context.as_deref()).as_deref()
        != Some(successor_decision.as_str())
    {
        return Ok(());
    }
    tx.execute(
        "UPDATE llm_attempt SET route_outcome_reported_at=?2
          WHERE attempt_id=?1 AND route_outcome_reported_at IS NULL",
        params![successor.attempt_id, reported_at],
    )?;
    Ok(())
}

fn apply_phase_fallback(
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
            // Only a panel seat has a verdict to stand in for. The spec ruling
            // application pass also runs in fanout; a dead-member row for it would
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

fn write_once_unit_ids(value: Option<String>) -> Vec<String> {
    value
        .and_then(|v| serde_json::from_str::<Vec<String>>(&v).ok())
        .unwrap_or_default()
}

fn evidence_row(row: &Row<'_>) -> rusqlite::Result<EvidenceRecord> {
    Ok(EvidenceRecord {
        consult_id: row.get("consult_id")?,
        unit_id: row.get("unit_id")?,
        unit_seq: row.get("unit_seq")?,
        kind: row.get("kind")?,
        unit_json: row.get("unit_json")?,
        superseded_by: row.get("superseded_by")?,
        producer_key: row.get("producer_key")?,
        source_fingerprint: row.get("source_fingerprint")?,
        created_at: row.get("created_at")?,
    })
}

#[derive(Clone)]
struct PromotionDraft {
    local_id: String,
    kind: String,
    json: Value,
    fingerprint: String,
    existing_id: Option<String>,
    allocated_id: Option<String>,
    allocated_seq: Option<i64>,
}

struct FinalizedPromotion {
    unit_id: String,
    unit_seq: i64,
    kind: String,
    json: Value,
    fingerprint: String,
    supersedes: Vec<String>,
}

fn json_string_list(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn retain_accepted_references(value: &mut Value, accepted_ids: &HashSet<String>) {
    let Some(object) = value.as_object_mut() else {
        return;
    };
    for key in ["supersedes", "keptIds", "kept_ids"] {
        let Some(references) = object.get_mut(key).and_then(Value::as_array_mut) else {
            continue;
        };
        references.retain(|reference| {
            reference
                .as_str()
                .is_some_and(|id| accepted_ids.contains(id))
        });
    }
}

fn rewrite_reference(
    reference: &str,
    local_map: &HashMap<String, String>,
    consult_units: &HashMap<String, EvidenceRecord>,
    watermark: i64,
) -> Option<String> {
    if let Some(target) = reference.strip_prefix("consult:") {
        let unit = consult_units.get(target)?;
        if unit.superseded_by.is_none() && unit.unit_seq <= watermark {
            Some(target.to_string())
        } else {
            None
        }
    } else {
        local_map.get(reference).cloned()
    }
}

fn member_view_token_count(units: &[EvidenceUnit], previous_watermark: usize) -> usize {
    let rendered = render_member_view_parts(units, previous_watermark);
    (rendered.package.len() + rendered.correction_digest.len()).div_ceil(4)
}

fn attempt_package_budget(attempt: &LlmAttemptRecord) -> Option<usize> {
    attempt
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|context| {
            context
                .get("packageBudgetTokens")
                .or_else(|| context.get("maxPackageTokens"))
                .and_then(Value::as_u64)
                .and_then(|value| usize::try_from(value).ok())
        })
}

/// The consult's package ceiling, derived from every seat recorded on its panel
/// rows (the same computation the module uses when it seats the panel). `None`
/// when no panel has been selected, which leaves the package unbounded here.
fn seated_package_budget(
    tx: &Transaction<'_>,
    consult_id: &str,
) -> rusqlite::Result<Option<usize>> {
    let mut statement = tx.prepare("SELECT panel_json FROM panel_round WHERE consult_id=?1")?;
    let rows = statement
        .query_map(params![consult_id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(
        prefrontal_core::consult::panel_rows_package_ceiling(rows.iter().map(String::as_str))
            .map(|ceiling| ceiling.tokens),
    )
}

/// Source tool label stored on evidence emitted by the gatherer.
pub(crate) const GATHERER_SOURCE_TOOL: &str = "gather.context";

pub(crate) fn promote_tx(
    tx: &Transaction<'_>,
    attempt: &LlmAttemptRecord,
    producer_key: &str,
    now: i64,
) -> rusqlite::Result<PromotionOutcome> {
    let existing_request: Option<(String, Option<String>)> =
        if attempt.phase == ConsultPhase::Merge && !attempt.subject_key.is_empty() {
            tx.query_row(
                "SELECT state,unit_ids_json FROM request_execution
             WHERE consult_id=?1 AND round=?2 AND request_key=?3",
                params![attempt.consult_id, attempt.round, attempt.subject_key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?
        } else {
            None
        };
    if let Some((state, ids)) = &existing_request {
        if state == "executed" {
            return Ok(PromotionOutcome::AlreadyPublished(write_once_unit_ids(
                ids.clone(),
            )));
        }
        if state != "pending" {
            return Ok(PromotionOutcome::Fenced);
        }
    }
    if attempt.phase == ConsultPhase::Gather && attempt.state == LlmAttemptState::Replied {
        return Ok(PromotionOutcome::AlreadyPublished(write_once_unit_ids(
            attempt.result_ref.clone(),
        )));
    }
    if !matches!(
        attempt.state,
        LlmAttemptState::Sent | LlmAttemptState::Canceling
    ) || !attempt_fence(tx, attempt)?
    {
        return Ok(PromotionOutcome::Fenced);
    }
    if evidence_staging::has_ambiguous_tool_calls(tx, &attempt.attempt_id)? {
        return Ok(PromotionOutcome::AmbiguousToolCalls);
    }
    if producer_key == "gather" {
        let started: Option<i64> = tx.query_row(
            "SELECT fanout_started_at FROM consult WHERE consult_id=?1",
            params![attempt.consult_id],
            |row| row.get(0),
        )?;
        if started.is_some() {
            return Ok(PromotionOutcome::Fenced);
        }
    }

    let mut stmt = tx.prepare(
        "SELECT attempt_id,staging_seq,consult_id,unit_json,tool_call_key,created_at
         FROM evidence_staging WHERE attempt_id=?1 AND retired_at IS NULL ORDER BY staging_seq",
    )?;
    let staged: Vec<_> = stmt
        .query_map(params![attempt.attempt_id], staged_row)?
        .collect::<Result<_, _>>()?;
    drop(stmt);

    let mut consult_stmt = tx.prepare(
        "SELECT consult_id,unit_id,unit_seq,kind,unit_json,superseded_by,producer_key,source_fingerprint,created_at
         FROM consult_evidence WHERE consult_id=?1",
    )?;
    let consult_units: HashMap<String, EvidenceRecord> = consult_stmt
        .query_map(params![attempt.consult_id], evidence_row)?
        .map(|result| result.map(|unit| (unit.unit_id.clone(), unit)))
        .collect::<Result<_, _>>()?;
    drop(consult_stmt);

    let mut drafts = Vec::new();
    let mut seen_fingerprints = HashSet::new();
    for row in staged {
        let value: Value = serde_json::from_str(&row.unit_json).map_err(invariant)?;
        let kind = value
            .get("kind")
            .and_then(Value::as_str)
            .ok_or_else(|| invariant("staged evidence has no kind"))?
            .to_string();
        if producer_key != "gather" && kind == "interpretation" {
            continue;
        }
        let source_fingerprint = evidence_source_fingerprint(&value).map_err(invariant)?;
        let fingerprint = evidence_publication_fingerprint(&source_fingerprint, &row.unit_json);
        if !seen_fingerprints.insert(fingerprint.clone()) {
            continue;
        }
        let existing_id =
            existing_evidence_id(tx, &attempt.consult_id, producer_key, &fingerprint)?;
        let local_id = value
            .get("id")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("ev-{}", row.staging_seq));
        drafts.push(PromotionDraft {
            local_id,
            kind,
            json: value,
            fingerprint,
            existing_id,
            allocated_id: None,
            allocated_seq: None,
        });
    }

    let first_seq: i64 = tx.query_row(
        "SELECT next_unit_seq FROM consult WHERE consult_id=?1",
        params![attempt.consult_id],
        |row| row.get(0),
    )?;
    let mut next_seq = first_seq;
    for draft in &mut drafts {
        if draft.existing_id.is_none() {
            draft.allocated_id = Some(format!("ev-{next_seq}"));
            draft.allocated_seq = Some(next_seq);
            next_seq += 1;
        }
    }
    let local_map: HashMap<_, _> = drafts
        .iter()
        .map(|draft| {
            (
                draft.local_id.clone(),
                draft
                    .existing_id
                    .clone()
                    .or_else(|| draft.allocated_id.clone())
                    .unwrap(),
            )
        })
        .collect();

    // Lower sequence numbers decide competing supersede edges deterministically.
    drafts.sort_by_key(|draft| draft.allocated_seq.unwrap_or(i64::MIN));
    let mut claimed_targets = HashSet::new();
    let mut published = drafts
        .iter()
        .filter_map(|draft| draft.existing_id.clone())
        .collect::<Vec<_>>();
    let mut finalized = Vec::new();
    for mut draft in drafts
        .into_iter()
        .filter(|draft| draft.existing_id.is_none())
    {
        let unit_id = draft.allocated_id.clone().unwrap();
        let mut accepted_supersedes = Vec::new();
        for reference in json_string_list(draft.json.get("supersedes")) {
            let Some(target) = rewrite_reference(
                &reference,
                &local_map,
                &consult_units,
                attempt.input_evidence_watermark,
            ) else {
                continue;
            };
            let target_live = consult_units
                .get(&target)
                .map(|unit| unit.superseded_by.is_none())
                .unwrap_or_else(|| local_map.values().any(|id| id == &target));
            if target != unit_id && target_live && claimed_targets.insert(target.clone()) {
                accepted_supersedes.push(target);
            }
        }
        let accepted_kept: Vec<_> = json_string_list(
            draft
                .json
                .get("keptIds")
                .or_else(|| draft.json.get("kept_ids")),
        )
        .into_iter()
        .filter_map(|reference| {
            rewrite_reference(
                &reference,
                &local_map,
                &consult_units,
                attempt.input_evidence_watermark,
            )
        })
        .collect();
        if let Some(object) = draft.json.as_object_mut() {
            object.insert("id".into(), Value::String(unit_id.clone()));
            if object.contains_key("supersedes") || !accepted_supersedes.is_empty() {
                object.insert("supersedes".into(), json!(accepted_supersedes));
            }
            if object.contains_key("keptIds") || object.contains_key("kept_ids") {
                object.remove("kept_ids");
                object.insert("keptIds".into(), json!(accepted_kept));
            }
        }
        finalized.push(FinalizedPromotion {
            unit_id,
            unit_seq: draft.allocated_seq.unwrap(),
            kind: draft.kind,
            json: draft.json,
            fingerprint: draft.fingerprint,
            supersedes: accepted_supersedes,
        });
    }

    let git_head = finalized
        .first()
        .and_then(|draft| {
            draft
                .json
                .get("gatheredAtGitHead")
                .or_else(|| draft.json.get("gathered_at_git_head"))
        })
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let mut dropped = 0usize;
    if let Some(max_tokens) = attempt_package_budget(attempt) {
        let mut committed = consult_units.values().cloned().collect::<Vec<_>>();
        committed.sort_by_key(|unit| unit.unit_seq);
        let committed_units = committed
            .iter()
            .map(evidence_record_to_unit)
            .collect::<Result<Vec<_>, _>>()
            .map_err(invariant)?;
        for draft in &finalized {
            serde_json::from_value::<EvidenceUnit>(draft.json.clone()).map_err(invariant)?;
        }
        match fold_ordered_candidates(finalized.len(), max_tokens, |accepted, omitted| {
            let accepted_ids = consult_units
                .keys()
                .cloned()
                .chain(
                    finalized[..accepted]
                        .iter()
                        .map(|draft| draft.unit_id.clone()),
                )
                .collect::<HashSet<_>>();
            let mut units = committed_units.clone();
            units.extend(finalized[..accepted].iter().map(|draft| {
                let mut value = draft.json.clone();
                retain_accepted_references(&mut value, &accepted_ids);
                serde_json::from_value::<EvidenceUnit>(value).expect("validated promotion draft")
            }));
            if omitted > 0 {
                units.push(
                    serde_json::from_value(package_budget_omission_json(
                        &format!("ev-{}", first_seq + accepted as i64),
                        omitted,
                        max_tokens,
                        &git_head,
                    ))
                    .expect("budget omission is valid evidence"),
                );
            }
            member_view_token_count(&units, attempt.input_evidence_watermark as usize)
        }) {
            BudgetFoldOutcome::Fits {
                accepted,
                dropped: omitted,
                ..
            } => {
                finalized.truncate(accepted);
                dropped = omitted;
            }
            BudgetFoldOutcome::Unmeetable => {
                let marker = json!({
                    "code": "package_budget_unmeetable",
                    "disposition": "valid_output_budget_rejected",
                })
                .to_string();
                tx.execute(
                    "UPDATE evidence_staging SET retired_at=?2 WHERE attempt_id=?1 AND retired_at IS NULL",
                    params![attempt.attempt_id, now],
                )?;
                if attempt.phase == ConsultPhase::Merge && !attempt.subject_key.is_empty() {
                    tx.execute(
                        "UPDATE request_execution SET state='failed',error_json=?4,settled_at=?5
                         WHERE consult_id=?1 AND round=?2 AND request_key=?3 AND state='pending'",
                        params![
                            attempt.consult_id,
                            attempt.round,
                            attempt.subject_key,
                            marker,
                            now
                        ],
                    )?;
                }
                tx.execute(
                    "UPDATE llm_attempt SET state='replied',result_ref=NULL,error_json=?2,
                     settled_at=?3,next_action_at=?3 WHERE attempt_id=?1 AND state IN ('sent','canceling')",
                    params![attempt.attempt_id, marker, now],
                )?;
                return Ok(PromotionOutcome::BudgetUnmeetable);
            }
        }
    }

    if dropped > 0 {
        let omission_id = format!("ev-{}", first_seq + finalized.len() as i64);
        let mut omission_json = package_budget_omission_json(
            &omission_id,
            dropped,
            attempt_package_budget(attempt).unwrap(),
            &git_head,
        );
        let source_fingerprint = evidence_source_fingerprint(&omission_json).map_err(invariant)?;
        // The allocated ID changes on retry even when the omission itself is identical.
        omission_json.as_object_mut().unwrap().remove("id");
        let fingerprint =
            evidence_publication_fingerprint(&source_fingerprint, &omission_json.to_string());
        match existing_evidence_id(tx, &attempt.consult_id, producer_key, &fingerprint)? {
            Some(existing_id) => published.push(existing_id),
            None if finalized
                .iter()
                .any(|draft| draft.fingerprint == fingerprint) => {}
            None => {
                omission_json["id"] = Value::String(omission_id.clone());
                finalized.push(FinalizedPromotion {
                    unit_id: omission_id,
                    unit_seq: first_seq + finalized.len() as i64,
                    kind: "omission".to_string(),
                    json: omission_json,
                    fingerprint,
                    supersedes: Vec::new(),
                });
            }
        }
    }
    next_seq = first_seq + finalized.len() as i64;
    let accepted_ids = finalized
        .iter()
        .map(|draft| draft.unit_id.clone())
        .chain(consult_units.keys().cloned())
        .collect::<HashSet<_>>();
    let mut pending_edges = Vec::new();
    for mut draft in finalized {
        draft
            .supersedes
            .retain(|target| accepted_ids.contains(target));
        if let Some(object) = draft.json.as_object_mut() {
            object.insert("supersedes".into(), json!(draft.supersedes));
        }
        retain_accepted_references(&mut draft.json, &accepted_ids);
        let unit_json = serde_json::to_string(&draft.json).map_err(invariant)?;
        tx.execute(
            "INSERT INTO consult_evidence
             (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                attempt.consult_id,
                draft.unit_id,
                draft.unit_seq,
                draft.kind,
                unit_json,
                producer_key,
                draft.fingerprint,
                now
            ],
        )?;
        pending_edges.extend(
            draft
                .supersedes
                .into_iter()
                .map(|target| (target, draft.unit_id.clone())),
        );
        published.push(draft.unit_id);
    }
    // Apply edges only after every accepted unit exists, which makes forward local
    // references as reliable as backward references in the same staged set.
    for (target, superseder) in pending_edges {
        tx.execute(
            "UPDATE consult_evidence SET superseded_by=?3
             WHERE consult_id=?1 AND unit_id=?2 AND superseded_by IS NULL",
            params![attempt.consult_id, target, superseder],
        )?;
    }
    tx.execute(
        "UPDATE consult SET next_unit_seq=?2, updated_at=?3 WHERE consult_id=?1",
        params![attempt.consult_id, next_seq, now],
    )?;
    if attempt.phase == ConsultPhase::Gather {
        tx.execute(
            "UPDATE consult SET gather_done_at=?2, updated_at=?2 WHERE consult_id=?1",
            params![attempt.consult_id, now],
        )?;
    } else if attempt.phase == ConsultPhase::Merge && !attempt.subject_key.is_empty() {
        tx.execute(
            "UPDATE request_execution SET state='executed',unit_ids_json=?4,settled_at=?5
             WHERE consult_id=?1 AND round=?2 AND request_key=?3 AND state='pending'",
            params![
                attempt.consult_id,
                attempt.round,
                attempt.subject_key,
                serde_json::to_string(&published).map_err(invariant)?,
                now
            ],
        )?;
    }
    tx.execute(
        "UPDATE evidence_staging SET retired_at=?2 WHERE attempt_id=?1 AND retired_at IS NULL",
        params![attempt.attempt_id, now],
    )?;
    match llm_attempt_transition(attempt.state, AttemptTrigger::ReplyAccepted) {
        AttemptTransition::Advance(LlmAttemptState::Replied) => {}
        _ => return Err(invariant("promotion attempted an illegal llm transition")),
    }
    tx.execute(
        "UPDATE llm_attempt SET state='replied',result_ref=?2,settled_at=?3,next_action_at=?3
         WHERE attempt_id=?1 AND state IN ('sent','canceling')",
        params![
            attempt.attempt_id,
            serde_json::to_string(&published).map_err(invariant)?,
            now
        ],
    )?;
    Ok(PromotionOutcome::Published(published))
}

/// One non-terminal consult or campaign row as seen by the dark-wake gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaleCallerConsult {
    pub consult_id: String,
    pub phase: String,
    pub updated_at: i64,
    /// The campaign parked itself on the owner's decision (escalation park) and
    /// is waiting, not stuck: the digest must not propose cancel-or-refire for it.
    pub owner_parked: bool,
    /// Concrete dispatch obligations, including ready owner verification stamps.
    pub waiting_on: Option<String>,
}

/// Non-terminal consults for a caller, split at the activity grace window.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CallerConsultActivity {
    /// Advanced inside the window: work in flight for the caller.
    pub active: Vec<StaleCallerConsult>,
    /// No advance inside the window: the caller must act, so a wake is due.
    pub stale: Vec<StaleCallerConsult>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsultObservationRecord {
    pub ordinal: i64,
    pub consult: ConsultRecord,
    pub panel_json: Option<String>,
    pub panel_shortfall_json: Option<String>,
    pub round_zero_panel_json: Option<String>,
    pub round_zero_shortfall_json: Option<String>,
    pub plan_view: Option<ConsultPlanView>,
    pub synthesis_json: Option<String>,
    pub synthesis_mechanical: Option<bool>,
    pub evidence_count: i64,
    pub verdict_count: i64,
}

/// The rows behind the Athena list; see
/// [`AlfonsoCoreStore::list_consult_glance`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsultGlance {
    /// Every consult that has not finished, newest first.
    pub open: Vec<ConsultRecord>,
    /// The newest finished consults, newest first, at most the requested limit.
    pub finished: Vec<ConsultRecord>,
    /// How many finished consults exist, including the ones not returned.
    pub finished_total: i64,
}

impl AlfonsoCoreStore {
    /// Late-verdict recovery may still follow a terminal consult's frozen sends.
    pub(crate) const LATE_VERDICT_RECOVERY_WINDOW_MS: i64 = 24 * 60 * 60 * 1000;

    // Leave time for the runner read (bounded at 10 s) and the closing write.
    const LATE_VERDICT_PROBE_LEASE_MS: i64 = 2 * 60 * 1000;

    /// Parent-terminal cancellation may follow a settled attempt's frozen send
    /// within this window. Payload aging uses the same duration as that sweep.
    pub const PARENT_TERMINAL_RUN_CANCEL_WINDOW_MS: i64 = 2 * 60 * 60 * 1000;

    /// Journal one runner-interruption continuation before dispatching it.
    pub fn claim_llm_attempt_runner_continuation(
        &self,
        attempt_id: &str,
        marker_json: &str,
        now: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt
                 SET registry_context_json=json_set(COALESCE(registry_context_json,'{}'),
                         '$.runnerContinuation',json(?2)),
                     state='sent',next_action_at=?3,probe_attempts=0,
                     cancel_requested_at=NULL,cancel_grace_at=NULL
                 WHERE attempt_id=?1 AND state IN ('sent','canceling')
                   AND NOT EXISTS (SELECT 1 FROM consult_pause WHERE consult_id=llm_attempt.consult_id AND resumed_at IS NULL)
                   AND json_extract(COALESCE(registry_context_json,'{}'),
                         '$.runnerContinuation.attemptId') IS NOT ?1",
                params![attempt_id, marker_json, now],
            )
            .map(|changed| changed == 1)
        })
        .map_err(err)
    }

    /// Journal one content-repair turn before any send. A
    /// canceling attempt with a terminal answer returns to sent for the repair;
    /// normal recovery then follows the saved turn after restart.
    pub fn claim_llm_attempt_reply_repair(
        &self,
        attempt_id: &str,
        marker_json: &str,
        now: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt
                 SET registry_context_json=json_set(COALESCE(registry_context_json,'{}'),
                         '$.replyRepair',json(?2)),
                     state='sent',next_action_at=?3,probe_attempts=0,
                     cancel_requested_at=NULL,cancel_grace_at=NULL
                 WHERE attempt_id=?1 AND state IN ('sent','canceling')
                   AND json_extract(COALESCE(registry_context_json,'{}'),
                         '$.replyRepair.attemptId') IS NOT ?1",
                params![attempt_id, marker_json, now],
            )
            .map(|changed| changed == 1)
        })
        .map_err(err)
    }

    /// Retain the repaired answer's refusal even if a synthesizer banks its
    /// already-computed assessment instead of the rejected narrative.
    /// Re-observing the same refusal does not write it again.
    pub fn record_llm_attempt_reply_repair_refusal(
        &self,
        attempt_id: &str,
        refusal_json: &str,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| conn.execute(
                "UPDATE llm_attempt SET registry_context_json=json_set(registry_context_json,'$.replyRepair.secondRefusal',json(?2))
                  WHERE attempt_id=?1 AND json_extract(registry_context_json,'$.replyRepair.attemptId')=?1
                    AND json_extract(registry_context_json,'$.replyRepair.secondRefusal') IS NOT json(?2)",
            params![attempt_id, refusal_json],
        )).map(|changed| changed == 1).map_err(err)
    }

    /// Admission refusals are not receipts: Broca has not accepted this send.
    pub fn record_attempt_broca_refusal(
        &self,
        session: &str,
        send_id: &str,
        refusal_json: Option<&str>,
    ) -> ConsultStoreResult<()> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt SET registry_context_json=json_set(registry_context_json, \
             '$.brocaSend.refusal',json(?3)) WHERE session_id=?1 AND send_id=?2 \
             AND json_extract(registry_context_json,'$.brocaSend.sendId')=?2",
                params![session, send_id, refusal_json],
            )
        })
        .map(|_| ())
        .map_err(err)
    }

    pub fn attempt_broca_refusal(
        &self,
        session: &str,
        send_id: &str,
    ) -> ConsultStoreResult<Option<String>> {
        self.with_read(|conn| {
            conn.query_row(
            "SELECT json_extract(registry_context_json,'$.brocaSend.refusal') FROM llm_attempt \
             WHERE session_id=?1 AND send_id=?2 LIMIT 1",
            params![session, send_id], |row| row.get::<_, Option<String>>(0),
        ).optional().map(Option::flatten)
        })
        .map_err(err)
    }

    /// Terminal owners cannot retry their old send, even when its receipt was lost.
    pub fn broca_send_owner_is_terminal(
        &self,
        session: &str,
        send_id: &str,
    ) -> ConsultStoreResult<bool> {
        self.with_read(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM llm_attempt WHERE session_id=?1 \
              AND (send_id=?2 OR json_extract(registry_context_json,'$.mergeReplyContinuation.sendId')=?2 \
                   OR json_extract(registry_context_json,'$.replyRepair.sendId')=?2 OR json_extract(registry_context_json,'$.catalogSend.sendId')=?2) \
             AND state IN ('replied','failed','dead','superseded','canceled')) \
             OR EXISTS(SELECT 1 FROM manager_task WHERE session_id=?1 \
             AND (finalized_at IS NOT NULL OR task_state IN ('completed','error','cancelled','interrupt')))",
            params![session, send_id], |row| row.get(0),
        )).map_err(err)
    }

    /// Keep an unconfirmable send out of automatic replay without replacing any
    /// provider error already recorded for the attempt.
    pub fn record_attempt_unknown_send(&self, attempt_id: &str) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            let changed = conn.execute(
                "UPDATE llm_attempt SET error_json = CASE WHEN json_valid(error_json) THEN \
                 CASE WHEN json_type(error_json) = 'object' \
                 THEN json_set(error_json, '$.send_outcome', 'unknown') \
                 ELSE json_object('send_outcome', 'unknown', 'previous_error', error_json) END \
                 ELSE json_object('send_outcome', 'unknown', 'previous_error', error_json) END \
                 WHERE attempt_id=?1",
                params![attempt_id],
            )?;
            if changed == 0 {
                return Err(invariant("llm attempt does not exist"));
            }
            Ok(true)
        })
        .map_err(err)
    }

    /// Idempotently publish frozen includes before gatherer units claim a sequence.
    pub fn seed_include_evidence(
        &self,
        consult_id: &str,
        drafts: &[EvidenceDraft],
        now: i64,
    ) -> Result<Vec<String>, ConsultStoreError> {
        let kinds = &["include", "image_include"];
        self.seed_module_evidence(consult_id, "include", kinds, drafts, now)
    }

    /// Reserve the module-produced comparison diff before whole-file context.
    pub fn seed_comparison_evidence(
        &self,
        consult_id: &str,
        drafts: &[EvidenceDraft],
        now: i64,
    ) -> Result<Vec<String>, ConsultStoreError> {
        self.seed_module_evidence(consult_id, "comparison", &["git_fact"], drafts, now)
    }

    /// Publish the units that record how the files a consult prompt mentions were
    /// sent to the panel (whole includes, symbol signatures, search-selected
    /// snippets and traces, and omissions for what was left out), all in one
    /// transaction so a placement is recorded entirely or not at all. Repeated
    /// calls are idempotent for byte-identical drafts.
    pub fn seed_named_path_evidence(
        &self,
        consult_id: &str,
        drafts: &[EvidenceDraft],
        now: i64,
    ) -> Result<Vec<String>, ConsultStoreError> {
        self.seed_module_evidence(
            consult_id,
            "named-path",
            &[
                "include",
                "signature",
                "snippet",
                "search_trace",
                "omission",
            ],
            drafts,
            now,
        )
    }

    /// Publish evidence units the module produced itself (not a gatherer) under
    /// `producer_key`, refusing any unit whose kind is not in `kinds`.
    fn seed_module_evidence(
        &self,
        consult_id: &str,
        producer_key: &str,
        kinds: &[&str],
        drafts: &[EvidenceDraft],
        now: i64,
    ) -> Result<Vec<String>, ConsultStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let mut next: i64 = tx
                .query_row(
                    "SELECT next_unit_seq FROM consult WHERE consult_id=?1",
                    params![consult_id],
                    |row| row.get(0),
                )
                .optional()?
                .ok_or_else(|| invariant(format!("{producer_key} evidence consult does not exist")))?;
            let mut published = Vec::with_capacity(drafts.len());
            for draft in drafts {
                if !kinds.contains(&draft.kind.as_str()) {
                    return Err(invariant(format!(
                        "seed {producer_key} evidence received a {} unit",
                        draft.kind
                    )));
                }
                let mut value: Value = serde_json::from_str(&draft.unit_json).map_err(invariant)?;
                if value.get("kind").and_then(Value::as_str) != Some(draft.kind.as_str()) {
                    return Err(invariant(format!(
                        "{producer_key} evidence JSON kind does not match its draft"
                    )));
                }
                let source_fingerprint = evidence_source_fingerprint(&value).map_err(invariant)?;
                if source_fingerprint != draft.source_fingerprint {
                    return Err(invariant(format!(
                        "{producer_key} evidence source fingerprint does not match its bytes"
                    )));
                }
                let fingerprint =
                    evidence_publication_fingerprint(&source_fingerprint, &draft.unit_json);
                if let Some(unit_id) =
                    existing_evidence_id(&tx, consult_id, producer_key, &fingerprint)?
                {
                    published.push(unit_id);
                    continue;
                }
                let unit_id = format!("ev-{next}");
                if let Some(object) = value.as_object_mut() {
                    object.insert("id".into(), Value::String(unit_id.clone()));
                }
                serde_json::from_value::<EvidenceUnit>(value.clone()).map_err(invariant)?;
                tx.execute(
                    "INSERT INTO consult_evidence
                     (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at)
                     VALUES (?1,?2,?3,?7,?4,?8,?5,?6)",
                    params![
                        consult_id,
                        unit_id,
                        next,
                        serde_json::to_string(&value).map_err(invariant)?,
                        fingerprint,
                        now,
                        draft.kind,
                        producer_key
                    ],
                )?;
                published.push(unit_id);
                next += 1;
            }
            tx.execute(
                "UPDATE consult SET next_unit_seq=?2,updated_at=?3 WHERE consult_id=?1",
                params![consult_id, next, now],
            )?;
            tx.commit_input()?;
            Ok(published)
        })
        .map_err(err)
    }

    pub fn controller_work_id(
        &self,
        consult_id: &str,
    ) -> Result<Option<String>, ConsultStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT controller_work_id FROM consult WHERE consult_id=?1",
                params![consult_id],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(err)
    }

    /// Read the phase-driver gates together. These fields must describe the
    /// same consult revision; separate reads also multiplied idle recovery work.
    pub fn consult_drive_preflight(
        &self,
        consult_id: &str,
    ) -> ConsultStoreResult<Option<(ConsultRecord, bool, bool, Option<String>)>> {
        self.with_read(|conn| {
            let sql = format!("SELECT {FIRE_READY_PREDICATE} AS fire_ready,
                EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=consult.consult_id AND p.resumed_at IS NULL) AS paused,
                routing_wait_json FROM consult WHERE consult_id=?1");
            let gates = conn.query_row(&sql, [consult_id], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            }).optional()?;
            Ok(match (gates, self.cached_consult_conn(conn, consult_id)?) {
                (Some((ready, paused, wait)), Some(consult)) => Some((consult, ready, paused, wait)),
                _ => None,
            })
        }).map_err(err)
    }

    /// Future attempt, routing and late-verdict clocks after a completed pass.
    /// Overdue unchanged rows need an input change or repair sweep, not a busy loop.
    pub fn consult_next_action_at(&self, now: i64) -> ConsultStoreResult<Option<i64>> {
        self.consult_action_minimum(now, true)
    }

    // The consult recovery owner asks for future clocks after its pass;
    // earliest_live_llm_attempt_action_at reports even undriven overdue work.
    fn consult_action_minimum(
        &self,
        now: i64,
        future_only: bool,
    ) -> ConsultStoreResult<Option<i64>> {
        self.with_read(|conn| {
            conn.query_row(
                &late_verdict_sql::action_minimum(conn)?,
                params![now, Self::LATE_VERDICT_RECOVERY_WINDOW_MS, future_only],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    pub fn consult_phase_next_action_at(
        &self,
        now: i64,
        orphan_grace_ms: i64,
    ) -> ConsultStoreResult<Option<i64>> {
        self.with_read(|conn| conn.query_row(
            "SELECT MIN(due) FROM (
               SELECT CASE WHEN a.sent_at IS NULL THEN COALESCE(a.cancel_requested_at,a.created_at)+?2 ELSE a.cancel_grace_at END AS due
                 FROM llm_attempt a WHERE a.state='canceling'
                   AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=a.consult_id AND p.resumed_at IS NULL)
             ) WHERE due>?1",
            params![now, orphan_grace_ms], |row| row.get(0)))
            .map_err(err)
    }

    /// Read one page of a previously captured ID list. Attempts are selected
    /// for exactly these consults so an unchanged overdue head cannot starve a tail.
    pub fn consult_recovery_page_for_ids(
        &self,
        now: i64,
        ids: &[String],
    ) -> ConsultStoreResult<RecoveryPage> {
        self.consult_recovery_page_inputs_for_ids(now, ids)
            .map(|(page, _)| page)
    }

    /// Include admission readiness in the page snapshot instead of checking out
    /// a connection for every untouched phase candidate. Due lanes can repair
    /// admission state, so the runtime rechecks readiness after driving those.
    pub fn consult_recovery_page_inputs_for_ids(
        &self,
        now: i64,
        ids: &[String],
    ) -> ConsultStoreResult<(RecoveryPage, HashSet<String>)> {
        let ids_json = serde_json::to_string(ids).map_err(err)?;
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT consult_id, fire_state='ready' AS fire_ready FROM consult WHERE phase NOT IN ('done','failed','superseded')
                 AND consult_id IN (SELECT value FROM json_each(?1))
                 AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=consult.consult_id AND p.resumed_at IS NULL)
                 ORDER BY consult_id")?;
            let rows = stmt.query_map(params![ids_json], |row| Ok((row.get::<_,String>(0)?, row.get::<_,bool>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let ready_ids = rows.iter().filter(|(_,ready)| *ready).map(|(id,_)| id.clone()).collect();
            let consults = rows.into_iter().map(|(id,_)| self.cached_consult_conn(conn, &id).map(|c| c.expect("selected consult exists in snapshot")))
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut due_attempts = Vec::new();
            let mut canceling_attempts = Vec::new();
            let live_ids = serde_json::to_string(&consults.iter().map(|c| &c.consult_id).collect::<Vec<_>>()).map_err(invariant)?;
            let mut attempts = conn.prepare(RECOVERY_ATTEMPT_IDS_SQL)?;
            let attempt_ids = attempts.query_map(params![live_ids, now], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
                for id in attempt_ids {
                     let attempt = attempt_reads::lean(conn, &id)?.expect("selected attempt exists in snapshot");
                    let consult = consults.iter().find(|c| c.consult_id == attempt.consult_id).expect("page attempt belongs to a consult");
                    if attempt.state == LlmAttemptState::Canceling {
                        canceling_attempts.push(attempt);
                    } else if LifecyclePhase::from(attempt.phase) == consult.phase
                        && attempt.round == consult.round && attempt.phase_epoch == consult.phase_epoch {
                        due_attempts.push(attempt);
                    }
                }
            Ok((RecoveryPage { consults, due_attempts, canceling_attempts }, ready_ids))
        }).map_err(err)
    }

    /// Fetch only due cancellations: the orphan cutoff applies only to unstamped attempts.
    pub fn list_overdue_canceling_attempts(
        &self,
        overdue_before: i64,
        orphan_cutoff: i64,
    ) -> Result<Vec<LlmAttemptRecord>, ConsultStoreError> {
        self.with_read(|conn| {
            let mut stmt =
                attempt_reads::prepare_full_attempt(conn, overdue_canceling_attempts_sql())?;
            let rows = stmt.query_map(params![overdue_before, orphan_cutoff], row_to_attempt)?;
            rows.collect()
        })
        .map_err(err)
    }

    /// Terminal consult attempts that carry a routing decision id and have not had
    /// their route outcome reported yet, newest first.
    ///
    /// Bounded on purpose: the reporter makes one outbound call per row on the
    /// recovery cadence, and an unbounded page after a routing outage would spend a
    /// whole pass on backlog. Rows left unreported stay listed for the next pass.
    /// The decision id read is guarded by `json_valid` because a corrupt frozen
    /// context must skip the row rather than make SQLite raise on the whole query.
    pub fn list_unreported_route_outcomes(
        &self,
    ) -> Result<Vec<UnreportedRouteOutcome>, ConsultStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(UNREPORTED_ROUTE_OUTCOMES_SQL)?;
            let rows = stmt
                .query_map(params![UNREPORTED_ROUTE_OUTCOME_PAGE as i64], |row| {
                    Ok(UnreportedRouteOutcome {
                        attempt_id: row.get("attempt_id")?,
                        consult_id: row.get("consult_id")?,
                        state: parse_attempt_state(row.get("state")?)?,
                        error_json: row.get("error_json")?,
                        decision_id: row.get("decision_id")?,
                        route_key: row.get("route_key")?,
                        seat_variant: row.get("seat_variant")?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// Stamp an attempt as having had its route outcome reported to routing. The
    /// write is a compare-and-set on the stamp still being NULL, so two concurrent
    /// reporter passes cannot both claim the same report: only the caller that sees
    /// `true` has recorded it. Called AFTER routing accepts the outcome, never
    /// before, so a failed call leaves the row for the next pass.
    pub fn mark_route_outcome_reported(
        &self,
        attempt_id: &str,
        now: i64,
    ) -> Result<bool, ConsultStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE llm_attempt SET route_outcome_reported_at=?2
                  WHERE attempt_id=?1 AND route_outcome_reported_at IS NULL",
                params![attempt_id, now],
            )? == 1)
        })
        .map_err(err)
    }

    /// Atomically supersede a cancellation row after its grace period and create its
    /// replacement at the same retry level. This applies both to unsent bookkeeping
    /// rows and to sent requests whose underlying model-run result cannot be recovered.
    pub fn replace_canceling_after_grace(
        &self,
        attempt_id: &str,
        replacement: &PrepareLlmAttemptInput,
        error_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<LlmAttemptRecord>> {
        self.replace_attempt_at_same_strike(attempt_id, replacement, error_json, now, false)
    }

    /// Schedule a provider-wall retry without changing the failed run's terminal record.
    pub fn retry_failed_provider_attempt(
        &self,
        attempt_id: &str,
        replacement: &PrepareLlmAttemptInput,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<LlmAttemptRecord>> {
        self.replace_attempt_at_same_strike(attempt_id, replacement, "{}", now, true)
    }

    /// Save unsuccessful evidence submissions alongside an empty gather's settlement.
    /// Commit the diagnostics with the gather outcome so a reader never sees the empty result without its reasons.
    pub fn promote_gather_with_empty_diagnostics(
        &self,
        attempt_id: &str,
        diagnostics: &Value,
        now: i64,
    ) -> ConsultStoreResult<PromotionOutcome> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let attempt = get_attempt_conn(&tx, attempt_id)?
                .ok_or_else(|| invariant("attempt does not exist"))?;
            if attempt.phase != ConsultPhase::Gather {
                return Err(invariant("gather diagnostics require a gather attempt"));
            }
            let outcome = promote_tx(&tx, &attempt, "gather", now)?;
            if matches!(&outcome, PromotionOutcome::Published(units) if units.is_empty()) {
                tx.execute(
                    "UPDATE llm_attempt SET error_json=CASE
                       WHEN error_json IS NULL THEN ?2
                       WHEN json_valid(error_json) AND json_type(error_json)='object'
                         THEN json_set(error_json,'$.gatherAttempts',json_extract(?2,'$.gatherAttempts'))
                       ELSE error_json END WHERE attempt_id=?1",
                    params![attempt_id, diagnostics.to_string()],
                )?;
            }
            tx.commit()?;
            Ok(outcome)
        }).map_err(err)
    }

    fn replace_attempt_at_same_strike(
        &self,
        attempt_id: &str,
        replacement: &PrepareLlmAttemptInput,
        error_json: &str,
        now: i64,
        preserve_failure: bool,
    ) -> ConsultStoreResult<FenceOutcome<LlmAttemptRecord>> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            let attempt = get_attempt_conn(&tx, attempt_id)?
                .ok_or_else(|| invariant("llm attempt does not exist"))?;
            let expected_state = if preserve_failure {
                LlmAttemptState::Failed
            } else {
                LlmAttemptState::Canceling
            };
            if attempt.state != expected_state
                || partial_member_verdict::owns_partial(&tx, &attempt)?
            {
                return Ok(FenceOutcome::Lost);
            }
            // A failed row is immutable; a second scheduler pass must not create another retry.
            if preserve_failure && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM llm_attempt WHERE consult_id=?1 AND phase=?2 AND round=?3 AND subject_key=?4 AND attempt_n=?5 AND replacement_n>(SELECT replacement_n FROM llm_attempt WHERE attempt_id=?6))",
                params![attempt.consult_id, attempt.phase.token(), attempt.round, attempt.subject_key, attempt.attempt_n, attempt.attempt_id],
                |row| row.get::<_, bool>(0),
            )? {
                return Ok(FenceOutcome::Lost);
            }
            if replacement.attempt_id == attempt.attempt_id
                || replacement.consult_id != attempt.consult_id
                || replacement.phase != attempt.phase
                || replacement.round != attempt.round
                || replacement.subject_key != attempt.subject_key
                || replacement.attempt_n != attempt.attempt_n
            {
                return Err(invariant(
                    "canceling grace replacement must preserve its ladder strike",
                ));
            }
            if !preserve_failure && !matches!(
                llm_attempt_transition(attempt.state, AttemptTrigger::CancelingGraceReaped),
                AttemptTransition::Advance(LlmAttemptState::Superseded)
            ) {
                return Err(invariant("illegal canceling grace transition"));
            }
            if !attempt_fence(&tx, &attempt)? {
                return Ok(FenceOutcome::Lost);
            }
            let replacement_n: i64 = tx.query_row(
                "SELECT replacement_n FROM llm_attempt WHERE attempt_id=?1",
                params![attempt_id],
                |row| row.get(0),
            )?;
            let inserted = prepare_attempt_tx(
                &tx,
                replacement,
                replacement_n.saturating_add(1),
                now,
            )?;
            inherit_route_outcome_report_tx(&tx, attempt_id, replacement)?;
            let replacement = match inserted {
                WriteOnceOutcome::Inserted(row) => {
                    // This is the same strike: keep the seat's recorded items and its
                    // merge tool authorization, but give the new run its own tool budget.
                    seat_recording::carry_all_items(&tx, attempt_id, &row.attempt_id)?;
                    attempt_writes::inherit_merge_authorization(&tx, attempt_id, &row.attempt_id)?;
                    row
                }
                WriteOnceOutcome::ExistingIdentical(row)
                | WriteOnceOutcome::ExistingMismatch(row) => row,
            };
            if !preserve_failure {
                let changed = tx.execute(
                    "UPDATE llm_attempt SET state='superseded',error_json=?2,settled_at=?3,next_action_at=?3
                     WHERE attempt_id=?1 AND state='canceling'",
                    params![attempt_id, error_json, now],
                )?;
                if changed == 0 {
                    return Ok(FenceOutcome::Lost);
                }
            }
            tx.execute(
                "UPDATE evidence_staging SET retired_at=?2 WHERE attempt_id=?1 AND retired_at IS NULL",
                params![attempt_id, now],
            )?;
            tx.commit()?;
            Ok(FenceOutcome::Applied(replacement))
        })
        .map_err(err)
    }

    /// Count non-terminal consults grouped by caller directory. A consult is live
    /// until its lifecycle phase reaches `done`, `failed`, or `superseded`; the projects overview
    /// uses these per-directory counts as its `liveConsults` attention signal.
    pub fn live_consult_counts_by_directory(
        &self,
    ) -> Result<Vec<(String, i64)>, ConsultStoreError> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT caller_directory, COUNT(*) AS live_count
                   FROM consult
                  WHERE phase NOT IN ('done', 'failed', 'superseded')
                  GROUP BY caller_directory",
            )?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    pub fn consult_for_controller(
        &self,
        work_item_id: &str,
    ) -> Result<Option<String>, ConsultStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT consult_id FROM consult WHERE controller_work_id=?1",
                params![work_item_id],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(err)
    }

    /// Non-terminal consults and campaigns owned by a caller, split by whether they
    /// advanced since `active_since_ms`. Campaigns share the consult lifecycle table,
    /// so one query covers both kinds. The split exists for the dark-wake gate: a
    /// consult that is still moving is work being done FOR the caller and a wake
    /// would only interrupt it, but one that has not advanced past the grace window
    /// (a zombie fanout, a campaign parked on the owner, a dispatch phase waiting on
    /// slice reviews) is exactly the state the caller must be woken to deal with.
    /// Treating every non-terminal row as active would suppress that wake even for
    /// an abandoned fanout that can never advance on its own.
    pub fn non_terminal_consults_for_caller(
        &self,
        caller_session: &str,
        active_since_ms: i64,
    ) -> Result<CallerConsultActivity, ConsultStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT c.consult_id, c.phase, c.updated_at
                   FROM consult c
                   WHERE c.caller_session = ?1
                    AND c.phase NOT IN ('done', 'failed', 'superseded')
                  ORDER BY c.updated_at ASC",
            )?;
            let mut activity = CallerConsultActivity::default();
            for row in statement.query_map(params![caller_session], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })? {
                let (consult_id, phase, updated_at) = row?;
                let owner_parked =
                    crate::campaign::spec_campaign_owner_parked_conn(conn, &consult_id)?;
                let waiting_on = crate::work_graph::spec_dispatch_wait_conn(conn, &consult_id)?;
                let entry = StaleCallerConsult {
                    consult_id,
                    phase,
                    updated_at,
                    owner_parked,
                    waiting_on,
                };
                if updated_at >= active_since_ms {
                    activity.active.push(entry);
                } else {
                    activity.stale.push(entry);
                }
            }
            Ok(activity)
        })
        .map_err(err)
    }

    pub fn get_consult_kind(
        &self,
        consult_id: &str,
    ) -> Result<Option<ConsultKind>, ConsultStoreError> {
        self.with_read(|conn| {
            let token: Option<String> = conn
                .query_row(
                    "SELECT consult_kind FROM consult WHERE consult_id=?1",
                    params![consult_id],
                    |row| row.get(0),
                )
                .optional()?;
            token
                .map(|value| {
                    ConsultKind::parse(&value)
                        .ok_or_else(|| invariant(format!("invalid consult kind {value}")))
                })
                .transpose()
        })
        .map_err(err)
    }

    #[cfg(test)]
    pub fn list_consult_observations(
        &self,
        before_ordinal: Option<i64>,
        limit: usize,
    ) -> Result<Vec<ConsultObservationRecord>, ConsultStoreError> {
        self.list_consult_observations_filtered(before_ordinal, limit, None)
    }

    /// `caller_session: Some(session)` narrows to that caller's consults so one
    /// agent's history pages in O(agent) instead of O(fleet): unfiltered, a
    /// 50-row fleet page reached only the 7 loudest callers and quiet agents
    /// were structurally invisible at any page size. Rows with NO caller
    /// session stay reachable only through the unfiltered listing: absent
    /// caller context is a real category (28 live rows), not missing data,
    /// and a session filter that matched them would attribute them to
    /// everyone at once.
    pub fn list_consult_observations_filtered(
        &self,
        before_ordinal: Option<i64>,
        limit: usize,
        caller_session: Option<&str>,
    ) -> Result<Vec<ConsultObservationRecord>, ConsultStoreError> {
        self.with_conn(|conn| {
            let mut statement = conn.prepare(
                "SELECT c.rowid AS ordinal,c.*,
                    (SELECT panel_json FROM panel_round p WHERE p.consult_id=c.consult_id ORDER BY round DESC LIMIT 1) AS observation_panel_json,
                    (SELECT shortfall_json FROM panel_round p WHERE p.consult_id=c.consult_id ORDER BY round DESC LIMIT 1) AS observation_panel_shortfall_json,
                    (SELECT panel_json FROM panel_round p WHERE p.consult_id=c.consult_id AND p.round=0) AS observation_round_zero_panel_json,
                    (SELECT shortfall_json FROM panel_round p WHERE p.consult_id=c.consult_id AND p.round=0) AS observation_round_zero_shortfall_json,
                    (SELECT result_json FROM synthesis_result s WHERE s.consult_id=c.consult_id) AS observation_synthesis_json,
                    (SELECT mechanical FROM synthesis_result s WHERE s.consult_id=c.consult_id) AS observation_synthesis_mechanical,
                    (SELECT COUNT(*) FROM consult_evidence e WHERE e.consult_id=c.consult_id) AS evidence_count,
                    (SELECT COUNT(*) FROM member_verdict v WHERE v.consult_id=c.consult_id) AS verdict_count
                 FROM consult c
                 WHERE c.rowid < COALESCE(?1, 9223372036854775807)
                   AND (?3 IS NULL OR c.caller_session = ?3)
                 ORDER BY c.rowid DESC LIMIT ?2",
            )?;
            let rows = statement
                .query_map(params![before_ordinal, limit as i64, caller_session], |row| {
                    let consult = row_to_consult(row)?;
                    let panel_json: Option<String> = row.get("observation_panel_json")?;
                    let round_zero_panel_json: Option<String> =
                        row.get("observation_round_zero_panel_json")?;
                    let round_zero_shortfall_json: Option<String> =
                        row.get("observation_round_zero_shortfall_json")?;
                    let plan_view = consult_plan_view_conn(conn, &consult)?;
                    Ok(ConsultObservationRecord {
                        ordinal: row.get("ordinal")?,
                        consult,
                        panel_json,
                        panel_shortfall_json: row.get("observation_panel_shortfall_json")?,
                        round_zero_panel_json,
                        round_zero_shortfall_json,
                        plan_view,
                        synthesis_json: row.get("observation_synthesis_json")?,
                        synthesis_mechanical: row
                            .get::<_, Option<i64>>("observation_synthesis_mechanical")?
                            .map(|value| value != 0),
                        evidence_count: row.get("evidence_count")?,
                        verdict_count: row.get("verdict_count")?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// The consults the Athena list shows: every unfinished consult,
    /// the `finished_limit` newest finished ones, and how many finished consults
    /// exist in total, all newest first by creation order. Spec campaigns are left
    /// out because they are inspected through `work show`. Only
    /// the bare consult rows are read (no panel, plan or synthesis decode), and the
    /// finished total is a `COUNT`, so the cost follows what the list prints.
    /// `caller_session` scopes like [`Self::list_consult_observations_filtered`].
    pub fn list_consult_glance(
        &self,
        finished_limit: usize,
        caller_session: Option<&str>,
    ) -> Result<ConsultGlance, ConsultStoreError> {
        self.with_read(|conn| {
            let mut open_stmt = conn.prepare(
                "SELECT * FROM consult
                 WHERE consult_kind='verdict'
                   AND phase NOT IN ('done','failed','superseded')
                   AND (?1 IS NULL OR caller_session = ?1)
                 ORDER BY rowid DESC",
            )?;
            let open = open_stmt
                .query_map(params![caller_session], row_to_consult)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(open_stmt);
            let mut finished_stmt = conn.prepare(
                "SELECT * FROM consult
                 WHERE consult_kind='verdict'
                   AND phase IN ('done','failed','superseded')
                   AND (?1 IS NULL OR caller_session = ?1)
                 ORDER BY rowid DESC LIMIT ?2",
            )?;
            let finished = finished_stmt
                .query_map(
                    params![caller_session, finished_limit as i64],
                    row_to_consult,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(finished_stmt);
            let finished_total: i64 = conn.query_row(
                "SELECT COUNT(*) FROM consult
                 WHERE consult_kind='verdict'
                   AND phase IN ('done','failed','superseded')
                   AND (?1 IS NULL OR caller_session = ?1)",
                params![caller_session],
                |row| row.get(0),
            )?;
            Ok(ConsultGlance {
                open,
                finished,
                finished_total,
            })
        })
        .map_err(err)
    }

    pub fn consult_ordinal(&self, consult_id: &str) -> Result<Option<i64>, ConsultStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT rowid FROM consult WHERE consult_id=?1",
                params![consult_id],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(err)
    }

    /// The delivery state of the consult's newest caller notice: its inbox item's state,
    /// or for a consult that ended before notices moved to the inbox, the legacy wake's
    /// status (see [`NOTIFY_STATUS_NO_LONGER_RETAINED`] for a pruned row). `None` means
    /// no notice exists.
    pub fn consult_notify_status(
        &self,
        consult_id: &str,
    ) -> Result<Option<String>, ConsultStoreError> {
        self.with_conn(|conn| {
            crate::inbox::consult_notice_status(conn, consult_id, NOTIFY_STATUS_NO_LONGER_RETAINED)
        })
        .map_err(err)
    }

    /// List spec-kind consults for the `athena.spec_status` projection: every
    /// non-terminal spec consult plus the `terminal_limit` most-recently-updated
    /// terminal ones, newest `updated_at` first. Read-only: no lease takes.
    pub fn list_spec_status_consults(
        &self,
        terminal_limit: usize,
    ) -> Result<Vec<ConsultRecord>, ConsultStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT * FROM consult
                 WHERE consult_kind='spec'
                   AND phase NOT IN ('done','failed','superseded')
                 ORDER BY updated_at DESC, consult_id",
            )?;
            let mut rows = stmt
                .query_map([], row_to_consult)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(stmt);
            let mut terminal_stmt = conn.prepare(
                "SELECT * FROM consult
                 WHERE consult_kind='spec'
                   AND phase IN ('done','failed','superseded')
                 ORDER BY updated_at DESC, consult_id
                 LIMIT ?1",
            )?;
            let terminal = terminal_stmt
                .query_map(params![terminal_limit as i64], row_to_consult)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows.extend(terminal);
            rows.sort_by(|a, b| {
                b.updated_at
                    .cmp(&a.updated_at)
                    .then_with(|| a.consult_id.cmp(&b.consult_id))
            });
            Ok(rows)
        })
        .map_err(err)
    }

    /// Fetch a single spec-kind consult by id, or `None` when absent / not spec.
    /// Read-only: used by the `athena.spec_status` single-consult arm.
    pub fn get_spec_status_consult(
        &self,
        consult_id: &str,
    ) -> Result<Option<ConsultRecord>, ConsultStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT * FROM consult WHERE consult_id=?1 AND consult_kind='spec'",
                params![consult_id],
                row_to_consult,
            )
            .optional()
        })
        .map_err(err)
    }

    /// Delete one bounded chunk of terminal consult graphs, oldest first. Each selected
    /// root and its foreign-key cascades are deleted in a separate transaction.
    /// Rendered output files are external artifacts and are intentionally untouched.
    pub fn prune_terminal_consults(
        &self,
        cutoff: i64,
        limit: usize,
    ) -> Result<usize, ConsultStoreError> {
        // A trigger refuses any delete from spec_decision, so deleting a consult
        // that a spec_decision row references would cascade into that refusal
        // and abort the whole prune. Skip such consults instead.
        const ELIGIBLE: &str = "phase IN ('done','failed','superseded') AND updated_at < ?1
            AND NOT EXISTS (
                SELECT 1 FROM llm_attempt a WHERE a.consult_id=consult.consult_id
                  AND a.state IN ('prepared','sent','canceling')
            )
            AND NOT EXISTS (
                SELECT 1 FROM campaign successor WHERE successor.refired_from=consult.consult_id
            )
            AND NOT EXISTS (
                SELECT 1 FROM spec_decision d WHERE d.campaign_id=consult.consult_id
            )";
        let limit = limit.clamp(1, MAX_TERMINAL_CONSULT_PRUNE_ROOTS) as i64;
        let candidates = self
            .with_read(|conn| {
                conn.prepare_cached(&format!(
                    "SELECT consult_id FROM consult WHERE {ELIGIBLE} ORDER BY updated_at LIMIT +?2"
                ))?
                .query_map(params![cutoff, limit], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(err)?;

        let delete = format!("DELETE FROM consult WHERE consult_id=?2 AND {ELIGIBLE}");
        let mut deleted = 0;
        for id in candidates {
            // Recheck eligibility in the delete itself: the read snapshot is stale
            // as soon as another writer can run. Autocommit keeps each graph atomic
            // and releasing the writer here lets live writes run between cascades.
            deleted += self
                .with_board_input(|conn| conn.prepare_cached(&delete)?.execute(params![cutoff, id]))
                .map_err(err)?;
            #[cfg(test)]
            AFTER_CONSULT_PRUNE_TX.with(|hook| {
                if let Some(hook) = hook.borrow_mut().as_mut() {
                    hook(self);
                }
            });
        }
        Ok(deleted)
    }

    // The phase CAS, attempt cancellation, usage proof and caller notice must commit
    // together. Keep the reads that validate those writes in the transaction; the
    // live-staging index bounds evidence retirement to this consult, not its history.
    fn terminalize_consult_inner(
        &self,
        consult_id: &str,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        terminal_phase: ConsultPhase,
        terminal_reason: &str,
        notify: Option<&TerminalNotifyIntent>,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome> {
        if !terminal_phase.is_terminal() || expected_phase.is_terminal() {
            return Err(ConsultStoreError(
                "terminalization requires non-terminal to terminal transition".into(),
            ));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let Some(consult) = get_consult_conn(&tx, consult_id)? else {
                return Ok(ConsultCasOutcome::Lost);
            };
            if consult.phase.token() != expected_phase.token()
                || consult.phase_epoch != expected_epoch
            {
                return Ok(ConsultCasOutcome::Lost);
            }
            if !matches!(
                consult_transition(expected_phase, consult.round, terminal_phase, -1),
                ConsultTransition::Advance { .. }
            ) {
                return Err(invariant(
                    "terminalization attempted an illegal consult transition",
                ));
            }
            let mut outstanding = tx.prepare(
                "SELECT state FROM llm_attempt WHERE consult_id=?1 AND state IN ('prepared','sent')",
            )?;
            let states: Vec<String> = outstanding
                .query_map(params![consult_id], |row| row.get(0))?
                .collect::<Result<_, _>>()?;
            drop(outstanding);
            for state in states {
                let state = parse_attempt_state(state)?;
                if !matches!(
                    llm_attempt_transition(state, AttemptTrigger::BeginCancellation),
                    AttemptTransition::Advance(LlmAttemptState::Canceling)
                ) {
                    return Err(invariant(
                        "terminalization attempted an illegal llm transition",
                    ));
                }
            }
            tx.execute(
                "UPDATE llm_attempt SET state='canceling',cancel_requested_at=COALESCE(cancel_requested_at,?2),
                 next_action_at=?2 WHERE consult_id=?1 AND state IN ('prepared','sent')",
                params![consult_id, now],
            )?;
            let settled_canceling =
                settle_canceling_attempts_parent_terminal_tx(&tx, consult_id, now)?;
            finish_consult_pauses_and_asks_tx(&tx, consult_id, now)?;
            let changed = tx.execute(
                "UPDATE consult SET phase=?2,round=-1,phase_epoch=phase_epoch+1,terminal_reason=?3,updated_at=?4
                 WHERE consult_id=?1 AND consult_kind='verdict' AND phase=?5 AND phase_epoch=?6",
                params![
                    consult_id,
                    terminal_phase.token(),
                    terminal_reason,
                    now,
                    expected_phase.token(),
                    expected_epoch
                ],
            )?;
            if changed == 0 {
                return Ok(ConsultCasOutcome::Lost);
            }
            tx.execute(
                RETIRE_CONSULT_STAGING_SQL,
                params![consult_id, now],
            )?;
            // The tombstone and complete compact summary are part of the same
            // transaction as the phase CAS. A failed aggregation rolls back the
            // terminal state instead of leaving an unprunable terminal consult.
            materialize_terminal_usage(
                &tx,
                consult_id,
                terminal_phase.token(),
                terminal_reason,
                now,
            )?;
            // Pending tool requests belong to the merge that just died. Their ordinary
            // closer requires the parent still at merge on the same epoch, which this
            // transaction has moved past, so nothing else can ever settle them.
            tx.execute(
                "UPDATE request_execution
                    SET state='failed',
                        error_json=json_object('code','consult_terminal','reason',?2),
                        settled_at=?3
                  WHERE consult_id=?1 AND state='pending'",
                params![consult_id, terminal_reason, now],
            )?;
            // The caller's notice is an inbox item committed with the terminal
            // row, scoped to the phase epoch this transition moves to. No inbox
            // outcome fails the transition; refusals are counted as alarms.
            if let Some(notify) = notify {
                crate::inbox::insert_consult_completion_tx(
                    &tx,
                    consult_id,
                    &(expected_epoch + 1).to_string(),
                    notify.target_session.as_deref(),
                    &notify.payload_json,
                    now,
                )?;
            }
            tx.commit_input()?;
            for attempt_id in settled_canceling {
                eprintln!(
                    "[alfonso-core] reap: canceling attempt {attempt_id} settled -> canceled (parent_terminal; consult {consult_id} terminalized)"
                );
            }
            Ok(ConsultCasOutcome::Applied {
                phase_epoch: expected_epoch + 1,
            })
        })
        .map_err(err)
    }
}

impl SpecValidationStore for AlfonsoCoreStore {
    fn record_spec_validation(
        &self,
        record: &SpecValidationRecord,
    ) -> ConsultStoreResult<WriteOnceOutcome<SpecValidationRecord>> {
        if record.consult_id.trim().is_empty() {
            return Err(ConsultStoreError(
                "validation marker consult id must not be empty".to_string(),
            ));
        }
        if record.requested_at < 0 {
            return Err(ConsultStoreError(
                "validation marker timestamp must not be negative".to_string(),
            ));
        }
        self.with_conn(|connection| {
            let existing = connection
                .query_row(
                    "SELECT consult_id,validation_only,requested_at
                     FROM spec_validation WHERE consult_id=?1",
                    params![record.consult_id],
                    |row| {
                        Ok(SpecValidationRecord {
                            consult_id: row.get(0)?,
                            validation_only: row.get::<_, i64>(1)? != 0,
                            requested_at: row.get(2)?,
                        })
                    },
                )
                .optional()?;
            if let Some(existing) = existing {
                let outcome = if existing == *record {
                    WriteOnceOutcome::ExistingIdentical(existing)
                } else {
                    WriteOnceOutcome::ExistingMismatch(existing)
                };
                return Ok(outcome);
            }
            let is_spec: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM consult WHERE consult_id=?1 AND consult_kind='spec')",
                params![record.consult_id],
                |row| row.get(0),
            )?;
            if !is_spec {
                return Err(invariant("validation marker requires a spec consult"));
            }
            connection.execute(
                "INSERT INTO spec_validation(consult_id,validation_only,requested_at)
                 VALUES (?1,?2,?3)",
                params![
                    record.consult_id,
                    record.validation_only as i64,
                    record.requested_at
                ],
            )?;
            Ok(WriteOnceOutcome::Inserted(record.clone()))
        })
        .map_err(err)
    }

    fn get_spec_validation(
        &self,
        consult_id: &str,
    ) -> ConsultStoreResult<Option<SpecValidationRecord>> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT consult_id,validation_only,requested_at
                     FROM spec_validation WHERE consult_id=?1",
                    params![consult_id],
                    |row| {
                        Ok(SpecValidationRecord {
                            consult_id: row.get(0)?,
                            validation_only: row.get::<_, i64>(1)? != 0,
                            requested_at: row.get(2)?,
                        })
                    },
                )
                .optional()
        })
        .map_err(err)
    }
}

impl AlfonsoCoreStore {
    /// Read-only fast path for retries; admission repeats this check inside its
    /// insertion transaction to close races with other creators.
    pub fn find_consult_fire(
        &self,
        input: &CreateConsultInput,
        identity: &Value,
    ) -> ConsultStoreResult<Option<ConsultRecord>> {
        self.with_conn(|conn| find_consult_fire_conn(conn, input, Some(identity)))
            .map_err(err)
    }

    /// Release a claimed late-verdict probe whose result is not known yet, so a later
    /// recovery pass probes the attempt again.
    ///
    /// The callers use this when nothing about the member's answer was observed: Broca's
    /// read failed, the run is still going, or the artifact path could not be read.
    /// Finishing such a probe would record an outcome nobody saw. Each release is
    /// counted and waits `retry_delay_ms` times the new count before the attempt is
    /// listed again, so a short outage does not use up the retries. The
    /// `max_retries`-th release finishes the probe with `exhausted_status` instead.
    ///
    /// Returns the retry count after this release, or `None` when the attempt was not
    /// claimed for probing and nothing changed.
    pub fn release_late_verdict_probe(
        &self,
        attempt_id: &str,
        max_retries: i64,
        exhausted_status: &str,
        retry_delay_ms: i64,
        now: i64,
    ) -> ConsultStoreResult<Option<i64>> {
        if !matches!(
            exhausted_status,
            "verdict_unreadable" | "verdict_never_finished" | "write_failed"
        ) {
            return Err(ConsultStoreError(
                "invalid late verdict retry outcome".into(),
            ));
        }
        self.with_conn(|conn| {
            // Every SET expression reads the pre-update row, so `+1` is the new count.
            conn.query_row(
                "UPDATE llm_attempt SET
                       late_recovery_retries=late_recovery_retries+1,
                       late_recovery_status=CASE WHEN late_recovery_retries+1>=?2
                         THEN ?3 ELSE NULL END,
                       late_recovery_retry_at=?5+?4*(late_recovery_retries+1),
                       settled_at=CASE WHEN late_recovery_retries+1>=?2
                         THEN COALESCE(settled_at,?5) ELSE settled_at END
                     WHERE attempt_id=?1 AND late_recovery_status='probing'
                     RETURNING late_recovery_retries",
                params![
                    attempt_id,
                    max_retries,
                    exhausted_status,
                    retry_delay_ms,
                    now
                ],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(err)
    }

    /// Fail closed on unreadable readiness; callers must never drive an
    /// admission whose retained completion work has not succeeded.
    pub fn consult_fire_ready(&self, id: &str) -> ConsultStoreResult<bool> {
        self.with_read(|conn| {
            conn.query_row(
                &format!("SELECT {FIRE_READY_PREDICATE} FROM consult WHERE consult_id=?1"),
                [id],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    /// Quarantine incomplete legacy spec fires restored after store opening so
    /// they cannot dispatch without all required role pins.
    pub fn quarantine_incomplete_spec_fire(&self, id: &str) -> ConsultStoreResult<()> {
        self.with_board_input(|conn| {
            conn.execute(r#"UPDATE consult SET fire_state='committed', fire_completion_json=COALESCE(fire_completion_json,'{"legacy_incomplete":true}') WHERE consult_id=?1 AND fire_state='ready' AND phase NOT IN ('done','failed','superseded','dispatch') AND EXISTS(SELECT 1 FROM spec_draft_snapshot WHERE consult_id=?1) AND (SELECT count(*) FROM campaign_role_pin WHERE campaign_id=?1 AND role_id IN ('spec.gather','spec.member','spec.aggregator'))<3"#, [id]).map(|_| ())
        }).map_err(err)
    }

    pub fn consult_notify_scope(&self, id: &str) -> ConsultStoreResult<Option<ConsultNotifyScope>> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT caller_directory, caller_project_id FROM consult WHERE consult_id=?1",
                [id],
                |row| {
                    Ok(ConsultNotifyScope {
                        directory: row.get(0)?,
                        project_id: row.get(1)?,
                    })
                },
            )
            .optional()
        })
        .map_err(err)
    }

    pub fn consult_fire_completion(&self, id: &str) -> ConsultStoreResult<Option<String>> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT fire_completion_json FROM consult WHERE consult_id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()
            .map(Option::flatten)
        })
        .map_err(err)
    }

    /// Compensate an incomplete admission without racing a successful completer.
    /// False means readiness won the transaction race and must not be revoked.
    pub fn refuse_incomplete_consult_fire(
        &self,
        id: &str,
        refusal: &str,
        now: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(conn, rusqlite::TransactionBehavior::Immediate)?;
            let ready: bool = tx.query_row("SELECT fire_state='ready' FROM consult WHERE consult_id=?1", [id], |row| row.get(0))?;
            if ready { return Ok(false); }
            let path: String = tx.query_row("SELECT COALESCE((SELECT draft_path FROM spec_draft_snapshot WHERE consult_id=?1),'<original draft path>')", [id], |row| row.get(0))?;
            let refusal = format!("{refusal}. Original completion inputs cannot be recovered. Write the draft Markdown, then fire work(action=\"spec\", draft=\"{path}\"). Campaign {id} cannot be refired.");
            let eligible: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM consult WHERE consult_id=?1 AND fire_state='committed' AND phase NOT IN ('done','failed','superseded','dispatch') AND ((consult_kind='verdict' AND phase='classify' AND NOT EXISTS(SELECT 1 FROM llm_attempt WHERE consult_id=?1)) OR json_extract(fire_completion_json,'$.legacy_incomplete')=1))", [id], |row| row.get(0))?;
            if eligible {
                tx.execute("UPDATE llm_attempt SET state='canceling',cancel_requested_at=COALESCE(cancel_requested_at,?2),next_action_at=?2 WHERE consult_id=?1 AND state IN ('prepared','sent')", params![id,now])?;
                settle_canceling_attempts_parent_terminal_tx(&tx,id,now)?;
            }
            let changed = tx.execute("UPDATE consult SET phase='failed', round=-1, phase_epoch=phase_epoch+1, terminal_reason=?2, updated_at=?3 WHERE consult_id=?1 AND fire_state='committed' AND phase NOT IN ('done','failed','superseded','dispatch') AND ((consult_kind='verdict' AND phase='classify' AND NOT EXISTS(SELECT 1 FROM llm_attempt WHERE consult_id=?1)) OR json_extract(fire_completion_json,'$.legacy_incomplete')=1)", params![id,refusal,now])?;
            if changed == 1 {
                tx.execute("UPDATE campaign SET phase='failed',round_cursor=-1,phase_epoch=phase_epoch+1,terminal_outcome=?2,holding_reason=NULL,updated_at=?3 WHERE campaign_id=?1", params![id,refusal,now])?;
                tx.execute("UPDATE ask_requests SET canceled_at=?2,resolution_at=MAX(?2,COALESCE(answered_at,0),COALESCE(auto_proceeded_at,0)) WHERE asker_session_id=?1 AND consumed_at IS NULL AND canceled_at IS NULL", params![id,now])?;
                finish_consult_pauses_and_asks_tx(&tx, id, now)?;
                materialize_terminal_usage(&tx,id,"failed",&refusal,now)?;
                insert_incomplete_fire_notify(&tx, id, &refusal, now)?;
            } else {
                let terminal: bool = tx.query_row("SELECT phase IN ('done','failed','superseded') FROM consult WHERE consult_id=?1", [id], |row| row.get(0))?;
                if !terminal { return Err(invariant("incomplete fire unexpectedly advanced before readiness")); }
            }
            tx.commit_input()?;
            Ok(true)
        }).map_err(err)
    }

    /// Publish readiness and the retained evidence head together, after the
    /// runtime has completed pin publication and draft publication.
    pub fn complete_consult_fire(&self, id: &str, head: &str, now: i64) -> ConsultStoreResult<()> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(conn, rusqlite::TransactionBehavior::Immediate)?;
            let changed = tx.execute("UPDATE consult SET fire_state='ready', evidence_head_sha=COALESCE(evidence_head_sha,NULLIF(?2,'')), updated_at=?3 WHERE consult_id=?1 AND phase NOT IN ('done','failed','superseded') AND (SELECT count(*) FROM campaign_role_pin WHERE campaign_id=?1 AND role_id IN ('spec.gather','spec.member','spec.aggregator'))=3", params![id,head,now])?;
            if changed != 1 { return Err(invariant("fire completion requires a live consult and all three role pins")); }
            tx.commit_input()
        }).map_err(err)
    }

    /// The project stamped on the consult, excluding provisional identities.
    pub fn consult_caller_project_id(
        &self,
        consult_id: &str,
    ) -> ConsultStoreResult<Option<String>> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT caller_project_id FROM consult
                 WHERE consult_id = ?1 AND caller_project_id_provisional = 0",
                params![consult_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map(|project_id| project_id.flatten().filter(|id| !id.is_empty()))
        })
        .map_err(err)
    }

    /// Create a consult with the caller snapshot acquired at the request boundary,
    /// or adopt a live draft fire with the same caller session, path and digest.
    /// The stored caller directory is retained metadata and is never resolved here.
    pub fn create_consult_with_project_identity(
        &self,
        input: &CreateConsultInput,
        caller_identity: &ProjectIdentitySnapshot,
        now: i64,
    ) -> ConsultStoreResult<ConsultRecord> {
        self.create_consult_fire(input, caller_identity, None, now)
    }

    /// Atomically retain the semantic request and exact completion inputs with
    /// the draft snapshot. A committed fire is not yet eligible for the pump.
    pub fn create_consult_fire(
        &self,
        input: &CreateConsultInput,
        caller_identity: &ProjectIdentitySnapshot,
        fire: Option<(&Value, &Value)>,
        now: i64,
    ) -> ConsultStoreResult<ConsultRecord> {
        caller_identity.validate().map_err(|error| err(error))?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(conn, rusqlite::TransactionBehavior::Immediate)?;
            // Serialize draft admission with insertion so identical caller retries cannot
            // create a second live row, even through different store connections.
            if let Some(consult) = find_consult_fire_conn(&tx, input, fire.map(|(identity, _)| identity))? {
                tx.commit_input()?;
                return Ok(consult);
            }
            if let Some(source_id) = serde_json::from_str::<Value>(&input.prompt_json)
                .ok().and_then(|prompt| prompt.get("refiredFrom").and_then(Value::as_str).map(str::to_string))
            {
                if let Some(successor) = crate::campaign::live_spec_refire_successor_conn(&tx, &source_id, Some(&input.consult_id))? {
                    return Err(rusqlite::Error::InvalidParameterName(format!(
                        "spec_refire_live_successor_exists: campaign {source_id} already has a live successor, {successor}, so nothing was refired. Send your rulings to {successor} instead: answer its parked question, or refire it once it has stopped."
                    )));
                }
            }
            insert_consult_row_tx(&tx, input, caller_identity, now)?;
            insert_spec_draft_snapshot_tx(&tx, input, now)?;
            if let Some((identity, completion)) = fire {
                tx.execute("UPDATE consult SET fire_state='committed', fire_identity_json=?2, fire_completion_json=?3 WHERE consult_id=?1",
                    params![input.consult_id, identity.to_string(), completion.to_string()])?;
            }
            let consult = get_consult_conn(&tx, &input.consult_id)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            tx.commit_input()?;
            Ok(consult)
        })
        .map_err(err)
    }

    /// The earliest live prompt consult from `caller_session` in `caller_directory`
    /// whose stored request identity equals `request_identity`, if any. Terminal
    /// consults never match, so a deliberate re-ask after one finishes starts fresh.
    pub fn find_live_prompt_consult(
        &self,
        caller_session: Option<&str>,
        caller_directory: &str,
        request_identity: &Value,
    ) -> ConsultStoreResult<Option<ConsultRecord>> {
        self.with_conn(|conn| {
            find_live_prompt_consult_conn(conn, caller_session, caller_directory, request_identity)
        })
        .map_err(err)
    }

    /// Create a prompt consult and store its request identity, or adopt the live
    /// prompt consult with the same caller session, directory and identity. The
    /// check runs inside the insertion transaction, so two identical requests
    /// cannot both insert. Returns the row and whether it was adopted.
    pub fn create_prompt_consult(
        &self,
        input: &CreateConsultInput,
        caller_identity: &ProjectIdentitySnapshot,
        request_identity: &Value,
        now: i64,
    ) -> ConsultStoreResult<(ConsultRecord, bool)> {
        caller_identity.validate().map_err(|error| err(error))?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            if let Some(consult) = find_live_prompt_consult_conn(
                &tx,
                input.caller_session.as_deref(),
                &input.caller_directory,
                request_identity,
            )? {
                tx.commit_input()?;
                return Ok((consult, true));
            }
            insert_consult_row_tx(&tx, input, caller_identity, now)?;
            // fire_state stays 'ready': a prompt consult has no completion step,
            // and only spec fires read fire_identity_json as a spec fire identity.
            tx.execute(
                "UPDATE consult SET fire_identity_json=?2 WHERE consult_id=?1",
                params![input.consult_id, request_identity.to_string()],
            )?;
            let consult = get_consult_conn(&tx, &input.consult_id)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            tx.commit_input()?;
            Ok((consult, false))
        })
        .map_err(err)
    }

    /// Read the expiry that created this same-strike replacement. The durable
    /// replacement ordinal, not the attempt name, identifies its immediate parent.
    pub fn grace_predecessor_expiry(&self, attempt_id: &str) -> ConsultStoreResult<Option<String>> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT parent.error_json FROM llm_attempt child JOIN llm_attempt parent
                 ON parent.consult_id=child.consult_id AND parent.phase=child.phase
                   AND parent.round=child.round AND parent.subject_key=child.subject_key
                   AND parent.attempt_n=child.attempt_n
                   AND parent.replacement_n=child.replacement_n-1
                 WHERE child.attempt_id=?1 AND parent.state='superseded'",
                params![attempt_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map(Option::flatten)
        })
        .map_err(err)
    }

    /// Check the history of the same numbered phase attempt, even if an outage
    /// or another kind of failure has superseded the immediate predecessor.
    pub fn has_same_strike_grace_replay(
        &self,
        attempt_id: &str,
        code: &str,
    ) -> ConsultStoreResult<bool> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM llm_attempt child JOIN llm_attempt parent
                 ON parent.consult_id=child.consult_id AND parent.phase=child.phase
                   AND parent.round=child.round AND parent.subject_key=child.subject_key
                   AND parent.phase_epoch=child.phase_epoch AND parent.attempt_n=child.attempt_n
                   AND parent.replacement_n<child.replacement_n
                 WHERE child.attempt_id=?1 AND parent.state='superseded'
                   AND CASE WHEN json_valid(parent.error_json) THEN json_extract(parent.error_json,'$.code') END = ?2)",
                params![attempt_id, code],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    pub fn backfill_spec_draft_snapshot(
        &self,
        consult_id: &str,
        snapshot: &SpecDraftSnapshot,
        now: i64,
    ) -> ConsultStoreResult<WriteOnceOutcome<SpecDraftSnapshot>> {
        self.with_conn(|conn| {
            let inserted = conn.execute(
                "INSERT OR IGNORE INTO spec_draft_snapshot
                 (consult_id,draft_path,draft_digest,draft_bytes,created_at)
                 VALUES (?1,?2,?3,?4,?5)",
                params![
                    consult_id,
                    snapshot.draft_path,
                    snapshot.draft_digest,
                    snapshot.draft_bytes,
                    now
                ],
            )?;
            if inserted == 1 {
                return Ok(WriteOnceOutcome::Inserted(snapshot.clone()));
            }
            let stored = conn.query_row(
                "SELECT draft_path,draft_digest,draft_bytes FROM spec_draft_snapshot WHERE consult_id=?1",
                params![consult_id],
                |row| {
                    Ok(SpecDraftSnapshot {
                        draft_path: row.get(0)?,
                        draft_digest: row.get(1)?,
                        draft_bytes: row.get(2)?,
                    })
                },
            )?;
            if stored == *snapshot {
                Ok(WriteOnceOutcome::ExistingIdentical(stored))
            } else {
                Ok(WriteOnceOutcome::ExistingMismatch(stored))
            }
        })
        .map_err(err)
    }
}

fn insert_spec_draft_snapshot_tx(
    tx: &Transaction<'_>,
    input: &CreateConsultInput,
    now: i64,
) -> rusqlite::Result<()> {
    let Some(snapshot) = input.spec_draft_snapshot.as_ref() else {
        return Ok(());
    };
    tx.execute(
        "INSERT INTO spec_draft_snapshot
         (consult_id,draft_path,draft_digest,draft_bytes,created_at)
         VALUES (?1,?2,?3,?4,?5)",
        params![
            input.consult_id,
            snapshot.draft_path,
            snapshot.draft_digest,
            snapshot.draft_bytes,
            now
        ],
    )?;
    Ok(())
}

impl ConsultStore for AlfonsoCoreStore {
    fn get_consult(&self, consult_id: &str) -> ConsultStoreResult<Option<ConsultRecord>> {
        self.with_read(|conn| self.cached_consult_conn(conn, consult_id))
            .map_err(err)
    }

    fn list_consults_by_ids(
        &self,
        consult_ids: &[String],
    ) -> ConsultStoreResult<Vec<ConsultRecord>> {
        if consult_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.with_read(|conn| {
            let placeholders = (1..=consult_ids.len())
                .map(|n| format!("?{n}"))
                .collect::<Vec<_>>()
                .join(",");
            let mut stmt = conn.prepare(&format!(
                "SELECT * FROM consult WHERE consult_id IN ({placeholders})"
            ))?;
            let rows = stmt.query_map(
                rusqlite::params_from_iter(consult_ids.iter()),
                row_to_consult,
            )?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(err)
    }

    fn get_consult_snapshot(
        &self,
        consult_id: &str,
    ) -> ConsultStoreResult<Option<ConsultSnapshot>> {
        self.with_read(|conn| self.cached_consult_snapshot_conn(conn, consult_id, false))
            .map_err(err)
    }

    fn get_consult_drive_snapshot(
        &self,
        consult_id: &str,
    ) -> ConsultStoreResult<Option<ConsultSnapshot>> {
        self.with_read(|conn| self.cached_consult_snapshot_conn(conn, consult_id, true))
            .map_err(err)
    }

    fn record_mechanical_classify_result(
        &self,
        consult_id: &str,
        expected_epoch: i64,
        plan_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>> {
        let plan: Value = serde_json::from_str(plan_json).map_err(err)?;
        if plan.get("route").and_then(Value::as_str) != Some("spec")
            || plan.get("class").and_then(Value::as_str) != Some("SPEC")
        {
            return Err(ConsultStoreError(
                "mechanical classification requires a SPEC plan".into(),
            ));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let eligible: bool = tx.query_row(
                "SELECT EXISTS(
                   SELECT 1 FROM consult
                   WHERE consult_id=?1 AND consult_kind='verdict'
                     AND phase='classify' AND phase_epoch=?2
                 ) AND NOT EXISTS(
                   SELECT 1 FROM llm_attempt
                   WHERE consult_id=?1 AND phase='classify'
                 )",
                params![consult_id, expected_epoch],
                |row| row.get(0),
            )?;
            if !eligible {
                return Ok(FenceOutcome::Lost);
            }
            let attempt_id = format!("mechanical-{consult_id}-classify");
            tx.execute(
                "INSERT OR IGNORE INTO classify_attempt
                 (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at,mechanical)
                 VALUES (?1,?2,NULL,0,?3,?4,1)",
                params![consult_id, plan_json, attempt_id, now],
            )?;
            let stored: (Option<String>, String, bool) = tx.query_row(
                "SELECT plan_json,attempt_id,mechanical!=0
                 FROM classify_attempt WHERE consult_id=?1",
                params![consult_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            if stored != (Some(plan_json.to_string()), attempt_id, true) {
                return Ok(FenceOutcome::Lost);
            }
            let changed = tx.execute(
                "UPDATE consult SET classified_plan_json=?3,updated_at=?4
                 WHERE consult_id=?1 AND consult_kind='verdict'
                   AND phase='classify' AND phase_epoch=?2
                   AND (classified_plan_json IS NULL OR classified_plan_json=?3)",
                params![consult_id, expected_epoch, plan_json, now],
            )?;
            tx.commit_input()?;
            Ok(if changed == 1 {
                FenceOutcome::Applied(())
            } else {
                FenceOutcome::Lost
            })
        })
        .map_err(err)
    }

    fn record_executable_plan(
        &self,
        consult_id: &str,
        expected_epoch: i64,
        plan_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>> {
        self.with_board_input(|conn| {
            let source_plan: Option<String> = conn
                .query_row(
                    "SELECT plan_json FROM classify_attempt WHERE consult_id=?1",
                    params![consult_id],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            let source_plan = source_plan.as_deref();
            let changed = conn.execute(
                "UPDATE consult SET classified_plan_json=?3,updated_at=?4
                 WHERE consult_id=?1 AND consult_kind='verdict' AND phase='classify' AND phase_epoch=?2
                   AND (classified_plan_json IS NULL OR classified_plan_json IN (?3,?5))",
                params![consult_id, expected_epoch, plan_json, now, source_plan],
            )?;
            Ok(if changed == 1 {
                FenceOutcome::Applied(())
            } else {
                FenceOutcome::Lost
            })
        })
        .map_err(err)
    }

    fn transition_consult(
        &self,
        consult_id: &str,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        next_phase: ConsultPhase,
        next_round: i64,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome> {
        if !matches!(
            consult_transition(
                expected_phase,
                get_round(self, consult_id)?,
                next_phase,
                next_round
            ),
            ConsultTransition::Advance { .. }
        ) {
            return Err(ConsultStoreError("illegal consult phase transition".into()));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let changed = tx.execute(
                "UPDATE consult SET phase=?1,round=?2,phase_epoch=phase_epoch+1,updated_at=?3
                 WHERE consult_id=?4 AND consult_kind='verdict' AND phase=?5 AND phase_epoch=?6",
                params![
                    next_phase.token(),
                    next_round,
                    now,
                    consult_id,
                    expected_phase.token(),
                    expected_epoch
                ],
            )?;
            if changed == 0 {
                return Ok(ConsultCasOutcome::Lost);
            }
            if next_phase.is_terminal() {
                crate::consult_pause::close_terminal_consult_pauses_tx(&tx, consult_id, now)?;
                crate::consult_usage::rearm_terminal_usage_backfill(&tx, consult_id)?;
            }
            tx.commit_input()?;
            Ok(ConsultCasOutcome::Applied {
                phase_epoch: expected_epoch + 1,
            })
        })
        .map_err(err)
    }

    fn fail_consult(
        &self,
        consult_id: &str,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        reason: &str,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome> {
        if reason.trim().is_empty() {
            return Err(ConsultStoreError(
                "consult failure reason must not be empty".into(),
            ));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let settled_canceling =
                settle_canceling_attempts_parent_terminal_tx(&tx, consult_id, now)?;
            finish_consult_pauses_and_asks_tx(&tx, consult_id, now)?;
            let changed = tx.execute(
                "UPDATE consult SET phase='failed',round=-1,phase_epoch=phase_epoch+1,
                 terminal_reason=?1,updated_at=?2
                 WHERE consult_id=?3 AND phase=?4 AND phase_epoch=?5
                   AND consult_kind IN ('verdict','spec')",
                params![
                    reason,
                    now,
                    consult_id,
                    expected_phase.token(),
                    expected_epoch
                ],
            )?;
            if changed == 0 {
                return Ok(ConsultCasOutcome::Lost);
            }
            materialize_terminal_usage(&tx, consult_id, "failed", reason, now)?;
            tx.commit_input()?;
            for attempt_id in settled_canceling {
                eprintln!(
                    "[alfonso-core] reap: canceling attempt {attempt_id} settled -> canceled (parent_terminal; consult {consult_id} terminalized)"
                );
            }
            Ok(ConsultCasOutcome::Applied {
                phase_epoch: expected_epoch + 1,
            })
        })
        .map_err(err)
    }

    fn enter_fanout(
        &self,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        panel: &PanelRoundInput,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let consult = get_consult_conn(&tx, &panel.consult_id)?
                .ok_or_else(|| invariant("consult does not exist"))?;
            if consult.kind != ConsultKind::Verdict || !matches!(
                consult_transition(expected_phase, consult.round, ConsultPhase::Fanout, panel.round),
                ConsultTransition::Advance { .. }
            ) || consult.phase.token() != expected_phase.token()
                || consult.phase_epoch != expected_epoch
            {
                return Ok(ConsultCasOutcome::Lost);
            }
            let changed = tx.execute(
                "UPDATE consult SET phase='fanout',round=?1,phase_epoch=phase_epoch+1,
                 fanout_started_at=COALESCE(fanout_started_at,?2),updated_at=?2
                 WHERE consult_id=?3 AND phase=?4 AND phase_epoch=?5",
                params![
                    panel.round,
                    now,
                    panel.consult_id,
                    expected_phase.token(),
                    expected_epoch
                ],
            )?;
            if changed == 0 {
                return Ok(ConsultCasOutcome::Lost);
            }
            let inserted = tx.execute(
                 "INSERT OR IGNORE INTO panel_round
                  (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,
                   shortfall_json,selection_meta_json,created_at)
                  VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                 params![
                     panel.consult_id,
                     panel.round,
                     panel.panel_json,
                     panel.runner_up_json,
                     panel.admission_snapshot_ref,
                     consult.next_unit_seq - 1,
                     panel.shortfall_json,
                     panel.selection_meta_json,
                     now
                 ],
            )?;
            if inserted == 0 {
                // The panel was selected before the gather ran, so the stored row
                // carries the evidence watermark from selection time. Nothing has
                // been sent to a seat yet (the consult is only now entering fanout),
                // so move the watermark to what the seats will actually read.
                tx.execute(
                    "UPDATE panel_round SET evidence_watermark=?1
                     WHERE consult_id=?2 AND round=?3 AND evidence_watermark IS NOT ?1
                       AND NOT EXISTS (
                         SELECT 1 FROM llm_attempt
                         WHERE consult_id=?2 AND phase='fanout' AND round=?3
                       )",
                    params![consult.next_unit_seq - 1, panel.consult_id, panel.round],
                )?;
            }
            tx.commit_input()?;
            Ok(ConsultCasOutcome::Applied {
                phase_epoch: expected_epoch + 1,
            })
        })
        .map_err(err)
    }

    fn record_panel_selection(
        &self,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        panel: &PanelRoundInput,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<bool>> {
        self.record_panel_selection_in_phase(expected_phase.into(), expected_epoch, panel, now)
    }

    fn record_panel_selection_in_phase(
        &self,
        expected_phase: LifecyclePhase,
        expected_epoch: i64,
        panel: &PanelRoundInput,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<bool>> {
        if panel.round < 0 {
            return Err(ConsultStoreError(
                "panel selection has an invalid round".into(),
            ));
        }
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let consult = get_consult_conn(&tx, &panel.consult_id)?
                .ok_or_else(|| invariant("consult does not exist"))?;
            if consult.phase.token() != expected_phase.token() || consult.phase_epoch != expected_epoch {
                return Ok(FenceOutcome::Lost);
            }
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO panel_round
                 (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,
                  shortfall_json,selection_meta_json,created_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                params![
                    panel.consult_id,
                    panel.round,
                    panel.panel_json,
                    panel.runner_up_json,
                    panel.admission_snapshot_ref,
                    consult.next_unit_seq - 1,
                    panel.shortfall_json,
                    panel.selection_meta_json,
                    now,
                ],
            )?;
            tx.commit()?;
            Ok(FenceOutcome::Applied(inserted == 1))
        })
        .map_err(err)
    }

    fn revise_panel_seating(
        &self,
        expected_epoch: i64,
        previous: &PanelRoundRecord,
        panel: &PanelRoundInput,
    ) -> ConsultStoreResult<FenceOutcome<()>> {
        if previous.round != panel.round {
            return Err(ConsultStoreError::invariant(
                "seating revision changes round identity",
            ));
        }
        self.with_conn(|conn| {
            let changed = conn.execute(
                "UPDATE panel_round SET panel_json=?1,shortfall_json=?2,selection_meta_json=?3
                 WHERE consult_id=?4 AND round=?5 AND panel_json=?6
                   AND shortfall_json IS ?7 AND selection_meta_json IS ?8
                   AND EXISTS (SELECT 1 FROM consult c WHERE c.consult_id=?4
                     AND c.phase='fanout' AND c.round=?5 AND c.phase_epoch=?9)",
                params![
                    panel.panel_json,
                    panel.shortfall_json,
                    panel.selection_meta_json,
                    panel.consult_id,
                    panel.round,
                    previous.panel_json,
                    previous.shortfall_json,
                    previous.selection_meta_json,
                    expected_epoch
                ],
            )?;
            Ok(if changed == 1 {
                FenceOutcome::Applied(())
            } else {
                FenceOutcome::Lost
            })
        })
        .map_err(err)
    }

    fn enter_merge(
        &self,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        input: &MergeRoundInput,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let consult = get_consult_conn(&tx, &input.consult_id)?
                .ok_or_else(|| invariant("consult does not exist"))?;
            if consult.kind != ConsultKind::Verdict
                || consult.phase.token() != expected_phase.token()
                || consult.phase_epoch != expected_epoch
                || !matches!(
                    consult_transition(expected_phase, consult.round, ConsultPhase::Merge, input.round),
                    ConsultTransition::Advance { .. }
                )
            {
                return Ok(ConsultCasOutcome::Lost);
            }
            let changed = tx.execute(
                "UPDATE consult SET phase='merge',round=?1,phase_epoch=phase_epoch+1,updated_at=?2
                 WHERE consult_id=?3 AND phase=?4 AND phase_epoch=?5",
                params![
                    input.round,
                    now,
                    input.consult_id,
                    expected_phase.token(),
                    expected_epoch
                ],
            )?;
            if changed == 0 {
                return Ok(ConsultCasOutcome::Lost);
            }
            tx.execute(
                "INSERT INTO merge_round
                 (consult_id,round,resolved_requests_json,budget_json,input_evidence_watermark,created_at)
                 VALUES (?1,?2,?3,?4,?5,?6)",
                params![
                    input.consult_id,
                    input.round,
                    input.resolved_requests_json,
                    input.budget_json,
                    consult.next_unit_seq - 1,
                    now
                ],
            )?;
            for request in &input.requests {
                tx.execute(
                    "INSERT INTO request_execution
                     (consult_id,round,request_key,kind,state,input_evidence_watermark,request_phase_epoch,created_at)
                     VALUES (?1,?2,?3,?4,'pending',?5,?6,?7)",
                    params![
                        input.consult_id,
                        input.round,
                        request.request_key,
                        request.kind.token(),
                        consult.next_unit_seq - 1,
                        expected_epoch + 1,
                        now
                    ],
                )?;
            }
            tx.commit_input()?;
            Ok(ConsultCasOutcome::Applied {
                phase_epoch: expected_epoch + 1,
            })
        })
        .map_err(err)
    }

    fn record_merge_round(&self, input: &MergeRoundInput, now: i64) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let consult = get_consult_conn(&tx, &input.consult_id)?
                .ok_or_else(|| invariant("consult does not exist"))?;
            if consult.kind != ConsultKind::Verdict || consult.phase != LifecyclePhase::Merge || consult.round != input.round {
                return Err(invariant("merge plan does not match live consult phase"));
            }
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO merge_round
                 (consult_id,round,resolved_requests_json,budget_json,input_evidence_watermark,created_at)
                 VALUES (?1,?2,?3,?4,?5,?6)",
                params![
                    input.consult_id,
                    input.round,
                    input.resolved_requests_json,
                    input.budget_json,
                    consult.next_unit_seq - 1,
                    now
                ],
            )?;
            if inserted == 1 {
                for request in &input.requests {
                    tx.execute(
                        "INSERT INTO request_execution
                         (consult_id,round,request_key,kind,state,input_evidence_watermark,request_phase_epoch,created_at)
                         VALUES (?1,?2,?3,?4,'pending',?5,?6,?7)",
                        params![
                            input.consult_id,
                            input.round,
                            request.request_key,
                            request.kind.token(),
                            consult.next_unit_seq - 1,
                            consult.phase_epoch,
                            now
                        ],
                    )?;
                }
            }
            tx.commit()?;
            Ok(inserted == 1)
        })
        .map_err(err)
    }

    fn get_merge_round(
        &self,
        consult_id: &str,
        round: i64,
    ) -> ConsultStoreResult<Option<MergeRoundRecord>> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT round,resolved_requests_json,budget_json,input_evidence_watermark
                 FROM merge_round WHERE consult_id=?1 AND round=?2",
                params![consult_id, round],
                |row| {
                    Ok(MergeRoundRecord {
                        round: row.get(0)?,
                        resolved_requests_json: row.get(1)?,
                        budget_json: row.get(2)?,
                        input_evidence_watermark: row.get(3)?,
                    })
                },
            )
            .optional()
        })
        .map_err(err)
    }

    fn list_request_executions(
        &self,
        consult_id: &str,
        round: i64,
    ) -> ConsultStoreResult<Vec<RequestExecutionRecord>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT round,request_key,kind,state,input_evidence_watermark,unit_ids_json,error_json
                 FROM request_execution WHERE consult_id=?1 AND round=?2 ORDER BY request_key",
            )?;
            let rows = stmt
                .query_map(params![consult_id, round], |row| {
                    let kind: String = row.get(2)?;
                    let state: String = row.get(3)?;
                    Ok(RequestExecutionRecord {
                        round: row.get(0)?,
                        request_key: row.get(1)?,
                        kind: RequestKind::parse(&kind)
                            .ok_or_else(|| invariant(format!("invalid request kind {kind}")))?,
                        state: RequestState::parse(&state)
                            .ok_or_else(|| invariant(format!("invalid request state {state}")))?,
                        input_evidence_watermark: row.get(4)?,
                        unit_ids_json: row.get(5)?,
                        error_json: row.get(6)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn list_panel_rounds(&self, consult_id: &str) -> ConsultStoreResult<Vec<PanelRoundRecord>> {
        self.with_read(|conn| {
            #[cfg(any(test, feature = "test-support"))]
            self.panel_round_history_reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let mut stmt = conn.prepare(
                "SELECT round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,
                 shortfall_json,selection_meta_json FROM panel_round WHERE consult_id=?1 ORDER BY round",
            )?;
            let rows = stmt.query_map(params![consult_id], |row| {
                Ok(PanelRoundRecord {
                    round: row.get(0)?,
                    panel_json: row.get(1)?,
                    runner_up_json: row.get(2)?,
                    admission_snapshot_ref: row.get(3)?,
                    evidence_watermark: row.get(4)?,
                    shortfall_json: row.get(5)?,
                    selection_meta_json: row.get(6)?,
                })
            })?;
            rows.collect()
        })
        .map_err(err)
    }

    fn list_verdicts_by_round(
        &self,
        consult_id: &str,
        round: i64,
    ) -> ConsultStoreResult<Vec<MemberVerdictRecord>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json
                 FROM member_verdict WHERE consult_id=?1 AND round=?2 ORDER BY member_key",
            )?;
            let rows = stmt
                .query_map(params![consult_id, round], |row| {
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
            Ok(rows)
        })
        .map_err(err)
    }

    fn list_verdicts_by_round_grouped_by_slot(
        &self,
        consult_id: &str,
        round: i64,
    ) -> ConsultStoreResult<Vec<SlotVerdictsRecord>> {
        let verdicts = self.list_verdicts_by_round(consult_id, round)?;
        let mut grouped = BTreeMap::<usize, Vec<MemberVerdictRecord>>::new();
        for verdict in verdicts {
            let slot = verdict
                .member_key
                .strip_prefix("slot")
                .and_then(|value| value.split_once(':'))
                .and_then(|(slot, _)| slot.parse::<usize>().ok())
                .ok_or_else(|| {
                    ConsultStoreError(format!(
                        "member key has no slot prefix: {}",
                        verdict.member_key
                    ))
                })?;
            grouped.entry(slot).or_default().push(verdict);
        }
        Ok(grouped
            .into_iter()
            .map(|(slot, verdicts)| SlotVerdictsRecord { slot, verdicts })
            .collect())
    }

    fn prepare_llm_attempt(
        &self,
        input: &PrepareLlmAttemptInput,
        now: i64,
    ) -> ConsultStoreResult<WriteOnceOutcome<LlmAttemptRecord>> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            // Member model changes are replacements too, not only same-strike
            // cancel-grace replays. Carry the slot's count across rounds, and
            // increment it only when the member route changes. An idempotent
            // prepare keeps the number already assigned to that attempt.
            let replacement_n = if input.phase == ConsultPhase::Fanout
                && input.subject_key.starts_with("slot")
                && input.subject_key.contains(':')
            {
                let existing = tx.query_row("SELECT replacement_n FROM llm_attempt WHERE attempt_id=?1",
                    [&input.attempt_id], |row| row.get::<_, i64>(0)).optional()?;
                if let Some(n) = existing { n } else {
                    let prefix = format!("{}:%", input.subject_key.split_once(':').unwrap().0);
                    let last = tx.query_row(
                        "SELECT subject_key,replacement_n FROM llm_attempt
                         WHERE consult_id=?1 AND phase='fanout' AND subject_key LIKE ?2
                         ORDER BY round DESC,created_at DESC,attempt_n DESC,replacement_n DESC LIMIT 1",
                        params![input.consult_id, prefix],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                    ).optional()?;
                    last.map_or(0, |(subject, n)| n + i64::from(subject != input.subject_key))
                }
            } else { 0 };
            let outcome = prepare_attempt_tx(&tx, input, replacement_n, now)?;
            tx.commit()?;
            Ok(outcome)
        })
        .map_err(err)
    }

    fn get_llm_attempt(&self, attempt_id: &str) -> ConsultStoreResult<Option<LlmAttemptRecord>> {
        self.with_read(|conn| get_attempt_conn(conn, attempt_id))
            .map_err(err)
    }

    fn get_llm_attempt_payload(&self, attempt_id: &str) -> ConsultStoreResult<Option<String>> {
        attempt_reads::payload(self, attempt_id)
    }

    fn is_llm_attempt_sent(&self, attempt_id: &str) -> ConsultStoreResult<bool> {
        attempt_reads::is_sent(self, attempt_id)
    }

    fn get_llm_attempt_by_session(
        &self,
        session_id: &str,
    ) -> ConsultStoreResult<Option<LlmAttemptRecord>> {
        self.with_read(|conn| get_attempt_by_session_conn(conn, session_id))
            .map_err(err)
    }

    fn record_attempt_usage(
        &self,
        attempt_id: &str,
        usage_json: Option<&str>,
        _now: i64,
    ) -> ConsultStoreResult<bool> {
        let Some(usage_json) = usage_json else {
            return Ok(false);
        };
        self.with_conn(|conn| {
            let changed = conn.execute(
                "UPDATE llm_attempt SET usage_json=?2
                 WHERE attempt_id=?1 AND usage_json IS NULL",
                params![attempt_id, usage_json],
            )?;
            if changed == 0 && attempt_reads::lean(conn, attempt_id)?.is_none() {
                return Err(invariant("llm attempt does not exist"));
            }
            Ok(changed == 1)
        })
        .map_err(err)
    }

    fn record_attempt_error(
        &self,
        attempt_id: &str,
        error_json: &str,
        _now: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            let changed = conn.execute(
                "UPDATE llm_attempt SET error_json=CASE
                    WHEN json_extract(registry_context_json,'$.replyRepair.attemptId')=?1
                    THEN json_set(?2,'$.replyRepair',json_remove(json_extract(registry_context_json,'$.replyRepair'),'$.request','$.originalUsage'))
                    ELSE ?2 END
                 WHERE attempt_id=?1 AND error_json IS NULL",
                params![attempt_id, error_json],
            )?;
            if changed == 0 && attempt_reads::lean(conn, attempt_id)?.is_none() {
                return Err(invariant("llm attempt does not exist"));
            }
            Ok(changed == 1)
        })
        .map_err(err)
    }

    fn reject_llm_attempt_reply(
        &self,
        attempt_id: &str,
        error_json: &str,
        rejected_text: Option<&str>,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<LlmAttemptRecord>> {
        // A successfully read terminal length/no-answer result supersedes a
        // provisional probe error. Other reply rejections keep the first cause.
        let terminal_output_exhaustion = serde_json::from_str::<Value>(error_json)
            .ok()
            .is_some_and(|error| error["code"] == "output_exhausted_without_answer");
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let attempt = attempt_reads::lean(&tx, attempt_id)?
                .ok_or_else(|| invariant("llm attempt does not exist"))?;
            if !matches!(
                llm_attempt_transition(attempt.state, AttemptTrigger::ReplyRejected),
                AttemptTransition::Advance(LlmAttemptState::Failed)
            ) {
                return Err(invariant("illegal reply rejection transition"));
            }
            if !attempt_fence(&tx, &attempt)? {
                return Ok(FenceOutcome::Lost);
            }
            let changed = tx.execute(
                "UPDATE llm_attempt SET state='failed',error_json=CASE
                    WHEN json_extract(registry_context_json,'$.replyRepair.attemptId')=?1
                    THEN json_set(?2,'$.replyRepair',json_remove(json_extract(registry_context_json,'$.replyRepair'),'$.request','$.originalUsage'))
                    WHEN ?5 THEN ?2 ELSE COALESCE(error_json,?2) END,
                 rejected_text=COALESCE(rejected_text,?3),settled_at=?4,next_action_at=?4
                 WHERE attempt_id=?1 AND state IN ('sent','canceling')",
                params![attempt_id, error_json, rejected_text, now, terminal_output_exhaustion],
            )?;
            if changed == 0 {
                return Ok(FenceOutcome::Lost);
            }
            let stored = attempt_reads::lean(&tx, attempt_id)?.unwrap();
            tx.commit()?;
            Ok(FenceOutcome::Applied(stored))
        })
        .map_err(err)
    }

    fn transition_llm_attempt(
        &self,
        attempt_id: &str,
        trigger: AttemptTrigger,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<LlmAttemptRecord>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let attempt = attempt_reads::lean(&tx, attempt_id)?
                .ok_or_else(|| invariant("llm attempt does not exist"))?;
            let next = match llm_attempt_transition(attempt.state, trigger) {
                AttemptTransition::Advance(next) => next,
                AttemptTransition::Illegal => {
                    return Err(invariant("illegal llm attempt transition"))
                }
            };
            if matches!(trigger, AttemptTrigger::SendAcknowledged) && !attempt_fence(&tx, &attempt)?
            {
                return Ok(FenceOutcome::Lost);
            }
            if matches!(
                trigger,
                AttemptTrigger::ReplyAccepted | AttemptTrigger::SuccessorInserted
            ) {
                return Err(invariant(
                    "atomic settlement API required for this transition",
                ));
            }
            let changed = tx.execute(
                "UPDATE llm_attempt SET state=?2,
                 sent_at=CASE WHEN ?2='sent' THEN ?3 ELSE sent_at END,
                 error_json=CASE WHEN ?2='sent' AND json_valid(error_json) AND json_type(error_json,'$.routingWait')='object' THEN CASE WHEN json_extract(error_json,'$.send_outcome')='unknown' THEN json_remove(error_json,'$.routingWait') ELSE NULL END ELSE error_json END,
                 settled_at=CASE WHEN ?2 IN ('failed','dead') THEN ?3 ELSE settled_at END,
                 next_action_at=?3 WHERE attempt_id=?1 AND state=?4",
                params![attempt_id, next.token(), now, attempt.state.token()],
            )?;
            if changed == 0 {
                return Ok(FenceOutcome::Lost);
            }
            let stored = attempt_reads::lean(&tx, attempt_id)?.unwrap();
            if matches!(trigger, AttemptTrigger::SendAcknowledged) && stored.sent_at.is_none() {
                return Err(invariant("send acknowledgement must stamp sent_at"));
            }
            tx.commit()?;
            Ok(FenceOutcome::Applied(stored))
        })
        .map_err(err)
    }

    fn fail_llm_attempt_send(
        &self,
        attempt_id: &str,
        error_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<LlmAttemptRecord>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let attempt = attempt_reads::lean(&tx, attempt_id)?
                .ok_or_else(|| invariant("llm attempt does not exist"))?;
            if !matches!(
                llm_attempt_transition(attempt.state, AttemptTrigger::SendRejected),
                AttemptTransition::Advance(LlmAttemptState::Failed)
            ) {
                return Err(invariant("illegal llm attempt transition"));
            }
            if !attempt_fence(&tx, &attempt)? {
                return Ok(FenceOutcome::Lost);
            }
            let changed = tx.execute(
                "UPDATE llm_attempt SET state='failed',error_json=?2,settled_at=?3,next_action_at=?3
                 WHERE attempt_id=?1 AND state='prepared'",
                params![attempt_id, error_json, now],
            )?;
            if changed == 0 {
                return Ok(FenceOutcome::Lost);
            }
            let stored = attempt_reads::lean(&tx, attempt_id)?.unwrap();
            tx.commit()?;
            Ok(FenceOutcome::Applied(stored))
        })
        .map_err(err)
    }

    fn reschedule_llm_attempt(
        &self,
        attempt_id: &str,
        next_action_at: i64,
        _now: i64,
    ) -> ConsultStoreResult<bool> {
        runner_outage::reschedule(self, attempt_id, next_action_at)
    }

    fn refresh_llm_attempt(
        &self,
        attempt_id: &str,
        next_action_at: i64,
        _now: i64,
    ) -> ConsultStoreResult<bool> {
        loop {
            let clock = self
                .with_read(|conn| {
                    let sql = if self.consult_snapshot_indexes_ready_conn(conn)? {
                        REFRESH_ATTEMPT_CLOCK_COVERING_SQL
                    } else {
                        REFRESH_ATTEMPT_CLOCK_SQL
                    };
                    attempt_refresh_clock(conn, sql, attempt_id)
                })
                .map_err(err)?;
            let Some(clock) = clock else {
                return Ok(false);
            };
            let (state, next, probes) = &clock;
            if !matches!(state.as_str(), "prepared" | "sent") {
                return Ok(false);
            }
            if *next == next_action_at && *probes == 0 {
                return Ok(true);
            }
            // If another writer moved the clock or settled the attempt, decide
            // again from the new state without holding the writer connection.
            if self
                .with_conn(|conn| {
                    refresh_attempt_after_preflight(conn, attempt_id, next_action_at, &clock)
                })
                .map_err(err)?
            {
                return Ok(true);
            }
        }
    }

    fn claim_llm_attempt_reply_continuation(
        &self,
        attempt_id: &str,
        key: &str,
        marker_json: &str,
        _now: i64,
    ) -> ConsultStoreResult<bool> {
        if key.is_empty() || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(ConsultStoreError(
                "reply continuation key must be a plain identifier".into(),
            ));
        }
        let path = format!("$.{key}");
        self.with_conn(|conn| {
            // One statement both tests and takes the claim, so two drives racing on
            // the same attempt cannot both send a continuation.
            let changed = conn.execute(
                "UPDATE llm_attempt
                 SET registry_context_json=json_set(COALESCE(registry_context_json,'{}'),?2,json(?3))
                 WHERE attempt_id=?1 AND state='sent'
                   AND json_extract(COALESCE(registry_context_json,'{}'),?2 || '.attemptId') IS NOT ?1",
                params![attempt_id, path, marker_json],
            )?;
            if changed == 0 && attempt_reads::lean(conn, attempt_id)?.is_none() {
                return Err(invariant("llm attempt does not exist"));
            }
            Ok(changed == 1)
        })
        .map_err(err)
    }

    fn begin_canceling(
        &self,
        expected: &LlmAttemptRecord,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<LlmAttemptRecord>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let attempt_id = &expected.attempt_id;
            let attempt = attempt_reads::lean(&tx, attempt_id)?
                .ok_or_else(|| invariant("llm attempt does not exist"))?;
            // A continuation can resume a due row while its old status probe is in flight.
            // Cancellation belongs to the observed turn, not just the row ID.
            let context = |row: &LlmAttemptRecord| {
                row.registry_context_json.as_deref()
                    .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                    .unwrap_or_default()
            };
            let current_context = context(&attempt);
            let expected_context = context(expected);
            let same_turn = catalog_hold::TURN_KEYS
                .into_iter().all(|key| ["sendId", "claimedAt", "continuationSeq"].into_iter()
                    .all(|field| current_context[key][field] == expected_context[key][field]));
            if attempt.state != expected.state
                || attempt.send_id != expected.send_id || !same_turn {
                return Ok(FenceOutcome::Lost);
            }
            if attempt.state == LlmAttemptState::Canceling {
                return Ok(FenceOutcome::Applied(attempt));
            }
            if !matches!(
                llm_attempt_transition(attempt.state, AttemptTrigger::BeginCancellation),
                AttemptTransition::Advance(LlmAttemptState::Canceling)
            ) {
                return Err(invariant("illegal llm attempt transition"));
            }
            let changed = tx.execute(
                "UPDATE llm_attempt SET state='canceling',cancel_requested_at=COALESCE(cancel_requested_at,?2),
                 next_action_at=?2 WHERE attempt_id=?1 AND state=?3
                 AND registry_context_json IS ?4",
                params![attempt_id, now, expected.state.token(), attempt.registry_context_json],
            )?;
            if changed == 0 {
                return Ok(FenceOutcome::Lost);
            }
            let stored = attempt_reads::lean(&tx, attempt_id)?.unwrap();
            tx.commit()?;
            Ok(FenceOutcome::Applied(stored))
        })
        .map_err(err)
    }

    fn mark_cancel_attempted(
        &self,
        attempt_id: &str,
        cancel_grace_at: i64,
        next_action_at: i64,
        _now: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE llm_attempt SET cancel_grace_at=COALESCE(cancel_grace_at,?2),
                 next_action_at=?3,probe_attempts=probe_attempts+1
                 WHERE attempt_id=?1 AND state='canceling'",
                params![attempt_id, cancel_grace_at, next_action_at],
            )? == 1)
        })
        .map_err(err)
    }

    fn settle_canceling(
        &self,
        attempt_id: &str,
        disposition: ProbeDisposition,
        now: i64,
    ) -> ConsultStoreResult<LlmAttemptRecord> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let attempt = attempt_reads::lean(&tx, attempt_id)?
                .ok_or_else(|| invariant("llm attempt does not exist"))?;
            let (trigger, state, error_json) = match disposition {
                ProbeDisposition::ConfirmedTerminal => (
                    AttemptTrigger::ConfirmedTerminalNoOutput,
                    LlmAttemptState::Failed,
                    json!({"code":"confirmed_terminal_no_output"}).to_string(),
                ),
                ProbeDisposition::Active
                | ProbeDisposition::Unknown
                | ProbeDisposition::NoMatchingRun => (
                    AttemptTrigger::GraceExpiredWithoutProof,
                    LlmAttemptState::Dead,
                    if attempt.phase == ConsultPhase::Fanout
                        && is_panel_member_subject(&attempt.subject_key)
                    {
                        json!({"code":"member_outcome_unknown"}).to_string()
                    } else {
                        json!({"code":"outcome_unknown_active"}).to_string()
                    },
                ),
            };
            if !matches!(
                llm_attempt_transition(attempt.state, trigger),
                AttemptTransition::Advance(_)
            ) {
                return Err(invariant("illegal llm attempt transition"));
            }
            tx.execute(
                "UPDATE llm_attempt SET state=?2,error_json=COALESCE(error_json,?3),settled_at=?4,next_action_at=?4
                  WHERE attempt_id=?1 AND state='canceling'",
                params![attempt_id, state.token(), error_json, now],
            )?;
            tx.execute(
                "UPDATE evidence_staging SET retired_at=?2 WHERE attempt_id=?1 AND retired_at IS NULL",
                params![attempt_id, now],
            )?;
            let consult = get_consult_conn(&tx, &attempt.consult_id)?
                .ok_or_else(|| invariant("consult does not exist"))?;
            let live_match = !consult.phase.is_terminal() && attempt_phase_matches(&consult, attempt.phase, attempt.round, attempt.phase_epoch);
            let reroutable_sidekick = matches!(
                attempt.phase,
                ConsultPhase::Classify | ConsultPhase::Gather
            ) || (attempt.phase == ConsultPhase::Merge && !attempt.subject_key.is_empty());
            if state == LlmAttemptState::Dead
                && live_match
                && (!reroutable_sidekick || attempt.attempt_n >= MAX_ATTEMPT_N)
            {
                apply_phase_fallback(&tx, &attempt, now)?;
            } else if !consult.phase.is_terminal() && !live_match {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: stale consult attempt disposition attempt_id={} attempt_epoch={} live_epoch={}; settling attempt only",
                    attempt.attempt_id, attempt.phase_epoch, consult.phase_epoch
                );
            }
            let stored = attempt_reads::lean(&tx, attempt_id)?.unwrap();
            tx.commit()?;
            Ok(stored)
        })
        .map_err(err)
    }

    fn fail_canceling_after_grace(
        &self,
        attempt_id: &str,
        error_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<LlmAttemptRecord>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let attempt = attempt_reads::lean(&tx, attempt_id)?
                .ok_or_else(|| invariant("llm attempt does not exist"))?;
            if !matches!(
                llm_attempt_transition(attempt.state, AttemptTrigger::ConfirmedTerminalNoOutput),
                AttemptTransition::Advance(LlmAttemptState::Failed)
            ) {
                return Ok(FenceOutcome::Lost);
            }
            if !attempt_fence(&tx, &attempt)? {
                return Ok(FenceOutcome::Lost);
            }
            let changed = tx.execute(
                "UPDATE llm_attempt SET state='failed',error_json=COALESCE(error_json,?2),settled_at=?3,next_action_at=?3
                 WHERE attempt_id=?1 AND state='canceling'",
                params![attempt_id, error_json, now],
            )?;
            if changed == 0 {
                return Ok(FenceOutcome::Lost);
            }
            tx.execute(
                "UPDATE evidence_staging SET retired_at=?2 WHERE attempt_id=?1 AND retired_at IS NULL",
                params![attempt_id, now],
            )?;
            let stored = attempt_reads::lean(&tx, attempt_id)?.expect("updated attempt exists");
            tx.commit()?;
            Ok(FenceOutcome::Applied(stored))
        })
        .map_err(err)
    }

    fn settle_canceling_attempts_on_terminal_consults(
        &self,
        now: i64,
    ) -> ConsultStoreResult<Vec<(String, String)>> {
        recovery_census::settle_legacy_canceling_attempts(self, now)
    }

    fn list_parent_terminal_runs_to_cancel(
        &self,
        settled_since: i64,
        limit: usize,
    ) -> ConsultStoreResult<Vec<LlmAttemptRecord>> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(&format!(
                "{SELECT_ATTEMPT_LEAN} {PARENT_TERMINAL_CANCEL_SUFFIX}"
            ))?;
            let rows = stmt
                .query_map(
                    params![settled_since, i64::try_from(limit).unwrap_or(i64::MAX)],
                    row_to_attempt_lean,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn mark_parent_terminal_run_cancel_sent(
        &self,
        attempt_id: &str,
        now: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE llm_attempt SET cancel_grace_at=?2
                 WHERE attempt_id=?1 AND cancel_grace_at IS NULL
                   AND (state='canceled' OR (state='superseded'
                        AND json_extract(error_json,'$.phase_advanced')=1))",
                params![attempt_id, now],
            )? == 1)
        })
        .map_err(err)
    }

    fn create_successor(
        &self,
        predecessor_id: &str,
        successor: &PrepareLlmAttemptInput,
        carry_recorded_items: bool,
        now: i64,
    ) -> ConsultStoreResult<Option<LlmAttemptRecord>> {
        successor::create(self, predecessor_id, successor, carry_recorded_items, now)
    }

    fn apply_attempt_fallback(
        &self,
        attempt_id: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let attempt = attempt_reads::lean(&tx, attempt_id)?
                .ok_or_else(|| invariant("attempt does not exist"))?;
            let consult = get_consult_conn(&tx, &attempt.consult_id)?
                .ok_or_else(|| invariant("consult does not exist"))?;
            if !matches!(
                attempt.state,
                LlmAttemptState::Failed | LlmAttemptState::Dead
            ) || consult.phase.is_terminal()
                || !attempt_phase_matches(
                    &consult,
                    attempt.phase,
                    attempt.round,
                    attempt.phase_epoch,
                )
            {
                return Ok(FenceOutcome::Lost);
            }
            apply_phase_fallback(&tx, &attempt, now)?;
            tx.commit()?;
            Ok(FenceOutcome::Applied(()))
        })
        .map_err(err)
    }

    fn record_classify_result(
        &self,
        attempt_id: &str,
        plan_json: Option<&str>,
        failure_json: Option<&str>,
        applied_default: bool,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let attempt = attempt_reads::lean(&tx, attempt_id)?
                .ok_or_else(|| invariant("attempt does not exist"))?;
            let classify_kind = attempt_kind_matches(&tx, &attempt, ConsultKind::Verdict)?;
            if !classify_kind || attempt.phase != ConsultPhase::Classify
                || !matches!(attempt.state, LlmAttemptState::Sent | LlmAttemptState::Canceling)
                || !attempt_fence(&tx, &attempt)?
            {
                return Ok(FenceOutcome::Lost);
            }
            require_reply_transition(&attempt)?;
            if plan_json.is_some() == failure_json.is_some() {
                return Err(invariant("classify result requires exactly one result branch"));
            }
            tx.execute(
                "INSERT OR IGNORE INTO classify_attempt
                 (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at)
                 VALUES (?1,?2,?3,?4,?5,?6)",
                params![
                    attempt.consult_id,
                    plan_json,
                    failure_json,
                    applied_default as i64,
                    attempt_id,
                    now
                ],
            )?;
            let stored: (Option<String>, Option<String>, bool, String) = tx.query_row(
                "SELECT plan_json,failure_json,applied_default,attempt_id FROM classify_attempt WHERE consult_id=?1",
                params![attempt.consult_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get::<_, i64>(2)? != 0, row.get(3)?)),
            )?;
            if stored
                != (
                    plan_json.map(str::to_string),
                    failure_json.map(str::to_string),
                    applied_default,
                    attempt_id.to_string(),
                )
            {
                strict_mismatch("classify_attempt", &attempt.consult_id);
            }
            tx.execute(
                "UPDATE consult SET classified_plan_json=?2,updated_at=?3 WHERE consult_id=?1",
                params![attempt.consult_id, stored.0.as_deref(), now],
            )?;
            tx.execute(
                "UPDATE llm_attempt SET state='replied',result_ref='classify_attempt',settled_at=?2,next_action_at=?2
                 WHERE attempt_id=?1 AND state IN ('sent','canceling')",
                params![attempt_id, now],
            )?;
            tx.commit_input()?;
            Ok(FenceOutcome::Applied(()))
        })
        .map_err(err)
    }

    fn complete_pending_evidence(
        &self,
        consult_id: &str,
        head_sha: &str,
        revision: Option<&str>,
        includes_json: &str,
        prompt_json: &str,
        now: i64,
    ) -> ConsultStoreResult<()> {
        self.with_board_input(|conn| {
            conn.execute(
                "UPDATE consult SET evidence_head_sha=NULLIF(?2,''), evidence_ref=?3,
                 evidence_includes_json=?4, prompt_json=?5, updated_at=?6
                 WHERE consult_id=?1 AND phase='classify'
                 AND json_type(prompt_json,'$.pendingEvidence') IS NOT NULL",
                params![
                    consult_id,
                    head_sha,
                    revision,
                    includes_json,
                    prompt_json,
                    now
                ],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    fn record_package_ceiling_estimate(
        &self,
        consult_id: &str,
        estimate: &PackageCeilingEstimate,
        now: i64,
    ) -> ConsultStoreResult<PackageCeilingEstimate> {
        if !ConsultClass::parse_alias(&estimate.class)
            .is_some_and(|class| class.canonical_name() == estimate.class)
        {
            return Err(ConsultStoreError::invariant(
                "capacity estimate class is not canonical",
            ));
        }
        self.with_board_input(|conn| {
            let path = format!("$.packageCeilingEstimates.{}", estimate.class);
            let raw = serde_json::to_string(estimate).map_err(invariant)?;
            // Older consults may store the request as a bare string rather than an
            // envelope object. There is nowhere to keep the estimate, so it is used
            // once and measured again next time, as before estimates were kept.
            let stored: Option<String> = conn
                .query_row(
                    "UPDATE consult SET prompt_json=json_insert(prompt_json,?2,json(?3)),updated_at=?4
                     WHERE consult_id=?1 AND json_valid(prompt_json)
                       AND json_type(prompt_json)='object'
                     RETURNING json_extract(prompt_json,?2)",
                    params![consult_id, path, raw, now],
                    |row| row.get(0),
                )
                .optional()?;
            match stored {
                Some(stored) => serde_json::from_str(&stored).map_err(invariant),
                None => Ok(estimate.clone()),
            }
        })
        .map_err(err)
    }

    fn pin_evidence_head_sha(
        &self,
        consult_id: &str,
        candidate_sha: &str,
        now: i64,
    ) -> ConsultStoreResult<String> {
        if candidate_sha.len() < 12 || candidate_sha.chars().any(|ch| !ch.is_ascii_hexdigit()) {
            return Err(ConsultStoreError(
                "evidence head SHA must contain at least 12 hexadecimal characters".into(),
            ));
        }
        self.with_board_input(|conn| {
            let changed = conn.execute(
                "UPDATE consult SET evidence_head_sha=?2,updated_at=?3
                 WHERE consult_id=?1 AND evidence_head_sha IS NULL AND phase NOT IN ('done','failed','superseded')",
                params![consult_id, candidate_sha, now],
            )?;
            let pinned = conn
                .query_row(
                    "SELECT evidence_head_sha FROM consult WHERE consult_id=?1",
                    params![consult_id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()?
                .flatten()
                .ok_or_else(|| {
                    if changed == 0 {
                        invariant("consult is missing, terminal, or has no evidence snapshot pin")
                    } else {
                        invariant("evidence snapshot pin was not readable after update")
                    }
                })?;
            Ok(pinned)
        })
        .map_err(err)
    }

    fn record_evidence_mixed_snapshot(
        &self,
        consult_id: &str,
        detail: &str,
        now: i64,
    ) -> ConsultStoreResult<String> {
        if detail.trim().is_empty() {
            return Err(ConsultStoreError(
                "mixed-snapshot evidence detail must not be empty".into(),
            ));
        }
        self.with_board_input(|conn| {
            conn.execute(
                "UPDATE consult SET evidence_mixed_snapshot=COALESCE(evidence_mixed_snapshot,?2),updated_at=?3
                 WHERE consult_id=?1",
                params![consult_id, detail, now],
            )?;
            conn.query_row(
                "SELECT evidence_mixed_snapshot FROM consult WHERE consult_id=?1",
                params![consult_id],
                |row| row.get::<_, Option<String>>(0),
            )?
            .ok_or_else(|| invariant("mixed-snapshot evidence detail was not persisted"))
        })
        .map_err(err)
    }

    fn record_partition_planning_decision(
        &self,
        consult_id: &str,
        decision: &PartitionPlanningDecision,
        now: i64,
    ) -> ConsultStoreResult<WriteOnceOutcome<PartitionPlanningDecisionRecord>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let canonical_json = decision.canonical_json();
            let digest = decision.canonical_digest();
            if let PartitionPlanningDecision::Promoted { plan } = decision {
                if !plan.has_valid_digest() || plan.partitions.len() < 2 {
                    return Err(invariant("promoted planning decision has an invalid plan"));
                }
            }
            if let Some(existing) = planning_decision_conn(&tx, consult_id)? {
                if existing.digest != digest || existing.decision.canonical_json() != canonical_json
                {
                    return Err(invariant(
                        "partition planning decision digest mismatch; preserving first write",
                    ));
                }
                return Ok(WriteOnceOutcome::ExistingIdentical(existing));
            }
            let eligible: i64 = tx.query_row(
                "SELECT COUNT(*) FROM consult c
                 WHERE c.consult_id=?1 AND c.consult_kind='verdict'
                   AND c.consult_role='standalone' AND c.phase='classify'
                   AND EXISTS (SELECT 1 FROM classify_attempt a WHERE a.consult_id=c.consult_id)",
                params![consult_id],
                |row| row.get(0),
            )?;
            if eligible != 1 {
                return Err(invariant(
                    "partition planning decision requires a classified standalone verdict consult",
                ));
            }
            let outcome_kind = match decision {
                PartitionPlanningDecision::Promoted { .. } => "promoted",
                PartitionPlanningDecision::Monolithic { .. } => "monolithic",
            };
            tx.execute(
                "INSERT INTO partition_planning_decision
                 (consult_id,outcome_kind,outcome_json,outcome_digest,created_at)
                 VALUES (?1,?2,?3,?4,?5)",
                params![consult_id, outcome_kind, canonical_json, digest, now],
            )?;
            let inserted = planning_decision_conn(&tx, consult_id)?
                .ok_or_else(|| invariant("planning decision insert disappeared"))?;
            tx.commit()?;
            Ok(WriteOnceOutcome::Inserted(inserted))
        })
        .map_err(err)
    }

    fn get_partition_planning_decision(
        &self,
        consult_id: &str,
    ) -> ConsultStoreResult<Option<PartitionPlanningDecisionRecord>> {
        self.with_conn(|conn| planning_decision_conn(conn, consult_id))
            .map_err(err)
    }

    fn classified_plan_json(&self, consult_id: &str) -> ConsultStoreResult<Option<String>> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT classified_plan_json FROM consult WHERE consult_id=?1",
                params![consult_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map(Option::flatten)
        })
        .map_err(err)
    }

    fn promote_to_partition_parent(
        &self,
        consult_id: &str,
        expected_epoch: i64,
        now: i64,
    ) -> ConsultStoreResult<PartitionPromotionOutcome> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let decision = planning_decision_conn(&tx, consult_id)?
                .ok_or_else(|| invariant("partition planning decision does not exist"))?;
            let PartitionPlanningDecision::Promoted { plan } = decision.decision else {
                return Err(invariant("monolithic planning decision cannot be promoted"));
            };
            if !plan.has_valid_digest() || plan.partitions.len() < 2 {
                return Err(invariant("stored partition plan digest is invalid"));
            }
            let Some(consult) = get_consult_conn(&tx, consult_id)? else {
                return Err(invariant("consult does not exist"));
            };
            if consult.kind != ConsultKind::Verdict
                || consult.role != ConsultRole::Standalone
                || consult.phase != LifecyclePhase::Classify
                || consult.phase_epoch != expected_epoch
            {
                return Ok(PartitionPromotionOutcome::Lost);
            }
            let mut partition_ids = HashSet::new();
            for partition in &plan.partitions {
                if !partition_ids.insert(partition.partition_id) {
                    return Err(invariant("partition plan repeats a partition id"));
                }
                let fence_json = serde_json::to_string(&partition.file_fence).map_err(invariant)?;
                let what_changed_json =
                    serde_json::to_string(&partition.what_changed).map_err(invariant)?;
                tx.execute(
                    "INSERT INTO consult_partition
                     (parent_consult_id,partition_id,generation,fence_json,fence_digest,
                      estimated_input_tokens,what_changed_json,splitter_basis,
                      graph_coverage_basis_points,plan_digest,active,lineage_json,created_at)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,1,'[]',?11)",
                    params![
                        consult_id,
                        partition.partition_id,
                        partition.generation,
                        fence_json,
                        partition.fence_digest,
                        i64::try_from(partition.estimated_input_tokens).map_err(|_| invariant(
                            "partition token estimate exceeds SQLite range"
                        ))?,
                        what_changed_json,
                        plan.splitter_basis.token(),
                        plan.graph_coverage.basis_points,
                        plan.plan_digest,
                        now,
                    ],
                )?;
            }
            let changed = tx.execute(
                "UPDATE consult
                 SET consult_role='partition_parent',phase='plan',phase_epoch=phase_epoch+1,
                     round=-1,updated_at=?3
                 WHERE consult_id=?1 AND consult_kind='verdict'
                   AND consult_role='standalone' AND phase='classify' AND phase_epoch=?2",
                params![consult_id, expected_epoch, now],
            )?;
            if changed != 1 {
                return Ok(PartitionPromotionOutcome::Lost);
            }
            let phase_epoch = expected_epoch + 1;
            tx.commit_input()?;
            Ok(PartitionPromotionOutcome::Applied { phase_epoch })
        })
        .map_err(err)
    }

    fn create_partition_child(
        &self,
        input: &CreatePartitionChildInput,
        now: i64,
    ) -> ConsultStoreResult<PartitionCreateOutcome<PartitionChildRecord>> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let parent = get_consult_conn(&tx, &input.parent_consult_id)?
                .ok_or_else(|| invariant("partition parent does not exist"))?;
            if parent.kind != ConsultKind::Verdict
                || parent.role != ConsultRole::PartitionParent
                || parent.phase.is_terminal()
            {
                return Err(invariant(
                    "partition child requires an active partition parent",
                ));
            }
            let child_id = format!(
                "{}-p{}-g{}",
                input.parent_consult_id, input.partition_id, input.generation
            );
            let partition: (String, String, Option<String>) = tx
                .query_row(
                    "SELECT fence_json,plan_digest,child_consult_id FROM consult_partition
                     WHERE parent_consult_id=?1 AND partition_id=?2 AND generation=?3 AND active=1",
                    params![
                        input.parent_consult_id,
                        input.partition_id,
                        input.generation
                    ],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?
                .ok_or_else(|| invariant("active partition does not exist"))?;
            if input.envelope.parent_plan_digest != partition.1 {
                return Err(invariant(
                    "seeded envelope does not name the stored parent plan",
                ));
            }
            let envelope_json = input.envelope.canonical_json();
            let envelope_digest = input.envelope.canonical_digest();
            if let Some(existing_child_id) = partition.2 {
                if existing_child_id != child_id {
                    return Err(invariant("partition is already bound to a different child"));
                }
                let existing = partition_child_conn(&tx, &child_id)?
                    .ok_or_else(|| invariant("partition child binding is incomplete"))?;
                if existing.envelope_digest != envelope_digest
                    || existing.envelope.canonical_json() != envelope_json
                {
                    return Err(invariant(
                        "seeded plan envelope digest mismatch; preserving first write",
                    ));
                }
                return Ok(PartitionCreateOutcome::Existing(existing));
            }
            if get_consult_conn(&tx, &child_id)?.is_some() {
                return Err(invariant(
                    "deterministic partition child id is already occupied",
                ));
            }
                tx.execute(
                    "INSERT INTO consult
                     (consult_id,consult_kind,consult_role,parent_consult_id,partition_id,
                       partition_generation,caller_kind,caller_session,caller_directory,prompt_json,panel_context,
                       resolved_scope_json,roster_json,selection_mode,effective_config_json,
                      available_models_json,exclude_route_keys_json,subscription_keys_json,
                       caller_provider_id,caller_harness,evidence_head_sha,evidence_ref,evidence_includes_json,
                       phase,phase_epoch,round,created_at,updated_at,
                       caller_origin_dir,caller_project_id,caller_project_id_provisional,
                      caller_project_id_provisional_since)
                     SELECT ?1,'verdict','partition_child',?2,?3,?4,'internal_partition',NULL,
                               ?5,?6,panel_context,?7,?8,?9,?10,?11,?12,?13,?14,?15,
                               evidence_head_sha,evidence_ref,evidence_includes_json,'gather',0,-1,?16,?16,
                               caller_origin_dir,caller_project_id,caller_project_id_provisional,
                              caller_project_id_provisional_since
                     FROM consult WHERE consult_id = ?2",
                    params![
                        child_id,
                        input.parent_consult_id,
                        input.partition_id,
                        input.generation,
                        directory_key(&parent.caller_directory),
                        parent.prompt_json,
                        partition.0,
                        parent.roster_json,
                        parent.selection_mode,
                        parent.effective_config_json,
                        parent.available_models_json,
                        parent.exclude_route_keys_json,
                        parent.subscription_keys_json,
                        parent.caller_provider_id,
                        parent.caller_harness,
                        now,
                    ],
                )?;
            // Child packages and follow-up reads use the child's own evidence.
            // Copy frozen includes in this transaction so recovery cannot observe
            // an inherited manifest without its bytes; gathered units stay fenced
            // to the parent's scope rather than leaking into every partition.
            tx.execute(
                "INSERT INTO consult_evidence
                 (consult_id,unit_id,unit_seq,kind,unit_json,superseded_by,producer_key,source_fingerprint,created_at)
                 SELECT ?1,unit_id,unit_seq,kind,unit_json,superseded_by,producer_key,source_fingerprint,created_at
                 FROM consult_evidence WHERE consult_id=?2 AND kind='include' ORDER BY unit_seq",
                params![child_id, input.parent_consult_id],
            )?;
            tx.execute(
                "UPDATE consult SET next_unit_seq=(
                   SELECT COALESCE(MAX(unit_seq),0)+1 FROM consult_evidence WHERE consult_id=?1
                 ) WHERE consult_id=?1",
                params![child_id],
            )?;
            tx.execute(
                "INSERT INTO seeded_plan_envelope
                 (child_consult_id,parent_consult_id,partition_id,generation,envelope_json,
                  envelope_digest,created_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![
                    child_id,
                    input.parent_consult_id,
                    input.partition_id,
                    input.generation,
                    envelope_json,
                    envelope_digest,
                    now,
                ],
            )?;
            let changed = tx.execute(
                "UPDATE consult_partition SET child_consult_id=?4
                 WHERE parent_consult_id=?1 AND partition_id=?2 AND generation=?3
                   AND active=1 AND child_consult_id IS NULL",
                params![
                    input.parent_consult_id,
                    input.partition_id,
                    input.generation,
                    child_id,
                ],
            )?;
            if changed != 1 {
                return Err(invariant("partition child binding lost its active fence"));
            }
            let child = partition_child_conn(&tx, &child_id)?
                .ok_or_else(|| invariant("created partition child cannot be reloaded"))?;
            tx.commit_input()?;
            Ok(PartitionCreateOutcome::Created(child))
        })
        .map_err(err)
    }

    fn record_partition_assessment(
        &self,
        child_consult_id: &str,
        assessment: &BuiltPartitionAssessment,
        now: i64,
    ) -> ConsultStoreResult<WriteOnceOutcome<PartitionAssessmentRecord>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            if payload_digest(&assessment.canonical_json).map_err(invariant)? != assessment.digest {
                return Err(invariant("partition assessment digest is invalid"));
            }
            let canonical_value: Value =
                serde_json::from_str(&assessment.canonical_json).map_err(invariant)?;
            let typed_value = serde_json::to_value(&assessment.assessment).map_err(invariant)?;
            if canonical_value != typed_value {
                return Err(invariant(
                    "partition assessment JSON does not match its typed value",
                ));
            }
            let child = get_consult_conn(&tx, child_consult_id)?
                .ok_or_else(|| invariant("partition child does not exist"))?;
            if child.role != ConsultRole::PartitionChild || !child.phase.is_terminal() {
                return Err(invariant(
                    "partition assessment requires a terminal partition child",
                ));
            }
            let parent_consult_id = child
                .parent_consult_id
                .clone()
                .ok_or_else(|| invariant("partition child has no parent"))?;
            let partition_id = child
                .partition_id
                .ok_or_else(|| invariant("partition child has no partition id"))?;
            let generation = child
                .partition_generation
                .ok_or_else(|| invariant("partition child has no generation"))?;
            if assessment.assessment.partition_id != partition_id
                || assessment.assessment.generation != generation
            {
                return Err(invariant(
                    "partition assessment identity does not match its child",
                ));
            }
            let partition_match: i64 = tx.query_row(
                "SELECT COUNT(*) FROM consult_partition
                 WHERE parent_consult_id=?1 AND partition_id=?2 AND generation=?3
                   AND active=1 AND child_consult_id=?4 AND fence_digest=?5",
                params![
                    parent_consult_id,
                    partition_id,
                    generation,
                    child_consult_id,
                    assessment.assessment.fence_digest,
                ],
                |row| row.get(0),
            )?;
            if partition_match != 1 {
                return Err(invariant(
                    "partition assessment is outside the active child fence",
                ));
            }
            if let Some(existing) = partition_assessment_conn(&tx, child_consult_id)? {
                if existing.digest != assessment.digest
                    || serde_json::to_value(&existing.assessment).map_err(invariant)? != typed_value
                {
                    return Err(invariant(
                        "partition assessment digest mismatch; preserving first write",
                    ));
                }
                return Ok(WriteOnceOutcome::ExistingIdentical(existing));
            }
            tx.execute(
                "INSERT INTO partition_assessment
                 (child_consult_id,parent_consult_id,partition_id,generation,assessment_json,
                  assessment_digest,created_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![
                    child_consult_id,
                    parent_consult_id,
                    partition_id,
                    generation,
                    assessment.canonical_json,
                    assessment.digest,
                    now,
                ],
            )?;
            let inserted = partition_assessment_conn(&tx, child_consult_id)?
                .ok_or_else(|| invariant("partition assessment insert disappeared"))?;
            tx.commit()?;
            Ok(WriteOnceOutcome::Inserted(inserted))
        })
        .map_err(err)
    }

    fn list_partition_children(
        &self,
        parent_consult_id: &str,
    ) -> ConsultStoreResult<Vec<PartitionChildRecord>> {
        self.with_conn(|conn| {
            let mut statement = conn.prepare(
                "SELECT child_consult_id FROM consult_partition
                 WHERE parent_consult_id=?1 AND child_consult_id IS NOT NULL
                 ORDER BY partition_id,generation",
            )?;
            let child_ids = statement
                .query_map(params![parent_consult_id], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            drop(statement);
            child_ids
                .iter()
                .map(|child_id| {
                    partition_child_conn(conn, child_id)?
                        .ok_or_else(|| invariant("partition child binding is incomplete"))
                })
                .collect()
        })
        .map_err(err)
    }

    fn get_partition_assessment(
        &self,
        child_consult_id: &str,
    ) -> ConsultStoreResult<Option<PartitionAssessmentRecord>> {
        // Callers that only need presence use `has_partition_assessment` instead.
        self.read_partition_assessment(child_consult_id)
    }

    fn count_active_leaves(&self, parent_consult_id: &str) -> ConsultStoreResult<usize> {
        self.with_conn(|conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM consult_partition
                 WHERE parent_consult_id=?1 AND active=1",
                params![parent_consult_id],
                |row| row.get(0),
            )?;
            usize::try_from(count).map_err(|_| invariant("active leaf count exceeds usize"))
        })
        .map_err(err)
    }

    fn record_member_verdict(
        &self,
        attempt_id: &str,
        member_key: &str,
        verdict_json: &str,
        ingest_flags_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let attempt = attempt_reads::lean(&tx, attempt_id)?
                .ok_or_else(|| invariant("attempt does not exist"))?;
            if !matches!(
                (
                    attempt_kind_matches(&tx, &attempt, ConsultKind::Verdict)?,
                    attempt_kind_matches(&tx, &attempt, ConsultKind::Spec)?
                ),
                (true, _) | (_, true)
            ) || attempt.phase != ConsultPhase::Fanout
                || attempt.subject_key != member_key
                || !matches!(attempt.state, LlmAttemptState::Sent | LlmAttemptState::Canceling)
                || !attempt_fence(&tx, &attempt)?
            {
                return Ok(FenceOutcome::Lost);
            }
            require_reply_transition(&attempt)?;
            let watermark: i64 = tx.query_row(
                "SELECT evidence_watermark FROM panel_round WHERE consult_id=?1 AND round=?2",
                params![attempt.consult_id, attempt.round],
                |row| row.get(0),
            )?;
            tx.execute(
                "INSERT OR IGNORE INTO member_verdict
                 (consult_id,round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json,created_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                params![
                    attempt.consult_id,
                    attempt.round,
                    member_key,
                    attempt_id,
                    verdict_json,
                    watermark,
                    ingest_flags_json,
                    now
                ],
            )?;
            let stored: (String, String, String, i64, String) = tx.query_row(
                "SELECT attempt_id,verdict_json,ingest_flags_json,based_on,member_key
                 FROM member_verdict WHERE consult_id=?1 AND round=?2 AND member_key=?3",
                params![attempt.consult_id, attempt.round, member_key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
            )?;
            if stored
                != (
                    attempt_id.to_string(),
                    verdict_json.to_string(),
                    ingest_flags_json.to_string(),
                    watermark,
                    member_key.to_string(),
                )
            {
                strict_mismatch("member_verdict", member_key);
            }
            tx.execute(
                "UPDATE llm_attempt SET state='replied',result_ref='member_verdict',settled_at=?2,next_action_at=?2
                 WHERE attempt_id=?1 AND state IN ('sent','canceling')",
                params![attempt_id, now],
            )?;
            tx.commit()?;
            Ok(FenceOutcome::Applied(()))
        })
        .map_err(err)
    }

    fn record_synthesis_result(
        &self,
        attempt_id: &str,
        result_json: &str,
        mechanical: bool,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let attempt = attempt_reads::lean(&tx, attempt_id)?
                .ok_or_else(|| invariant("attempt does not exist"))?;
            if !matches!(
                (
                    attempt_kind_matches(&tx, &attempt, ConsultKind::Verdict)?,
                    attempt_kind_matches(&tx, &attempt, ConsultKind::Spec)?
                ),
                (true, _) | (_, true)
            ) || attempt.phase != ConsultPhase::Synthesize
                || !matches!(attempt.state, LlmAttemptState::Sent | LlmAttemptState::Canceling)
                || !attempt_fence(&tx, &attempt)?
            {
                return Ok(FenceOutcome::Lost);
            }
            require_reply_transition(&attempt)?;
            tx.execute(
                "INSERT OR IGNORE INTO synthesis_result
                 (consult_id,attempt_id,result_json,mechanical,created_at) VALUES (?1,?2,?3,?4,?5)",
                params![attempt.consult_id, attempt_id, result_json, mechanical as i64, now],
            )?;
            let stored: (String, String, bool) = tx.query_row(
                "SELECT attempt_id,result_json,mechanical FROM synthesis_result WHERE consult_id=?1",
                params![attempt.consult_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get::<_, i64>(2)? != 0)),
            )?;
            if stored
                != (
                    attempt_id.to_string(),
                    result_json.to_string(),
                    mechanical,
                )
            {
                strict_mismatch("synthesis_result", &attempt.consult_id);
            }
            tx.execute(
                "UPDATE llm_attempt SET state='replied',result_ref='synthesis_result',settled_at=?2,next_action_at=?2
                 WHERE attempt_id=?1 AND state IN ('sent','canceling')",
                params![attempt_id, now],
            )?;
            tx.commit()?;
            Ok(FenceOutcome::Applied(()))
        })
        .map_err(err)
    }

    fn bank_partition_parent_synthesis(
        &self,
        consult_id: &str,
        expected_epoch: i64,
        result_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let consult = get_consult_conn(&tx, consult_id)?
                .ok_or_else(|| invariant("consult does not exist"))?;
            if consult.kind != ConsultKind::Verdict
                || consult.role != ConsultRole::PartitionParent
                || consult.phase != LifecyclePhase::Synthesize
                || consult.phase_epoch != expected_epoch
            {
                return Ok(FenceOutcome::Lost);
            }
            let attempt_id = format!("partition-rollup:{consult_id}");
            tx.execute(
                "INSERT OR IGNORE INTO synthesis_result
                 (consult_id,attempt_id,result_json,mechanical,created_at)
                 VALUES (?1,?2,?3,1,?4)",
                params![consult_id, attempt_id, result_json, now],
            )?;
            let stored: (String, bool) = tx.query_row(
                "SELECT attempt_id,mechanical FROM synthesis_result WHERE consult_id=?1",
                params![consult_id],
                |row| Ok((row.get(0)?, row.get::<_, i64>(1)? != 0)),
            )?;
            if stored.0 != attempt_id || !stored.1 {
                strict_mismatch("partition_parent_synthesis", consult_id);
            }
            tx.commit()?;
            Ok(FenceOutcome::Applied(()))
        })
        .map_err(err)
    }

    fn bank_pin_refused_synthesis(
        &self,
        consult_id: &str,
        expected_epoch: i64,
        result_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<()>> {
        synthesis::bank_pin_refused(self, consult_id, expected_epoch, result_json, now)
    }

    fn record_passthrough_synthesis(
        &self,
        consult_id: &str,
        expected_epoch: i64,
        member_attempt_id: &str,
        result_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<SynthesisResultRecord>> {
        synthesis::record_passthrough(
            self,
            consult_id,
            expected_epoch,
            member_attempt_id,
            result_json,
            now,
        )
    }

    fn force_final_synthesis(
        &self,
        consult_id: &str,
        fence: VerdictFence,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let existing: Option<String> = tx
                .query_row(
                    "SELECT result_json FROM synthesis_result WHERE consult_id=?1",
                    params![consult_id],
                    |row| row.get(0),
                )
                .optional()?;
            let phase: Option<String> = tx
                .query_row(
                    "SELECT phase FROM consult WHERE consult_id=?1 AND consult_kind='verdict'",
                    params![consult_id],
                    |row| row.get(0),
                )
                .optional()?;
            if existing.is_some()
                && matches!(phase.as_deref(), Some("synthesize" | "done"))
            {
                return Ok(ConsultCasOutcome::Applied {
                    phase_epoch: fence.phase_epoch + 1,
                });
            }
            if fence.phase != ConsultPhase::Merge {
                return Ok(ConsultCasOutcome::Lost);
            }
            let live: i64 = tx.query_row(
                "SELECT COUNT(*) FROM consult WHERE consult_id=?1 AND consult_kind='verdict'
                 AND phase='merge' AND round=?2 AND phase_epoch=?3",
                params![consult_id, fence.round, fence.phase_epoch],
                |row| row.get(0),
            )?;
            if live != 1 {
                return Ok(ConsultCasOutcome::Lost);
            }
            // "No surviving panel members" is about ATTEMPT liveness, not verdict rows: the
            // wedge shape is a merge round whose delta attempt died while the SAME round's
            // fanout verdicts sit banked (merge round N follows fanout round N). Counting
            // same-round verdicts as survivors made the CAS lose forever on exactly the
            // consults this verb exists to salvage. Survivorship = any attempt that could
            // still produce work; usable verdicts include the current round's.
            let live_attempts: i64 = tx.query_row(
                "SELECT COUNT(*) FROM llm_attempt WHERE consult_id=?1
                 AND state IN ('prepared','sent','canceling')",
                params![consult_id],
                |row| row.get(0),
            )?;
            let mut stmt = tx.prepare(
                "SELECT attempt_id FROM member_verdict WHERE consult_id=?1 AND round<=?2
                 AND json_extract(verdict_json,'$.dead_member') IS NOT 1 ORDER BY round,member_key",
            )?;
            let verdict_refs = stmt
                .query_map(params![consult_id, fence.round], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(stmt);
            if live_attempts != 0 || verdict_refs.is_empty() {
                return Ok(ConsultCasOutcome::Lost);
            }
            let result_json = json!({
                "mechanical": true,
                "degraded": true,
                "matrix": {"stance_edges": [], "evidence_overlap": [], "citation_health": []},
                "sentinels": ["no_surviving_panel_members"],
                "verdict_refs": verdict_refs,
            })
            .to_string();
            tx.execute(
                "INSERT INTO synthesis_result(consult_id,attempt_id,result_json,mechanical,created_at)
                 VALUES (?1,?2,?3,1,?4)",
                params![consult_id, format!("force-final-{consult_id}"), result_json, now],
            )?;
            let changed = tx.execute(
                "UPDATE consult SET phase='synthesize',round=-1,phase_epoch=phase_epoch+1,
                 updated_at=?1
                 WHERE consult_id=?2 AND consult_kind='verdict' AND phase='merge'
                   AND round=?3 AND phase_epoch=?4",
                params![now, consult_id, fence.round, fence.phase_epoch],
            )?;
            if changed != 1 {
                return Ok(ConsultCasOutcome::Lost);
            }
            tx.commit_input()?;
            Ok(ConsultCasOutcome::Applied {
                phase_epoch: fence.phase_epoch + 1,
            })
        })
        .map_err(err)
    }

    fn observe_evidence_tool_call(
        &self,
        attempt_id: &str,
        tool_call_key: &str,
        now: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "INSERT OR IGNORE INTO evidence_tool_call
                 (attempt_id,tool_call_key,state,created_at) VALUES (?1,?2,'observed',?3)",
                params![attempt_id, tool_call_key, now],
            )? == 1)
        })
        .map_err(err)
    }

    fn settle_evidence_tool_call(
        &self,
        attempt_id: &str,
        tool_call_key: &str,
        outcome: &str,
        now: i64,
    ) -> ConsultStoreResult<bool> {
        if !matches!(outcome, "completed" | "failed" | "outcome_unknown") {
            return Err(ConsultStoreError(
                "invalid evidence tool-call outcome".into(),
            ));
        }
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE evidence_tool_call SET state=?3,settled_at=?4
                 WHERE attempt_id=?1 AND tool_call_key=?2 AND state='observed'",
                params![attempt_id, tool_call_key, outcome, now],
            )? == 1)
        })
        .map_err(err)
    }

    fn append_evidence_staging(
        &self,
        attempt_id: &str,
        tool_call_key: &str,
        unit_json: &str,
        now: i64,
    ) -> ConsultStoreResult<FenceOutcome<WriteOnceOutcome<StagedEvidenceRecord>>> {
        evidence_staging::append(self, attempt_id, tool_call_key, unit_json, now)
    }

    fn list_evidence_staging(
        &self,
        attempt_id: &str,
    ) -> ConsultStoreResult<Vec<StagedEvidenceRecord>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT attempt_id,staging_seq,consult_id,unit_json,tool_call_key,created_at
                 FROM evidence_staging WHERE attempt_id=?1 AND retired_at IS NULL ORDER BY staging_seq",
            )?;
            let rows = stmt
                .query_map(params![attempt_id], staged_row)?
                .collect::<Result<_, _>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn promote_evidence(
        &self,
        attempt_id: &str,
        producer_key: &str,
        now: i64,
    ) -> ConsultStoreResult<PromotionOutcome> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let attempt = attempt_reads::lean(&tx, attempt_id)?
                .ok_or_else(|| invariant("attempt does not exist"))?;
            let outcome = promote_tx(&tx, &attempt, producer_key, now)?;
            tx.commit()?;
            Ok(outcome)
        })
        .map_err(err)
    }

    fn settle_deterministic_request(
        &self,
        consult_id: &str,
        round: i64,
        request_key: &str,
        drafts: &[EvidenceDraft],
        now: i64,
    ) -> ConsultStoreResult<PromotionOutcome> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let current: Option<(String, Option<String>)> = tx
                .query_row(
                    "SELECT state,unit_ids_json FROM request_execution
                     WHERE consult_id=?1 AND round=?2 AND request_key=?3",
                    params![consult_id, round, request_key],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let Some((state, ids)) = current else {
                return Ok(PromotionOutcome::Fenced);
            };
            if state == "executed" {
                return Ok(PromotionOutcome::AlreadyPublished(write_once_unit_ids(ids)));
            }
            if state != "pending" {
                return Ok(PromotionOutcome::Fenced);
            }
            let live_fence: i64 = tx.query_row(
                "SELECT COUNT(*) FROM consult c JOIN request_execution r
                   ON r.consult_id=c.consult_id AND r.round=?2 AND r.request_key=?3
                 WHERE c.consult_id=?1 AND c.consult_kind='verdict' AND c.phase='merge'
                   AND c.round=?2 AND r.request_phase_epoch=c.phase_epoch",
                params![consult_id, round, request_key],
                |row| row.get(0),
            )?;
            if live_fence != 1 {
                return Ok(PromotionOutcome::Fenced);
            }
            let mut next: i64 = tx.query_row(
                "SELECT next_unit_seq FROM consult WHERE consult_id=?1",
                params![consult_id],
                |row| row.get(0),
            )?;
            let max_tokens = seated_package_budget(&tx, consult_id)?;
            let mut published = Vec::new();
            let mut seen: HashMap<String, String> = HashMap::new();
            let mut ordered_drafts = drafts
                .iter()
                .filter(|draft| draft.kind != "interpretation")
                .collect::<Vec<_>>();
            ordered_drafts.sort_by(|left, right| {
                (request_key, left.source_fingerprint.as_str())
                    .cmp(&(request_key, right.source_fingerprint.as_str()))
            });
            let mut candidates = Vec::<FinalizedPromotion>::new();
            for draft in ordered_drafts {
                if let Some(first) = seen.get(&draft.source_fingerprint) {
                    if first != &draft.unit_json {
                        strict_mismatch(
                            "deterministic source_fingerprint",
                            &draft.source_fingerprint,
                        );
                    }
                    continue;
                }
                seen.insert(draft.source_fingerprint.clone(), draft.unit_json.clone());
                let existing: Option<(String, String)> = tx
                    .query_row(
                        "SELECT unit_id,unit_json FROM consult_evidence
                         WHERE consult_id=?1 AND producer_key=?2 AND source_fingerprint=?3",
                        params![consult_id, request_key, draft.source_fingerprint],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?;
                if let Some((id, original)) = existing {
                    if !unit_matches_existing(&draft.unit_json, &original, &id) {
                        strict_mismatch("consult_evidence", &id);
                    }
                    published.push(id);
                    continue;
                }
                let unit_seq = next + candidates.len() as i64;
                let id = format!("ev-{unit_seq}");
                let mut value: Value =
                    serde_json::from_str(&draft.unit_json).map_err(invariant)?;
                if let Some(object) = value.as_object_mut() {
                    object.insert("id".into(), Value::String(id.clone()));
                }
                candidates.push(FinalizedPromotion {
                    unit_id: id,
                    unit_seq,
                    kind: draft.kind.clone(),
                    json: value,
                    fingerprint: draft.source_fingerprint.clone(),
                    supersedes: Vec::new(),
                });
            }

            let git_head = candidates
                .first()
                .and_then(|draft| draft.json.get("gatheredAtGitHead"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let mut dropped = 0usize;
            if let Some(max_tokens) = max_tokens {
                let previous_watermark: i64 = tx.query_row(
                    "SELECT evidence_watermark FROM panel_round WHERE consult_id=?1 AND round=?2",
                    params![consult_id, round],
                    |row| row.get(0),
                )?;
                let mut committed_stmt = tx.prepare(
                    "SELECT consult_id,unit_id,unit_seq,kind,unit_json,superseded_by,producer_key,
                     source_fingerprint,created_at FROM consult_evidence
                     WHERE consult_id=?1 ORDER BY unit_seq",
                )?;
                let committed = committed_stmt
                    .query_map(params![consult_id], evidence_row)?
                    .collect::<Result<Vec<_>, _>>()?;
                drop(committed_stmt);
                let committed_units = committed
                    .iter()
                    .map(evidence_record_to_unit)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(invariant)?;
                for candidate in &candidates {
                    serde_json::from_value::<EvidenceUnit>(candidate.json.clone())
                        .map_err(invariant)?;
                }
                match fold_ordered_candidates(candidates.len(), max_tokens, |accepted, omitted| {
                    let mut units = committed_units.clone();
                    units.extend(candidates[..accepted].iter().map(|draft| {
                        serde_json::from_value::<EvidenceUnit>(draft.json.clone())
                            .expect("validated deterministic draft")
                    }));
                    if omitted > 0 {
                        units.push(
                            serde_json::from_value(package_budget_omission_json(
                                &format!("ev-{}", next + accepted as i64),
                                omitted,
                                max_tokens,
                                &git_head,
                            ))
                            .expect("budget omission is valid evidence"),
                        );
                    }
                    member_view_token_count(&units, previous_watermark as usize)
                }) {
                    BudgetFoldOutcome::Fits {
                        accepted,
                        dropped: omitted,
                        ..
                    } => {
                        candidates.truncate(accepted);
                        dropped = omitted;
                    }
                    BudgetFoldOutcome::Unmeetable => {
                        let marker = json!({
                            "code": "package_budget_unmeetable",
                            "disposition": "valid_output_budget_rejected",
                        })
                        .to_string();
                        tx.execute(
                            "UPDATE request_execution SET state='failed',error_json=?4,settled_at=?5
                             WHERE consult_id=?1 AND round=?2 AND request_key=?3 AND state='pending'",
                            params![consult_id, round, request_key, marker, now],
                        )?;
                        tx.commit_input()?;
                        return Ok(PromotionOutcome::BudgetUnmeetable);
                    }
                }
            }
            if dropped > 0 {
                let id = format!("ev-{}", next + candidates.len() as i64);
                let value = package_budget_omission_json(
                    &id,
                    dropped,
                    max_tokens.expect("dropped units require a configured budget"),
                    &git_head,
                );
                let fingerprint = evidence_source_fingerprint(&value).map_err(invariant)?;
                // The omission's fingerprint excludes its id, so the same request re-executed
                // in a later round (the same file read under the same budget drops the same
                // suffix) reproduces a fingerprint that already exists under this producer
                // key. Candidate units dedup against that row above; the omission must too,
                // or the insert trips the unique key and the whole drive pass fails.
                match existing_evidence_id(&tx, consult_id, request_key, &fingerprint)? {
                    Some(existing_id) => published.push(existing_id),
                    None => candidates.push(FinalizedPromotion {
                        unit_id: id,
                        unit_seq: next + candidates.len() as i64,
                        kind: "omission".to_string(),
                        fingerprint,
                        json: value,
                        supersedes: Vec::new(),
                    }),
                }
            }
            for candidate in candidates {
                tx.execute(
                    "INSERT INTO consult_evidence
                     (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                    params![
                        consult_id,
                        candidate.unit_id,
                        candidate.unit_seq,
                        candidate.kind,
                        serde_json::to_string(&candidate.json).map_err(invariant)?,
                        request_key,
                        candidate.fingerprint,
                        now
                    ],
                )?;
                published.push(candidate.unit_id);
                next += 1;
            }
            tx.execute(
                "UPDATE consult SET next_unit_seq=?2,updated_at=?3 WHERE consult_id=?1",
                params![consult_id, next, now],
            )?;
            tx.execute(
                "UPDATE request_execution SET state='executed',unit_ids_json=?4,settled_at=?5
                 WHERE consult_id=?1 AND round=?2 AND request_key=?3 AND state='pending'",
                params![
                    consult_id,
                    round,
                    request_key,
                    serde_json::to_string(&published).map_err(invariant)?,
                    now
                ],
            )?;
            tx.commit_input()?;
            Ok(PromotionOutcome::Published(published))
        })
        .map_err(err)
    }

    fn fail_request_execution(
        &self,
        consult_id: &str,
        round: i64,
        request_key: &str,
        error_json: &str,
        now: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            let current: Option<(String, Option<String>)> = conn
                .query_row(
                    "SELECT state,error_json FROM request_execution
                     WHERE consult_id=?1 AND round=?2 AND request_key=?3",
                    params![consult_id, round, request_key],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            match current {
                Some((state, recorded)) if state == "failed" => {
                    return Ok(recorded.as_deref() == Some(error_json));
                }
                Some((state, _)) if state != "pending" => return Ok(false),
                None => return Ok(false),
                _ => {}
            }
            let changed = conn.execute(
                "UPDATE request_execution SET state='failed',error_json=?4,settled_at=?5
                 WHERE consult_id=?1 AND round=?2 AND request_key=?3 AND state='pending'
                   AND EXISTS (SELECT 1 FROM consult c WHERE c.consult_id=?1
                     AND c.consult_kind='verdict' AND c.phase='merge' AND c.round=?2
                     AND c.phase_epoch=request_execution.request_phase_epoch)",
                params![consult_id, round, request_key, error_json, now],
            )?;
            Ok(changed == 1)
        })
        .map_err(err)
    }

    fn list_consult_evidence(
        &self,
        consult_id: &str,
        watermark: Option<i64>,
    ) -> ConsultStoreResult<Vec<EvidenceRecord>> {
        evidence_reads::list_package(self, consult_id, watermark)
    }

    fn reuse_consult_evidence(
        &self,
        source_consult_id: &str,
        target_consult_id: &str,
        expected_head_sha: &str,
        now: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let source_matches: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM consult WHERE consult_id=?1 AND evidence_head_sha=?2)",
                params![source_consult_id, expected_head_sha],
                |row| row.get(0),
            )?;
            if !source_matches {
                return Ok(false);
            }
            let target_ready: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM consult WHERE consult_id=?1 AND consult_kind='spec' AND phase='gather')",
                params![target_consult_id],
                |row| row.get(0),
            )?;
            if !target_ready {
                return Ok(false);
            }
            let existing: i64 = tx.query_row(
                "SELECT COUNT(*) FROM consult_evidence WHERE consult_id=?1 AND kind NOT IN ('include','image_include')",
                params![target_consult_id],
                |row| row.get(0),
            )?;
            if existing != 0 {
                return Ok(false);
            }
            // Includes belong to the refire's frozen selection, not the source's
            // package. Copy only gathered units after them, retaining source IDs
            // so supersession links and citations remain valid.
            let sequence_offset: i64 = tx.query_row(
                "SELECT COALESCE(MAX(unit_seq),0) FROM consult_evidence WHERE consult_id=?1",
                params![target_consult_id],
                |row| row.get(0),
            )?;
            tx.execute(
                "INSERT INTO consult_evidence
                 (consult_id,unit_id,unit_seq,kind,unit_json,superseded_by,producer_key,source_fingerprint,created_at)
                 SELECT ?1,unit_id,unit_seq+?3,kind,unit_json,NULL,producer_key,source_fingerprint,created_at
                  FROM consult_evidence WHERE consult_id=?2 AND kind NOT IN ('include','image_include') ORDER BY unit_seq",
                params![target_consult_id, source_consult_id, sequence_offset],
            )?;
            tx.execute(
                "UPDATE consult_evidence AS target SET superseded_by=(
                   SELECT source.superseded_by FROM consult_evidence AS source
                   WHERE source.consult_id=?2 AND source.unit_id=target.unit_id
                 ) WHERE target.consult_id=?1 AND target.kind NOT IN ('include','image_include')",
                params![target_consult_id, source_consult_id],
            )?;
            let changed = tx.execute(
                 "UPDATE consult SET evidence_head_sha=?2,
                    evidence_ref=(SELECT evidence_ref FROM consult WHERE consult_id=?3),
                    evidence_mixed_snapshot=(SELECT evidence_mixed_snapshot FROM consult WHERE consult_id=?3),
                   gather_done_at=?4,
                   next_unit_seq=(SELECT COALESCE(MAX(unit_seq),0)+1 FROM consult_evidence WHERE consult_id=?1),
                   updated_at=?4
                 WHERE consult_id=?1 AND consult_kind='spec' AND phase='gather'",
                params![target_consult_id, expected_head_sha, source_consult_id, now],
            )?;
            tx.commit_input()?;
            Ok(changed == 1)
        })
        .map_err(err)
    }

    fn terminalize_consult_with_intents(
        &self,
        consult_id: &str,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        terminal_phase: ConsultPhase,
        terminal_reason: &str,
        notify: &TerminalNotifyIntent,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome> {
        self.terminalize_consult_inner(
            consult_id,
            expected_phase,
            expected_epoch,
            terminal_phase,
            terminal_reason,
            Some(notify),
            now,
        )
    }

    fn terminalize_consult_silent(
        &self,
        consult_id: &str,
        expected_phase: ConsultPhase,
        expected_epoch: i64,
        terminal_phase: ConsultPhase,
        terminal_reason: &str,
        now: i64,
    ) -> ConsultStoreResult<ConsultCasOutcome> {
        self.terminalize_consult_inner(
            consult_id,
            expected_phase,
            expected_epoch,
            terminal_phase,
            terminal_reason,
            None,
            now,
        )
    }

    fn list_due_attempts(
        &self,
        consult_id: &str,
        now: i64,
        limit: usize,
    ) -> ConsultStoreResult<Vec<LlmAttemptRecord>> {
        self.with_read(|conn| {
            let mut stmt = attempt_reads::prepare_full_attempt(conn, format!(
                "{SELECT_ATTEMPT} WHERE consult_id=?1 AND state IN ('prepared','sent')
                 AND next_action_at<=?2 AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=llm_attempt.consult_id AND p.resumed_at IS NULL)
                 AND EXISTS (SELECT 1 FROM consult c
                   WHERE c.consult_id=llm_attempt.consult_id AND c.consult_kind=llm_attempt.consult_kind
                     AND c.phase=llm_attempt.phase AND c.round=llm_attempt.round
                     AND c.phase_epoch=llm_attempt.phase_epoch)
                 ORDER BY next_action_at,created_at LIMIT {}",
                limit.max(1)
            ))?;
            let rows = stmt
                .query_map(params![consult_id, now], row_to_attempt)?
                .collect::<Result<_, _>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn earliest_live_llm_attempt_action_at(&self) -> ConsultStoreResult<Option<i64>> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        self.consult_action_minimum(now, false)
    }

    fn list_open_gather_attempts(&self) -> ConsultStoreResult<Vec<LlmAttemptRecord>> {
        self.with_read(|conn| {
            let mut stmt = attempt_reads::prepare_full_attempt(
                conn,
                format!(
                    "{SELECT_ATTEMPT} WHERE phase='gather' AND state IN ('prepared','sent')
                 AND EXISTS (SELECT 1 FROM consult c WHERE c.consult_id=llm_attempt.consult_id
                   AND c.consult_kind=llm_attempt.consult_kind AND c.phase='gather'
                   AND c.round=llm_attempt.round AND c.phase_epoch=llm_attempt.phase_epoch)
                 ORDER BY created_at"
                ),
            )?;
            let attempts = stmt
                .query_map([], row_to_attempt)?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(attempts)
        })
        .map_err(err)
    }

    fn list_recovery_page_after(
        &self,
        now: i64,
        limit: usize,
        after_consult_id: Option<&str>,
    ) -> ConsultStoreResult<RecoveryPage> {
        self.with_read(|conn| {
            let mut consult_stmt = conn.prepare(&format!(
                "SELECT c.consult_id,c.consult_kind,c.consult_role,c.parent_consult_id,c.partition_id,c.partition_generation,c.caller_kind,c.caller_session,c.caller_directory,c.prompt_json,c.panel_context,
                 c.resolved_scope_json,c.roster_json,c.selection_mode,
                 c.effective_config_json,c.available_models_json,c.exclude_route_keys_json,c.subscription_keys_json,c.caller_provider_id,c.caller_harness,c.phase,
                 c.phase_epoch,c.round,c.gather_done_at,c.gatherer_failed,c.evidence_head_sha,c.evidence_ref,c.evidence_includes_json,c.evidence_mixed_snapshot,c.fanout_started_at,
                 c.next_unit_seq,c.created_at,c.updated_at,c.terminal_reason
                 FROM consult c WHERE c.phase NOT IN ('done','failed','superseded')
                 AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=c.consult_id AND p.resumed_at IS NULL)
                 ORDER BY CASE WHEN ?1 IS NULL OR c.consult_id > ?1 THEN 0 ELSE 1 END,
                          c.consult_id
                 LIMIT {}",
                limit.max(1)
            ))?;
            let consults = consult_stmt
                .query_map(params![after_consult_id], row_to_consult)?
                .collect::<Result<Vec<_>, _>>()?;
            drop(consult_stmt);
            let mut cancel_stmt = attempt_reads::prepare_full_attempt(conn, format!(
                "{SELECT_ATTEMPT} WHERE state='canceling' AND next_action_at<=?1
                 AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=llm_attempt.consult_id AND p.resumed_at IS NULL)
                 ORDER BY next_action_at,created_at LIMIT {}",
                limit.max(1)
            ))?;
            let canceling_attempts = cancel_stmt
                .query_map(params![now], row_to_attempt)?
                .collect::<Result<Vec<_>, _>>()?;
            drop(cancel_stmt);
            let mut due_stmt = attempt_reads::prepare_full_attempt(conn, format!(
                "{SELECT_ATTEMPT} WHERE state IN ('prepared','sent') AND next_action_at<=?1
                 AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=llm_attempt.consult_id AND p.resumed_at IS NULL)
                 AND EXISTS (SELECT 1 FROM consult c
                   WHERE c.consult_id=llm_attempt.consult_id AND c.consult_kind=llm_attempt.consult_kind
                     AND c.phase=llm_attempt.phase AND c.round=llm_attempt.round
                     AND c.phase_epoch=llm_attempt.phase_epoch)
                 ORDER BY next_action_at,created_at LIMIT {}",
                limit.max(1)
            ))?;
            let due_attempts = due_stmt
                .query_map(params![now], row_to_attempt)?
                .collect::<Result<_, _>>()?;
            Ok(RecoveryPage {
                consults,
                canceling_attempts,
                due_attempts,
            })
        })
        .map_err(err)
    }

    fn list_recovery_page(&self, now: i64, limit: usize) -> ConsultStoreResult<RecoveryPage> {
        self.with_conn(|conn| {
            let mut consult_stmt = conn.prepare(&format!(
                "SELECT c.consult_id,c.consult_kind,c.consult_role,c.parent_consult_id,c.partition_id,c.partition_generation,c.caller_kind,c.caller_session,c.caller_directory,c.prompt_json,c.panel_context,
                 c.resolved_scope_json,c.roster_json,c.selection_mode,
                 c.effective_config_json,c.available_models_json,c.exclude_route_keys_json,c.subscription_keys_json,c.caller_provider_id,c.caller_harness,c.phase,
                 c.phase_epoch,c.round,c.gather_done_at,c.gatherer_failed,c.evidence_head_sha,c.evidence_ref,c.evidence_includes_json,c.evidence_mixed_snapshot,c.fanout_started_at,
                 c.next_unit_seq,c.created_at,c.updated_at,c.terminal_reason
                  FROM consult c WHERE c.phase NOT IN ('done','failed','superseded')
                  ORDER BY c.recovery_order_at,c.updated_at,c.consult_id
                   LIMIT {}",
                 limit.max(1)
            ))?;
            let consults = consult_stmt
                .query_map([], row_to_consult)?
                .collect::<Result<Vec<_>, _>>()?;
            drop(consult_stmt);
            let mut cancel_stmt = attempt_reads::prepare_full_attempt(conn, format!(
                "{SELECT_ATTEMPT} WHERE state='canceling' AND next_action_at<=?1
                 ORDER BY next_action_at,created_at LIMIT {}",
                limit.max(1)
            ))?;
            let canceling_attempts = cancel_stmt
                .query_map(params![now], row_to_attempt)?
                .collect::<Result<Vec<_>, _>>()?;
            drop(cancel_stmt);
            let mut due_stmt = attempt_reads::prepare_full_attempt(conn, format!(
                "{SELECT_ATTEMPT} WHERE state IN ('prepared','sent') AND next_action_at<=?1
                 AND EXISTS (SELECT 1 FROM consult c
                   WHERE c.consult_id=llm_attempt.consult_id AND c.consult_kind=llm_attempt.consult_kind
                     AND c.phase=llm_attempt.phase AND c.round=llm_attempt.round
                     AND c.phase_epoch=llm_attempt.phase_epoch)
                 ORDER BY next_action_at,created_at LIMIT {}",
                limit.max(1)
            ))?;
            let due_attempts = due_stmt
                .query_map(params![now], row_to_attempt)?
                .collect::<Result<_, _>>()?;
            Ok(RecoveryPage {
                consults,
                canceling_attempts,
                due_attempts,
            })
        })
        .map_err(err)
    }

    fn list_late_verdict_recovery_candidates(
        &self,
        now: i64,
        limit: usize,
    ) -> ConsultStoreResult<Vec<LlmAttemptRecord>> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(&late_verdict_sql::candidates(conn)?)?;
            let rows = stmt
                .query_map(
                    params![
                        now,
                        Self::LATE_VERDICT_RECOVERY_WINDOW_MS,
                        i64::try_from(limit.max(1)).unwrap_or(i64::MAX)
                    ],
                    row_to_attempt,
                )?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn claim_late_verdict_recovery(&self, attempt_id: &str, now: i64) -> ConsultStoreResult<bool> {
        // The retry clock is the lease expiry while probing. Claims made before
        // leases were recorded have no expiry (or an already-due retry clock).
        self.with_conn(|conn| {
            let changed = conn.execute(
                "UPDATE llm_attempt SET late_recovery_status='probing',late_recovery_retry_at=?3
                 WHERE attempt_id=?1
                   AND (late_recovery_status IS NULL OR late_recovery_status='probing')
                   AND (late_recovery_retry_at IS NULL OR late_recovery_retry_at<=?2)",
                params![
                    attempt_id,
                    now,
                    now.saturating_add(Self::LATE_VERDICT_PROBE_LEASE_MS)
                ],
            )?;
            if changed == 0 && attempt_reads::lean(conn, attempt_id)?.is_none() {
                return Err(invariant("llm attempt does not exist"));
            }
            Ok(changed == 1)
        })
        .map_err(err)
    }

    fn finish_late_verdict_recovery(
        &self,
        attempt_id: &str,
        status: &str,
        now: i64,
    ) -> ConsultStoreResult<bool> {
        // `consult_missing` records that the consult row was really gone, which is a
        // different fact from an artifact write that failed. `verdict_unreadable_permanent`
        // records that the runner refused the result read as failing every time.
        if !matches!(
            status,
            "recovered"
                | "no_verdict"
                | "write_failed"
                | "consult_missing"
                | "verdict_unreadable_permanent"
        ) {
            return Err(ConsultStoreError(
                "invalid late verdict recovery status".into(),
            ));
        }
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE llm_attempt SET late_recovery_status=?2,settled_at=COALESCE(settled_at,?3)
                 WHERE attempt_id=?1 AND late_recovery_status='probing'",
                params![attempt_id, status, now],
            )? == 1)
        })
        .map_err(err)
    }
}

fn get_round(store: &AlfonsoCoreStore, consult_id: &str) -> ConsultStoreResult<i64> {
    store
        .get_consult(consult_id)?
        .map(|consult| consult.round)
        .ok_or_else(|| ConsultStoreError("consult does not exist".into()))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod merge_round_surface_tests;

fn insert_consult_row_tx(
    tx: &Connection,
    input: &CreateConsultInput,
    caller_identity: &ProjectIdentitySnapshot,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO consult
         (consult_id, caller_kind, caller_session, caller_directory, prompt_json, panel_context,
          resolved_scope_json, roster_json, selection_mode, effective_config_json,
          available_models_json, exclude_route_keys_json, subscription_keys_json,
           caller_provider_id, evidence_head_sha, evidence_ref, evidence_includes_json,
           phase, phase_epoch, round, created_at, updated_at,
           caller_origin_dir, caller_project_id, caller_project_id_provisional,
           caller_project_id_provisional_since)
          VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14,
                  NULLIF(?15,''), ?16, ?17, 'classify', 0, -1, ?18, ?18, ?19, ?20, ?21, ?22)",
        params![
            input.consult_id,
            input.caller_kind,
            input.caller_session,
            directory_key(&input.caller_directory),
            input.prompt_json,
            input.panel_context,
            input.resolved_scope_json,
            input.roster_json,
            input.selection_mode,
            input.effective_config_json,
            input.available_models_json,
            input.exclude_route_keys_json,
            input.subscription_keys_json,
            input.caller_provider_id,
            input.evidence_head_sha,
            input.evidence_ref,
            input.evidence_includes_json,
            now,
            caller_identity.origin_dir,
            caller_identity.project_id,
            i64::from(caller_identity.provisional),
            caller_identity.provisional_since,
        ],
    )?;
    Ok(())
}

/// Prompt consults and spec fires store identities in fire_identity_json. Only
/// verdicts without a draft snapshot are candidates here; find_consult_fire_conn
/// dedupes spec fires. Identities compare as JSON values, ignoring key order.
fn find_live_prompt_consult_conn(
    conn: &Connection,
    caller_session: Option<&str>,
    caller_directory: &str,
    request_identity: &Value,
) -> rusqlite::Result<Option<ConsultRecord>> {
    let mut stmt = conn.prepare(
        "SELECT c.consult_id, c.fire_identity_json FROM consult c
         WHERE c.caller_session IS ?1 AND c.caller_directory=?2
           AND c.consult_kind='verdict' AND c.fire_identity_json IS NOT NULL
           AND c.phase NOT IN ('done','failed','superseded')
           AND NOT EXISTS(SELECT 1 FROM spec_draft_snapshot d WHERE d.consult_id=c.consult_id)
         ORDER BY c.created_at, c.consult_id",
    )?;
    let candidates = stmt
        .query_map(
            params![caller_session, directory_key(caller_directory)],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(stmt);
    for (consult_id, stored) in candidates {
        if serde_json::from_str::<Value>(&stored).is_ok_and(|stored| &stored == request_identity) {
            return get_consult_conn(conn, &consult_id);
        }
    }
    Ok(None)
}

// Compensation and its caller correction must commit together across restarts.
fn insert_incomplete_fire_notify(
    tx: &rusqlite::Transaction<'_>,
    id: &str,
    refusal: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let (session, _provider, kind): (Option<String>, Option<String>, String) = tx.query_row(
        "SELECT caller_session,caller_provider_id,caller_kind FROM consult WHERE consult_id=?1",
        [id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let scope = tx.query_row(
        "SELECT caller_directory, caller_project_id FROM consult WHERE consult_id=?1",
        [id],
        |row| {
            Ok(ConsultNotifyScope {
                directory: row.get(0)?,
                project_id: row.get(1)?,
            })
        },
    )?;
    let subagent = kind != "primary";
    let transport = if subagent {
        "in_process"
    } else {
        "live_server"
    };
    let payload = serde_json::json!({
        "scope": scope,
        "target_session_id": session, "no_reply": false, "transport": transport,
        "target_is_subagent": subagent, "resolve_prompt_context": true,
        "parts": [{"type": "text", "text": crate::work_graph::system_reminder_text(&format!("Spec fire {id} failed: {refusal}"))}]
    })
    .to_string();
    crate::inbox::insert_consult_completion_tx(
        tx,
        id,
        "incomplete_fire",
        session.as_deref(),
        &payload,
        now,
    )?;
    Ok(())
}
