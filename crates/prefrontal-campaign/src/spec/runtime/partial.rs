use prefrontal_base::{clock::now_ms, op_error::ManagerOpError};
use prefrontal_core::campaign::{SpecFinding, SPEC_MEMBER_REPLY_SCHEMA_V1};
use prefrontal_core::consult::{LlmAttemptRecord, LlmAttemptState, MemberVerdictRecord};
use prefrontal_core_store::{AlfonsoCoreStore, PartialMemberVerdictOutcome};
use serde_json::{json, Value};

use crate::consult::query_items::attempt_error_code;

fn failed_or_dead(attempt: &LlmAttemptRecord) -> bool {
    matches!(
        attempt.state,
        LlmAttemptState::Failed | LlmAttemptState::Dead
    )
}

pub(super) fn is_partial(row: &MemberVerdictRecord) -> bool {
    serde_json::from_str::<Value>(&row.ingest_flags_json)
        .is_ok_and(|flags| flags["partial"] == true)
}

pub(super) fn owns_partial(attempt: &LlmAttemptRecord, verdicts: &[MemberVerdictRecord]) -> bool {
    failed_or_dead(attempt)
        && verdicts.iter().any(|row| {
            row.attempt_id == attempt.attempt_id
                && row.round == attempt.round
                && row.member_key == attempt.subject_key
                && is_partial(row)
        })
}

pub(super) fn record_dropped_partial(
    store: &AlfonsoCoreStore,
    leaf: &LlmAttemptRecord,
) -> Result<Option<PartialMemberVerdictOutcome>, ManagerOpError> {
    if !failed_or_dead(leaf) {
        return Ok(None);
    }
    let findings = store
        .list_seat_record_items(&leaf.attempt_id)
        .map_err(ManagerOpError::store)?
        .into_iter()
        .filter(|item| !item.withdrawn)
        .map(|item| serde_json::from_str::<SpecFinding>(&item.body_json))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| ManagerOpError::corrupt(format!("recorded finding: {error}")))?;
    if findings.is_empty() {
        return Ok(None);
    }
    let reason = attempt_error_code(leaf).unwrap_or_else(|| leaf.state.token().to_string());
    let body = json!({
        "schema": SPEC_MEMBER_REPLY_SCHEMA_V1,
        "findings": findings,
        "proposed_sections": [],
        "summary": format!("This reviewer stopped before it submitted ({reason}). These are the findings it recorded before it stopped. It didn't finish its review, so the sections it didn't reach aren't covered by it."),
    });
    let flags = json!({"schema": SPEC_MEMBER_REPLY_SCHEMA_V1, "partial": true});
    store
        .record_partial_member_verdict(
            &leaf.attempt_id,
            &leaf.subject_key,
            &body.to_string(),
            &flags.to_string(),
            now_ms(),
        )
        .map(Some)
        .map_err(ManagerOpError::store)
}
