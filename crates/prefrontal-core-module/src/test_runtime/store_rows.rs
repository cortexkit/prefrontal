//! Rows for the usage and attempt tables, and a count over all tables.

use std::path::Path;

use prefrontal_core::consult::types::{ConsultPhase, LlmAttemptRecord, LlmAttemptState};
use serde_json::{json, Value};

pub fn usage_attempt(
    id: &str,
    registry_context_json: Option<Value>,
    model: Value,
    usage_json: Option<Value>,
) -> LlmAttemptRecord {
    LlmAttemptRecord {
        attempt_id: id.to_string(),
        consult_id: "consult-usage".to_string(),
        phase: ConsultPhase::Fanout,
        round: 0,
        subject_key: id.to_string(),
        attempt_n: 1,
        phase_epoch: 0,
        input_evidence_watermark: 0,
        send_payload_json: json!({ "model": model }).to_string(),
        payload_digest: "digest".to_string(),
        registry_context_json: registry_context_json.map(|value| value.to_string()),
        usage_json: usage_json.map(|value| value.to_string()),
        session_id: format!("session-{id}"),
        send_id: format!("send-{id}"),
        state: LlmAttemptState::Replied,
        next_action_at: 0,
        probe_attempts: 0,
        cancel_requested_at: None,
        cancel_grace_at: None,
        result_ref: None,
        rejected_text: None,
        error_json: None,
        late_recovery_status: None,
        created_at: 0,
        sent_at: Some(0),
        settled_at: Some(1),
    }
}

pub fn sqlite_total_rows(path: &Path) -> i64 {
    let connection = rusqlite::Connection::open(path).unwrap();
    let tables = connection
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    tables
        .into_iter()
        .map(|table| {
            let escaped = table.replace('"', "\"\"");
            connection
                .query_row(&format!("SELECT COUNT(*) FROM \"{escaped}\""), [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap()
        })
        .sum()
}
