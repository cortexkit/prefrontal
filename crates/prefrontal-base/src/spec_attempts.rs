//! The open attempts of a specification campaign, as rows and as the refusal that names them.

use crate::op_error::ManagerOpError;
use crate::{athena_render, clock::now_ms};
use prefrontal_core::consult::types::{LlmAttemptRecord, LlmAttemptState};
use serde_json::{json, Value};

pub fn spec_refire_source_busy(source_id: &str, attempts: &[LlmAttemptRecord]) -> ManagerOpError {
    ManagerOpError {
        code: "spec_refire_source_busy",
        message: format!(
            "campaign {source_id} still has prepared, sent, or canceling attempts; settle or cancel them before refiring\n{}",
            athena_render::render_open_spec_attempts(
                &spec_open_attempt_rows(attempts),
                now_ms() as f64
            ),
        ),
    }
}

/// Open attempts are independent of the campaign's presented phase and minted
/// slices. In particular, a previous synthesis epoch may still need cancellation
/// while the campaign presents an owner park.
pub fn spec_open_attempt_rows(attempts: &[LlmAttemptRecord]) -> Value {
    json!(attempts
        .iter()
        .filter(|attempt| matches!(
            attempt.state,
            LlmAttemptState::Prepared | LlmAttemptState::Sent | LlmAttemptState::Canceling
        ))
        .map(|attempt| {
            let wait = (attempt.state == LlmAttemptState::Prepared)
                .then(|| {
                    crate::routing_wait::RoutingWait::from_error_json(attempt.error_json.as_deref())
                })
                .flatten();
            let mut row = json!({
            "attemptId": attempt.attempt_id,
            "role": attempt.subject_key,
            "phase": attempt.phase.token(),
            "state": attempt.state.token(),
            "startedAtMs": attempt.created_at,
            });
            if let Some(wait) = wait {
                row["routingWait"] = json!(wait.message());
                row["retryAtMs"] = json!(wait.retry_at);
                row["refusalCode"] = json!(wait.reason);
            }
            row
        })
        .collect::<Vec<_>>())
}
