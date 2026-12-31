use std::sync::Arc;

use prefrontal_core_store::{work_score_report::ScoreReportQuery, AlfonsoCoreStore};
use serde_json::Value;

use crate::op_error::ManagerOpError;

pub const OP: &str = "work.score_report";
const MAX_WINDOW_MS: i128 = 366 * 24 * 60 * 60 * 1000;

// Explain that only the person's desktop or paired phone can read the report.
pub const OPERATOR_ONLY: &str =
    "Only your Alfonso app on this computer or your paired phone can read the score report.";

pub(crate) async fn build(
    store: Arc<AlfonsoCoreStore>,
    params: Value,
) -> Result<Value, ManagerOpError> {
    for bound in ["iq_min", "iq_max"] {
        if params
            .get(bound)
            .is_some_and(|value| !matches!(value.as_u64(), Some(0..=100)))
        {
            // Say that each optional, inclusive IQ bound is a whole number from 0 to 100.
            return Err(ManagerOpError::invalid(
                "IQ bounds must be integers from 0 to 100.",
            ));
        }
    }
    let query: ScoreReportQuery = serde_json::from_value(params).map_err(|_| {
        // Name the required integer epoch-millisecond endpoints, boolean split, and optional project id.
        ManagerOpError::invalid("score_report needs from_ms and to_ms as integer epoch milliseconds and split_effort as a boolean; project_id is an optional string.")
    })?;
    if query.iq_min.unwrap_or(0) > query.iq_max.unwrap_or(100) {
        // Say that the lower IQ bound can't be above the upper one.
        return Err(ManagerOpError::invalid("iq_min must not exceed iq_max."));
    }
    let window = i128::from(query.to_ms) - i128::from(query.from_ms);
    if window < 0 {
        // Tell callers that to_ms must not precede from_ms.
        return Err(ManagerOpError::invalid(
            "score_report needs to_ms at or after from_ms.",
        ));
    }
    if window > MAX_WINDOW_MS {
        return Err(ManagerOpError {
            code: "score_report_window_too_large",
            // Say that score_report allows at most 366 days and to narrow the range.
            message: "score_report covers at most 366 days; narrow from_ms and to_ms.".into(),
        });
    }
    let report = tokio::task::spawn_blocking(move || store.work_score_report(&query))
        .await
        .map_err(ManagerOpError::store)?
        .map_err(ManagerOpError::store)?;
    serde_json::to_value(report).map_err(ManagerOpError::store)
}

/// Take over the scores that older versions left in the task rows into the report's own table, in small steps,
/// so that they don't get in anybody's way. The newest come first, for they are looked at.
pub fn spawn_fill(store: std::sync::Arc<AlfonsoCoreStore>) -> tokio::task::JoinHandle<()> {
    const STEP: u32 = 300;
    const START: std::time::Duration = std::time::Duration::from_secs(30);
    const PAUSE: std::time::Duration = std::time::Duration::from_millis(500);
    const RETRY: std::time::Duration = std::time::Duration::from_secs(60);
    tokio::spawn(async move {
        tokio::time::sleep(START).await;
        loop {
            let store = std::sync::Arc::clone(&store);
            let step = tokio::task::spawn_blocking(move || store.fill_work_scores(STEP)).await;
            match step {
                Ok(Ok(true)) => tokio::time::sleep(PAUSE).await,
                Ok(Ok(false)) => return,
                Ok(Err(error)) => {
                    tracing::warn!(%error, "older scores will be taken over later");
                    tokio::time::sleep(RETRY).await;
                }
                Err(_) => return,
            }
        }
    })
}
