//! Passive disk-write diagnostics. Live mode subtracts two samples with the
//! same historical window start, so old buckets cannot expire between samples.
use crate::op_error::ManagerOpError;
use prefrontal_core::write_ledger::{now_ms, MINUTE_MS};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;
use std::sync::Arc;

pub fn parameters(params: &Value) -> Result<(u64, Option<String>, Option<u64>), ManagerOpError> {
    let invalid = |message: &str| ManagerOpError {
        code: "invalid_request",
        message: message.into(),
    };
    if !params.is_object() {
        return Err(invalid("params must be an object"));
    }
    let window = match params.get("window_minutes") {
        None => 10,
        Some(value) => value
            .as_u64()
            .filter(|v| (1..=10080).contains(v))
            .ok_or_else(|| invalid("window_minutes must be an integer from 1 to 10080"))?,
    };
    let scope = match params.get("scope_id") {
        None => None,
        Some(Value::String(id)) if !id.is_empty() => Some(id.clone()),
        _ => return Err(invalid("scope_id must be a nonempty string")),
    };
    let live = match params.get("live_seconds") {
        None => None,
        Some(value) => Some(
            value
                .as_u64()
                .filter(|v| (1..=60).contains(v))
                .ok_or_else(|| invalid("live_seconds must be an integer from 1 to 60"))?,
        ),
    };
    Ok((window, scope, live))
}
pub async fn writes_census(
    store: Arc<AlfonsoCoreStore>,
    params: Value,
) -> Result<Value, ManagerOpError> {
    let (window, scope, live) = parameters(&params)?;
    let since = now_ms().saturating_sub(window * MINUTE_MS);
    let sample = |store: Arc<AlfonsoCoreStore>, scope: Option<String>| async move {
        tokio::task::spawn_blocking(move || store.writes_census(since, scope.as_deref()))
            .await
            .map_err(|e| ManagerOpError {
                code: "store_error",
                message: e.to_string(),
            })?
            .map_err(|e| ManagerOpError {
                code: "store_error",
                message: e.to_string(),
            })
    };
    let before = sample(store.clone(), scope.clone()).await?;
    let report = if let Some(seconds) = live {
        tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
        sample(store, scope).await?.delta(&before)
    } else {
        before
    };
    serde_json::to_value(report).map_err(|e| ManagerOpError {
        code: "internal_error",
        message: e.to_string(),
    })
}
