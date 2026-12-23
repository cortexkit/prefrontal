//! Only the daemon-stamped Basal flow can finish its waits.
use crate::flow_sinks::{decode, invalid, refuse, SinkError};
use prefrontal_core_store::{
    flow_install::{FlowBoardStamp, FlowSinkAuthority},
    AlfonsoCoreStore,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub const OP: &str = "sink.wait_resolve";
pub const CAPABILITY: &str = "flow-wait-resolve/v1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    stamp: FlowBoardStamp,
    receipt_key: String,
    outcome: Outcome,
    note: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    Met,
    Failed,
}

pub(crate) fn dispatch_with_authority(
    store: &AlfonsoCoreStore,
    principal: Option<&str>,
    params: Value,
    now: i64,
    authority: FlowSinkAuthority<'_>,
) -> Result<Value, SinkError> {
    if principal != Some("reserved:basal") {
        return Err(refuse("sink_principal_refused"));
    }
    let request: Request = decode(params)?;
    crate::flow_sinks::check_identity(
        "stamp.",
        &request.stamp.flow_id,
        request.stamp.flow_version,
    )?;
    if request.receipt_key.is_empty()
        || request.receipt_key.len() > 256
        || request.receipt_key.chars().any(char::is_control)
    {
        return Err(invalid(
            "receipt_key",
            "must be 1 to 256 bytes without control characters",
        ));
    }
    if request
        .note
        .as_ref()
        .is_some_and(|note| note.len() > 500 || note.chars().any(char::is_control))
    {
        return Err(invalid(
            "note",
            "must be at most 500 bytes without control characters",
        ));
    }
    let outcome = match request.outcome {
        Outcome::Met => "met",
        Outcome::Failed => "failed",
    };
    let digest = format!(
        "{:x}",
        Sha256::digest(
            json!({"stamp":request.stamp,"outcome":outcome,"note":request.note}).to_string()
        )
    );
    let key = json!([OP, request.stamp.flow_id, request.receipt_key]).to_string();
    store
        .commit_flow_wait_resolve_with_authority(
            &request.stamp,
            &key,
            &digest,
            outcome,
            request.note.as_deref(),
            now,
            authority,
        )
        .map_err(Into::into)
}

#[cfg(test)]
mod tests;
