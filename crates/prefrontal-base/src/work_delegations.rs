//! Caller-scoped delegation projection consumed by the phone board.

use std::collections::HashMap;

use prefrontal_core::manager::task_record::TaskResultRecord;
use prefrontal_core_store::{AlfonsoCoreStore, DelegationStoreRow};
use serde::Serialize;
use serde_json::{json, Value};

use crate::task_lifecycle::worker_visibility::{mason_productivity_hint, progress_last_tool};

pub const OP_DELEGATIONS: &str = "work.delegations";
const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 200;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DelegationsError {
    pub code: &'static str,
    pub message: String,
}

impl DelegationsError {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_request",
            message: message.into(),
        }
    }

    fn store(message: impl Into<String>) -> Self {
        Self {
            code: "store_error",
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionActivityOverlay {
    pub last_activity_ms: i64,
    pub last_tool: Option<(String, i64)>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct LastActivityWire {
    at_ms: i64,
    source: &'static str,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct LastToolCallWire {
    name: String,
    at_ms: i64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct DelegationWireRow {
    id: String,
    kind: &'static str,
    title: String,
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_harness: Option<String>,
    last_activity_ms: i64,
    activity_source: &'static str,
    last_activity: LastActivityWire,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_tool_call: Option<LastToolCallWire>,
    #[serde(skip_serializing_if = "Option::is_none")]
    productivity: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    launched_at_ms: Option<i64>,
    updated_at_ms: i64,
    created_at_ms: i64,
    terminal: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    delivery: Option<Value>,
}

fn optional_non_empty(params: &Value, key: &str) -> Result<Option<String>, DelegationsError> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if !value.trim().is_empty() => {
            Ok(Some(value.trim().to_string()))
        }
        Some(Value::String(_)) => Err(DelegationsError::invalid(format!(
            "{key} must not be empty"
        ))),
        Some(_) => Err(DelegationsError::invalid(format!("{key} must be a string"))),
    }
}

fn parse_since_ms(params: &Value) -> Result<i64, DelegationsError> {
    match params.get("sinceMs") {
        None | Some(Value::Null) => Ok(0),
        Some(value) => value
            .as_i64()
            .ok_or_else(|| DelegationsError::invalid("sinceMs must be an i64")),
    }
}

fn parse_limit(params: &Value) -> Result<usize, DelegationsError> {
    match params.get("limit") {
        None | Some(Value::Null) => Ok(DEFAULT_LIMIT),
        Some(value) => {
            let value = value
                .as_u64()
                .ok_or_else(|| DelegationsError::invalid("limit must be a u32"))?;
            let value = usize::try_from(value)
                .map_err(|_| DelegationsError::invalid("limit must be a u32"))?;
            Ok(value.min(MAX_LIMIT))
        }
    }
}

fn delivery_value(text: Option<&str>) -> Option<Value> {
    let text = text?;
    let open = text.rfind("<alfonso_background_result>")?;
    let start = open + "<alfonso_background_result>".len();
    let close = text[start..].find("</alfonso_background_result>")?;
    serde_json::from_str(text[start..start + close].trim()).ok()
}

fn delivery_projection(results: &[TaskResultRecord]) -> Option<Value> {
    let newest = results.last()?;
    let newest_value = delivery_value(newest.result_text.as_deref())?;
    let previous_sha = results
        .len()
        .checked_sub(2)
        .and_then(|index| results.get(index))
        .and_then(|result| delivery_value(result.result_text.as_deref()))
        .and_then(|value| {
            value
                .get("commit_sha")
                .and_then(Value::as_str)
                .map(str::to_string)
        });
    Some(json!({
        "sha": newest_value.get("commit_sha").cloned().unwrap_or(Value::Null),
        "acceptanceSummary": newest_value.get("notes").cloned().unwrap_or(Value::Null),
        "declaredAtMs": newest.snapshotted_at,
        "revision": results.len(),
        "supersedesSha": previous_sha,
    }))
}

fn wire_row(
    row: DelegationStoreRow,
    declarations: &[TaskResultRecord],
    candidacy_activity: &HashMap<String, SessionActivityOverlay>,
    now_ms: i64,
    no_edits_after_ms: i64,
) -> DelegationWireRow {
    let overlay = row
        .worker_session_id
        .as_ref()
        .and_then(|session_id| candidacy_activity.get(session_id));
    let declaration_activity_ms = declarations
        .last()
        .map(|result| result.snapshotted_at)
        .unwrap_or(i64::MIN);
    let (last_activity_ms, activity_source) = match overlay {
        Some(overlay) if overlay.last_activity_ms >= declaration_activity_ms => {
            (overlay.last_activity_ms, "candidacy")
        }
        _ if declaration_activity_ms > row.generation_activity_ms => {
            (declaration_activity_ms, "store")
        }
        _ => (row.generation_activity_ms, "store"),
    };
    let last_tool = overlay
        .and_then(|overlay| overlay.last_tool.clone())
        .or_else(|| progress_last_tool(row.progress_json.as_deref()));
    let launched_at_ms = row.launched_at_ms;
    let productivity = mason_productivity_hint(
        row.agent.as_deref(),
        row.worktree_json.as_deref(),
        launched_at_ms.unwrap_or(row.created_at_ms),
        now_ms,
        no_edits_after_ms,
    );
    DelegationWireRow {
        id: row.id,
        kind: row.kind.as_str(),
        title: row.title,
        status: row.status,
        worker_session_id: row.worker_session_id,
        worker_harness: row.worker_harness,
        last_activity_ms,
        activity_source,
        last_activity: LastActivityWire {
            at_ms: last_activity_ms,
            source: if activity_source == "candidacy" {
                "candidacy"
            } else {
                "transcript"
            },
        },
        last_tool_call: last_tool.map(|(name, at_ms)| LastToolCallWire { name, at_ms }),
        productivity,
        launched_at_ms,
        updated_at_ms: row.updated_at_ms.max(declaration_activity_ms),
        created_at_ms: row.created_at_ms,
        terminal: row.terminal,
        delivery: delivery_projection(declarations),
    }
}

/// Drive the durable join and overlay the process-local generation activity map.
pub fn dispatch(
    params: Value,
    store: &AlfonsoCoreStore,
    candidacy_activity: &HashMap<String, SessionActivityOverlay>,
    now_ms: i64,
    no_edits_after_ms: i64,
) -> Result<Value, DelegationsError> {
    if !params.is_object() {
        return Err(DelegationsError::invalid(
            "work.delegations params must be an object",
        ));
    }
    let caller_session = optional_non_empty(&params, "callerSession")?;
    let caller_directory = optional_non_empty(&params, "callerDirectory")?;
    if caller_session.is_none() && caller_directory.is_none() {
        return Err(DelegationsError::invalid(
            "work.delegations requires callerSession or callerDirectory",
        ));
    }
    let since_ms = parse_since_ms(&params)?;
    let limit = parse_limit(&params)?;
    let source_rows = store
        .list_delegation_rows(
            caller_session.as_deref(),
            caller_directory.as_deref(),
            since_ms,
            MAX_LIMIT,
        )
        .map_err(|error| DelegationsError::store(error.to_string()))?;
    let mut session_ids = source_rows
        .iter()
        .filter_map(|row| row.worker_session_id.clone())
        .collect::<Vec<_>>();
    session_ids.sort();
    session_ids.dedup();
    let mut declarations_by_session: HashMap<String, Vec<TaskResultRecord>> = HashMap::new();
    for (session_id, declaration) in store
        .list_task_result_declarations_by_sessions(&session_ids)
        .map_err(|error| DelegationsError::store(error.to_string()))?
    {
        declarations_by_session
            .entry(session_id)
            .or_default()
            .push(declaration);
    }
    let mut rows = Vec::with_capacity(source_rows.len());
    for row in source_rows {
        let declarations = row
            .worker_session_id
            .as_ref()
            .and_then(|session_id| declarations_by_session.get(session_id))
            .map(Vec::as_slice)
            .unwrap_or_default();
        rows.push(wire_row(
            row,
            declarations,
            candidacy_activity,
            now_ms,
            no_edits_after_ms,
        ));
    }
    rows.sort_by(|left, right| {
        left.terminal
            .cmp(&right.terminal)
            .then_with(|| right.updated_at_ms.cmp(&left.updated_at_ms))
            .then_with(|| left.id.cmp(&right.id))
    });
    rows.truncate(limit);
    Ok(json!({ "delegations": rows }))
}
