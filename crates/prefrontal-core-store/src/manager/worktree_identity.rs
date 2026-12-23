//! Validation of the project identity fields a task's worktree record
//! carries, and the rule that a later write keeps a complete identity
//! already stored for the task.

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{Map, Value};

pub(super) fn worktree_has_full_identity(worktree: &Map<String, Value>) -> bool {
    [
        "projectId",
        "projectIdProvisional",
        "projectIdProvisionalSince",
    ]
    .into_iter()
    .all(|field| worktree.contains_key(field))
}

pub(super) fn worktree_identity_is_valid_value(worktree: &Map<String, Value>) -> bool {
    if worktree.contains_key("project_id")
        || worktree.contains_key("project_id_provisional")
        || worktree.contains_key("project_id_provisional_since")
    {
        return false;
    }
    if !worktree
        .get("repoRoot")
        .and_then(Value::as_str)
        .is_some_and(|origin| !origin.is_empty())
    {
        return false;
    }
    if worktree
        .get("projectIdHint")
        .is_some_and(|hint| !hint.as_str().is_some_and(|hint| !hint.is_empty()))
    {
        return false;
    }
    let identity_field_count = [
        "projectId",
        "projectIdProvisional",
        "projectIdProvisionalSince",
    ]
    .into_iter()
    .filter(|field| worktree.contains_key(*field))
    .count();
    if identity_field_count == 0 {
        return true;
    }
    if !worktree_has_full_identity(worktree) {
        return false;
    }
    let has_project_id = worktree
        .get("projectId")
        .and_then(Value::as_str)
        .is_some_and(|project_id| !project_id.is_empty());
    let Some(provisional) = worktree
        .get("projectIdProvisional")
        .and_then(Value::as_bool)
    else {
        return false;
    };
    let timestamp_is_valid = match (provisional, worktree.get("projectIdProvisionalSince")) {
        (false, Some(Value::Null)) => true,
        (true, Some(Value::Number(value))) => value.as_i64().is_some_and(|value| value >= 0),
        _ => false,
    };
    has_project_id && timestamp_is_valid
}

pub(super) fn worktree_identity_is_valid(worktree_json: &str) -> bool {
    let Ok(Value::Object(worktree)) = serde_json::from_str::<Value>(worktree_json) else {
        return false;
    };
    worktree_identity_is_valid_value(&worktree)
}

pub(super) fn require_worktree_identity(worktree_json: Option<&str>) -> rusqlite::Result<()> {
    if worktree_json.is_some_and(|json| !worktree_identity_is_valid(json)) {
        return Err(rusqlite::Error::InvalidParameterName(
            "identity-integrity".to_string(),
        ));
    }
    Ok(())
}

pub(super) fn preserve_worktree_identity(
    conn: &Connection,
    background_task_id: &str,
    worktree_json: &str,
) -> rusqlite::Result<String> {
    require_worktree_identity(Some(worktree_json))?;
    let Value::Object(mut incoming) = serde_json::from_str::<Value>(worktree_json)
        .map_err(|_| rusqlite::Error::InvalidParameterName("identity-integrity".to_string()))?
    else {
        return Err(rusqlite::Error::InvalidParameterName(
            "identity-integrity".to_string(),
        ));
    };
    if worktree_has_full_identity(&incoming) {
        return Ok(worktree_json.to_string());
    }
    let existing: Option<String> = conn
        .query_row(
            "SELECT worktree_json FROM manager_task WHERE background_task_id = ?1 AND worktree_json IS NOT NULL",
            params![background_task_id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(existing) = existing else {
        return Ok(worktree_json.to_string());
    };
    let Ok(Value::Object(existing)) = serde_json::from_str::<Value>(&existing) else {
        return Ok(worktree_json.to_string());
    };
    if !worktree_identity_is_valid_value(&existing) || !worktree_has_full_identity(&existing) {
        return Ok(worktree_json.to_string());
    }
    for field in [
        "projectId",
        "projectIdProvisional",
        "projectIdProvisionalSince",
    ] {
        incoming.insert(field.to_string(), existing[field].clone());
    }
    serde_json::to_string(&Value::Object(incoming))
        .map_err(|_| rusqlite::Error::InvalidParameterName("identity-integrity".to_string()))
}
