//! Operator-only content listings for desktop and phone clients.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use prefrontal_core_store::content_lists::{ContentListFilter, ContentListPosition};
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use crate::artifacts_v2::ArtifactOpError;

pub const OP_ARTIFACT_LIST: &str = "artifact.list_for_user";
pub const OP_REVIEW_LIST: &str = "review.list_for_user";

/// The tables `artifact.list_for_user` reads, so an app watch on the list wakes
/// when any of them changes. Besides the artifact, its owner and the owner's
/// placement, each copy's origin (which decides whether it is listed) comes from
/// the bundle, review and ask tables that point at it.
pub const ARTIFACT_LIST_INPUTS: [&str; 7] = [
    "artifact",
    "agent",
    "agent_placement",
    "ask_artifact",
    "page_bundle",
    "page_bundle_file",
    "review_round",
];

/// The tables `review.list_for_user` reads, for the same app watch wake-ups.
pub const REVIEW_LIST_INPUTS: [&str; 7] = [
    "review",
    "review_round",
    "review_note",
    "review_reply",
    "artifact",
    "agent",
    "agent_placement",
];

pub const OPERATIONS: [(&str, ManagementOperationKind); 2] = [
    (OP_ARTIFACT_LIST, ManagementOperationKind::Query),
    (OP_REVIEW_LIST, ManagementOperationKind::Query),
];

pub fn operations() -> Vec<ManagementOperation> {
    OPERATIONS
        .iter()
        .map(|(name, kind)| ManagementOperation {
            name: (*name).to_string(),
            kind: kind.clone(),
            description: None,
        })
        .collect()
}

pub fn handles(method: &str) -> bool {
    matches!(method, OP_ARTIFACT_LIST | OP_REVIEW_LIST)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    workspace_id: Option<String>,
    project_id: Option<String>,
    agent_id: Option<String>,
    limit: Option<usize>,
    cursor: Option<String>,
    /// `"all"` also lists the copies core made for page bundles and review
    /// rounds. Only the artifact list takes it.
    include: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    version: u8,
    method: String,
    filter: ContentListFilter,
    before: ContentListPosition,
    /// Whether the page listed every origin. Left out when it did not, so a
    /// default list's cursor reads as it did before origins existed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    all: bool,
}

fn invalid(message: impl Into<String>) -> ArtifactOpError {
    ArtifactOpError::new("invalid_request", message)
}

fn cursor_invalid() -> ArtifactOpError {
    ArtifactOpError::new(
        "invalid_cursor",
        "cursor is malformed or belongs to another listing",
    )
}

/// Admission is supplied by the serving route, never by request parameters.
pub fn dispatch(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
    operator: bool,
) -> Result<Value, ArtifactOpError> {
    if !operator {
        return Err(ArtifactOpError::new(
            "operator_required",
            "content listings require the operator's route",
        ));
    }
    let request: Request = serde_json::from_value(params).map_err(|e| invalid(e.to_string()))?;
    let filter = ContentListFilter {
        workspace_id: request.workspace_id,
        project_id: request.project_id,
        agent_id: request.agent_id,
    };
    if [&filter.workspace_id, &filter.project_id, &filter.agent_id]
        .into_iter()
        .flatten()
        .any(|s| s.trim().is_empty())
    {
        return Err(invalid("filters must not be blank"));
    }
    let limit = request.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(invalid("limit must be between 1 and 200"));
    }
    let all = match (method, request.include.as_deref()) {
        (_, None) => false,
        (OP_ARTIFACT_LIST, Some("all")) => true,
        (OP_ARTIFACT_LIST, Some(_)) => return Err(invalid("include must be \"all\" when given")),
        (_, Some(_)) => return Err(invalid("include applies only to the artifact list")),
    };
    let before = request
        .cursor
        .map(|text| {
            let bytes = URL_SAFE_NO_PAD.decode(text).map_err(|_| cursor_invalid())?;
            let cursor: Cursor = serde_json::from_slice(&bytes).map_err(|_| cursor_invalid())?;
            if cursor.version != 1
                || cursor.method != method
                || cursor.filter != filter
                || cursor.all != all
                || cursor.before.created_at < 0
                || cursor.before.id.is_empty()
            {
                return Err(cursor_invalid());
            }
            Ok(cursor.before)
        })
        .transpose()?;
    let mut positions = Vec::new();
    let (key, mut values) = match method {
        OP_ARTIFACT_LIST => {
            let rows = store
                .artifacts_for_user_page(&filter, before.as_ref(), limit + 1, all)
                .map_err(|e| ArtifactOpError::new("store_error", e.to_string()))?;
            let values = rows
                .into_iter()
                .map(|row| {
                    positions.push(ContentListPosition {
                        created_at: row.artifact.created_at,
                        id: row.artifact.artifact_id.clone(),
                    });
                    let mut value = crate::artifacts_v2::encode_record(&row.artifact);
                    value["agentId"] = json!(row.artifact.owner_agent_id);
                    value["agentName"] = json!(row.agent_name);
                    value["projectId"] = json!(row.artifact.project_id);
                    value["projectRoot"] = json!(row.project_roots.first());
                    value["projectRoots"] = json!(row.project_roots);
                    value["origin"] = json!(row.origin);
                    value["copies"] = row
                        .copies
                        .iter()
                        .map(|copy| match &copy.ask_id {
                            Some(ask) => json!({"artifactId": copy.artifact_id, "askId": ask}),
                            None => json!({"artifactId": copy.artifact_id}),
                        })
                        .collect();
                    value
                })
                .collect::<Vec<_>>();
            ("items", values)
        }
        OP_REVIEW_LIST => {
            let rows = store
                .reviews_for_user_page(&filter, before.as_ref(), limit + 1)
                .map_err(|e| ArtifactOpError::new("store_error", e.to_string()))?;
            if rows
                .iter()
                .take(limit)
                .any(|row| row.review.subject_kind == "artifact" && row.artifact_title.is_none())
            {
                return Err(ArtifactOpError::new(
                    "invalid_subject",
                    "artifact no longer exists",
                ));
            }
            let values = rows
                .into_iter()
                .map(|row| {
                    let mut r = row.review;
                    positions.push(ContentListPosition {
                        created_at: r.created_at_ms,
                        id: r.review_id.clone(),
                    });
                    let title = crate::reviews::summary_title(&r, row.artifact_title.as_deref());
                    crate::reviews::add_artifact_subject_metadata(
                        &mut r.subject,
                        row.artifact_mime.as_deref(),
                        row.artifact_byte_count,
                    );
                    json!({
                        "id": r.review_id, "agentId": r.agent_id, "agentName": row.agent_name,
                        "projectId": row.project_id, "projectRoot": row.project_roots.first(),
                        "projectRoots": row.project_roots,
                        "subject": r.subject, "askId": r.ask_request_id,
                        "createdAtMs": r.created_at_ms, "updatedAtMs": r.updated_at_ms,
                        "rounds": r.rounds, "notes": r.notes, "openNotes": r.open_notes,
                        "title": title, "agentReplies": r.agent_replies,
                        "lastAgentReplyAtMs": r.last_agent_reply_at_ms,
                    })
                })
                .collect::<Vec<_>>();
            ("reviews", values)
        }
        _ => {
            return Err(ArtifactOpError::new(
                "unknown_method",
                format!("unknown method '{method}'"),
            ))
        }
    };
    let has_more = values.len() > limit;
    values.truncate(limit);
    let next_cursor = if has_more {
        Some(
            URL_SAFE_NO_PAD.encode(
                serde_json::to_vec(&Cursor {
                    version: 1,
                    method: method.to_string(),
                    filter,
                    before: positions.remove(limit - 1),
                    all,
                })
                .expect("content cursor serializes"),
            ),
        )
    } else {
        None
    };
    Ok(json!({key: values, "nextCursor": next_cursor}))
}

#[cfg(test)]
#[path = "content_lists_tests.rs"]
mod tests;
