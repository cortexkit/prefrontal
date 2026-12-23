//! The app's removal progress and Chat Views' readback of removed chats.

use super::receipts::{ChatState, PlannedChat, Removal};
use super::*;

/// Removal ids are Agents and Projects' 32-hex ids; anything longer than a
/// group id's limit is refused rather than looked up.
const MAX_REMOVAL_ID_BYTES: usize = 128;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusRequest {
    removal_id: String,
}

pub(super) fn status(state: &CoreState, params: Value) -> Result<Value, ErrorBody> {
    read(state, params, View::Progress)
}

pub(super) fn deleted_chats(state: &CoreState, params: Value) -> Result<Value, ErrorBody> {
    read(state, params, View::DeletedChats).map_err(|mut error| {
        error.message = match error.code.as_str() {
            "invalid_params" => "Send a valid removal ID.",
            _ => "This computer couldn't read the removal record. Try again.",
        }
        .into();
        error
    })
}

#[derive(Clone, Copy)]
enum View {
    Progress,
    DeletedChats,
}

fn read(state: &CoreState, params: Value, view: View) -> Result<Value, ErrorBody> {
    let invalid = || {
        ErrorBody::new("invalid_params", "Send a valid removal ID.")
            .with_detail(json!({"field": "removal_id"}))
    };
    let StatusRequest { removal_id } = serde_json::from_value(params).map_err(|_| invalid())?;
    if removal_id.is_empty() || removal_id.len() > MAX_REMOVAL_ID_BYTES {
        return Err(invalid());
    }
    let computer = state
        .store
        .ensure_local_machine_binding()
        .map_err(|_| refusal("review_unavailable"))?
        .machine_id;
    let Some(json) = state
        .store
        .project_removal_outcome(&removal_id)
        .map_err(store_error)?
    else {
        return Ok(
            json!({"removal_id": removal_id, "computer": computer, "receipt": "none", "groups": []}),
        );
    };
    let removal: Removal = serde_json::from_str(&json).map_err(|error| {
        tracing::warn!(%error, %removal_id, "project removal record unreadable");
        refusal("review_unavailable")
    })?;
    let has_review = removal.review_id.is_some() && removal.review_digest.is_some();
    let groups: Vec<_> = removal
        .groups
        .iter()
        .map(|group| {
            let mut reply = json!({"group": group.group});
            if matches!(view, View::Progress) {
                reply["scope"] = json!(SCOPE);
            }
            if let Some(verdict) = group.verdict {
                reply["status"] = json!(verdict);
            } else if group
                .chats
                .iter()
                .any(|chat| chat.state == ChatState::Pending)
            {
                reply["status"] = json!("pending");
            } else {
                reply["status"] = json!("done");
                match view {
                    View::Progress => {
                        let count = |includes: fn(ChatState) -> bool| {
                            group
                                .chats
                                .iter()
                                .filter(|chat| includes(chat.state))
                                .count()
                        };
                        reply["deleted"] = json!(count(ChatState::counts_as_deleted));
                        reply["kept_changed"] =
                            json!(count(|state| state == ChatState::KeptChanged));
                    }
                    View::DeletedChats if has_review => {
                        let chats: Vec<_> = group.chats.iter().filter_map(deleted_chat).collect();
                        reply["chats"] = json!(chats);
                    }
                    // Older outcomes have no review identity to correlate with the selection.
                    View::DeletedChats => {}
                }
            }
            reply
        })
        .collect();
    let mut reply = json!({
        "removal_id": removal_id, "computer": computer, "receipt": "known", "groups": groups,
    });
    if matches!(view, View::DeletedChats) {
        reply["project_id"] = json!(removal.project_id);
        reply["review_id"] = json!(removal.review_id);
        reply["review_digest"] = json!(removal.review_digest);
    }
    Ok(reply)
}

fn deleted_chat(chat: &PlannedChat) -> Option<Value> {
    let outcome = match chat.state {
        ChatState::Deleted => "deleted",
        ChatState::AlreadyGone => "already_gone",
        ChatState::Pending | ChatState::KeptChanged | ChatState::Unconfirmed => return None,
    };
    Some(json!({
        "runner": chat.chat.runner, "harness": chat.chat.harness,
        "session_id": chat.chat.session_id, "incarnation": chat.revision.incarnation,
        "outcome": outcome,
    }))
}
