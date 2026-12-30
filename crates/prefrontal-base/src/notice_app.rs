//! User-principal notice operations. The wire handler admits the attested operator
//! or a daemon-stamped local desktop route, using the same app admission as asks.
//! Agent heads use the separate sender-scoped `notify` tool, not these cross-sender reads.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use prefrontal_core_store::{
    user_notice::{UserNoticeAppError, UserNoticeMute},
    AlfonsoCoreStore, CoreStoreError,
};
use prefrontal_ground::display_tags;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

fn refused(code: &str) -> ErrorBody {
    let message = match code {
        "notice.not_found" => "This notice no longer exists: it was deleted or has expired.",
        "notice.mute_invalid" => "This mute can't be set. A mute covers one sender (scope `sender`) or one kind of notice (scope `prefix`), for `1d`, `7d` or `forever`. Muting a kind needs a notice that has a key, and the system can be muted only by kind, never as a whole sender.",
        "notice.cursor_invalid" => "This list cursor isn't valid. Start the list again without a cursor.",
        _ => "This notice request has a missing or invalid argument.",
    };
    ErrorBody::new(code, message)
}

fn storage(error: impl std::fmt::Display) -> ErrorBody {
    ErrorBody::new("store_error", error.to_string())
}

/// A mute leaves with a Fonso that moves, so its change is refused as an answer to one
/// of that Fonso's questions is.
fn mute_storage(error: CoreStoreError) -> ErrorBody {
    match crate::op_error::ManagerOpError::agent_move(&error.to_string()) {
        Some(moving) => ErrorBody::new(moving.code, moving.message),
        None => storage(error),
    }
}

fn sender_name(store: &AlfonsoCoreStore, kind: &str, id: &str) -> Result<String, ErrorBody> {
    if kind == "module" {
        return Ok(crate::module_notice::sender_label(id).into());
    }
    Ok(store
        .get_agent_row(id)
        .map_err(storage)?
        .map(|a| a.name)
        .unwrap_or_else(|| id.into()))
}

fn mute_value(store: &AlfonsoCoreStore, mute: &UserNoticeMute) -> Result<Value, ErrorBody> {
    let mut row = json!({"muteId":mute.id,"senderKind":mute.sender_kind,"senderId":mute.sender_id,
        "senderName":if mute.sender_kind == "flow" { crate::flow_notice::sender_label(store,&mute.sender_id,None).map_err(storage)? } else { sender_name(store,&mute.sender_kind,&mute.sender_id)? },"prefix":mute.prefix,"until":mute.until});
    if let Some(label) = mute.prefix_label() {
        row["prefixLabel"] = json!(label);
    }
    Ok(row)
}

/// The apps decode every attachment as an object naming exactly one of `url`,
/// `path` or `artifact_id`, with optional `title` and `mime`. `notify` accepts a
/// bare string too, and older notices may still store file paths. This serves
/// one shape whatever was stored: a string becomes `{url}` when it is an http(s)
/// URL, `{artifact_id}` when it is an `art_` id, and `{path}` otherwise. An
/// object keeps its first locator in that order plus `title` and `mime`; an
/// entry with no locator is dropped rather than failing the whole list.
fn normalized_attachments(stored: Value) -> Value {
    let entries = match stored {
        Value::Array(entries) => entries,
        Value::Null => return Value::Null,
        other => vec![other],
    };
    let locator = |text: &str| {
        let text = text.trim();
        if text.starts_with("https://") || text.starts_with("http://") {
            json!({"url": text})
        } else if text.starts_with("art_") {
            json!({"artifact_id": text})
        } else {
            json!({"path": text})
        }
    };
    Value::Array(
        entries
            .into_iter()
            .filter_map(|entry| match entry {
                Value::String(text) if !text.trim().is_empty() => Some(locator(&text)),
                Value::Object(object) => {
                    let (key, value) =
                        ["url", "path", "artifact_id"].into_iter().find_map(|key| {
                            object
                                .get(key)
                                .and_then(Value::as_str)
                                .filter(|v| !v.trim().is_empty())
                                .map(|v| (key, v.to_string()))
                        })?;
                    let mut row = serde_json::Map::new();
                    row.insert(key.into(), json!(value));
                    for extra in ["title", "mime"] {
                        if let Some(text) = object.get(extra).and_then(Value::as_str) {
                            row.insert(extra.into(), json!(text));
                        }
                    }
                    Some(Value::Object(row))
                }
                _ => None,
            })
            .collect(),
    )
}

fn cursor(value: Option<&Value>) -> Result<Option<(i64, i64)>, ErrorBody> {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let decoded = value
        .as_str()
        .and_then(|s| URL_SAFE_NO_PAD.decode(s).ok())
        .and_then(|bytes| serde_json::from_slice::<(String, i64, i64)>(&bytes).ok())
        .filter(|(version, _, id)| version == "notice-v1" && *id > 0)
        .map(|(_, at, id)| (at, id));
    decoded
        .map(Some)
        .ok_or_else(|| refused("notice.cursor_invalid"))
}

pub fn list(store: &AlfonsoCoreStore, params: &Value, now: i64) -> Result<Value, ErrorBody> {
    let cursor = cursor(params.get("cursor"))?;
    let limit = params
        .get("limit")
        .and_then(Value::as_i64)
        .map(|v| v.clamp(1, 200) as usize)
        .unwrap_or_else(|| {
            if params["limit"].as_u64().is_some() {
                200
            } else {
                50
            }
        });
    let page = store
        .list_user_notices(cursor, limit, now)
        .map_err(storage)?;
    let notices = page.notices.iter().map(|entry| {
        let n = &entry.notice;
        let mut row = json!({"id":n.id,"senderKind":n.sender_kind,"senderId":n.sender_id,
            "senderName":if n.sender_kind == "flow" { crate::flow_notice::sender_label(store,&n.sender_id,n.subject_agent_id.as_deref()).map_err(storage)? } else { sender_name(store,&n.sender_kind,&n.sender_id)? },"key":n.key,"title":n.title,"body":n.body.as_deref().map(display_tags::plain),
            "attachments":n.attachments.as_deref().map(serde_json::from_str::<Value>).transpose().map_err(|e| ErrorBody::new("store_error",e.to_string()))?.map(normalized_attachments),
            "requestedSeverity":n.requested_severity,"severity":n.delivered_severity,"rateLimited":n.rate_limit_mark,
            "state":n.state,"resolution":n.resolution.as_deref().map(display_tags::plain),"muted":page.mutes.iter().any(|m| m.matches(n)),
            "createdAt":n.created_at,"updatedAt":n.updated_at,"readAt":n.read_at,"resolvedAt":n.resolved_at});
        if let Some(words) = n.person_words() {
            row["words"] = words;
        }
        // An app that draws display tags takes the message as it was written.
        if let Some(body) = n.body.as_ref().filter(|body| row["body"] != json!(body)) {
            row["taggedBody"] = json!({"text": body, "dialect": display_tags::DIALECT});
        }
        if let Some(label) = n.prefix_label() {
            row["prefixLabel"] = json!(label);
        }
        if n.sender_kind == "flow" { row["subjectAgentId"] = json!(n.subject_agent_id); }
        if let Some(message) = &entry.message {
            row["message"] = json!({
                "runner": message.runner,
                "harness": message.harness,
                "sessionId": message.session_id,
                "callKey": message.call_key,
                "deliver": message.deliver.as_str(),
            });
        }
        Ok(row)
    }).collect::<Result<Vec<_>,ErrorBody>>()?;
    let mutes = page
        .mutes
        .iter()
        .map(|m| mute_value(store, m))
        .collect::<Result<Vec<_>, _>>()?;
    let next = page.next.map(|(at, id)| {
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&("notice-v1", at, id)).unwrap())
    });
    Ok(json!({"notices":notices,"mutes":mutes,"nextCursor":next}))
}

pub fn mute(store: &AlfonsoCoreStore, params: &Value, now: i64) -> Result<Value, ErrorBody> {
    let scope = params["scope"]
        .as_str()
        .ok_or_else(|| refused("notice.mute_invalid"))?;
    let duration = params["duration"]
        .as_str()
        .ok_or_else(|| refused("notice.mute_invalid"))?;
    let id = params["noticeId"]
        .as_i64()
        .ok_or_else(|| refused("notice.not_found"))?;
    let mute = store
        .mute_user_notice(id, scope, duration, now)
        .map_err(|e| match e {
            UserNoticeAppError::NotFound => refused("notice.not_found"),
            UserNoticeAppError::MuteInvalid => refused("notice.mute_invalid"),
            UserNoticeAppError::Storage(e) => mute_storage(e),
        })?;
    mute_value(store, &mute)
}

pub fn unmute(store: &AlfonsoCoreStore, params: &Value) -> Result<Value, ErrorBody> {
    let id = params["muteId"]
        .as_i64()
        .ok_or_else(|| refused("notice.mute_invalid"))?;
    store.unmute_user_notice(id).map_err(mute_storage)?;
    Ok(json!({"muteId":id}))
}

/// Read one notice (`noticeId`), or every notice up to the newest one that the person
/// saw (`throughMs`, its `updatedAt`).
pub fn read(store: &AlfonsoCoreStore, params: &Value, now: i64) -> Result<Value, ErrorBody> {
    if let Some(through) = params.get("throughMs") {
        let through = through
            .as_i64()
            .filter(|_| params.get("noticeId").is_none())
            .ok_or_else(|| refused("invalid_params"))?;
        let count = store
            .read_user_notices_through(through, now)
            .map_err(storage)?;
        return Ok(json!({"throughMs": through, "readCount": count}));
    }
    transition(store, params, false, now)
}

pub fn dismiss(store: &AlfonsoCoreStore, params: &Value, now: i64) -> Result<Value, ErrorBody> {
    transition(store, params, true, now)
}

fn transition(
    store: &AlfonsoCoreStore,
    params: &Value,
    dismiss: bool,
    now: i64,
) -> Result<Value, ErrorBody> {
    let id = params["noticeId"]
        .as_i64()
        .ok_or_else(|| refused("notice.not_found"))?;
    let (id, state) = store
        .transition_user_notice(id, dismiss, now)
        .map_err(storage)?
        .ok_or_else(|| refused("notice.not_found"))?;
    Ok(json!({"id":id,"state":state}))
}

#[cfg(test)]
mod tests;
