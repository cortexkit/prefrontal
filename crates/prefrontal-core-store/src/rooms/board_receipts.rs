use prefrontal_core::rooms::{RoomEventKind, RoomEventRecord};
use serde_json::{json, Value};

use super::request_fingerprint;

pub(super) fn stored_request_fingerprint(event: &RoomEventRecord) -> Option<String> {
    stored_event_request_fingerprint(event.kind, &event.body)
}

pub(crate) fn stored_event_request_fingerprint(
    kind: RoomEventKind,
    body: &Value,
) -> Option<String> {
    if let Some(fingerprint) = body.get("requestFingerprint").and_then(Value::as_str) {
        return Some(fingerprint.to_string());
    }
    let value = match kind {
        RoomEventKind::Post => json!({
            "text": body.get("text"),
            "replyToSeq": body.get("replyToSeq"),
        }),
        RoomEventKind::Signal => json!({
            "kind": body.get("kind"),
            "note": body.get("note"),
        }),
        RoomEventKind::PollVote => json!({
            "pollId": body.get("pollId"),
            "option": body.get("option"),
        }),
        RoomEventKind::Invite => json!({
            "invitee": body.get("target"),
            "displayName": body.get("displayName"),
            "role": body.get("role"),
        }),
        RoomEventKind::Enter | RoomEventKind::Joined => json!({}),
        _ => return None,
    };
    Some(request_fingerprint(value))
}
