//! Group (d) producers on the module side: room fold readiness is the generic
//! wake policy (quiet, cooldown, room cadence) and the catalog entries that
//! render room folds, lifecycle notices and seat reminders.
//!
//! A fold item carries no body of its own: the store snapshots the room's free
//! unread posts at claim, the renderer appends them, and a fresh pending fold
//! edition is posted whenever free posts remain. Addressed posts share the same
//! fold item and replace key, so two posts still render together after a replace.

use serde_json::{Map, Value};

use super::render::RenderMode;

pub const ROOM_POST_FOLD_TEMPLATE: &str = "room_post.fold.v1";
pub const ROOM_POST_POST_TEMPLATE: &str = "room_post.post.v1";
pub const ROOM_LIFECYCLE_TEMPLATE: &str = "room_lifecycle.notice.v1";
pub const ROOM_SEAT_TEMPLATE: &str = "room_seat_reminder.post.v1";

/// Render a room template. The fold template names the room; the snapshot
/// posts are appended by the generic renderer. Lifecycle and seat templates
/// render the stored text so a held notice does not show a stale body.
pub fn render(id: &str, slots: &Map<String, Value>, _mode: RenderMode) -> Option<String> {
    match id {
        ROOM_POST_FOLD_TEMPLATE => Some("Room posts".to_owned()),
        ROOM_POST_POST_TEMPLATE => Some(
            slots
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("Room post")
                .to_owned(),
        ),
        ROOM_LIFECYCLE_TEMPLATE => Some(
            slots
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("Room lifecycle notice")
                .to_owned(),
        ),
        ROOM_SEAT_TEMPLATE => Some(
            slots
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("Room seat reminder")
                .to_owned(),
        ),
        _ => None,
    }
}
