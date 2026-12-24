use super::*;

/// How long a room without unread posts stays in `room(action="list")`
/// after its newest post.
const LISTED_AFTER_POST_MS: i64 = 14 * 24 * 60 * 60 * 1000;

/// `room(action="list")`: every room with `all`, otherwise the rooms still in
/// use and how many the list leaves out. A room is in use while the caller has
/// unread posts or an unanswered invitation, or while its newest post, or the
/// room itself, is recent.
pub(super) fn render(
    rows: &Value,
    input: &Map<String, Value>,
    params: &Value,
    store: &SharedStore,
) -> Result<String, OpError> {
    let rows = rows
        .as_array()
        .ok_or_else(|| store_err("the room listing isn't a list".to_string()))?;
    let shown = if input.get("all").and_then(Value::as_bool) == Some(true) {
        rows.iter().collect()
    } else {
        let now = params
            .get("nowMs")
            .and_then(Value::as_i64)
            .unwrap_or_else(now_ms);
        in_use(rows, store, now.saturating_sub(LISTED_AFTER_POST_MS))?
    };
    rooms_render::render(&json!({
        "operation": "list",
        "rows": shown,
        "leftOut": rows.len() - shown.len(),
    }))
    .map_err(|error| invalid(error.message))
}

fn in_use<'a>(
    rows: &'a [Value],
    store: &SharedStore,
    since: i64,
) -> Result<Vec<&'a Value>, OpError> {
    let room_id = |row: &'a Value| row["room"]["roomId"].as_str().unwrap_or_default();
    let known = |row: &Value| {
        row["unreadCount"].as_i64().unwrap_or(0) > 0
            || row["pendingInvite"] == true
            || row["room"]["createdAt"]
                .as_i64()
                .is_some_and(|created| created >= since)
    };
    let posted = store
        .rooms_posted_since(rows.iter().filter(|row| !known(row)).map(room_id), since)
        .map_err(|error| store_err(error.to_string()))?;
    Ok(rows
        .iter()
        .filter(|row| known(row) || posted.contains(room_id(row)))
        .collect())
}
