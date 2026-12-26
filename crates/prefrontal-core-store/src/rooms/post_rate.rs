//! How many posts one author may write to a channel in quick succession.
//!
//! The limit is checked where a post is admitted, so that its author hears of a
//! refusal at once. A post that comes back from the hub isn't checked: its
//! author was already told that it was sent, and the other computers only learn
//! of it then.

use super::*;

/// One author may write this many posts to a channel within the window.
const POSTS_PER_WINDOW: usize = 8;
const WINDOW_MS: i64 = 10_000;

/// Refuse a post to a channel on this computer while its author has used up
/// the window.
pub(super) fn check_local(
    conn: &Connection,
    room_id: &str,
    author: &RoomIdentity,
    now: i64,
) -> rusqlite::Result<()> {
    refuse_above_limit(landed(conn, room_id, author, now)?, now)
}

/// Refuse a post to a shared channel while its author has used up the window.
/// The author's posts that the hub hasn't returned yet count as well.
pub(super) fn check_shared(
    conn: &Connection,
    room_id: &str,
    author: &RoomIdentity,
    caller_key: &str,
    now: i64,
) -> rusqlite::Result<()> {
    // A room whose create is still on its way has no row here yet.
    let channel: Option<bool> = conn.query_row(
        "SELECT coalesce((SELECT mode FROM rooms WHERE room_id=?1),
            (SELECT json_extract(payload_json,'$.payload.command.input.mode') FROM room_hub_pending
             WHERE room_id=?1 AND rejected=0
               AND json_extract(payload_json,'$.payload.command.command')='create'))='channel'",
        [room_id],
        |row| row.get(0),
    )?;
    if channel != Some(true) {
        return Ok(());
    }
    let mut times = landed(conn, room_id, author, now)?;
    times.extend(
        conn.prepare_cached(
            "SELECT json_extract(payload_json,'$.created_at') FROM room_hub_pending
             WHERE room_id=?1 AND caller_key=?2 AND rejected=0
               AND json_extract(payload_json,'$.payload.kind')='post'",
        )?
        .query_map(params![room_id, caller_key], |row| row.get::<_, i64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?,
    );
    refuse_above_limit(times, now)
}

/// When the author's newest posts in the window were written. A flow writes in
/// its agent's name but has limits of its own, so its posts don't count.
fn landed(
    conn: &Connection,
    room_id: &str,
    author: &RoomIdentity,
    now: i64,
) -> rusqlite::Result<Vec<i64>> {
    conn.prepare_cached(
        "SELECT created_at FROM room_events INDEXED BY room_events_author_signal_idx
         WHERE room_id=?1 AND author_harness=?2 AND author_session_id=?3 AND kind='post'
           AND created_at>?4 AND author_kind='member' AND hub_state IS NULL
           AND json_type(body_json,'$.via_flow') IS NULL
         ORDER BY created_at DESC LIMIT ?5",
    )?
    .query_map(
        params![
            room_id,
            author.harness,
            author.session_id,
            now.saturating_sub(WINDOW_MS),
            crate::sql_int::bind(POSTS_PER_WINDOW)?
        ],
        |row| row.get(0),
    )?
    .collect()
}

fn refuse_above_limit(times: Vec<i64>, now: i64) -> rusqlite::Result<()> {
    let mut waits: Vec<_> = times
        .into_iter()
        .filter_map(|at| rate_limit_retry_after(WINDOW_MS, at, now))
        .collect();
    waits.sort_unstable_by(|left, right| right.cmp(left));
    // The next post fits once this one has left the window.
    match waits.get(POSTS_PER_WINDOW - 1) {
        Some(&retry_after) => Err(sql_room_error(RoomStoreError::rate_limited(
            "channel posts are rate limited",
            retry_after,
        ))),
        None => Ok(()),
    }
}
