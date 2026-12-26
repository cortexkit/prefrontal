//! When a post to a shared channel is dated.
//!
//! Every computer judges a post again when it comes back from the hub, and refuses
//! one that is less than two seconds away from another post of the same author
//! (`hub_apply::channel_post_retry_after`). Its author was told by then that it was
//! sent. All computers must judge a post alike, so that rule stays as it is, and the
//! author's computer dates its posts so that they pass it.

use super::*;

/// How far ahead of the clock a shared post may be dated. With two seconds
/// between posts that lets an author write eight at once.
const SHARED_AHEAD_MS: i64 = 14_000;

/// The time that a new post to a shared room gets: now, or in a channel two
/// seconds after the author's latest post if that is later. Refuses a post that
/// would be dated too far ahead.
///
/// Posts that the hub hasn't returned yet count, and so do a flow's posts in the
/// author's name, because the rule on arrival counts them as neighbours.
pub(super) fn shared_post_time(
    conn: &Connection,
    room_id: &str,
    author: &RoomIdentity,
    now: i64,
) -> rusqlite::Result<i64> {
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
        return Ok(now);
    }
    // A post from a computer whose clock runs ahead can be dated later still.
    // It isn't within two seconds of any time that this post may get, and
    // waiting for it would keep the author from posting here until then.
    let too_late = now
        .saturating_add(SHARED_AHEAD_MS)
        .saturating_add(CHANNEL_POST_RATE_LIMIT_MS);
    let latest: Option<i64> = conn
        .prepare_cached(
            "SELECT max(at) FROM (
               SELECT max(created_at) AS at
               FROM room_events INDEXED BY room_events_author_signal_idx
               WHERE room_id=?1 AND author_harness=?2 AND author_session_id=?3 AND kind='post'
                 AND author_kind='member' AND hub_state IS NULL AND created_at<?4
               UNION ALL
               SELECT max(json_extract(payload_json,'$.created_at')) FROM room_hub_pending
               WHERE room_id=?1 AND rejected=0
                 AND json_extract(payload_json,'$.payload.kind')='post'
                 AND json_extract(payload_json,'$.payload.author.harness')=?2
                 AND json_extract(payload_json,'$.payload.author.sessionId')=?3
                 AND json_extract(payload_json,'$.created_at')<?4)",
        )?
        .query_row(
            params![room_id, author.harness, author.session_id, too_late],
            |row| row.get(0),
        )?;
    let at = latest.map_or(now, |latest| {
        now.max(latest.saturating_add(CHANNEL_POST_RATE_LIMIT_MS))
    });
    let ahead = at.saturating_sub(now);
    if ahead > SHARED_AHEAD_MS {
        return Err(sql_room_error(RoomStoreError::rate_limited(
            "channel posts are rate limited",
            ahead - SHARED_AHEAD_MS,
        )));
    }
    Ok(at)
}
