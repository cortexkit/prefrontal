use crate::inbox::{
    insert_core_notice_conn, insert_core_notice_tx, CoreNotice, CoreNoticeOutcome, InboxTarget,
    HEAD_ROLE_SQL,
};
use crate::{AlfonsoCoreStore, CoreStoreError};
use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core::rooms::store::RoomStoreErrorCode;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::json;

/// The family of the notices a shared-room post's sender gets about it.
const FAMILY: &str = "room_hub_delayed_post";

fn sender_notice(key: String, room: &str, event: &str, text: String) -> CoreNotice {
    CoreNotice {
        family: FAMILY,
        idempotency_key: key,
        text,
        read_more: format!("room_wait(room_id=\"{room}\", budget_ms=0)"),
        source: json!({"room_id": room, "event_id": event}),
        template: None,
        slots: Default::default(),
        replace_key: None,
        attention: Attention::Wake,
    }
}

fn quoted_title(title: &str) -> String {
    title
        .replace(['\n', '\r'], " ")
        .replace('<', "\u{2039}")
        .replace('"', "'")
}

/// Tell the sender of a post this computer withdrew before the hub confirmed
/// it that the post will not be delivered. One notice per post.
pub(super) fn notice_withdrawn_post(
    conn: &Connection,
    room: &str,
    event: &str,
    sender: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let title: String = conn.query_row(
        "SELECT coalesce((SELECT title FROM rooms WHERE room_id=?1),?1)",
        [room],
        |row| row.get(0),
    )?;
    let notice = sender_notice(
        format!("{FAMILY}:{event}:withdrawn"),
        room,
        event,
        format!(
            "Your post {event} in room \"{}\" ({room}) won't be delivered. This computer stopped exchanging the room's messages with the other computers before they confirmed it. Post it again after the room is repaired.",
            quoted_title(&title)
        ),
    );
    insert_core_notice_conn(conn, &InboxTarget::Head(sender.into()), &notice, now)?;
    Ok(())
}

/// Tell the sender of a shared post that the room's checks refused it when it
/// came back from the hub. Only the computer it was written on still holds it
/// as a pending write, so only that computer tells, and only once.
pub(crate) fn notice_refused_post(
    conn: &Connection,
    room: &str,
    event: &str,
    code: RoomStoreErrorCode,
    message: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let sent: Option<(String, String, bool)> = conn
        .query_row(
            "SELECT p.delayed_post_sender,coalesce(r.title,p.room_id),coalesce(r.mode='meeting',0)
             FROM room_hub_pending p LEFT JOIN rooms r ON r.room_id=p.room_id
             WHERE p.room_id=?1 AND p.event_id=?2 AND p.rejected=0
               AND p.delayed_post_sender IS NOT NULL",
            params![room, event],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((sender, title, meeting)) = sent else {
        return Ok(());
    };
    let reason = match code {
        RoomStoreErrorCode::UnknownMember => "you weren't a member of the room when it arrived",
        RoomStoreErrorCode::Forbidden if meeting => {
            "you didn't hold the meeting's stage when it arrived"
        }
        RoomStoreErrorCode::Forbidden => "you had left the room or not entered it when it arrived",
        RoomStoreErrorCode::StaleLease => "it was written for an earlier turn on the stage",
        RoomStoreErrorCode::Terminal => "the room was closed when it arrived",
        RoomStoreErrorCode::InvalidRequest => "the message it replies to isn't in the room",
        // The other checks already say what is wrong in a sentence.
        _ => message,
    };
    let notice = sender_notice(
        format!("{FAMILY}:{event}:refused"),
        room,
        event,
        format!(
            "Your post in \"{}\" ({room}) wasn't accepted: {reason}. It stands there, but nobody was woken by it. Post it again if it still matters.",
            quoted_title(&title)
        ),
    );
    insert_core_notice_conn(conn, &InboxTarget::Head(sender), &notice, now)?;
    Ok(())
}

pub(super) fn notice_rejected_join(
    conn: &Connection,
    room: &str,
    event: &str,
    caller: &str,
    reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let family = "room_hub_join_rejected";
    let notice = CoreNotice {
        family,
        idempotency_key: format!("{family}:{event}"),
        text: format!("Your join to room {room} wasn't applied: {reason}. Ask a member to invite you if the room is invite-only."),
        read_more: String::new(),
        source: json!({"room_id": room, "event_id": event, "reason": reason}),
        template: None,
        slots: Default::default(),
        replace_key: None,
        attention: Attention::Wake,
    };
    insert_core_notice_conn(conn, &InboxTarget::Head(caller.into()), &notice, now)?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// Queue a notice for each known live sender whose post still awaits the hub echo.
    pub fn hub_room_notice_delayed_posts(
        &self,
        now: i64,
        grace_ms: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let posts = {
                // A faulted room's writes are withdrawn, not delayed: they
                // cannot arrive until the room is repaired.
                let mut stmt = tx.prepare(&format!(
                    "SELECT p.local_seq,p.room_id,p.event_id,coalesce(r.title,p.room_id),a.agent_id
                     FROM room_hub_pending p
                     JOIN agent a ON a.agent_id=p.delayed_post_sender
                     LEFT JOIN rooms r ON r.room_id=p.room_id
                     WHERE p.rejected=0 AND p.delayed_post_notified=0 AND a.terminal_reason IS NULL
                       AND a.{HEAD_ROLE_SQL}
                       AND p.delayed_post_sender IS NOT NULL
                       AND json_extract(p.payload_json,'$.created_at')<?1
                       AND NOT EXISTS(SELECT 1 FROM room_hub_subject s
                           WHERE s.room_id=p.room_id AND s.fault IS NOT NULL)
                     ORDER BY json_extract(p.payload_json,'$.created_at'), p.local_seq LIMIT 64"
                ))?;
                let posts = stmt.query_map([now.saturating_sub(grace_ms)], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?, row.get::<_, String>(4)?))
                })?;
                posts.collect::<rusqlite::Result<Vec<_>>>()?
            };
            for (seq, room, event, title, agent) in posts {
                // Name the room and post, say confirmation did not arrive within the wait,
                // and say not to send another copy because the original may still arrive.
                let notice = sender_notice(
                    format!("{FAMILY}:{event}"),
                    &room,
                    &event,
                    format!(
                        "Your post {event} in room \"{}\" ({room}) still isn't confirmed by the other computers after {} minutes. It stays queued and may still arrive, so don't post it again.",
                        quoted_title(&title),
                        grace_ms / 60_000
                    ),
                );
                if matches!(
                    insert_core_notice_tx(&tx, &InboxTarget::Head(agent), &notice, now)?,
                    CoreNoticeOutcome::Inserted { .. }
                ) {
                    tx.execute("UPDATE room_hub_pending SET delayed_post_notified=1 WHERE local_seq=?1", params![seq])?;
                }
            }
            tx.commit()
        })
    }
}
