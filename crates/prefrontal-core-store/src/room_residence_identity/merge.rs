use super::{record_alias, seat_key};
use prefrontal_core::rooms::RoomIdentity;
use rusqlite::{params, Connection};

struct Seat {
    key: String,
    address: RoomIdentity,
    updated: i64,
    opened: Option<i64>,
    claimed_through: i64,
    attempt: Option<String>,
    display_name: Option<String>,
    last_route: Option<String>,
}

/// Transfer a seat and merge any competing rows. The address to keep is chosen
/// by the caller. The newest seat supplies the RSVP; the merged seat keeps the
/// highest role any of them held, so a merge never loses or invents a chair.
pub(super) fn remap(
    conn: &Connection,
    room: &str,
    from_key: &str,
    destination: &RoomIdentity,
    agent: Option<&str>,
    now: Option<i64>,
) -> rusqlite::Result<()> {
    let new_key = seat_key(agent, destination);
    let destination_key = super::address_key(conn, room, destination)?;
    let mut seats = conn
        .prepare_cached(
            "SELECT member_key,harness,session_id,updated_at,fold_opened_at,
                    inbox_claimed_through_seq,inbox_claimed_attempt_id,display_name,last_route
             FROM room_members WHERE room_id=?1 AND member_key IN (?2,?3,?4)",
        )?
        .query_map(params![room, from_key, new_key, destination_key], |r| {
            Ok(Seat {
                key: r.get(0)?,
                address: RoomIdentity::new(r.get::<_, String>(1)?, r.get::<_, String>(2)?),
                updated: r.get(3)?,
                opened: r.get(4)?,
                claimed_through: r.get(5)?,
                attempt: r.get(6)?,
                display_name: r.get(7)?,
                last_route: r.get(8)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    seats.sort_by_cached_key(|seat| (seat.updated, seat_key(None, &seat.address)));
    let source = seats
        .last()
        .expect("the source member key was just resolved");
    let target = destination_key.as_deref().unwrap_or_else(|| {
        if seats.iter().any(|seat| seat.key == new_key) {
            &new_key
        } else {
            from_key
        }
    });
    if seats.len() > 1 {
        merge_progress(conn, room, target, source, &seats)?;
    }
    for seat in &seats {
        if seat.address != *destination {
            if let Some(agent) = agent {
                record_alias(conn, &seat.address, agent)?;
            }
            conn.execute(
                "UPDATE room_hand_obligation SET harness=?4,session_id=?5
                 WHERE room_id=?1 AND harness=?2 AND session_id=?3",
                params![
                    room,
                    seat.address.harness,
                    seat.address.session_id,
                    destination.harness,
                    destination.session_id
                ],
            )?;
        }
        if seat.key != target {
            // A transfer is not dismissal. The delete trigger must not retire
            // the old seat's wakes.
            conn.execute(
                "UPDATE room_members SET agent_id=NULL WHERE room_id=?1 AND member_key=?2",
                params![room, seat.key],
            )?;
            conn.execute(
                "DELETE FROM room_members WHERE room_id=?1 AND member_key=?2",
                params![room, seat.key],
            )?;
        }
    }
    conn.execute(
        "UPDATE room_members SET member_key=?3,agent_id=?4,harness=?5,session_id=?6,
            updated_at=max(updated_at,coalesce(?7,updated_at)) WHERE room_id=?1 AND member_key=?2",
        params![
            room,
            target,
            new_key,
            agent,
            destination.harness,
            destination.session_id,
            now
        ],
    )?;
    Ok(())
}

fn merge_progress(
    conn: &Connection,
    room: &str,
    target: &str,
    source: &Seat,
    seats: &[Seat],
) -> rusqlite::Result<()> {
    // Use the same ordering as the membership re-key migration. A claim's
    // owner and bound come from one row, as does every part of an open fold.
    let fold = if source.opened.is_some() {
        source
    } else {
        seats
            .iter()
            .filter(|seat| seat.opened.is_some())
            .max_by_key(|seat| (seat.opened, seat_key(None, &seat.address)))
            .unwrap_or(source)
    };
    let claim = seats
        .iter()
        .filter(|seat| seat.attempt.is_some())
        .max_by_key(|seat| {
            (
                seat.claimed_through,
                seat.key == source.key,
                seat_key(None, &seat.address),
            )
        })
        .unwrap_or(source);
    let roles = conn
        .prepare_cached(
            "SELECT DISTINCT role FROM room_members WHERE room_id=?1 AND member_key IN (?2,?3,?4)",
        )?
        .query_map(
            params![
                room,
                seats[0].key,
                seats[1].key,
                seats.get(2).map(|s| s.key.as_str())
            ],
            |r| r.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if roles.len() > 1 {
        tracing::warn!(room_id = room, roles = %roles.join(","), "merged room seats held different roles; the merged seat keeps the highest");
    }
    let display = seats
        .iter()
        .rev()
        .find_map(|seat| seat.display_name.as_deref());
    let route = seats
        .iter()
        .rev()
        .find_map(|seat| seat.last_route.as_deref());
    conn.execute(
        "WITH progress AS (
             SELECT max(ack_cursor),max(signal_watermark),max(served_seq),
                    min(created_at),max(updated_at),max(inbox_delivered_seq),
                    max(inbox_backfill_seq),max(inbox_backfill_through_seq)
             FROM room_members WHERE room_id=?1 AND member_key IN (?8,?9,?10)
         )
         UPDATE room_members SET
             display_name=?6,last_route=?7,
             role=(SELECT CASE WHEN max(role='chair') THEN 'chair' WHEN max(role='human') THEN 'human'
                 ELSE (SELECT role FROM room_members WHERE room_id=?1 AND member_key=?3) END
                 FROM room_members WHERE room_id=?1 AND member_key IN (?8,?9,?10)),
             rsvp=(SELECT rsvp FROM room_members WHERE room_id=?1 AND member_key=?3),
             (fold_opened_at,digest_low_seq,digest_high_seq,digest_folded_seqs,
              digest_addressed_count,fold_flush_at)=(
                 SELECT fold_opened_at,digest_low_seq,digest_high_seq,digest_folded_seqs,
                        digest_addressed_count,fold_flush_at
                 FROM room_members WHERE room_id=?1 AND member_key=?4),
             (inbox_claimed_through_seq,inbox_claimed_attempt_id)=(
                 SELECT inbox_claimed_through_seq,inbox_claimed_attempt_id
                 FROM room_members WHERE room_id=?1 AND member_key=?5),
              (ack_cursor,signal_watermark,served_seq,created_at,updated_at,
              inbox_delivered_seq,inbox_backfill_seq,inbox_backfill_through_seq)=(SELECT * FROM progress),
             folded_through_seq=CASE WHEN ?11 THEN (
                 SELECT folded_through_seq FROM room_members WHERE room_id=?1 AND member_key=?4)
             ELSE (SELECT max(folded_through_seq) FROM room_members
                 WHERE room_id=?1 AND member_key IN (?8,?9,?10)) END
         WHERE room_id=?1 AND member_key=?2",
        params![room, target, source.key, fold.key, claim.key, display, route,
            seats[0].key, seats[1].key, seats.get(2).map(|s| s.key.as_str()), fold.opened.is_some()],
    )?;
    Ok(())
}
