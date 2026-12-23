//! Presence reads. Every presence fold reads only an enter or leave event's
//! kind, sequence, author and stored `memberKey`, so these reads cut the body
//! down to `memberKey` instead of reading and decoding the rest of it.

use super::*;

/// `row_to_event`'s columns for presence events, with the body reduced to its
/// `memberKey` (or `{}` when it has none). `json()` keeps the key's JSON value,
/// so a fold computes the same key text as it would from the full body.
macro_rules! presence_select {
    ($tail:literal) => {
        concat!(
            "SELECT room_id,seq,kind,author_kind,author_harness,author_session_id,
                CASE WHEN json_type(body_json,'$.memberKey') IS NULL THEN '{}'
                     ELSE json_object('memberKey',json(body_json->'$.memberKey')) END AS body_json,
                created_at,lane,deliver,author_agent_id
             FROM room_events ",
            $tail
        )
    };
}

/// A room's enter and leave events in seq order. SQLite can walk the entire
/// room's primary-key range to avoid sorting the two kinds by sequence.
pub(super) const PRESENCE_EVENTS_SQL: &str = presence_select!(
    "WHERE room_id=?1 AND kind IN ('enter','leave') AND hub_state IS NULL ORDER BY seq ASC"
);

/// One presence kind newest first. Each kind is its own index range, so SQLite
/// returns rows in index order without sorting the whole history first.
pub(super) const NEWEST_ENTERS_SQL: &str =
    presence_select!("WHERE room_id=?1 AND kind='enter' AND hub_state IS NULL ORDER BY seq DESC");
pub(super) const NEWEST_LEAVES_SQL: &str =
    presence_select!("WHERE room_id=?1 AND kind='leave' AND hub_state IS NULL ORDER BY seq DESC");

/// A room's enter and leave events: the only events a presence fold reads.
pub(super) fn load_presence_events(
    conn: &Connection,
    room_id: &str,
) -> rusqlite::Result<Vec<RoomEventRecord>> {
    let rows = conn
        .prepare_cached(PRESENCE_EVENTS_SQL)?
        .query_map(params![room_id], room_event_decoder(conn, room_id)?)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    #[cfg(test)]
    presence_fold_counters::count_event_rows(rows.len());
    Ok(rows)
}

// Every lookup fixes the index prefix so LIMIT 1 reads only its newest event.
macro_rules! presence_seek {
    ($index:literal, $predicate:literal) => {
        concat!(
            "SELECT seq,kind='enter' FROM room_events INDEXED BY ",
            $index,
            " WHERE room_id=?1 AND kind IN ('enter','leave') AND author_kind='member'
               AND hub_state IS NULL AND json_valid(body_json) AND ",
            $predicate,
            " ORDER BY seq DESC LIMIT 1"
        )
    };
}

pub(crate) const PRESENCE_BY_AUTHOR_SQL: &str = presence_seek!(
    "room_events_presence_author",
    "json_type(body_json,'$.memberKey') IS NULL
     AND author_harness=?2 AND author_session_id=?3 AND (author_agent_id IS NULL)=?4"
);
pub(crate) const PRESENCE_BY_AGENT_KEY_SQL: &str = presence_seek!(
    "room_events_presence_agent_key",
    "json_type(body_json,'$.memberKey.agent_id')='text'
     AND json_remove(body_json -> '$.memberKey','$.agent_id')='{}'
     AND json_extract(body_json,'$.memberKey.agent_id')=?2"
);
pub(crate) const PRESENCE_BY_RESIDENCE_KEY_SQL: &str = presence_seek!(
    "room_events_presence_residence_key",
    "((json_type(body_json,'$.memberKey.harness')='text'
       AND json_type(body_json,'$.memberKey.sessionId')='text')
      OR (json_array_length(body_json,'$.memberKey')=2
          AND json_type(body_json,'$.memberKey[0]')='text'
          AND json_type(body_json,'$.memberKey[1]')='text'))
     AND coalesce(json_extract(body_json,'$.memberKey.harness'),json_extract(body_json,'$.memberKey[0]'))=?2
     AND coalesce(json_extract(body_json,'$.memberKey.sessionId'),json_extract(body_json,'$.memberKey[1]'))=?3
     AND (author_agent_id IS NULL)=?4
     AND (json_remove(body_json -> '$.memberKey','$.harness','$.sessionId')='{}')=?5"
);

/// Replay checks the entering seat's member key. An event can carry it directly,
/// carry an explicit residence key that projects to it, or omit the key and
/// resolve it through the projected author's current seat. Resolve those
/// possibilities against today's aliases before seeking into the event history.
pub(super) fn hub_member_is_present(
    conn: &Connection,
    room_id: &str,
    member: &RoomMemberRecord,
) -> rusqlite::Result<bool> {
    let mut latest = None;
    let mut seek = |sql, args: &[&dyn rusqlite::ToSql]| -> rusqlite::Result<()> {
        let found = conn
            .prepare_cached(sql)?
            .query_row(args, |r| Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?)))
            .optional()?;
        if let Some((seq, entered)) = found {
            #[cfg(test)]
            presence_fold_counters::count_event_rows(1);
            if latest.is_none_or(|(newest, _)| seq > newest) {
                latest = Some((seq, entered));
            }
        }
        Ok(())
    };

    let seat_addresses = if let Some(agent) = member.agent_id.as_deref() {
        seek(PRESENCE_BY_AGENT_KEY_SQL, params![room_id, agent])?;
        conn.prepare_cached(
            "SELECT harness,session_id FROM room_members WHERE room_id=?1 AND agent_id=?2",
        )?
        .query_map(params![room_id, agent], |r| {
            Ok(RoomIdentity::new(
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
            ))
        })?
        .collect::<rusqlite::Result<BTreeSet<_>>>()?
    } else {
        BTreeSet::from([member.identity.clone()])
    };

    let projection = crate::room_residence_identity::EventProjection::load(conn, room_id)?;
    for legacy in [true, false] {
        let mut raw_authors = seat_addresses.iter().collect::<BTreeSet<_>>();
        let mut residence_key_projects = false;
        for (alias, current, agent) in projection.aliases() {
            // Rows with an author agent ID only project pending-seat aliases.
            // Rows without one project all aliases in the room.
            if !legacy && !alias.is_pending_seat() {
                continue;
            }
            raw_authors.remove(alias);
            if seat_addresses.contains(current) {
                raw_authors.insert(alias);
            }
            residence_key_projects |= alias == &member.identity;
            if member.agent_id.as_deref() == Some(agent) {
                // RoomIdentity also deserializes as a pair or as an object
                // with extra fields. An unprojected key compares as full JSON.
                for exact in [true, false] {
                    seek(
                        PRESENCE_BY_RESIDENCE_KEY_SQL,
                        params![room_id, alias.harness, alias.session_id, legacy, exact],
                    )?;
                }
            }
        }
        if member.agent_id.is_none() && !residence_key_projects {
            let identity = &member.identity;
            seek(
                PRESENCE_BY_RESIDENCE_KEY_SQL,
                params![room_id, identity.harness, identity.session_id, legacy, true],
            )?;
        }
        for author in raw_authors {
            seek(
                PRESENCE_BY_AUTHOR_SQL,
                params![room_id, author.harness, author.session_id, legacy],
            )?;
        }
    }
    Ok(latest.is_some_and(|(_, entered)| entered))
}

/// Whether `member`'s latest enter or leave event in the room is a leave: the
/// answer `identity_has_already_left` gives over the whole presence history.
/// That fold walks the history newest first and stops at the member's latest
/// event, so this read does the same walk lazily. It merges the newest-first
/// enter and leave scans by seq and stops reading at that event, instead of
/// loading the room's whole presence history. Keys resolve exactly as in the
/// full fold, so alias authors and stored `memberKey`s give the same answer.
pub(super) fn member_has_left(
    conn: &Connection,
    room_id: &str,
    member: &RoomMemberRecord,
) -> rusqlite::Result<bool> {
    let member_key = member_key_text(member);
    let mut decode = room_event_decoder(conn, room_id)?;
    let mut presence_keys = PresenceKeys::new(conn, room_id);
    let mut enter_statement = conn.prepare_cached(NEWEST_ENTERS_SQL)?;
    let mut leave_statement = conn.prepare_cached(NEWEST_LEAVES_SQL)?;
    let mut enters = enter_statement.query([room_id])?;
    let mut leaves = leave_statement.query([room_id])?;
    let mut next = |rows: &mut rusqlite::Rows<'_>| -> rusqlite::Result<Option<RoomEventRecord>> {
        let event = rows.next()?.map(&mut decode).transpose()?;
        #[cfg(test)]
        presence_fold_counters::count_event_rows(usize::from(event.is_some()));
        Ok(event)
    };
    let mut enter = next(&mut enters)?;
    let mut leave = next(&mut leaves)?;
    loop {
        // Sequences are unique within a room, so the newer of the two heads is
        // the next event of the merged newest-first history. Only the stream the
        // event came from is advanced, and only when the event does not decide.
        let from_enters = match (&enter, &leave) {
            (None, None) => return Ok(false),
            (Some(entered), Some(left)) => entered.seq > left.seq,
            (entered, _) => entered.is_some(),
        };
        let event = if from_enters {
            enter.take()
        } else {
            leave.take()
        }
        .expect("the chosen stream has a head event");
        if let Some(identity) = event.author.as_member_key() {
            if presence_keys.key(&event, &identity)? == member_key {
                return Ok(event.kind == RoomEventKind::Leave);
            }
        }
        if from_enters {
            enter = next(&mut enters)?;
        } else {
            leave = next(&mut leaves)?;
        }
    }
}

#[cfg(test)]
#[path = "presence_read_tests.rs"]
mod tests;
