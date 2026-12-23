use rusqlite::{params, Connection, OptionalExtension};

use super::super::{
    inbox, HubIntake, HubRoomCommand, HubRoomPayload, HubRoomRecord, HubRoomReseed,
};
use crate::rooms::{hub_apply, refresh_next_driver_at};

struct Verification {
    winner: Option<String>,
    seen: i64,
    through: i64,
    carrying: bool,
    previous_hub: String,
    previous_through: u64,
    target_hub: String,
}

pub(crate) fn intake(
    tx: &Connection,
    record: &HubRoomRecord,
    hub_seq: u64,
    now: i64,
) -> rusqlite::Result<Option<HubIntake>> {
    let room = &record.room_id;
    let Some(state) = tx.query_row(
        "SELECT winner_box,seen,compared_through,carrying,previous_hub_id,previous_through,reseeding_hub_id
         FROM room_hub_reseed CROSS JOIN room_hub_store WHERE room_id=?1
         AND NOT EXISTS (SELECT 1 FROM room_hub_repair WHERE room_id=?1 AND active)",
        [room], |r| Ok(Verification {
            winner: r.get(0)?, seen: r.get(1)?, through: r.get(2)?, carrying: r.get(3)?,
            previous_hub: r.get(4)?, previous_through: crate::sql_int::get(r, 5)?, target_hub: r.get(6)?,
        }),
    ).optional()? else {
        return Ok(None);
    };
    if state.carrying {
        // The repair consumer will apply these deliveries from the beginning;
        // applying them now would put new-hub writes after the unverified tail.
        if matches!(
            record.reseed,
            Some(HubRoomReseed::CarriedPost { .. } | HubRoomReseed::OmittedState { .. })
        ) {
            hub_apply::save_receipt(tx, record, hub_seq, "ignored")?;
        }
        return Ok(Some(HubIntake::Ignored));
    }
    if let Some(HubRoomReseed::Snapshot { hub_id, .. }) = &record.reseed {
        if *hub_id != state.target_hub {
            return fault(tx, room, "gapped", now);
        }
    }
    if state.winner.is_none() {
        if !record.claims_subject() {
            // The local seed may already be awaiting its Switched ack.
            return Ok(None);
        }
        let own_seed = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM room_hub_receipt WHERE room_id=?1 AND event_id=?2 AND outcome='origin')
             AND coalesce(box_id=?3,0) FROM room_hub_store",
            params![room, record.event_id, record.origin_box], |r| r.get::<_, bool>(0),
        )?;
        if own_seed {
            return Ok(None);
        }
        if let HubRoomPayload::State { command } = &record.payload {
            if let HubRoomCommand::Seed { snapshot } = command.as_ref() {
                if hub_apply::valid_snapshot(record, snapshot) {
                    super::refuse_claim(tx, room, now)?;
                    tx.execute(
                        "UPDATE room_hub_reseed SET winner_box=?2 WHERE room_id=?1",
                        params![room, record.origin_box],
                    )?;
                    hub_apply::save_receipt(tx, record, hub_seq, "ignored")?;
                    return Ok(Some(HubIntake::Ignored));
                }
            }
        }
        return fault(tx, room, "collided", now);
    }
    if state.winner.as_deref() != Some(record.origin_box.as_str()) {
        return fault(tx, room, "gapped", now);
    }
    match &record.payload {
        HubRoomPayload::History {
            event,
            author_agent_id,
        } => {
            if state.seen.checked_add(1)
                != record
                    .history_ordinal()
                    .filter(|_| event.seq > state.through)
            {
                return fault(tx, room, "gapped", now);
            }
            let local = tx.query_row(
                "SELECT seq,event_id FROM room_events WHERE room_id=?1 AND seq>?2 ORDER BY seq LIMIT 1",
                params![room, state.through], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
            ).optional()?;
            if let Some((seq, id)) = local {
                if id != record.history_event_id() || seq != event.seq {
                    return fault(tx, room, "collided", now);
                }
                tx.execute(
                    "UPDATE room_events SET hub_seq=?3 WHERE room_id=?1 AND seq=?2",
                    params![room, seq, crate::sql_int::bind(hub_seq)?],
                )?;
            } else {
                hub_apply::insert_verbatim(
                    tx,
                    record,
                    hub_seq,
                    event,
                    author_agent_id.as_deref(),
                    matches!(
                        record.reseed,
                        Some(HubRoomReseed::History { inert: true, .. })
                    ),
                )?;
            }
            tx.execute(
                "UPDATE room_hub_reseed SET seen=seen+1,compared_through=?2 WHERE room_id=?1",
                params![room, event.seq],
            )?;
            hub_apply::save_receipt(tx, record, hub_seq, "applied")?;
            Ok(Some(HubIntake::Applied))
        }
        HubRoomPayload::State { command } => {
            let HubRoomCommand::Switched { snapshot } = command.as_ref() else {
                return fault(tx, room, "gapped", now);
            };
            if !hub_apply::valid_snapshot(record, snapshot) || snapshot.head != state.through {
                return fault(tx, room, "gapped", now);
            }
            let local = hub_apply::capture_snapshot(tx, room)?;
            let might_have_lost_state = match &record.reseed {
                Some(HubRoomReseed::Snapshot {
                    previous_hub_id,
                    previous_through,
                    ..
                }) if *previous_hub_id == state.previous_hub => {
                    state.previous_through > *previous_through
                }
                _ => local.head > snapshot.head,
            };
            let differences = if might_have_lost_state {
                super::carry::state_differences(&local, snapshot)?
            } else {
                Vec::new()
            };
            if local.head > snapshot.head || !differences.is_empty() {
                super::carry::stage(
                    tx,
                    super::carry::Carry {
                        room,
                        hub: &state.target_hub,
                        previous_hub: &state.previous_hub,
                        through: snapshot.head,
                        read_seq: local.operator_read,
                        now,
                    },
                    differences,
                )?;
            } else {
                tx.execute(
                    "UPDATE rooms SET hub_origin_box=?2 WHERE room_id=?1",
                    params![room, record.origin_box],
                )?;
                hub_apply::apply_snapshot(tx, record, snapshot, state.through, true)?;
                hub_apply::write_read(
                    tx,
                    room,
                    local.operator_read.max(snapshot.operator_read),
                    now,
                )?;
                refresh_next_driver_at(tx, room, record.created_at, None)?;
                super::finish(tx, room)?;
            }
            hub_apply::save_receipt(tx, record, hub_seq, "applied")?;
            Ok(Some(HubIntake::Applied))
        }
        _ => fault(tx, room, "gapped", now),
    }
}

fn fault(tx: &Connection, room: &str, why: &str, now: i64) -> rusqlite::Result<Option<HubIntake>> {
    inbox::mark_fault(tx, room, why, now)?;
    Ok(Some(HubIntake::Gapped))
}
