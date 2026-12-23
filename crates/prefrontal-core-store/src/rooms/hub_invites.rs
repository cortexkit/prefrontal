use super::*;
use crate::agent_registry::LocalMachineIdSource;
use crate::room_hub::{outbox, pending, HubRoomCommand, HubRoomPayload, HubRoomRecord};
use prefrontal_core::rooms::PENDING_ROOM_SEAT_HARNESS;

/// A pending seat has the same stable agent key on every box. Only the box
/// holding that agent can publish the session to which the key should move.
pub(crate) fn reserve_pending_seats(
    tx: &Connection,
    record: &HubRoomRecord,
    local_source: LocalMachineIdSource,
    received_at: i64,
) -> rusqlite::Result<()> {
    let HubRoomPayload::State { command } = &record.payload else {
        return Ok(());
    };
    let invitees = match command.as_ref() {
        HubRoomCommand::Create { input, .. } => input.invitees.as_slice(),
        HubRoomCommand::Invite { input, .. } => std::slice::from_ref(&input.invitee),
        _ => return Ok(()),
    };
    let LocalMachineIdSource::Daemon(box_id) = local_source else {
        return Ok(());
    };
    for invitee in invitees {
        let Some(agent) = invitee.agent_id.as_deref() else {
            continue;
        };
        let from = &invitee.identity;
        if !from.is_pending_seat() || from.session_id != agent {
            continue;
        }
        reserve_seat(tx, &box_id, &record.room_id, agent, received_at)?;
    }
    Ok(())
}

const HERE: &str = "c.status='held_here' AND c.epoch>0 AND COALESCE(c.moving,0)=0
     AND lower(COALESCE(c.holder_box,c.holder))=lower(?1)";

impl AlfonsoCoreStore {
    /// Reserve missing Seat changes after restart or catch-up, including invites
    /// already recorded by an older reader that didn't reserve the follow-up.
    pub fn hub_room_repair_pending_seats(&self, now: i64) -> Result<(), crate::CoreStoreError> {
        let LocalMachineIdSource::Daemon(box_id) = self.local_machine_id_source() else {
            return Ok(());
        };
        // Seek room memberships by session for each held agent; most stores
        // have no pending seats and need no write transaction.
        let seats = self.with_read(|conn| {
            conn.prepare_cached(&format!(
                "SELECT m.room_id,m.agent_id FROM entorhinal_residence c
                 CROSS JOIN room_members m ON m.session_id=c.agent_id AND m.harness=?2 AND m.agent_id=c.agent_id
                 WHERE {HERE}"
            ))?.query_map(params![box_id, PENDING_ROOM_SEAT_HARNESS], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        if seats.is_empty() {
            return Ok(());
        }
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            for (room, agent) in seats {
                reserve_seat(&tx, &box_id, &room, &agent, now)?;
            }
            tx.commit()
        })
    }
}

pub(crate) fn held_session(
    tx: &Connection,
    box_id: &str,
    agent: &str,
) -> rusqlite::Result<Option<RoomIdentity>> {
    let held = tx.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM entorhinal_residence c WHERE c.agent_id=?2 AND {HERE})"
        ),
        params![box_id, agent],
        |r| r.get::<_, bool>(0),
    )?;
    if !held
        || crate::entorhinal_residence::not_held_here(tx, agent)?
        || !crate::residence_session::board_resides_locally(tx, agent)?
    {
        return Ok(None);
    }
    let Some(row) = crate::agent_registry::load_agent(tx, agent)? else {
        return Ok(None);
    };
    let Some(residence) = row.residence.filter(|_| row.terminal.is_none()) else {
        return Ok(None);
    };
    let session = crate::residence_session::residence_session_when_live(&residence).filter(|_| {
        crate::residence_session::readable_address(
            tx,
            agent,
            residence.harness.as_str(),
            &residence.address_json,
            residence.epoch,
        )
    });
    Ok(session.map(|session| RoomIdentity::new(residence.harness.as_str(), session)))
}

fn reserve_seat(
    tx: &Connection,
    box_id: &str,
    room: &str,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let Some(to) = held_session(tx, box_id, agent)? else {
        return Ok(());
    };
    // Both paths use the Invite's stored event ID, not the command's ID:
    // a Create can append several distinct invites in one hub record.
    let invite_event: Option<String> = tx
        .query_row(
            "SELECT e.event_id FROM rooms r JOIN room_members m USING(room_id)
         JOIN room_events e USING(room_id)
         WHERE r.room_id=?1 AND r.hub_mode='hub' AND m.agent_id=?2
           AND m.harness=?3 AND m.session_id=?2
           AND NOT EXISTS (SELECT 1 FROM room_hub_repair WHERE room_id=?1 AND active=1)
           AND e.kind='invite' AND e.hub_seq IS NOT NULL AND e.event_id IS NOT NULL
           AND json_extract(e.body_json,'$.target.harness')=?3
           AND json_extract(e.body_json,'$.target.sessionId')=?2
         ORDER BY e.seq DESC LIMIT 1",
            params![room, agent, PENDING_ROOM_SEAT_HARNESS],
            |r| r.get(0),
        )
        .optional()?;
    let Some(invite_event) = invite_event else {
        return Ok(());
    };
    let Some(origin) = outbox::box_id(tx, LocalMachineIdSource::Daemon(box_id.to_owned()), now)?
    else {
        return Ok(());
    };
    pending::reserve_effect(
        tx,
        &HubRoomRecord {
            event_id: framed_room_effect_id("ev", &[room, "invite-seat", &invite_event, agent]),
            room_id: room.into(),
            origin_box: origin,
            created_at: now,
            payload: HubRoomPayload::State {
                command: Box::new(HubRoomCommand::Seat {
                    from: RoomIdentity::new(PENDING_ROOM_SEAT_HARNESS, agent),
                    to,
                    agent_id: agent.into(),
                    promote: false,
                }),
            },
            reseed: None,
        },
    )
}
