use super::*;
use crate::room_hub::{HubDriverPrecondition, HubRoomCommand};

fn observe(
    tx: &Connection,
    room_id: &str,
    now: i64,
) -> rusqlite::Result<Option<(HubDriverPrecondition, DueTransition)>> {
    let mut events = None;
    let Some(transition) = decide_due_transition(tx, room_id, now, &mut events)? else {
        return Ok(None);
    };
    let room = require_room(tx, room_id)?;
    let events = events.unwrap_or_default();
    let stage = fold_stage_holder(&events);
    let (kind, deadline) = match &transition {
        DueTransition::Adjourn {
            reason: "max_meeting_lifetime",
            ..
        } => (
            "max_meeting_lifetime",
            room.meeting_started_at
                .map(|at| at.saturating_add(room.max_meeting_lifetime_ms)),
        ),
        DueTransition::Adjourn { .. } => (
            "adjourn_deadline",
            effective_adjourn_deadline(tx, &room, &events)?,
        ),
        DueTransition::AdjournDeadlineExtension { .. } => (
            "adjourn_deadline_extension",
            effective_adjourn_deadline(tx, &room, &events)?,
        ),
        DueTransition::StageRelease { .. } => (
            "stage_timeout",
            stage
                .as_ref()
                .map(|lease| lease.granted_at.saturating_add(room.stage_timeout_ms)),
        ),
        DueTransition::Starting { reason } => (*reason, Some(room.start_deadline_at)),
        DueTransition::MeetingStarted { reason } | DueTransition::Cancel { reason } => (
            *reason,
            match room.state {
                RoomState::Starting => room
                    .starting_at
                    .map(|at| at.saturating_add(room.entry_grace_ms)),
                _ => Some(room.start_deadline_at),
            },
        ),
        DueTransition::DebugStageRelease => return Ok(None),
    };
    let Some(deadline) = deadline else {
        return Ok(None);
    };
    let agenda_position = events
        .iter()
        .rev()
        .find(|event| event.kind == RoomEventKind::AgendaAdvance)
        .map_or(0, |event| event.seq);
    Ok(Some((
        HubDriverPrecondition {
            state: room.state,
            stage_holder: stage.as_ref().map(|lease| lease.holder.clone()),
            stage_grant: stage.map(|lease| lease.grant_seq),
            agenda_position,
            deadline,
            transition: kind.into(),
        },
        transition,
    )))
}

pub(super) fn apply_deadline(
    tx: &Connection,
    room: &str,
    observed: &HubDriverPrecondition,
    now: i64,
) -> rusqlite::Result<()> {
    if let Some((current, transition)) = observe(tx, room, now)? {
        if current == *observed {
            apply_transition(tx, room, transition, now)?;
        }
    }
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn hub_room_stage_deadlines(&self, now: i64) -> Result<usize, crate::CoreStoreError> {
        self.hub_room_stage_deadlines_and_next(now)
            .map(|(staged, _)| staged)
    }

    /// Stage due local driver transitions and return the earliest deadline
    /// observed before staging. Use the deadline only if nothing was staged.
    pub fn hub_room_stage_deadlines_and_next(
        &self,
        now: i64,
    ) -> Result<(usize, Option<i64>), crate::CoreStoreError> {
        let crate::agent_registry::LocalMachineIdSource::Daemon(local_box) =
            self.local_machine_id_source()
        else {
            return Ok((0, None));
        };
        // Residence is read before taking the writer; apply still checks the full
        // precondition in case more than one box believed it was the driver.
        let (due, next) = self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT r.room_id, r.next_driver_at, r.state IN ('convened','starting')
                 FROM rooms r WHERE r.hub_mode='hub' AND r.mode='meeting'
                 AND NOT EXISTS(SELECT 1 FROM room_hub_repair WHERE room_id=r.room_id AND active=1)
                 AND (r.state IN ('convened','starting') OR (r.state='active' AND r.next_driver_at IS NOT NULL))
                 AND coalesce((SELECT e.holder_box FROM room_members m JOIN entorhinal_residence e USING(agent_id)
                    WHERE m.room_id=r.room_id AND m.role='chair' AND e.status IN ('held_here','held_elsewhere')
                      AND e.holder_box IS NOT NULL ORDER BY m.member_key LIMIT 1),r.hub_origin_box)=?1
                 AND NOT EXISTS(SELECT 1 FROM room_hub_pending p WHERE p.room_id=r.room_id
                    AND json_extract(p.payload_json,'$.payload.command.command')='deadline')
                 ORDER BY r.next_driver_at,r.room_id",
            )?;
            let mut rows = stmt.query([local_box.as_str()])?;
            let mut due = Vec::new();
            let mut next = None;
            while let Some(row) = rows.next()? {
                let deadline: Option<i64> = row.get(1)?;
                if let Some(deadline) = deadline {
                    next = Some(next.map_or(deadline, |at: i64| at.min(deadline)));
                }
                if row.get::<_, bool>(2)? || deadline.is_some_and(|at| at < now) {
                    let room: String = row.get(0)?;
                    if let Some((observed, _)) = observe(conn, &room, now)? {
                        due.push((room, observed));
                    }
                }
            }
            Ok((due, next))
        })?;
        let mut staged = 0;
        for (room, observed) in due {
            staged += self.with_conn(|conn| {
                let tx = crate::board_generations::transaction(conn)?;
                if super::hub_writes::hub_write_mode(&tx, &room)?.as_deref() != Some("hub") {
                    return Ok(0);
                }
                let origin =
                    crate::room_hub::outbox::box_id(&tx, self.local_machine_id_source(), now)?;
                let pending: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM room_hub_pending WHERE room_id=?1
                    AND json_extract(payload_json,'$.payload.command.command')='deadline')",
                    [&room],
                    |row| row.get(0),
                )?;
                let wrote = match origin {
                    Some(origin) if origin == local_box && !pending => {
                        super::hub_writes::reserve_state(
                            &tx,
                            &room,
                            &origin,
                            "hub",
                            now,
                            HubRoomCommand::Deadline { observed },
                        )?;
                        1
                    }
                    _ => 0,
                };
                tx.commit()?;
                Ok(wrote)
            })?;
        }
        Ok((staged, next))
    }
}
