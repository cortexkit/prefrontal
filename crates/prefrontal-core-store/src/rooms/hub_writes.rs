use super::*;
use crate::room_hub::{
    outbox, pending, AutoRsvpStep, HubRoomCommand, HubRoomPayload, HubWriteReply, HubWriteState,
    RoomPendingWrite, RoomPostAdmission,
};

impl AlfonsoCoreStore {
    pub fn pending_room_create(
        &self,
        room: &str,
        caller: &RoomIdentity,
        kind: Option<RoomKind>,
    ) -> Result<Option<HubWriteReply>, RoomStoreError> {
        self.with_read(|conn| {
            let json: Option<String> = conn.query_row(
                "SELECT p.payload_json FROM room_hub_pending p JOIN bus_outbox o USING(outbox_seq)
                 WHERE p.room_id=?1 AND p.rejected=0 AND o.quarantined_at IS NULL
                 AND json_extract(p.payload_json,'$.payload.command.command')='create'",
                [room], |row| row.get(0),
            ).optional()?;
            let Some(json) = json else {
                return Ok(None);
            };
            let record: crate::room_hub::HubRoomRecord =
                serde_json::from_str(&json).map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    )
                })?;
            if let HubRoomPayload::State { command } = record.payload {
                if let HubRoomCommand::Create { chair, input, .. } = *command {
                    if kind.is_none_or(|kind| input.mode == kind)
                        && (*caller == chair
                            || input
                                .invitees
                                .iter()
                                .any(|member| member.identity == *caller))
                    {
                        return Ok(Some(HubWriteReply::sending(room, record.event_id)));
                    }
                }
            }
            Ok(None)
        })
        .map_err(err)
    }

    pub fn room_uses_hub(&self, room: &str) -> Result<bool, RoomStoreError> {
        self.with_read(|tx| hub_write_mode(tx, room).map(|mode| mode.is_some()))
            .map_err(err)
    }

    pub fn admit_room_create(
        &self,
        chair: &RoomIdentity,
        input: &CreateRoomInput,
    ) -> Result<RoomPostAdmission, RoomMutationError> {
        let now = input.now.unwrap_or_else(now_ms);
        let result = self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let result = match self.reserve_hub_create(&tx, chair, input, None, now) {
                Ok(Some(reply)) => Ok(RoomPostAdmission::Echoed(reply)),
                Ok(None) => Self::create_room_in_tx(&tx, chair, input, now, None)
                    .map(|value| RoomPostAdmission::Committed(Box::new(value))),
                Err(error)
                    if sql_room_error_code(&error)
                        .is_some_and(|code| code != RoomStoreErrorCode::Storage) =>
                {
                    // An identity refusal can also write an owner alert.
                    tx.commit()?;
                    return Ok(Err(error));
                }
                Err(error) => return Err(error),
            };
            if result.is_ok() {
                tx.commit()?;
            }
            Ok(result)
        });
        result
            .map_err(|error| mutation_error(err(error), None))?
            .map_err(|error| mutation_error(err(error), None))
    }

    pub(super) fn reserve_hub_create(
        &self,
        tx: &Connection,
        chair: &RoomIdentity,
        input: &CreateRoomInput,
        operator: Option<&OperatorRoomCaller>,
        now: i64,
    ) -> rusqlite::Result<Option<HubWriteReply>> {
        if input.mode == RoomKind::Board {
            return Ok(None);
        }
        if !self.room_hub_ready() {
            let mut error = room_error(
                RoomStoreErrorCode::InvalidState,
                "Rooms can't be created yet because this computer isn't connected to the shared rooms hub. Try again in a moment. If it stays like this, `ck hub status` shows what's missing.",
            );
            error.retry_after_ms = Some(1_000);
            return Err(sql_room_error(error));
        }
        super::state_mutations::validate_create_input(input)?;
        let room = match &input.room_id {
            Some(room) => room.clone(),
            None => mint_id(tx, "rm")?,
        };
        if room.starts_with("rm_board_") {
            return sql_bail(
                RoomStoreErrorCode::WrongKind,
                "room ids starting with rm_board_ belong to agent boards and can't be used for a shared room",
            );
        }
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id=?1) OR
              EXISTS(SELECT 1 FROM room_hub_pending WHERE room_id=?1) OR
              EXISTS(SELECT 1 FROM room_hub_receipt WHERE room_id=?1)",
            [&room],
            |row| row.get::<_, bool>(0),
        )? {
            return sql_bail(
                RoomStoreErrorCode::AlreadyExists,
                "a room with this id already exists",
            );
        }
        if !input.invitees.is_empty() {
            let seats: Vec<_> = std::iter::once((chair, input.chair_agent_id.as_deref()))
                .chain(
                    input
                        .invitees
                        .iter()
                        .map(|member| (&member.identity, member.agent_id.as_deref())),
                )
                .collect();
            crate::runner_head::check_probe_room_membership(tx, None, &seats)
                .map_err(sql_room_error)?;
        }
        let target = create_target(input);
        let agent = if operator.is_some() {
            None
        } else {
            authoring_agent(tx, &room, chair)?
        };
        let mut input = input.clone();
        input.room_id = Some(room.clone());
        // Capture the chair name before publishing so every hub echo seats the same name.
        input.chair_display_name = super::state_mutations::initial_chair_display_name(tx, &input)?;
        let id = self.reserve_hub_command(
            tx,
            &room,
            "creating",
            now,
            HubRoomCommand::Create {
                chair: chair.clone(),
                input,
                operator: operator.cloned(),
            },
        )?;
        pending::tag_visible(
            tx,
            &room,
            &id,
            &pending::caller_key(chair, agent.as_deref()),
            &target,
        )?;
        Ok(Some(HubWriteReply::sending(&room, id)))
    }

    pub fn admit_room_state(
        &self,
        room: &str,
        command: HubRoomCommand,
        now: i64,
    ) -> Result<Option<HubWriteReply>, RoomStoreError> {
        self.admit_room_state_with_request(room, command, now, None)
    }

    pub fn admit_room_state_with_request(
        &self,
        room: &str,
        command: HubRoomCommand,
        now: i64,
        send_id: Option<&str>,
    ) -> Result<Option<HubWriteReply>, RoomStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let result = self.reserve_hub_state_request(&tx, room, now, command, send_id);
            if result.as_ref().err().is_some_and(|e| {
                sql_room_error_code(e).is_none_or(|code| code == RoomStoreErrorCode::Storage)
            }) {
                return Ok(result);
            }
            tx.commit()?;
            Ok(result)
        })
        .map_err(err)?
        .map_err(err)
    }

    /// What the waiting `caller`'s automatic RSVP for the seat `seat` does next;
    /// see [`AutoRsvpStep`].
    pub fn room_auto_rsvp_step(
        &self,
        room: &str,
        caller: &RoomIdentity,
        seat: &str,
    ) -> Result<AutoRsvpStep, RoomStoreError> {
        self.with_read(|conn| {
            let agent = authoring_agent(conn, room, caller)?;
            let key = pending::caller_key(caller, agent.as_deref());
            let Some(latest) = pending::latest_seat_request(conn, room, &key, seat)? else {
                return Ok(AutoRsvpStep::Send(seat.to_owned()));
            };
            let accept = state_request_fingerprint(&HubRoomCommand::Rsvp {
                caller: caller.clone(),
                input: RsvpRoomInput {
                    rsvp: RoomRsvp::Accepted,
                    now: None,
                },
            })?;
            Ok(match latest.state {
                HubWriteState::Sending if latest.fingerprint == accept => AutoRsvpStep::Sending,
                HubWriteState::Rejected if !latest.refusal_reported => {
                    AutoRsvpStep::Refused(latest.send_id)
                }
                // A refusal is never replayed to a later request: once the
                // member has been told, the next one gets a new send id.
                HubWriteState::Rejected => {
                    AutoRsvpStep::Send(format!("{seat}:{}", latest.attempt.saturating_add(1)))
                }
                // A committed request answers with its recorded reply; an id
                // recorded for a different change is refused by the RSVP.
                _ => AutoRsvpStep::Send(latest.send_id),
            })
        })
        .map_err(err)
    }

    /// Record that `caller` was told the hub refused its automatic RSVP with
    /// `send_id`, so its next wait asks again. Returns false when the refusal
    /// had already been reported.
    pub fn report_room_auto_rsvp_refusal(
        &self,
        room: &str,
        caller: &RoomIdentity,
        send_id: &str,
        now: i64,
    ) -> Result<bool, RoomStoreError> {
        self.with_conn(|conn| {
            let agent = authoring_agent(conn, room, caller)?;
            let key = pending::caller_key(caller, agent.as_deref());
            pending::report_refusal(conn, room, &key, send_id, now)
        })
        .map_err(err)
    }

    pub(crate) fn reserve_hub_command(
        &self,
        tx: &Connection,
        room: &str,
        mode: &str,
        now: i64,
        command: HubRoomCommand,
    ) -> rusqlite::Result<String> {
        if !matches!(mode, "hub" | "seeding" | "creating") {
            return sql_bail(RoomStoreErrorCode::InvalidState, hub_apply::HUB_ONLY);
        }
        let Some(origin) = outbox::box_id(tx, self.local_machine_id_source(), now)? else {
            return sql_bail(
                RoomStoreErrorCode::InvalidState,
                "this computer has no machine id yet, so it can't write to shared rooms; try again after prefrontal finishes starting",
            );
        };
        reserve_state(tx, room, &origin, mode, now, command)
    }

    pub(super) fn reserve_hub_state_request(
        &self,
        tx: &Connection,
        room: &str,
        now: i64,
        mut command: HubRoomCommand,
        send_id: Option<&str>,
    ) -> rusqlite::Result<Option<HubWriteReply>> {
        use HubRoomCommand::*;
        let mode = hub_write_mode(tx, room)?;
        let operator = operator_identity();
        let (caller, request) = match &command {
            Invite { caller, input, .. } => (caller, input.request_id.as_deref()),
            Enter { caller, input } | Join { caller, input, .. } => {
                (caller, input.send_id.as_deref())
            }
            Signal { caller, input, .. } => (caller, input.send_id.as_deref()),
            PollVote { caller, input } => (caller, input.send_id.as_deref()),
            GrantStage { caller, input } => (caller, input.send_id.as_deref()),
            AgendaAdvance { caller, input } => (caller, input.send_id.as_deref()),
            Leave { caller, .. } | Rsvp { caller, .. } => (caller, None),
            _ => (&operator, None),
        };
        let target = state_target(room, &command);
        let request = send_id.or(request).filter(|id| !id.is_empty());
        // A join's hub receipt still answers retries after repair keeps the room local.
        let tracks_local_request = matches!(
            &command,
            Join { .. }
                | Signal {
                    operator: Some(_),
                    ..
                }
                | Remove { .. }
                | OperatorAdjourn { .. }
        );
        let use_local =
            mode.is_none() && (request.is_none() || (target.is_none() && !tracks_local_request));
        let key = if request.is_some() || (!use_local && target.is_some()) {
            let agent = match &command {
                Invite {
                    operator: Some(_), ..
                }
                | Leave {
                    operator: Some(_), ..
                } => None,
                Leave {
                    agent_id: Some(agent_id),
                    ..
                } => Some(agent_id.clone()),
                _ => authoring_agent(tx, room, caller)?,
            };
            Some(pending::caller_key(caller, agent.as_deref()))
        } else {
            None
        };
        let request = if let Some(request) = request {
            let key = key.as_deref().expect("keyed hub request");
            let fingerprint = state_request_fingerprint(&command)?;
            if let Some((reply, recorded)) = pending::request(tx, room, key, request)? {
                if recorded != fingerprint {
                    return sql_bail(
                        RoomStoreErrorCode::InvalidRequest,
                        "this send_id was already used for a different change to this room; use a new send_id for a new change",
                    );
                }
                return Ok(Some(reply));
            }
            if let Some(reply) = pending::exchanged_request(tx, room, key, request)? {
                return Ok(Some(reply));
            }
            Some((key, request.to_owned(), fingerprint))
        } else {
            None
        };
        if use_local {
            if let Signal {
                caller,
                input,
                operator,
                ..
            } = &command
            {
                Self::validate_local_signal_target(tx, room, caller, input, operator.is_some())?;
            }
            return Ok(None);
        }
        if let Signal {
            caller,
            input,
            operator,
            ..
        } = &command
        {
            if mode.is_some() {
                Self::validate_signal_target(tx, room, caller, input.seq, operator.is_some())?;
            } else {
                Self::validate_local_signal_target(tx, room, caller, input, operator.is_some())?;
            }
        }
        let Some(mode) = mode else { return Ok(None) };
        if let Leave {
            caller,
            agent_id,
            operator: None,
        } = &command
        {
            require_leaving_member(tx, room, caller, agent_id.as_deref(), false)?;
        }
        if let Join {
            caller,
            operator: None,
            ..
        } = &command
        {
            // A committed invitation can admit the caller now. Apply still
            // checks membership and policy at the join's position in hub order.
            if let Some(stored) = load_room(tx, room)? {
                if stored.mode == RoomKind::Channel
                    && stored.join_policy != JoinPolicy::Open
                    && load_member(tx, room, caller)?.is_none()
                {
                    super::state_mutations::require_open_join(stored.join_policy)?;
                }
            }
        }
        match &command {
            Invite {
                caller,
                input,
                operator,
            } => {
                let mut seats = vec![(&input.invitee.identity, input.invitee.agent_id.as_deref())];
                if operator.is_some() {
                    seats.push((caller, None));
                }
                crate::runner_head::check_probe_room_membership(tx, Some(room), &seats)
                    .map_err(sql_room_error)?;
            }
            Join {
                caller, agent_id, ..
            } => {
                let member = load_member(tx, room, caller)?;
                let proposed = [(caller, agent_id.as_deref())];
                let seats = if member
                    .as_ref()
                    .is_some_and(|member| agent_id.is_none() || &member.agent_id == agent_id)
                {
                    &[][..]
                } else {
                    &proposed[..]
                };
                crate::runner_head::check_probe_room_membership(tx, Some(room), seats)
                    .map_err(sql_room_error)?;
            }
            Enter { caller, .. } if load_member(tx, room, caller)?.is_some() => {
                crate::runner_head::check_probe_room_membership(tx, Some(room), &[])
                    .map_err(sql_room_error)?;
            }
            _ => {}
        }
        // After the request's fingerprint, so that a repeated request is still
        // recognised when it is made against a rebuilt copy of the room.
        if let Signal {
            input, event_id, ..
        } = &mut command
        {
            *event_id = hub_apply::target::event_id(tx, room, input.seq)?;
        }
        let event_id = self.reserve_hub_command(tx, room, &mode, now, command)?;
        if let Some((key, target)) = key.as_deref().zip(target.as_deref()) {
            pending::tag_visible(tx, room, &event_id, key, target)?;
        }
        if let Some((key, send_id, fingerprint)) = request {
            pending::save_request(tx, room, &event_id, key, &send_id, &fingerprint)?;
        }
        Ok(Some(HubWriteReply::sending(room, event_id)))
    }

    pub fn room_pending_writes(
        &self,
        room: &str,
        caller: &RoomIdentity,
    ) -> Result<Vec<RoomPendingWrite>, RoomStoreError> {
        self.with_read(|conn| {
            let agent = authoring_agent(conn, room, caller)?;
            pending::load_writes(
                conn,
                room,
                &pending::caller_key(caller, agent.as_deref()),
                now_ms(),
            )
        })
        .map_err(err)
    }

    pub fn dismiss_operator_room_rejection(
        &self,
        room: &str,
        send_id: &str,
    ) -> Result<bool, RoomStoreError> {
        let caller = pending::caller_key(&operator_identity(), None);
        self.with_conn(|conn| pending::dismiss_rejected(conn, room, &caller, send_id, now_ms()))
            .map_err(err)
    }
}

fn state_request_fingerprint(command: &HubRoomCommand) -> rusqlite::Result<String> {
    let mut value = serde_json::to_value(command)
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    if value.get("operator").is_some_and(|field| !field.is_null()) {
        value["operator"] = Value::Bool(true);
    }
    if let Some(input) = value.get_mut("input").and_then(Value::as_object_mut) {
        for field in ["now", "lastRoute", "last_route"] {
            input.remove(field);
        }
    }
    Ok(request_fingerprint(value))
}

// A later commit with the same intent supersedes a rejection. For a create
// without a requested id, the minted room id is not part of that intent.
pub(super) fn create_target(input: &CreateRoomInput) -> String {
    request_fingerprint(json!(["create", input.title, input.mode, input.room_id]))
}

pub(super) fn state_target(room: &str, command: &HubRoomCommand) -> Option<String> {
    match command {
        HubRoomCommand::Invite { input, .. } => {
            let invitee = &input.invitee;
            let target = match &invitee.agent_id {
                Some(agent) => json!({"agentId":agent}),
                None => json!(invitee.identity),
            };
            Some(request_fingerprint(json!(["invite", room, target])))
        }
        HubRoomCommand::Leave { .. } => Some(request_fingerprint(json!(["leave", room]))),
        _ => None,
    }
}

pub(super) fn authoring_agent(
    tx: &Connection,
    room: &str,
    caller: &RoomIdentity,
) -> rusqlite::Result<Option<String>> {
    match load_member(tx, room, caller)? {
        Some(seat) => Ok(seat.agent_id),
        None => live_agent_id_for_residence(tx, caller),
    }
}

pub(crate) fn hub_write_mode(tx: &Connection, room: &str) -> rusqlite::Result<Option<String>> {
    tx.query_row(
        "SELECT coalesce(CASE WHEN EXISTS(SELECT 1 FROM room_hub_repair WHERE room_id=?1 AND active=1)
                     THEN 'gapped' END, (SELECT nullif(hub_mode,'local') FROM rooms WHERE room_id=?1),
            CASE WHEN NOT EXISTS(SELECT 1 FROM rooms WHERE room_id=?1)
                  AND EXISTS(SELECT 1 FROM room_hub_pending WHERE room_id=?1 AND rejected=0
                      AND json_extract(payload_json,'$.payload.command.command')='create') THEN 'creating' END)",
        [room], |row| row.get(0),
    )
}

pub(crate) fn reserve_state(
    tx: &Connection,
    room: &str,
    origin: &str,
    mode: &str,
    now: i64,
    command: HubRoomCommand,
) -> rusqlite::Result<String> {
    pending::reserve(
        tx,
        room,
        origin,
        now,
        HubRoomPayload::State {
            command: Box::new(command),
        },
        mode == "seeding",
    )
}

use AlfonsoCoreStore as Store;

pub(super) fn apply_state(
    tx: &Connection,
    room: &str,
    now: i64,
    event_id: &str,
    command: &HubRoomCommand,
) -> rusqlite::Result<()> {
    match command {
        HubRoomCommand::Policy { policy } => {
            ensure_kind(&require_room(tx, room)?, RoomKind::Channel, "policy")?;
            tx.execute("UPDATE rooms SET join_policy=?2,updated_at=?3 WHERE room_id=?1 AND join_policy<>?2", params![room,policy.as_str(),now])?;
        }
        HubRoomCommand::Leave {
            caller,
            agent_id,
            operator,
        } => {
            Store::leave_in_tx(
                tx,
                room,
                caller,
                agent_id.as_deref(),
                now,
                operator.is_some(),
            )?;
        }
        HubRoomCommand::Invite {
            caller,
            input,
            operator,
        } => {
            let _announcement = crate::bus_outbox::RoomAnnounceScope::caller(
                &crate::bus_outbox::RoomAnnounceContext {
                    caller: caller.clone(),
                    caller_directory: String::new(),
                },
            );
            let fingerprint = request_fingerprint(
                json!({"invitee": target_json(&input.invitee.identity), "displayName": input.invitee.display_name, "role": input.invitee.role.as_str()}),
            );
            Store::invite_in_tx(
                tx,
                room,
                caller,
                input,
                operator.as_ref(),
                now,
                &fingerprint,
            )?;
        }
        HubRoomCommand::Enter { caller, input } => {
            Store::enter_in_tx(tx, room, caller, input, now)?
        }
        HubRoomCommand::Join {
            caller,
            agent_id,
            input,
            operator,
        } => Store::join_in_tx(
            tx,
            room,
            caller,
            input,
            now,
            agent_id.as_deref(),
            operator.as_ref(),
        )?,
        HubRoomCommand::Rsvp { caller, input } => Store::rsvp_in_tx(tx, room, caller, input, now)?,
        HubRoomCommand::PollOpen { caller, input } => {
            let mut input = input.clone();
            if input
                .poll_id
                .as_deref()
                .is_none_or(|id| id.trim().is_empty())
            {
                input.poll_id = Some(framed_room_effect_id("pl", &[event_id]));
            }
            Store::poll_open_in_tx(tx, room, caller, &input, now)?;
        }
        HubRoomCommand::PollVote { caller, input } => {
            Store::poll_vote_in_tx(tx, room, caller, input, now)?
        }
        HubRoomCommand::PollClose { caller, input } => {
            Store::poll_close_in_tx(tx, room, caller, input, now)?
        }
        HubRoomCommand::GrantStage { caller, input } => {
            let mut input = input.clone();
            // Delivery cursors belong to the authoring box, not to the shared grant.
            input.ack_seq = None;
            Store::grant_stage_in_tx(tx, room, caller, &input, now)?;
        }
        HubRoomCommand::ReleaseStage { caller, input } => {
            Store::release_stage_in_tx(tx, room, caller, input, now)?
        }
        HubRoomCommand::AgendaAdvance { caller, input } => {
            Store::agenda_advance_in_tx(tx, room, caller, input, now)?
        }
        HubRoomCommand::Seat {
            from,
            to,
            agent_id,
            promote,
        } => {
            crate::room_residence_identity::apply_hub_seat(
                tx, room, from, to, agent_id, *promote, now,
            )?;
        }
        HubRoomCommand::Deadline { observed } => {
            super::hub_driver::apply_deadline(tx, room, observed, now)?
        }
        HubRoomCommand::OperatorAdjourn { input, .. } => {
            Store::adjourn_in_tx(tx, room, &operator_identity(), input, now, true)?;
        }
        _ => unreachable!("lifecycle and existing commands are applied by hub_apply"),
    }
    Ok(())
}

impl AlfonsoCoreStore {
    pub(crate) fn stage_hub_residence(
        &self,
        tx: &Connection,
        agent: &str,
        from_harness: &str,
        from_address: &str,
        destination: &crate::agent_registry::AgentResidence,
        now: i64,
    ) -> rusqlite::Result<()> {
        let Some(from_session) = crate::residence_session::address_session_text(from_address)
        else {
            return Ok(());
        };
        let Some(to_session) =
            crate::residence_session::address_session_text(&destination.address_json)
        else {
            return Ok(());
        };
        let from = RoomIdentity::new(from_harness, from_session);
        let to = RoomIdentity::new(destination.harness.as_str(), to_session);
        let moves = from != to;
        let rooms = tx.prepare_cached("SELECT room_id,hub_mode,m.agent_id FROM room_members m JOIN rooms USING(room_id)
            WHERE m.harness=?1 AND m.session_id=?2 AND ((?4 AND m.agent_id=?3) OR m.agent_id IS NULL)
              AND hub_mode IN ('hub','seeding') ORDER BY room_id")?
            .query_map(params![from.harness,from.session_id,agent,moves], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,Option<String>>(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if rooms.is_empty() {
            return Ok(());
        }
        let Some(origin) = outbox::box_id(tx, self.local_machine_id_source(), now)? else {
            // Registry changes are still valid; a store with the wrong identity cannot publish this move.
            return Ok(());
        };
        for (room, mode, current) in rooms {
            reserve_state(
                tx,
                &room,
                &origin,
                &mode,
                now,
                HubRoomCommand::Seat {
                    from: from.clone(),
                    to: to.clone(),
                    agent_id: agent.into(),
                    promote: current.is_none(),
                },
            )?;
        }
        Ok(())
    }
}
