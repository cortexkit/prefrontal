use super::*;

pub(super) fn require_open_join(policy: JoinPolicy) -> rusqlite::Result<()> {
    if policy != JoinPolicy::Open {
        return sql_bail(
            RoomStoreErrorCode::JoinPolicyDenied,
            "channel is invite-only",
        );
    }
    Ok(())
}

fn signal_request_fingerprint(input: &RoomSignalInput) -> String {
    let mut request = json!({"kind": input.kind.as_str(), "note": input.note});
    if let Some(seq) = input.seq {
        request["seq"] = json!(seq);
    }
    request_fingerprint(request)
}

pub(super) fn validate_create_input(
    input: &CreateRoomInput,
) -> rusqlite::Result<(JoinPolicy, i64)> {
    let mode = input.mode;
    if mode == RoomKind::Board {
        return sql_bail(
            RoomStoreErrorCode::WrongKind,
            "board rooms are created lazily by board operations",
        );
    }
    let join_policy = match mode {
        RoomKind::Meeting => JoinPolicy::InviteOnly,
        RoomKind::Channel => input.join_policy,
        RoomKind::Board => unreachable!("board mode rejected above"),
    };
    if mode == RoomKind::Meeting && input.join_policy != JoinPolicy::InviteOnly {
        return sql_bail(
            RoomStoreErrorCode::WrongKind,
            "join_policy is available only for channel rooms",
        );
    }
    let meeting_only_params = input.min_quorum.is_some()
        || input.start_policy.is_some()
        || input.start_deadline_ms.is_some()
        || input.entry_grace_ms.is_some()
        || input.stage_timeout_ms.is_some()
        || input.adjourn_deadline_ms.is_some()
        || input.max_meeting_lifetime_ms.is_some();
    if mode == RoomKind::Channel && meeting_only_params {
        return sql_bail(
            RoomStoreErrorCode::WrongKind,
            "meeting lifecycle parameters are not available for channel rooms",
        );
    }
    for (value, field) in [
        (input.start_deadline_ms, "start_deadline_ms"),
        (input.entry_grace_ms, "entry_grace_ms"),
        (input.stage_timeout_ms, "stage_timeout_ms"),
        (input.adjourn_deadline_ms, "adjourn_deadline_ms"),
        (input.max_meeting_lifetime_ms, "max_meeting_lifetime_ms"),
    ] {
        validate_deadline_override(value, field)?;
    }
    let min_quorum = match mode {
        RoomKind::Meeting => input.min_quorum.unwrap_or(DEFAULT_MIN_QUORUM),
        RoomKind::Channel => 1,
        RoomKind::Board => unreachable!("board mode rejected above"),
    };
    if min_quorum < 1 {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            "min_quorum must be at least 1",
        );
    }
    let maximum_reachable_members = input.invitees.len() as i64 + 1;
    if mode == RoomKind::Meeting && min_quorum > maximum_reachable_members {
        return sql_bail(
                RoomStoreErrorCode::Validation,
                format!(
                    "min_quorum {min_quorum} exceeds maximum reachable membership {maximum_reachable_members} at creation"
                ),
            );
    }
    Ok((join_policy, min_quorum))
}

pub(super) fn initial_chair_display_name(
    conn: &Connection,
    input: &CreateRoomInput,
) -> rusqlite::Result<Option<String>> {
    if let Some(name) = &input.chair_display_name {
        if !name.trim().is_empty() {
            return Ok(Some(name.clone()));
        }
    }
    let Some(agent_id) = &input.chair_agent_id else {
        return Ok(None);
    };
    conn.query_row(
        "SELECT name FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL",
        [agent_id],
        |row| row.get(0),
    )
    .optional()
}

impl AlfonsoCoreStore {
    pub fn create_room_with_events(
        &self,
        chair: &RoomIdentity,
        input: &CreateRoomInput,
    ) -> RoomMutationResult {
        let now = input.now.unwrap_or_else(now_ms);
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let out = Self::create_room_in_tx(&tx, chair, input, now, None)?;
            tx.commit()?;
            Ok(out)
        })
        .map_err(|e| mutation_error(err(e), None))
    }

    pub(super) fn create_room_in_tx(
        tx: &Connection,
        chair: &RoomIdentity,
        input: &CreateRoomInput,
        now: i64,
        operator: Option<&OperatorRoomCaller>,
    ) -> rusqlite::Result<RoomMutationOutcome> {
        let room_id = match &input.room_id {
            Some(id) => id.clone(),
            None => mint_id(&tx, "rm")?,
        };
        let mode = input.mode;
        let (join_policy, min_quorum) = validate_create_input(input)?;
        let create_fingerprint = request_fingerprint(json!({
            "mode": mode.as_str(),
            "joinPolicy": join_policy.as_str(),
            "title": input.title,
            "chairDisplayName": input.chair_display_name,
            "agendaJson": input.agenda_json,
            "invitees": input.invitees,
            "minQuorum": min_quorum,
            "startPolicy": input.start_policy.unwrap_or_default().as_str(),
            "startDeadlineMs": input.start_deadline_ms.unwrap_or(DEFAULT_START_DEADLINE_MS),
            "entryGraceMs": input.entry_grace_ms.unwrap_or(DEFAULT_ENTRY_GRACE_MS),
            "stageTimeoutMs": input.stage_timeout_ms.unwrap_or(DEFAULT_STAGE_TIMEOUT_MS),
            "adjournDeadlineMs": input.adjourn_deadline_ms.unwrap_or(DEFAULT_ADJOURN_DEADLINE_MS),
            "maxMeetingLifetimeMs": input.max_meeting_lifetime_ms.unwrap_or(DEFAULT_MAX_MEETING_LIFETIME_MS),
        }));
        if let Some(existing) = load_room(&tx, &room_id)? {
            let stored_fingerprint =
                load_control_events(&tx, &room_id)?
                    .into_iter()
                    .find_map(|event| {
                        event
                            .body
                            .get("createFingerprint")
                            .and_then(serde_json::Value::as_str)
                            .and_then(|fingerprint| {
                                serde_json::from_str::<serde_json::Value>(fingerprint).ok()
                            })
                            .and_then(|mut fingerprint| {
                                // Older creation events include the retired limit. It does not
                                // affect whether a retry describes the same room today.
                                fingerprint.as_object_mut()?.remove("memberCap");
                                Some(request_fingerprint(fingerprint))
                            })
                    });
            if existing.created_by != *chair
                || stored_fingerprint.as_deref() != Some(create_fingerprint.as_str())
            {
                return sql_bail(
                    RoomStoreErrorCode::AlreadyExists,
                    format!("room {room_id} already exists with different create parameters"),
                );
            }
            let out = RoomMutationOutcome {
                snapshot: snapshot(&tx, &room_id)?,
                events: Vec::new(),
                grant: None,
            };
            return Ok(out);
        }
        let state = match mode {
            RoomKind::Meeting => RoomState::Convened,
            RoomKind::Channel => RoomState::Active,
            RoomKind::Board => unreachable!("board mode rejected above"),
        };
        tx.execute(
                "INSERT INTO rooms (
                   room_id, mode, join_policy, title, created_by_harness, created_by_session_id, state,
                   agenda_json, min_quorum, start_deadline_at, entry_grace_ms, stage_timeout_ms,
                   adjourn_deadline_ms, max_meeting_lifetime_ms, start_policy, created_at,
                   updated_at, state_changed_at, next_driver_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?16, ?16,
                    CASE WHEN ?2 = 'meeting' THEN ?10 ELSE NULL END)",
                params![
                    room_id,
                    mode.as_str(),
                    join_policy.as_str(),
                    input.title,
                    chair.harness,
                    chair.session_id,
                    state.as_str(),
                    input.agenda_json,
                    min_quorum,
                    now.saturating_add(input.start_deadline_ms.unwrap_or(DEFAULT_START_DEADLINE_MS)),
                    input.entry_grace_ms.unwrap_or(DEFAULT_ENTRY_GRACE_MS),
                    input.stage_timeout_ms.unwrap_or(DEFAULT_STAGE_TIMEOUT_MS),
                    input.adjourn_deadline_ms.unwrap_or(DEFAULT_ADJOURN_DEADLINE_MS),
                    input.max_meeting_lifetime_ms.unwrap_or(DEFAULT_MAX_MEETING_LIFETIME_MS),
                    input.start_policy.unwrap_or_default().as_str(),
                    now,
                ],
            )?;
        let chair_input = RoomInviteeInput {
            identity: chair.clone(),
            agent_id: input.chair_agent_id.clone(),
            display_name: if hub_apply::is_replaying() {
                input.chair_display_name.clone()
            } else {
                // Name defaults must not change the create request fingerprint on retry.
                initial_chair_display_name(tx, input)?
            },
            role: if operator.is_some() {
                RoomMemberRole::Human
            } else {
                RoomMemberRole::Chair
            },
            last_route: input.chair_last_route.clone(),
        };
        insert_member(&tx, &room_id, &chair_input, RoomRsvp::Accepted, now)?;
        match mode {
            RoomKind::Meeting => {
                append_event(
                    &tx,
                    &room_id,
                    RoomEventKind::Rsvp,
                    RoomEventAuthor::member(chair),
                    json!({"rsvp":"accepted", "implicitChairAccept": true, "createFingerprint": create_fingerprint}),
                    now,
                )?;
            }
            RoomKind::Channel => {
                append_event(
                    &tx,
                    &room_id,
                    RoomEventKind::Enter,
                    RoomEventAuthor::member(chair),
                    json!({"createFingerprint": create_fingerprint}),
                    now,
                )?;
            }
            RoomKind::Board => unreachable!("board mode rejected above"),
        }
        let mut seen = BTreeSet::new();
        seen.insert(chair.clone());
        let mut seen_agent_ids = BTreeSet::new();
        if let Some(agent_id) = input.chair_agent_id.as_ref() {
            seen_agent_ids.insert(agent_id.clone());
        }
        for invitee in &input.invitees {
            if !seen.insert(invitee.identity.clone())
                || invitee
                    .agent_id
                    .as_ref()
                    .is_some_and(|agent_id| !seen_agent_ids.insert(agent_id.clone()))
            {
                return sql_bail(RoomStoreErrorCode::AlreadyExists, "duplicate room member");
            }
            let rsvp = if operator.is_some() && mode == RoomKind::Channel {
                RoomRsvp::Accepted
            } else {
                RoomRsvp::Invited
            };
            insert_member(&tx, &room_id, invitee, rsvp, now)?;
            append_event(
                &tx,
                &room_id,
                RoomEventKind::Invite,
                RoomEventAuthor::member(chair),
                json!({"target": target_json(&invitee.identity), "role": invitee.role.as_str()}),
                now,
            )?;
            if operator.is_some() && mode == RoomKind::Channel {
                append_event(
                    tx,
                    &room_id,
                    RoomEventKind::Enter,
                    RoomEventAuthor::member(&invitee.identity),
                    json!({"implicitInviteAccept": true}),
                    now,
                )?;
            }
        }
        if !input.invitees.is_empty() {
            check_local_probe_room_membership(tx, &room_id)?;
        }
        if !hub_apply::is_replaying()
            && apply_driver_in_tx(&tx, &room_id, now)? == DriverRunOutcome::CapExceeded
        {
            return sql_bail(
                RoomStoreErrorCode::DriverCapExceeded,
                "deadline driver transition cap exhausted during room creation",
            );
        }
        let out = RoomMutationOutcome {
            snapshot: snapshot(&tx, &room_id)?,
            events: load_events_after_conn(&tx, &room_id, 0)?,
            grant: None,
        };
        Ok(out)
    }

    pub(super) fn rsvp_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RsvpRoomInput,
        now: i64,
    ) -> rusqlite::Result<()> {
        let room = require_room(tx, room_id)?;
        ensure_kind(&room, RoomKind::Meeting, "rsvp")?;
        let member = require_member(tx, room_id, caller)?;
        if member.rsvp == input.rsvp {
            return Ok(());
        }
        ensure_room_state(&room, &[RoomState::Convened])?;
        tx.execute(
            "UPDATE room_members SET rsvp = ?3, updated_at = ?4 WHERE room_id = ?1 AND member_key = ?2",
            params![room_id, stored_seat_key(tx, &member)?, input.rsvp.as_str(), now],
        )?;
        append_event(
            tx,
            room_id,
            RoomEventKind::Rsvp,
            RoomEventAuthor::member(caller),
            json!({"rsvp": input.rsvp.as_str()}),
            now,
        )?;
        Ok(())
    }

    pub(super) fn enter_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &EnterRoomInput,
        now: i64,
    ) -> rusqlite::Result<()> {
        let fingerprint = request_fingerprint(json!({}));
        let room = require_room(tx, room_id)?;
        let member = require_member(tx, room_id, caller)?;
        if let Some(send_id) = input.send_id.as_deref().filter(|value| !value.is_empty()) {
            if matches!(
                send_id_replay(
                    tx,
                    room_id,
                    caller,
                    RoomEventKind::Enter,
                    send_id,
                    &fingerprint,
                )?,
                SendIdReplay::Match(_)
            ) {
                return Ok(());
            }
        }
        let already_present = if hub_apply::is_replaying() {
            presence_read::hub_member_is_present(tx, room_id, &member)?
        } else {
            let presence_events = load_presence_events(tx, room_id)?;
            identity_is_present(tx, room_id, &presence_events, caller)?
        };
        if already_present {
            return Ok(());
        }
        ensure_room_state(&room, &[RoomState::Starting, RoomState::Active])?;
        if member.rsvp == RoomRsvp::Declined {
            return sql_bail(
                RoomStoreErrorCode::Forbidden,
                "declined members cannot enter",
            );
        }
        check_local_probe_room_membership(tx, room_id)?;
        let rsvp = if room.mode == RoomKind::Channel && member.rsvp == RoomRsvp::Invited {
            RoomRsvp::Accepted
        } else {
            member.rsvp
        };
        tx.execute(
            "UPDATE room_members SET rsvp = ?3, last_route = COALESCE(?4, last_route), updated_at = ?5 WHERE room_id = ?1 AND member_key = ?2",
            params![
                room_id,
                stored_seat_key(tx, &member)?,
                rsvp.as_str(),
                input.last_route,
                now
            ],
        )?;
        append_event(
            tx,
            room_id,
            RoomEventKind::Enter,
            RoomEventAuthor::member(caller),
            json!({"sendId": input.send_id, "requestFingerprint": fingerprint}),
            now,
        )?;
        Ok(())
    }

    pub(super) fn join_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &EnterRoomInput,
        now: i64,
        caller_agent_id: Option<&str>,
        operator: Option<&OperatorRoomCaller>,
    ) -> rusqlite::Result<()> {
        let fingerprint = request_fingerprint(json!({}));
        let room = require_room(tx, room_id)?;
        // A shared rejoin can arrive from a newer residence than the seat.
        // Replicas resolve the recorded agent id without consulting local whereabouts.
        let replay_seat = if hub_apply::is_replaying() {
            caller_agent_id
                .map(|agent| load_member_by_agent_id(tx, room_id, agent))
                .transpose()?
                .flatten()
        } else {
            None
        };
        let caller = replay_seat.as_ref().map_or(caller, |seat| &seat.identity);
        if caller.is_pending_seat()
            || caller_agent_id
                .map(|agent| load_member_by_agent_id(tx, room_id, agent))
                .transpose()?
                .flatten()
                .is_some_and(|member| member.identity.is_pending_seat())
        {
            return sql_bail(
                RoomStoreErrorCode::UnknownMember,
                crate::rooms::PENDING_SEAT_MESSAGE,
            );
        }
        // Join is how a member who left comes back, in a meeting as in a
        // channel: reading a room never re-enters a member who left it. A
        // meeting still has no open join, so only someone who is already
        // its member may join it (a no-op for a member already present).
        if room.mode != RoomKind::Meeting || load_member(tx, room_id, caller)?.is_none() {
            ensure_kind(&room, RoomKind::Channel, "join")?;
        }
        if let Some(send_id) = input.send_id.as_deref().filter(|value| !value.is_empty()) {
            if let Some(event) = find_send_id_event(tx, room_id, caller, send_id)? {
                match event.kind {
                    RoomEventKind::Joined => {
                        if stored_request_fingerprint(&event).as_deref() != Some(&fingerprint) {
                            return sql_bail(
                                RoomStoreErrorCode::InvalidRequest,
                                format!("send_id {send_id} was already used for a different room mutation"),
                            );
                        }
                        return Ok(());
                    }
                    RoomEventKind::Enter => {}
                    _ => {
                        return sql_bail(
                            RoomStoreErrorCode::InvalidRequest,
                            format!(
                                "send_id {send_id} was already used for a different room mutation"
                            ),
                        );
                    }
                }
            }
        }
        let events = load_control_events(tx, room_id)?;
        let promoted = if let Some(agent) = caller_agent_id {
            if address_key(tx, room_id, caller)?.as_deref() == Some(&seat_key(None, caller)) {
                set_seat_agent(tx, room_id, caller, Some(agent), Some(now))?;
                Some(agent)
            } else {
                None
            }
        } else {
            None
        };
        let member = match promoted {
            Some(agent) => load_member_by_agent_id(tx, room_id, agent)?,
            None => load_member(tx, room_id, caller)?,
        };
        if let Some(member) = member {
            if let Some(send_id) = input.send_id.as_deref().filter(|value| !value.is_empty()) {
                if matches!(
                    send_id_replay(
                        tx,
                        room_id,
                        caller,
                        RoomEventKind::Enter,
                        send_id,
                        &fingerprint,
                    )?,
                    SendIdReplay::Match(_)
                ) {
                    return Ok(());
                }
            }
            if identity_is_present(tx, room_id, &events, caller)? {
                if operator.is_some() {
                    return sql_bail(
                        RoomStoreErrorCode::AlreadyExists,
                        "You are already in this room.",
                    );
                }
                if promoted.is_some() {
                    check_local_probe_room_membership(tx, room_id)?;
                }
                return Ok(());
            }
            ensure_room_state(&room, &[RoomState::Starting, RoomState::Active])?;
            if member.rsvp == RoomRsvp::Declined {
                return sql_bail(
                    RoomStoreErrorCode::Forbidden,
                    "declined members cannot enter",
                );
            }
            check_local_probe_room_membership(tx, room_id)?;
            let rsvp = if room.mode == RoomKind::Channel && member.rsvp == RoomRsvp::Invited {
                RoomRsvp::Accepted
            } else {
                member.rsvp
            };
            tx.execute(
                "UPDATE room_members SET rsvp = ?3, last_route = COALESCE(?4, last_route), updated_at = ?5 WHERE room_id = ?1 AND member_key = ?2",
                params![room_id, stored_seat_key(tx, &member)?, rsvp.as_str(), input.last_route, now],
            )?;
            append_event(
                tx,
                room_id,
                RoomEventKind::Enter,
                RoomEventAuthor::member(caller),
                json!({"sendId": input.send_id, "requestFingerprint": fingerprint}),
                now,
            )?;
            return Ok(());
        }
        ensure_room_state(&room, &[RoomState::Active])?;
        require_open_join(room.join_policy)?;
        insert_member(
            tx,
            room_id,
            &RoomInviteeInput {
                identity: caller.clone(),
                agent_id: caller_agent_id.map(str::to_string),
                display_name: operator.map(|operator| operator.display_name.clone()),
                role: if operator.is_some() {
                    RoomMemberRole::Human
                } else {
                    RoomMemberRole::Member
                },
                last_route: input.last_route.clone(),
            },
            RoomRsvp::Accepted,
            now,
        )?;
        check_local_probe_room_membership(tx, room_id)?;
        let joined = append_event(
            tx,
            room_id,
            RoomEventKind::Joined,
            RoomEventAuthor::member(caller),
            json!({"sendId": input.send_id, "requestFingerprint": fingerprint}),
            now,
        )?;
        append_event(
            tx,
            room_id,
            RoomEventKind::Enter,
            RoomEventAuthor::member(caller),
            json!({"joinReceiptSeq": joined.seq}),
            now,
        )?;
        Ok(())
    }

    pub(super) fn validate_signal_target(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        seq: Option<i64>,
        operator: bool,
    ) -> rusqlite::Result<()> {
        let Some(seq) = seq else { return Ok(()) };
        // A target lookup must not disclose post sequences in rooms the caller cannot read.
        if !operator || require_room(tx, room_id)?.mode != RoomKind::Channel {
            require_member(tx, room_id, caller)?;
        }
        let is_post: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM room_events WHERE room_id=?1 AND seq=?2 AND kind='post')",
            params![room_id, seq],
            |row| row.get(0),
        )?;
        if !is_post {
            return sql_bail(
                RoomStoreErrorCode::SignalTargetNotPost,
                "seq must name a post in this room; a reaction can only answer a post",
            );
        }
        Ok(())
    }

    pub(super) fn validate_local_signal_target(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomSignalInput,
        operator: bool,
    ) -> rusqlite::Result<()> {
        let target = Self::validate_signal_target(tx, room_id, caller, input.seq, operator);
        // A reused send ID still identifies the original request, even if the
        // new target isn't a post.
        if target.as_ref().err().and_then(sql_room_error_code)
            == Some(RoomStoreErrorCode::SignalTargetNotPost)
        {
            if let Some(send_id) = input.send_id.as_deref().filter(|s| !s.is_empty()) {
                send_id_replay(
                    tx,
                    room_id,
                    caller,
                    RoomEventKind::Signal,
                    send_id,
                    &signal_request_fingerprint(input),
                )?;
            }
        }
        target
    }

    /// `input` is the request as it was sent and identifies a repeat of it.
    /// `target_seq` is the number that its target has on this computer.
    pub(super) fn signal_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomSignalInput,
        target_seq: Option<i64>,
        now: i64,
        operator: Option<&OperatorRoomCaller>,
    ) -> rusqlite::Result<()> {
        if let Some(note) = &input.note {
            ensure_payload_bytes(note, SIGNAL_NOTE_MAX_BYTES, "note")?;
        }
        Self::validate_signal_target(tx, room_id, caller, target_seq, operator.is_some())?;
        let fingerprint = signal_request_fingerprint(input);
        let room = require_room(tx, room_id)?;
        if let Some(operator) = operator {
            authorize_operator_participation(tx, &room, OperatorRoomAction::Post)?;
            prepare_operator_member(tx, &room, operator, now)?;
        }
        require_member(tx, room_id, caller)?;
        if let Some(send_id) = input.send_id.as_deref().filter(|s| !s.is_empty()) {
            if matches!(
                send_id_replay(
                    tx,
                    room_id,
                    caller,
                    RoomEventKind::Signal,
                    send_id,
                    &fingerprint,
                )?,
                SendIdReplay::Match(_)
            ) {
                return Ok(());
            }
        }
        if operator.is_none() {
            ensure_room_active_for_participation(&room)?;
        }
        if room.mode == RoomKind::Channel && input.kind.is_floor_cell() {
            return sql_bail(
                RoomStoreErrorCode::WrongKind,
                "stage request signals are not available for channel rooms",
            );
        }
        if operator.is_none()
            && room.mode == RoomKind::Channel
            && !identity_is_present(tx, room_id, &load_presence_events(tx, room_id)?, caller)?
        {
            return sql_bail(
                RoomStoreErrorCode::Forbidden,
                "only present channel members can signal",
            );
        }
        let last_at = last_signal_at(tx, room_id, caller, input.kind.is_reaction())?;
        if input.kind.is_floor_cell() {
            if let Some(last_at) = last_at {
                if let Some(retry_after) =
                    rate_limit_retry_after(SIGNAL_RATE_LIMIT_MS, last_at, now)
                {
                    return Err(sql_room_error(RoomStoreError::rate_limited(
                        "floor request cell is rate limited",
                        retry_after,
                    )));
                }
            }
        }
        let beat_seq = latest_beat_anchor_seq(tx, room_id)?;
        let mut body = json!({"kind": input.kind.as_str(), "note": input.note.clone(), "beatSeq": beat_seq, "sendId": input.send_id, "requestFingerprint": fingerprint});
        if let Some(seq) = target_seq {
            body["targetSeq"] = json!(seq);
        }
        if let Some(operator) = operator {
            body["operatorDevice"] = json!(operator.device);
        }
        append_event(
            tx,
            room_id,
            RoomEventKind::Signal,
            RoomEventAuthor::member(caller),
            body,
            now,
        )?;
        Ok(())
    }

    pub(super) fn poll_open_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &PollOpenInput,
        now: i64,
    ) -> rusqlite::Result<()> {
        if input.question.trim().is_empty() || !poll_options_are_valid(&input.options) {
            return sql_bail(
                RoomStoreErrorCode::Validation,
                "a poll needs a non-empty question and between 2 and 8 distinct, non-empty options",
            );
        }
        let room = require_room(tx, room_id)?;
        let member = require_member(tx, room_id, caller)?;
        if member.role != RoomMemberRole::Chair {
            return sql_bail(
                RoomStoreErrorCode::Forbidden,
                "only the chair can open polls",
            );
        }
        let events = load_control_events(tx, room_id)?;
        if let Some(poll_id) = input.poll_id.as_deref().filter(|id| !id.trim().is_empty()) {
            if let Some(existing) = events.iter().find(|event| {
                event.kind == RoomEventKind::PollOpen
                    && event.body.get("pollId").and_then(serde_json::Value::as_str) == Some(poll_id)
            }) {
                let same_request = existing.author.as_member_key().as_ref() == Some(caller)
                    && existing
                        .body
                        .get("question")
                        .and_then(serde_json::Value::as_str)
                        == Some(input.question.as_str())
                    && existing.body.get("options") == Some(&json!(input.options));
                if same_request {
                    return Ok(());
                }
                return sql_bail(
                    RoomStoreErrorCode::InvalidRequest,
                    format!("poll_id {poll_id} was already used for a different poll"),
                );
            }
        }
        ensure_room_active_for_participation(&room)?;
        if fold_open_poll(&events).is_some() {
            return sql_bail(
                RoomStoreErrorCode::PollAlreadyOpen,
                "a poll is already open",
            );
        }
        let poll_id = input
            .poll_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .map(str::to_string)
            .map(Ok)
            .unwrap_or_else(|| mint_id(tx, "pl"))?;
        append_event(
            tx,
            room_id,
            RoomEventKind::PollOpen,
            RoomEventAuthor::member(caller),
            json!({"pollId": poll_id, "question": input.question.clone(), "options": input.options.clone()}),
            now,
        )?;
        Ok(())
    }

    pub(super) fn poll_vote_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &PollVoteInput,
        now: i64,
    ) -> rusqlite::Result<()> {
        let fingerprint =
            request_fingerprint(json!({"pollId": input.poll_id, "option": input.option}));
        let room = require_room(tx, room_id)?;
        require_member(tx, room_id, caller)?;
        if let Some(send_id) = input.send_id.as_deref().filter(|s| !s.is_empty()) {
            if matches!(
                send_id_replay(
                    tx,
                    room_id,
                    caller,
                    RoomEventKind::PollVote,
                    send_id,
                    &fingerprint,
                )?,
                SendIdReplay::Match(_)
            ) {
                return Ok(());
            }
        }
        ensure_room_active_for_participation(&room)?;
        let events = load_control_events(tx, room_id)?;
        if !identity_is_present(tx, room_id, &events, caller)? {
            return sql_bail(
                RoomStoreErrorCode::Forbidden,
                "only entered members can vote in a poll",
            );
        }
        let Some(open) = fold_open_poll(&events) else {
            return sql_bail(RoomStoreErrorCode::PollNotOpen, "poll is not open");
        };
        if open.poll_id != input.poll_id {
            return sql_bail(RoomStoreErrorCode::PollNotOpen, "poll is not open");
        }
        if !open.options.iter().any(|option| option == &input.option) {
            return sql_bail(
                RoomStoreErrorCode::InvalidOption,
                "poll option is not valid",
            );
        }
        if let Some(last_at) = last_poll_vote_at(tx, room_id, caller)? {
            if let Some(retry_after) = rate_limit_retry_after(POLL_VOTE_RATE_LIMIT_MS, last_at, now)
            {
                return Err(sql_room_error(RoomStoreError::rate_limited(
                    "poll vote is rate limited",
                    retry_after,
                )));
            }
        }
        append_event(
            tx,
            room_id,
            RoomEventKind::PollVote,
            RoomEventAuthor::member(caller),
            json!({"pollId": input.poll_id, "option": input.option, "sendId": input.send_id, "requestFingerprint": fingerprint}),
            now,
        )?;
        Ok(())
    }

    pub(super) fn poll_close_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &PollCloseInput,
        now: i64,
    ) -> rusqlite::Result<()> {
        let room = require_room(tx, room_id)?;
        let member = require_member(tx, room_id, caller)?;
        if member.role != RoomMemberRole::Chair {
            return sql_bail(
                RoomStoreErrorCode::Forbidden,
                "only the chair can close polls",
            );
        }
        let events = load_control_events(tx, room_id)?;
        if events.iter().any(|event| {
            event.kind == RoomEventKind::PollClose
                && event.body.get("pollId").and_then(serde_json::Value::as_str)
                    == Some(input.poll_id.as_str())
        }) {
            return Ok(());
        }
        ensure_room_active_for_participation(&room)?;
        let Some(open) = fold_open_poll(&events) else {
            return sql_bail(RoomStoreErrorCode::PollNotOpen, "poll is not open");
        };
        if open.poll_id != input.poll_id {
            return sql_bail(RoomStoreErrorCode::PollNotOpen, "poll is not open");
        }
        let members = load_members(tx, room_id)?;
        append_event(
            tx,
            room_id,
            RoomEventKind::PollClose,
            RoomEventAuthor::member(caller),
            poll_close_body(tx, room_id, &open, &members, &events, "manual")?,
            now,
        )?;
        Ok(())
    }

    pub(super) fn grant_stage_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &GrantStageInput,
        now: i64,
    ) -> rusqlite::Result<()> {
        let room = require_room(tx, room_id)?;
        ensure_kind(&room, RoomKind::Meeting, "grant_stage")?;
        let caller_member = require_member(tx, room_id, caller)?;
        if caller_member.role != RoomMemberRole::Chair {
            return sql_bail(
                RoomStoreErrorCode::Forbidden,
                "only the chair can grant stage",
            );
        }
        let target_member = require_member(tx, room_id, &input.target)?;
        let fingerprint = grant_fingerprint(&target_member);
        let replay = if let Some(send_id) = input.send_id.as_deref().filter(|s| !s.is_empty()) {
            send_id_replay(
                tx,
                room_id,
                caller,
                RoomEventKind::StageGrant,
                send_id,
                &fingerprint,
            )?
        } else {
            SendIdReplay::Absent
        };
        if let Some(ack_seq) = input.ack_seq {
            apply_ack_in_tx(tx, room_id, caller, ack_seq, input.watermark_seq, now)?;
        }
        if matches!(replay, SendIdReplay::Match(_)) {
            return Ok(());
        }
        ensure_room_state(&room, &[RoomState::Active])?;
        let events = load_control_events(tx, room_id)?;
        if let Some(state) = member_presence_state(tx, room_id, &events, &target_member)? {
            return sql_bail(
                RoomStoreErrorCode::TargetNotPresent,
                format!(
                    "stage target {}/{} is not present (member state: {state})",
                    target_member.identity.harness, target_member.identity.session_id
                ),
            );
        }
        let current_generation = fold_lease_generation(&events);
        if input
            .expected_lease_generation
            .is_some_and(|expected| expected != current_generation)
        {
            return sql_bail(
                RoomStoreErrorCode::StaleLease,
                format!("stale lease generation, current is {current_generation}"),
            );
        }
        if fold_stage_holder(&events).is_some() {
            return sql_bail(
                RoomStoreErrorCode::InvalidState,
                "stage already has a holder",
            );
        }
        let generation = current_generation + 1;
        append_event(
            tx,
            room_id,
            RoomEventKind::StageGrant,
            RoomEventAuthor::member(caller),
            json!({"target": target_json(&input.target), "generation": generation, "sendId": input.send_id, "requestFingerprint": fingerprint}),
            now,
        )?;
        Ok(())
    }

    pub(super) fn release_stage_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &ReleaseStageInput,
        now: i64,
    ) -> rusqlite::Result<()> {
        let room = require_room(tx, room_id)?;
        ensure_kind(&room, RoomKind::Meeting, "release_stage")?;
        let caller_member = require_member(tx, room_id, caller)?;
        let events = load_control_events(tx, room_id)?;
        let current_generation = fold_lease_generation(&events);
        if input
            .expected_generation
            .is_some_and(|expected| expected != current_generation)
        {
            return sql_bail(
                RoomStoreErrorCode::StaleLease,
                format!("stale lease generation, current is {current_generation}"),
            );
        }
        let Some(holder) = fold_stage_holder(&events) else {
            return Ok(());
        };
        ensure_room_state(&room, &[RoomState::Active])?;
        if caller_member.role != RoomMemberRole::Chair
            && !stage_holder_matches_member(tx, room_id, &holder.holder, &caller_member)?
        {
            return sql_bail(
                RoomStoreErrorCode::Forbidden,
                "only the chair or holder can release stage",
            );
        }
        append_event(
            tx,
            room_id,
            RoomEventKind::StageRelease,
            RoomEventAuthor::member(caller),
            json!({"reason": input.reason.clone(), "target": target_json(&holder.holder), "generation": holder.generation}),
            now,
        )?;
        Ok(())
    }

    pub(super) fn agenda_advance_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &AgendaAdvanceInput,
        now: i64,
    ) -> rusqlite::Result<()> {
        let fingerprint = request_fingerprint(json!({"item": input.item}));
        let room = require_room(tx, room_id)?;
        ensure_kind(&room, RoomKind::Meeting, "agenda_advance")?;
        let member = require_member(tx, room_id, caller)?;
        if member.role != RoomMemberRole::Chair {
            return sql_bail(
                RoomStoreErrorCode::Forbidden,
                "only the chair can advance agenda",
            );
        }
        if let Some(send_id) = input.send_id.as_deref().filter(|s| !s.is_empty()) {
            if matches!(
                send_id_replay(
                    tx,
                    room_id,
                    caller,
                    RoomEventKind::AgendaAdvance,
                    send_id,
                    &fingerprint,
                )?,
                SendIdReplay::Match(_)
            ) {
                return Ok(());
            }
        }
        ensure_room_state(&room, &[RoomState::Active])?;
        append_event(
            tx,
            room_id,
            RoomEventKind::AgendaAdvance,
            RoomEventAuthor::member(caller),
            json!({"item": input.item.clone(), "sendId": input.send_id, "requestFingerprint": fingerprint}),
            now,
        )?;
        Ok(())
    }
}
