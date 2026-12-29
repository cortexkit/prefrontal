use super::*;
use crate::room_hub::{pending, HubRoomCommand, HubWriteReply};
use crate::CoreStoreError;

pub(super) enum MemberWrite {
    Invite,
    Remove,
}

impl MemberWrite {
    pub(super) fn prepare_caller(
        self,
        conn: &Connection,
        room: &RoomRecord,
        operator: &OperatorRoomCaller,
        now: i64,
    ) -> rusqlite::Result<()> {
        if room.mode == RoomKind::Meeting
            && load_member(conn, &room.room_id, &operator_identity())?.is_none()
        {
            let message = match self {
                Self::Invite => "You can add members only to a meeting you're in.",
                Self::Remove => "You can remove members only from a meeting you're in.",
            };
            return sql_bail(RoomStoreErrorCode::Forbidden, message);
        }
        prepare_operator_member(conn, room, operator, now)
    }
}

pub enum OperatorRoomMutationAction<'a> {
    Create(&'a CreateRoomInput),
    Invite(&'a str, &'a InviteRoomInput),
    Leave(&'a str),
    Adjourn(&'a str, &'a AdjournRoomInput),
}

impl OperatorRoomMutationAction<'_> {
    fn retire_rejected(&self, tx: &Connection) -> rusqlite::Result<()> {
        let (room, command) = match self {
            Self::Invite(room, input) => (
                *room,
                HubRoomCommand::Invite {
                    caller: operator_identity(),
                    input: (*input).clone(),
                    operator: None,
                },
            ),
            Self::Leave(room) => (
                *room,
                HubRoomCommand::Leave {
                    caller: operator_identity(),
                    agent_id: None,
                    operator: None,
                },
            ),
            _ => return Ok(()),
        };
        if let Some(target) = hub_writes::state_target(room, &command) {
            pending::retire_target(
                tx,
                &pending::caller_key(&operator_identity(), None),
                &target,
            )?;
        }
        Ok(())
    }

    fn admit(
        &self,
        store: &AlfonsoCoreStore,
        tx: &Connection,
        operator: &OperatorRoomCaller,
        send_id: Option<&str>,
        now: i64,
    ) -> rusqlite::Result<Option<HubWriteReply>> {
        let caller = operator_identity();
        let (room, command) = match self {
            Self::Create(input) => {
                let reply = store.reserve_hub_create(tx, &caller, input, Some(operator), now)?;
                if let (Some(reply), Some(send_id)) = (&reply, send_id) {
                    pending::save_request(
                        tx,
                        &reply.room_id,
                        &reply.event_id,
                        "operator_room_create",
                        send_id,
                        "",
                    )?;
                }
                return Ok(reply);
            }
            Self::Invite(room, input) => (
                *room,
                HubRoomCommand::Invite {
                    caller,
                    input: (*input).clone(),
                    operator: Some(operator.clone()),
                },
            ),
            Self::Leave(room) => (
                *room,
                HubRoomCommand::Leave {
                    caller,
                    agent_id: None,
                    operator: Some(operator.clone()),
                },
            ),
            Self::Adjourn(room, input) => (
                *room,
                HubRoomCommand::OperatorAdjourn {
                    input: (*input).clone(),
                    operator: operator.clone(),
                },
            ),
        };
        store.reserve_hub_state_request(tx, room, now, command, send_id)
    }

    fn operation(&self) -> &'static str {
        match self {
            Self::Create(_) => "create",
            Self::Invite(..) => "invite",
            Self::Leave(_) => "leave",
            Self::Adjourn(..) => "adjourn",
        }
    }

    fn run(
        &self,
        tx: &Connection,
        operator: &OperatorRoomCaller,
        now: i64,
    ) -> rusqlite::Result<RoomMutationOutcome> {
        let caller = operator_identity();
        let room_id = match self {
            Self::Create(input) => {
                return AlfonsoCoreStore::create_room_in_tx(
                    tx,
                    &caller,
                    input,
                    now,
                    Some(operator),
                );
            }
            Self::Invite(id, _) | Self::Leave(id) | Self::Adjourn(id, _) => *id,
        };
        let room = require_room(tx, room_id)?;
        if room.mode == RoomKind::Board {
            return sql_bail(
                RoomStoreErrorCode::WrongKind,
                "This is a board room. Only channels can be created, joined, left or adjourned here.",
            );
        }
        let before = head_seq(tx, room_id)?;
        if apply_driver_in_tx(tx, room_id, now)? == DriverRunOutcome::CapExceeded {
            return sql_bail(
                RoomStoreErrorCode::DriverCapExceeded,
                "The room has too many pending changes to apply now. Retry in a moment.",
            );
        }
        match self {
            Self::Create(_) => unreachable!(),
            Self::Invite(_, input) => {
                let fingerprint = request_fingerprint(json!({
                    "invitee": target_json(&input.invitee.identity),
                    "displayName": input.invitee.display_name,
                    "role": input.invitee.role.as_str(),
                }));
                AlfonsoCoreStore::invite_in_tx(
                    tx,
                    room_id,
                    &caller,
                    input,
                    Some(operator),
                    now,
                    &fingerprint,
                )?;
            }
            Self::Leave(_) => AlfonsoCoreStore::leave_in_tx(tx, room_id, &caller, None, now, true)?,
            Self::Adjourn(_, input) => {
                if let Some(minutes) = &input.minutes {
                    if serde_json::to_vec(minutes)
                        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?
                        .len()
                        > MINUTES_MAX_BYTES
                    {
                        return sql_bail(
                            RoomStoreErrorCode::PayloadTooLarge,
                            format!("The adjourn minutes are larger than {MINUTES_MAX_BYTES} bytes. Shorten them and retry."),
                        );
                    }
                }
                AlfonsoCoreStore::adjourn_in_tx(tx, room_id, &caller, input, now, true)?;
            }
        }
        if apply_driver_in_tx(tx, room_id, now)? == DriverRunOutcome::CapExceeded {
            return sql_bail(
                RoomStoreErrorCode::DriverCapExceeded,
                "The room has too many pending changes to apply now. Retry in a moment.",
            );
        }
        let mut events = load_events_after_conn(tx, room_id, before)?;
        if let Self::Invite(_, input) = self {
            if let Some(request_id) = input.request_id.as_deref().filter(|id| !id.is_empty()) {
                if !events
                    .iter()
                    .any(|event| event.kind == RoomEventKind::Invite)
                {
                    if let Some(event) = find_send_id_event(tx, room_id, &caller, request_id)? {
                        events.push(event);
                    }
                }
            }
        }
        Ok(RoomMutationOutcome {
            snapshot: snapshot(tx, room_id)?,
            events,
            grant: None,
        })
    }
}

fn local_envelope(operation: &str, events: &[RoomEventRecord]) -> rusqlite::Result<Value> {
    use RoomEventKind::{Adjourn, Enter, Invite, Leave, Rsvp};
    let event = events.iter().find(|event| match operation {
        "create" => matches!(event.kind, Enter | Rsvp),
        "invite" => event.kind == Invite,
        "leave" => event.kind == Leave && event.author.as_member_key() == Some(operator_identity()),
        "adjourn" => event.kind == Adjourn,
        _ => false,
    });
    if let Some(event) = event {
        return Ok(json!({"reply": HubWriteReply::local(event)}));
    }
    // Older binaries saved successful no-ops. There is no event for those
    // replies; match the refusal a fresh call would now receive.
    let (code, message) = match operation {
        "invite" => (RoomStoreErrorCode::AlreadyExists, OPERATOR_ALREADY_INVITED),
        "leave" => (RoomStoreErrorCode::UnknownMember, OPERATOR_ALREADY_LEFT),
        _ => {
            return sql_bail(
                RoomStoreErrorCode::Storage,
                "This room write was saved, but its event can't be found, so its receipt can't be rebuilt. Read the room to see its current state.",
            );
        }
    };
    Ok(json!({"error": {"code": code.as_str(), "message": message}}))
}

fn refusal_envelope(error: RoomStoreError) -> Value {
    let mut envelope = json!({"error":{"code":error.code.as_str(),"message":error.message,"retryAfterMs":error.retry_after_ms}});
    if let Some(detail) = error.detail {
        envelope["error"]["detail"] = detail;
    }
    envelope
}

fn stored_reply(
    conn: &Connection,
    operation: &str,
    send_id: &str,
) -> rusqlite::Result<Option<Value>> {
    let text: Option<String> = conn
        .query_row(
            "SELECT reply_json FROM room_operator_calls WHERE operation = ?1 AND send_id = ?2",
            params![operation, send_id],
            |row| row.get(0),
        )
        .optional()?;
    if text.is_none() && operation == "create" {
        return crate::restored::accepted_before::operator_room_create_reply(conn, send_id);
    }
    text.map(|text| {
        let mut reply: Value = serde_json::from_str(&text).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
        })?;
        if operation == "create" {
            if let Some(room) = reply["reply"]["roomId"].as_str() {
                if let Some((state, _)) =
                    pending::request(conn, room, "operator_room_create", send_id)?
                {
                    reply["reply"] = json!(state);
                }
            }
        }
        if reply["reply"]["ok"] == true {
            let events =
                serde_json::from_value::<Vec<RoomEventRecord>>(reply["reply"]["events"].take())
                    .map_err(|e| {
                        rusqlite::Error::FromSqlConversionFailure(
                            0,
                            rusqlite::types::Type::Text,
                            Box::new(e),
                        )
                    })?;
            return local_envelope(operation, &events);
        }
        Ok(reply)
    })
    .transpose()
}

fn save_reply(
    conn: &Connection,
    operation: &str,
    send_id: Option<&str>,
    reply: &Value,
) -> rusqlite::Result<()> {
    if let Some(send_id) = send_id {
        conn.execute(
            "INSERT INTO room_operator_calls(operation, send_id, reply_json) VALUES (?1, ?2, ?3)",
            params![operation, send_id, reply.to_string()],
        )?;
    }
    Ok(())
}

/// Whether an operator removal with this send token already happened. A token
/// the operator used for another operation, or for removing someone else, is
/// refused rather than answered as a success it was not. The removal's leave
/// event is authored by the removed member, so it is found by its operator
/// token field rather than by author.
pub(super) fn operator_removal_replayed(
    conn: &Connection,
    room_id: &str,
    operator: &RoomIdentity,
    send_id: &str,
    fingerprint: &str,
) -> rusqlite::Result<bool> {
    let conflict = |recorded: &str| {
        sql_bail::<bool>(
            RoomStoreErrorCode::InvalidRequest,
            format!(
                "send_id {send_id} was already used for a different request; recorded request: {recorded}; incoming request: rooms.remove"
            ),
        )
    };
    if let Some(event) = find_send_id_event(conn, room_id, operator, send_id)? {
        return conflict(event.kind.as_str());
    }
    match operator_removal_event(conn, room_id, send_id)? {
        None => Ok(false),
        Some((_, recorded)) if recorded == fingerprint => Ok(true),
        Some(_) => conflict("rooms.remove of another member"),
    }
}

fn operator_removal_event(
    conn: &Connection,
    room_id: &str,
    send_id: &str,
) -> rusqlite::Result<Option<(i64, String)>> {
    conn.query_row(
        "SELECT seq, json_extract(body_json, '$.requestFingerprint') FROM room_events
              WHERE room_id = ?1 AND kind = 'leave' AND json_valid(body_json)
                AND json_extract(body_json, '$.reason') = ?2
                AND json_extract(body_json, '$.operatorSendId') = ?3
              ORDER BY seq ASC LIMIT 1",
        params![room_id, REMOVED_BY_OPERATOR_REASON, send_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()
}

impl AlfonsoCoreStore {
    /// Recover the event a validated retry replayed instead of appending.
    pub fn operator_replayed_room_write(
        &self,
        room: &str,
        kind: RoomEventKind,
        send_id: &str,
    ) -> Result<Option<HubWriteReply>, RoomStoreError> {
        self.with_read(|conn| {
            let seq = if kind == RoomEventKind::Leave {
                operator_removal_event(conn, room, send_id)?.map(|(seq, _)| seq)
            } else {
                find_send_id_event(conn, room, &operator_identity(), send_id)?
                    .filter(|event| {
                        event.kind == kind
                            || (kind == RoomEventKind::Joined && event.kind == RoomEventKind::Enter)
                    })
                    .map(|event| event.seq)
            };
            let Some(seq) = seq else { return Ok(None) };
            let (id, origin): (Option<String>, Option<String>) = conn.query_row(
                "SELECT e.event_id,coalesce(r.hub_origin_box,h.box_id)
                   FROM room_events e JOIN rooms r USING(room_id) CROSS JOIN room_hub_store h
                  WHERE e.room_id=?1 AND e.seq=?2 AND e.hub_state IS NULL",
                params![room, seq],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            Ok(Some(HubWriteReply::committed(
                room,
                app_reads::app_event_id(room, seq, id, origin.as_deref()),
            )))
        })
        .map_err(err)
    }

    pub fn operator_room_reply(
        &self,
        operation: &str,
        send_id: &str,
    ) -> Result<Option<Value>, CoreStoreError> {
        self.with_conn(|conn| stored_reply(conn, operation, send_id))
    }

    /// Validation refusals have no room effects, but still reserve the retry key.
    pub fn remember_operator_room_refusal(
        &self,
        operation: &str,
        send_id: Option<&str>,
        reply: Value,
    ) -> Result<Value, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if let Some(send_id) = send_id {
                if let Some(stored) = stored_reply(&tx, operation, send_id)? {
                    return Ok(stored);
                }
            }
            save_reply(&tx, operation, send_id, &reply)?;
            tx.commit()?;
            Ok(reply)
        })
    }

    /// The exact wire reply and room effects commit together. A retry, including
    /// one from another device, cannot rerun a mutation or its event outbox work.
    pub fn mutate_operator_room(
        &self,
        action: OperatorRoomMutationAction<'_>,
        send_id: Option<&str>,
        operator: &OperatorRoomCaller,
    ) -> Result<Value, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let now = now_ms();
            let is_create = matches!(action, OperatorRoomMutationAction::Create(_));
            if let Some(send_id) = send_id {
                if let Some(stored) = stored_reply(&tx, action.operation(), send_id)? {
                    return Ok(stored);
                }
            }
            match action.admit(self, &tx, operator, send_id, now) {
                Ok(Some(reply)) => {
                    let reply = json!({"reply":reply});
                    if is_create {
                        save_reply(&tx, "create", send_id, &reply)?;
                    }
                    tx.commit()?;
                    return Ok(reply);
                }
                Ok(None) => (),
                Err(error)
                    if sql_room_error_code(&error)
                        .is_some_and(|code| code != RoomStoreErrorCode::Storage) =>
                {
                    tx.commit()?;
                    return Ok(refusal_envelope(err(error)));
                }
                Err(error) => return Err(error),
            }
            tx.execute_batch("SAVEPOINT operator_room_action")?;
            let reply = match action.run(&tx, operator, now) {
                Ok(out) => {
                    action.retire_rejected(&tx)?;
                    local_envelope(action.operation(), &out.events)?
                }
                Err(error) => {
                    tx.execute_batch("ROLLBACK TO operator_room_action")?;
                    let mut error = err(error);
                    if error.code == RoomStoreErrorCode::AlreadyExists {
                        if let OperatorRoomMutationAction::Invite(_, input) = &action {
                            if let Some(id) = &input.invitee.agent_id {
                                let detail = error.detail.get_or_insert_with(|| json!({}));
                                detail["fonso"] = json!({"id": id});
                            }
                        }
                    }
                    refusal_envelope(error)
                }
            };
            tx.execute_batch("RELEASE operator_room_action")?;
            save_reply(&tx, action.operation(), send_id, &reply)?;
            tx.commit()?;
            Ok(reply)
        })
    }
}
