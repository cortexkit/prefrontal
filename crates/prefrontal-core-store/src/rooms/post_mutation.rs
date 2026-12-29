use super::*;
use crate::room_hub::{pending, HubRoomPayload, HubWriteReply, HubWriteState, RoomPostAdmission};
use prefrontal_core::attestation::VerifiedWords;

pub(super) struct PostCommitSnapshot {
    pub(super) snapshot: RoomSnapshot,
    pub(super) departed: BTreeSet<String>,
}

impl AlfonsoCoreStore {
    pub fn post_with_operator_and_attestation(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomPostInput,
        urgent: bool,
        operator: Option<&OperatorRoomCaller>,
        verified: &[VerifiedWords],
    ) -> RoomMutationResult {
        let _timing = slow_room_write::Scope::room(room_id);
        self.post_at_room_fence(
            room_id,
            caller,
            input,
            urgent,
            operator,
            verified,
            false,
            |_, _, _, _, _| Ok(None),
            |outcome| outcome,
        )
        .inspect(|outcome| self.drain_committed_post(room_id, outcome))
    }

    /// Use the same writer fence for local posts and hub admission. A room
    /// seeding from another box reserves an id but cannot publish until its
    /// switched snapshot has applied here.
    pub fn admit_room_post(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomPostInput,
        urgent: bool,
        operator: Option<&OperatorRoomCaller>,
        verified: &[VerifiedWords],
    ) -> Result<RoomPostAdmission, RoomMutationError> {
        let _timing = slow_room_write::Scope::room(room_id);
        let fingerprint = hub_post_fingerprint(input, urgent, verified);
        let send_id = input.send_id.as_deref().filter(|id| !id.is_empty());
        // A kept-local repair changes routing, not the result of an already
        // issued key. Recover that receipt before the local mutation path.
        if let Some(id) = send_id {
            let receipt = self.with_read(|conn| {
                let kept_local: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id=?1 AND hub_mode='local' AND hub_kept_local=1)",
                    [room_id], |row| row.get(0),
                )?;
                if !kept_local { return Ok(None) }
                let key = if operator.is_some() {
                    pending::caller_key(&operator_identity(), None)
                } else {
                    let agent = hub_writes::authoring_agent(conn, room_id, caller)?;
                    pending::caller_key(caller, agent.as_deref())
                };
                matching_request(conn, room_id, &key, id, &fingerprint)
            }).map_err(|error| mark_post_not_recorded(mutation_error(err(error), None)))?;
            if let Some(receipt) = receipt {
                return Ok(RoomPostAdmission::Echoed(receipt));
            }
        }
        self.post_at_room_fence(
            room_id,
            caller,
            input,
            urgent,
            operator,
            verified,
            true,
            |tx, mode, origin, caller, now| {
                let can_post = origin.filter(|_| matches!(mode, "seeding" | "hub" | "creating"));
                if can_post.is_none() && (mode != "gapped" || send_id.is_none()) {
                    if let Some(id) = send_id {
                        // The saved store may predate the change from local to shared.
                        // Leave a local receipt to the local path, but do not append
                        // a new local post for a key already sent to the hub.
                        if let SendIdReplay::Absent = send_id_replay(
                            tx,
                            room_id,
                            caller,
                            RoomEventKind::Post,
                            id,
                            &post_fingerprint(input, urgent, verified),
                        )? {
                            let agent = if operator.is_none() {
                                hub_writes::authoring_agent(tx, room_id, caller)?
                            } else {
                                None
                            };
                            let key = pending::caller_key(caller, agent.as_deref());
                            if let Some(reply) = pending::exchanged_request(tx, room_id, &key, id)?
                            {
                                return Ok(Some(RoomPostAdmission::Echoed(reply)));
                            }
                        }
                    }
                    return Ok(None);
                }
                let author_agent_id = if operator.is_none() {
                    super::hub_writes::authoring_agent(tx, room_id, caller)?
                } else {
                    None
                };
                let caller_key = pending::caller_key(caller, author_agent_id.as_deref());
                if let Some(id) = send_id {
                    // A gapped room still reports a write it rejected, and
                    // one still sending because its fault left the outcome
                    // unknown.
                    if let Some(reply) =
                        matching_request(tx, room_id, &caller_key, id, &fingerprint)?.filter(
                            |reply| can_post.is_some() || reply.state != HubWriteState::Committed,
                        )
                    {
                        return Ok(Some(match reply.state {
                            HubWriteState::Sending => RoomPostAdmission::Pending {
                                event_id: reply.event_id,
                            },
                            _ => RoomPostAdmission::Echoed(reply),
                        }));
                    }
                    if let Some(reply) = pending::exchanged_request(tx, room_id, &caller_key, id)? {
                        return Ok(Some(RoomPostAdmission::Echoed(reply)));
                    }
                }
                let Some(origin) = can_post else {
                    return Ok(None);
                };
                if operator.is_none()
                    && (caller.is_pending_seat()
                        || load_member(tx, room_id, caller)?
                            .is_some_and(|member| member.identity.is_pending_seat()))
                {
                    return sql_bail(
                        RoomStoreErrorCode::UnknownMember,
                        crate::rooms::PENDING_SEAT_MESSAGE,
                    );
                }
                if let Some(id) = send_id {
                    if let Some(reply) =
                        committed_post_retry(tx, room_id, caller, id, input, urgent, verified)?
                    {
                        return Ok(Some(RoomPostAdmission::Echoed(reply)));
                    }
                }
                if let Some(reply) = input.reply_to_seq {
                    if !event_seq_exists(tx, room_id, reply)? {
                        return sql_bail(
                            RoomStoreErrorCode::InvalidRequest,
                            "reply_to_seq names no message in this room",
                        );
                    }
                }
                crate::runner_head::check_probe_room_post(tx, room_id).map_err(sql_room_error)?;
                let author = load_member(tx, room_id, caller)?
                    .map_or_else(|| caller.clone(), |member| member.identity);
                let at = post_rate::shared_post_time(tx, room_id, &author, now)?;
                // Some room seats name a session instead of an agent ID.
                // Keep that identity in the event and save the locally
                // resolved agent ID only for a later notice.
                let notice_sender = match (&author_agent_id, operator) {
                    (Some(agent), _) => Some(agent.clone()),
                    (None, None) => live_agent_id_for_residence(tx, caller)?,
                    (None, Some(_)) => None,
                };
                let payload = HubRoomPayload::Post {
                    author,
                    author_agent_id,
                    input: input.clone(),
                    operator: operator.cloned(),
                    urgent,
                    deliver: None,
                    lane: None,
                    verified: verified.to_vec(),
                    via_flow: None,
                    reply_event_id: hub_apply::target::event_id(tx, room_id, input.reply_to_seq)?,
                    writer_sends_alerts: self.alerts_about_own_posts(tx, room_id)?,
                };
                let event_id =
                    pending::reserve(tx, room_id, origin, at, payload, mode == "seeding")?;
                let target = post_target(room_id, &fingerprint);
                pending::tag_visible(tx, room_id, &event_id, &caller_key, &target)?;
                if let Some(sender) = notice_sender {
                    pending::tag_post_sender(tx, room_id, &event_id, &sender)?;
                }
                if let Some(send_id) = send_id {
                    pending::save_request(
                        tx,
                        room_id,
                        &event_id,
                        &caller_key,
                        send_id,
                        &fingerprint,
                    )?;
                }
                Ok(Some(RoomPostAdmission::Pending { event_id }))
            },
            |outcome| RoomPostAdmission::Committed(Box::new(outcome)),
        )
        .inspect(|outcome| {
            if let RoomPostAdmission::Committed(local) = outcome {
                self.drain_committed_post(room_id, local);
            }
        })
    }

    fn post_at_room_fence<T>(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomPostInput,
        urgent: bool,
        operator: Option<&OperatorRoomCaller>,
        verified: &[VerifiedWords],
        admit_hub: bool,
        on_hub: impl FnOnce(
            &Connection,
            &str,
            Option<&str>,
            &RoomIdentity,
            i64,
        ) -> rusqlite::Result<Option<T>>,
        wrap_local: impl FnOnce(RoomMutationOutcome) -> T,
    ) -> Result<T, RoomMutationError> {
        // Operator routes speak as the human member, not the sending device.
        let operator_author = operator_identity();
        let caller = if operator.is_some() {
            &operator_author
        } else {
            caller
        };
        let not_recorded = |e| mark_post_not_recorded(mutation_error(err(e), None));
        ensure_payload_bytes(&input.text, POST_TEXT_MAX_BYTES, "post text")
            .map_err(not_recorded)?;
        let now = input.now.unwrap_or_else(now_ms);
        let fingerprint = post_fingerprint(input, urgent, verified);
        let prepare_local = !admit_hub
            || self
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT coalesce((SELECT hub_mode='local' FROM rooms WHERE room_id=?1),
                            NOT EXISTS(SELECT 1 FROM room_hub_pending WHERE room_id=?1))",
                        [room_id],
                        |r| r.get(0),
                    )
                    .optional()
                    .map(|local: Option<bool>| local.unwrap_or(true))
                })
                .map_err(|e| mark_post_not_recorded(mutation_error(err(e), None)))?;
        let prepared = prepare_local
            .then(|| self.prepare_post_history(room_id, caller, input))
            .transpose()
            .map_err(|e| mark_post_not_recorded(mutation_error(err(e), None)))?;
        #[cfg(test)]
        post_history_test_hook::run();
        self.run_room_mutation_with_post_history(
            room_id,
            now,
            false,
            prepared,
            |tx, history| {
                let retry = admit_hub
                    && input.send_id.as_ref().is_some_and(|id| !id.is_empty())
                    && tx.query_row(
                        "SELECT hub_kept_local FROM rooms WHERE room_id=?1",
                        [room_id],
                        |row| row.get::<_, bool>(0),
                    )?;
                let before = if retry {
                    Some(head_seq(tx, room_id)?)
                } else {
                    None
                };
                let snapshot = Self::post_in_tx(
                    tx,
                    room_id,
                    caller,
                    input,
                    urgent,
                    operator,
                    verified,
                    now,
                    &fingerprint,
                    history,
                    None,
                )?;
                if let Some(before) = before {
                    if head_seq(tx, room_id)? > before {
                        let agent = if operator.is_some() {
                            None
                        } else {
                            hub_writes::authoring_agent(tx, room_id, caller)?
                        };
                        let key = pending::caller_key(caller, agent.as_deref());
                        let target =
                            post_target(room_id, &hub_post_fingerprint(input, urgent, verified));
                        pending::retire_target(tx, &key, &target)?;
                    }
                }
                Ok(snapshot.map(|commit| commit.snapshot))
            },
            |tx, mode, origin| on_hub(tx, mode, origin, caller, now),
            wrap_local,
        )
        .map_err(mark_post_not_recorded)
    }

    fn drain_committed_post(&self, room_id: &str, outcome: &RoomMutationOutcome) {
        if let Err(error) = self.drain_room_post_fanout_through(
            Some(room_id),
            Some(outcome.snapshot.head_seq),
            usize::MAX,
        ) {
            tracing::error!(room_id, %error, "room post fanout deferred until recovery");
        }
    }

    pub(super) fn post_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomPostInput,
        urgent: bool,
        operator: Option<&OperatorRoomCaller>,
        verified: &[prefrontal_core::attestation::VerifiedWords],
        now: i64,
        fingerprint: &str,
        history: &mut Option<PreparedPostHistory>,
        sealed_author_agent: Option<&str>,
    ) -> rusqlite::Result<Option<PostCommitSnapshot>> {
        let room = require_room(tx, room_id)?;
        if let Some(operator) = operator {
            authorize_operator_participation(tx, &room, OperatorRoomAction::Post)?;
            prepare_operator_member(tx, &room, operator, now)?;
        }
        let member = if hub_apply::is_replaying() {
            // Validate membership as of this hub position. A replica need not
            // have a local registry entry for the author.
            let Some(member) =
                load_member_by_residence(tx, room_id, caller, false)?.filter(|member| {
                    member.agent_id.as_deref() == sealed_author_agent
                        && !member.identity.is_pending_seat()
                })
            else {
                return sql_bail(
                    RoomStoreErrorCode::UnknownMember,
                    "the hub post's author wasn't a member of this room at that point in its history",
                );
            };
            member
        } else {
            require_member(tx, room_id, caller)?
        };
        if !hub_apply::is_replaying() {
            crate::runner_head::check_probe_room_post(tx, room_id).map_err(sql_room_error)?;
        }
        if let Some(send_id) = input
            .send_id
            .as_deref()
            .filter(|send_id| !send_id.is_empty() && !hub_apply::is_replaying())
        {
            if matches!(
                send_id_replay(
                    tx,
                    room_id,
                    caller,
                    RoomEventKind::Post,
                    send_id,
                    &fingerprint,
                )?,
                SendIdReplay::Match(_)
            ) {
                // A replay must not queue notices again. Reuse the reader's
                // history for its reply, including events appended since that read.
                return snapshot_with_post_history(tx, room_id, history).map(|snapshot| {
                    Some(PostCommitSnapshot {
                        snapshot,
                        departed: BTreeSet::new(),
                    })
                });
            }
        }
        if operator.is_none() {
            ensure_room_active_for_post(&room)?;
        }
        // Validation and wake recipients must see membership writes from
        // this transaction. Only unrelated historical post bodies are skipped.
        step(Step::History);
        let events = post_history_in_tx(
            tx,
            room_id,
            history.as_mut().expect("post history prepared"),
        )?;
        step(Step::Snapshot);
        let members = load_members(tx, room_id)?;
        // Post admission, the reply and fanout all use the same presence fold.
        let latest_presence = fold_latest_member_presence(tx, room_id, &events)?;
        let departed = departed_agents(&latest_presence, &members);
        let present: BTreeMap<_, _> = latest_presence
            .into_iter()
            .filter_map(|(key, author)| author.map(|author| (key, author)))
            .collect();
        let mut mutation_snapshot = snapshot_from_records_with_presence(
            room.clone(),
            members,
            &events,
            present.values().cloned().collect(),
        );
        slow_room_write::members(mutation_snapshot.members.len());
        step(Step::Validate);
        if operator.is_none()
            && room.mode == RoomKind::Channel
            && !identity_is_present_in(tx, room_id, &present, caller)?
        {
            return sql_bail(
                RoomStoreErrorCode::Forbidden,
                "channel is active but the caller is not present; enter the channel before posting",
            );
        }
        if let Some(reply_seq) = input.reply_to_seq {
            if reply_seq < 1 || !event_seq_exists(tx, room_id, reply_seq)? {
                return sql_bail(
                    RoomStoreErrorCode::InvalidRequest,
                    format!("reply_to_seq {reply_seq} does not exist in room {room_id}"),
                );
            }
        }
        if room.mode == RoomKind::Channel {
            if !hub_apply::is_replaying() {
                post_rate::check_local(tx, room_id, caller, now)?;
            } else if let Some(retry_after) =
                hub_apply::channel_post_retry_after(tx, room_id, caller, now)?
            {
                return Err(post_rate::limited(retry_after));
            }
        } else if !member.role.can_post_without_stage() {
            let Some(holder) = mutation_snapshot.stage.as_ref() else {
                return sql_bail(RoomStoreErrorCode::Forbidden, "meeting is active but stage-gated; agent members must hold stage to post. Signal REQUEST_STAGE and wait for the chair to grant it");
            };
            if !stage_holder_matches_member(tx, room_id, &holder.holder, &member)? {
                return sql_bail(RoomStoreErrorCode::Forbidden, "meeting is active but stage-gated; agent members must hold stage to post. Signal REQUEST_STAGE and wait for the chair to grant it");
            }
            if input.lease_generation != Some(holder.generation) {
                return sql_bail(
                        RoomStoreErrorCode::StaleLease,
                        format!(
                            "meeting is active but stage-gated: stale lease generation {:?}, current is {}. Read the room and post again with lease_generation {}",
                            input.lease_generation, holder.generation, holder.generation
                        ),
                    );
            }
        }
        step(Step::Address);
        let resolved_mentions = if room.mode == RoomKind::Channel {
            let person_names = if hub_apply::is_replaying() {
                vec![operator_identity().session_id, "User".into()]
            } else {
                room_person_mention_names(tx, room_id)?
            };
            resolve_mentions(
                &input.text,
                &mutation_snapshot.members,
                &present,
                &person_names,
            )
        } else {
            Vec::new()
        };
        let mentions = resolved_mentions
            .iter()
            .map(target_json)
            .collect::<Vec<_>>();
        let mut body = json!({"text": input.text.clone(), "replyToSeq": input.reply_to_seq, "leaseGeneration": input.lease_generation, "sendId": input.send_id, "requestFingerprint": fingerprint, "mentions": mentions, "urgent": urgent});
        if !verified.is_empty() {
            body["verifiedWords"] = json!(verified);
        }
        if let Some(operator) = operator {
            body["operatorDevice"] = json!(operator.device);
        }
        let event = append_event(
            tx,
            room_id,
            RoomEventKind::Post,
            RoomEventAuthor::member(caller),
            body,
            now,
        )?;
        step(Step::OperatorRead);
        if caller == &operator_identity() && !hub_apply::is_replaying() {
            // Local sends still read through the post. A hub echo can land
            // after posts the author has never seen, so only mark_read moves
            // the shared read position.
            tx.execute(
                "INSERT INTO room_operator_read_position(room_id, read_seq, updated_at)
                     VALUES (?1, ?2, ?3) ON CONFLICT(room_id) DO UPDATE SET
                     read_seq = MAX(read_seq, excluded.read_seq), updated_at = excluded.updated_at",
                params![room_id, event.seq, now],
            )?;
        }
        step(Step::Obligations);
        if !hub_apply::is_replaying() {
            crate::wake_delivery::enqueue_room_post_delivery_conn(
                tx,
                &mutation_snapshot,
                &departed,
                &events,
                &event,
            )?;
        }
        step(Step::Reply);
        mutation_snapshot.head_seq = event.seq;
        mutation_snapshot.room.updated_at = now;
        if room.mode == RoomKind::Meeting && member.role == RoomMemberRole::Chair {
            mutation_snapshot.room.adjourn_deadline_anchor_at = Some(now);
        }
        Ok(Some(PostCommitSnapshot {
            snapshot: mutation_snapshot,
            departed,
        }))
    }
}

pub(super) fn post_fingerprint(
    input: &RoomPostInput,
    urgent: bool,
    verified: &[VerifiedWords],
) -> String {
    let mut fingerprint = json!({"text": input.text, "replyToSeq": input.reply_to_seq});
    if urgent {
        fingerprint["urgent"] = json!(true);
    }
    if !verified.is_empty() {
        fingerprint["verifiedWords"] = json!(verified);
    }
    request_fingerprint(fingerprint)
}

// An identical post that commits under a new key counts as a retry, even
// when the sender deliberately wrote the same thing again.
fn post_target(room: &str, fingerprint: &str) -> String {
    request_fingerprint(json!(["post", room, fingerprint]))
}

fn hub_post_fingerprint(input: &RoomPostInput, urgent: bool, verified: &[VerifiedWords]) -> String {
    request_fingerprint(
        json!({"post":post_fingerprint(input, urgent, verified), "leaseGeneration":input.lease_generation}),
    )
}

// The hub request table holds neither local posts nor writes admitted on another computer.
fn committed_post_retry(
    tx: &Connection,
    room: &str,
    caller: &RoomIdentity,
    id: &str,
    input: &RoomPostInput,
    urgent: bool,
    verified: &[VerifiedWords],
) -> rusqlite::Result<Option<HubWriteReply>> {
    let SendIdReplay::Match(event) = send_id_replay(
        tx,
        room,
        caller,
        RoomEventKind::Post,
        id,
        &post_fingerprint(input, urgent, verified),
    )?
    else {
        return Ok(None);
    };
    let (id, origin): (Option<String>, Option<String>) = tx.query_row(
        "SELECT e.event_id,r.hub_origin_box FROM room_events e JOIN rooms r USING (room_id)
         WHERE e.room_id=?1 AND e.seq=?2",
        params![room, event.seq],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let reply = match id {
        Some(id)
            if !origin.as_deref().is_some_and(|origin| {
                crate::room_hub::history_ordinal(room, origin, &id).is_some()
            }) =>
        {
            if event.body["leaseGeneration"].as_i64() != input.lease_generation {
                return conflicting_post_key();
            }
            HubWriteReply::committed(room, id)
        }
        _ => HubWriteReply::local(&event),
    };
    Ok(Some(reply))
}

fn matching_request(
    tx: &Connection,
    room: &str,
    caller_key: &str,
    id: &str,
    fingerprint: &str,
) -> rusqlite::Result<Option<HubWriteReply>> {
    let Some((reply, recorded)) = pending::request(tx, room, caller_key, id)? else {
        return Ok(None);
    };
    if recorded != fingerprint {
        return conflicting_post_key();
    }
    Ok(Some(reply))
}

fn conflicting_post_key<T>() -> rusqlite::Result<T> {
    sql_bail(RoomStoreErrorCode::InvalidRequest, "this send_id was already used for a different post in this room; use a new send_id for a new post")
}
