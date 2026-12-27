use super::*;
pub(super) use crate::room_hub_test_support::attach as attach_hub;
use prefrontal_core::rooms::types::{RoomKind, RoomMemberRole, RoomState};
use prefrontal_core_store::room_hub::{hub_room_subject, HubIntake, HubRoomDelivery, HubRoomOpen};
use std::cell::Cell;

mod probe_mix;
mod readiness;
mod repair_vectors;

pub(super) fn echo(state: &CoreState, route: &RouteContext) -> HubIntake {
    crate::room_hub_test_support::echo(&state.store, &route.route_origin_path.join("store.sqlite"))
}

fn exchange(handler: &CoreHandler, route: &RouteContext, method: &str, params: Value) -> Value {
    let mut admitted = params.clone();
    let outcome = match session_state_admit(handler, Some(route), method, &mut admitted) {
        Err(error) => json!({"error":{"code":error.code,"message":error.message}}),
        Ok(()) => match dispatch_room(
            crate::operations::Op::from_name(method).unwrap(),
            admitted,
            &handler.state().unwrap().store,
            Some(&route.route_origin_path),
            None,
        ) {
            Ok(reply) => json!({"reply": reply.value}),
            Err(error) => match recorded_room_error(
                method,
                room_op_error_outcome(error, room_signal_seq(method, &params)),
            ) {
                HandlerOutcome::Error { code, message } => {
                    json!({"error":{"code":code,"message":message}})
                }
                HandlerOutcome::ErrorWithDetail {
                    code,
                    message,
                    detail,
                } => json!({"error":{"code":code,"message":message,"detail":detail}}),
                _ => unreachable!(),
            },
        },
    };
    let mut sample = json!({"request":{"method":method,"params":params}});
    sample
        .as_object_mut()
        .unwrap()
        .extend(outcome.as_object().unwrap().clone());
    sample
}

fn recorded_room_error(method: &str, outcome: HandlerOutcome) -> HandlerOutcome {
    use crate::management_request::refusal_causes;
    if refusal_causes::is_changing(method) && method.starts_with("rooms.") {
        refusal_causes::add(method, outcome)
    } else {
        outcome
    }
}

fn room_id(reply: &Value) -> String {
    reply["roomId"].as_str().unwrap().into()
}

#[tokio::test]
async fn rooms_operator_create_human_chair_stamps_forged_creator_fields() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    attach_hub(&state.store);
    state
        .store
        .cache_user_profile("", &json!({"token":"fixture", "user":{"name":"Robin"}}))
        .unwrap();
    let phone = operator_phone_route(&route);
    let mut params = json!({"title":"  Fleet  ","join_policy":"open","member_cap":0,
        "harness":"forged","sessionId":"forged","callerDirectory":"/forged",
        "callerOperatorAuthenticated":false,"callerOperatorName":"Impostor",
        "callerOperatorDevice":{"harness":"forged","sessionId":"forged"},
        "createdBy":{"harness":"forged","sessionId":"forged"},
        "chairAgentId":{"forged":true},"chairDisplayName":["Impostor"],"chairLastRoute":false,"roomId":42});
    session_state_admit(&handler, Some(&phone), "rooms.create", &mut params).unwrap();
    assert_eq!(params["callerOperatorAuthenticated"], true);
    assert_ne!(params["callerDirectory"], "/forged");
    assert_eq!(params["callerOperatorDevice"]["sessionId"], phone.session);
    let reply = dispatch_room(
        crate::operations::Op::RoomsCreate,
        params,
        &state.store,
        None,
        None,
    )
    .unwrap()
    .value;
    assert_eq!(reply["state"], "sending");
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    let snapshot = state.store.get_room(&room_id(&reply)).unwrap().unwrap();
    assert_eq!(
        snapshot.room.created_by,
        prefrontal_core_store::operator_identity()
    );
    assert_eq!(snapshot.room.title, "Fleet");
    assert_eq!(
        snapshot.room.join_policy,
        prefrontal_core::rooms::types::JoinPolicy::Open
    );
    assert_ne!(snapshot.room.room_id, "rm_forged");
    assert_eq!(snapshot.members.len(), 1);
    let human = &snapshot.members[0];
    assert_eq!(human.identity, snapshot.room.created_by);
    assert_eq!(human.role, RoomMemberRole::Human);
    assert_eq!(human.agent_id, None);
    assert_eq!(human.display_name.as_deref(), Some("Robin"));
    assert_eq!(human.last_route, None);
    assert_eq!(snapshot.entered_members.len(), 1);
}

#[tokio::test]
async fn rooms_operator_create_retry_keeps_ids_and_reports_echo_state() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    attach_hub(&state.store);
    let phone = operator_phone_route(&route);
    let params = json!({"title":"Fleet","sendId":"create-retry"});
    let first = operator_room_call(&handler, &phone, "rooms.create", params.clone()).unwrap();
    assert_eq!(first["state"], "sending");
    assert!(state.store.get_room(&room_id(&first)).unwrap().is_none());
    let desktop = RouteContext {
        session: "desktop".into(),
        ..phone.clone()
    };
    let second = operator_room_call(&handler, &desktop, "rooms.create", params.clone()).unwrap();
    assert_eq!(second, first);
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    let mut committed = first;
    committed["state"] = json!("committed");
    let changed = operator_room_call(
        &handler,
        &desktop,
        "rooms.create",
        json!({"title":"different","sendId":"create-retry"}),
    )
    .unwrap();
    assert_eq!(changed, committed);
    assert!(state.store.hub_room_outbox_head(0).unwrap().is_none());
    let rooms = operator_room_call(&handler, &phone, "rooms.list_for_user", json!({})).unwrap();
    assert_eq!(rooms["rooms"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn rooms_operator_create_replays_a_stored_legacy_local_receipt() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let phone = operator_phone_route(&route);
    let params = json!({"title":"Fleet","sendId":"legacy"});
    let mut input = prefrontal_core::rooms::CreateRoomInput::meeting("Fleet", vec![]);
    input.mode = RoomKind::Channel;
    let created = state
        .store
        .create_room_with_events(&prefrontal_core_store::operator_identity(), &input)
        .unwrap();
    let enter = created
        .events
        .iter()
        .find(|event| event.kind.as_str() == "enter")
        .unwrap();
    let committed = json!(prefrontal_core_store::room_hub::HubWriteReply::local(enter));
    let legacy = json!({"reply":{"ok":true,"events":created.events}});
    let conn = rusqlite::Connection::open(route.route_origin_path.join("store.sqlite")).unwrap();
    conn.execute(
        "INSERT INTO room_operator_calls(operation,send_id,reply_json) VALUES ('create','legacy',?1)",
        [legacy.to_string()],
    ).unwrap();
    attach_hub(&state.store);
    let reply = operator_room_call(&handler, &phone, "rooms.create", params).unwrap();
    assert_eq!(reply, committed);
    assert!(state.store.hub_room_outbox_head(0).unwrap().is_none());
    for (operation, method, code) in [
        ("invite", "rooms.invite", "already_exists"),
        ("leave", "rooms.leave", "unknown_member"),
    ] {
        conn.execute(
            "INSERT INTO room_operator_calls(operation,send_id,reply_json) VALUES (?1,'old-no-op',?2)",
            [operation, r#"{"reply":{"ok":true,"events":[]}}"#],
        ).unwrap();
        assert_eq!(
            operator_room_call(
                &handler,
                &phone,
                method,
                json!({"roomId":committed["roomId"],"sendId":"old-no-op"}),
            )
            .unwrap_err(),
            code
        );
    }
}

#[tokio::test]
async fn rooms_operator_create_plain_agent_cannot_claim_the_human() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    attach_hub(&state.store);
    let phone = operator_phone_route(&route);
    let created =
        operator_room_call(&handler, &phone, "rooms.create", json!({"title":"Fleet"})).unwrap();
    assert_eq!(created["state"], "sending");
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    assert_eq!(
        state
            .store
            .get_room(&room_id(&created))
            .unwrap()
            .unwrap()
            .members[0]
            .role,
        RoomMemberRole::Human
    );
    for method in ["rooms.create", "rooms.join", "rooms.leave", "rooms.adjourn"] {
        let mut forged = json!({"title":"Forged","harness":"ck-operator","sessionId":"operator","callerOperatorAuthenticated":true,"callerOperatorDevice":{"harness":"ck-app","sessionId":"forged"}});
        assert_eq!(
            session_state_admit(&handler, Some(&route), method, &mut forged)
                .unwrap_err()
                .code,
            "session_scope_mismatch"
        );
        assert!(forged.get("callerOperatorAuthenticated").is_none());
    }
    let error = dispatch_room(crate::operations::Op::RoomsCreate, json!({"title":"Forged","invitees":[],"harness":"ck-operator","sessionId":"operator","callerDirectory":""}), &handler.state().unwrap().store, None, None).unwrap_err();
    assert_eq!(error.code, "unknown_member");
}

#[tokio::test]
async fn rooms_operator_create_only_human_creator_invites_and_retries_are_exact() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    attach_hub(&state.store);
    let phone = operator_phone_route(&route);
    let scout = seed_room_invitee_agent(&state, "Scout", "ses_scout");
    seed_room_invitee_agent(&state, "Other", "ses_other");
    let created = operator_room_call(
        &handler,
        &phone,
        "rooms.create",
        json!({"title":"Fleet","invitees":[{"agent_id":scout}]}),
    )
    .unwrap();
    let id = room_id(&created);
    assert_eq!(created["state"], "sending");
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    let snapshot = state.store.get_room(&id).unwrap().unwrap();
    assert_eq!(snapshot.entered_members.len(), 2);
    assert!(snapshot
        .members
        .iter()
        .all(|m| m.rsvp.as_str() == "accepted"));
    let agent = dispatch_room(crate::operations::Op::RoomsInvite, json!({"roomId":id,"invitee":{"agent":"Other"},"harness":"opencode","sessionId":"ses_scout","callerDirectory":""}), &state.store, None, None).unwrap();
    assert_eq!(agent.value["state"], "sending");
    assert_eq!(echo(&state, &route), HubIntake::Rejected);
    let params = json!({"roomId":id,"invitee":{"agent":"Other"},"sendId":"invite-retry"});
    let first = operator_room_call(&handler, &phone, "rooms.invite", params.clone()).unwrap();
    let head = state.store.get_room(&id).unwrap().unwrap().head_seq;
    let second = operator_room_call(&handler, &phone, "rooms.invite", params.clone()).unwrap();
    assert_eq!(second, first);
    assert_eq!(state.store.get_room(&id).unwrap().unwrap().head_seq, head);
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    operator_room_call(
        &handler,
        &phone,
        "rooms.adjourn",
        json!({"roomId":id,"sendId":"adjourn-after-invite"}),
    )
    .unwrap();
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    let mut committed = first;
    committed["state"] = json!("committed");
    assert_eq!(
        operator_room_call(&handler, &phone, "rooms.invite", params).unwrap(),
        committed
    );
}

#[tokio::test]
async fn rooms_operator_leave_join_open_and_adjourn_any_channel() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    attach_hub(&state.store);
    let phone = operator_phone_route(&route);
    let created = operator_room_call(
        &handler,
        &phone,
        "rooms.create",
        json!({"title":"Fleet","joinPolicy":"open"}),
    )
    .unwrap();
    let id = room_id(&created);
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    let params = json!({"roomId":id,"sendId":"leave-retry"});
    let left = operator_room_call(&handler, &phone, "rooms.leave", params.clone()).unwrap();
    assert_eq!(left["state"], "sending");
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    let snapshot = state.store.get_room(&id).unwrap().unwrap();
    assert_eq!(snapshot.room.state, RoomState::Active);
    assert!(snapshot.entered_members.is_empty());
    operator_room_call(&handler, &phone, "rooms.join", json!({"roomId":id})).unwrap();
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    let head = state.store.get_room(&id).unwrap().unwrap().head_seq;
    let mut committed = left;
    committed["state"] = json!("committed");
    assert_eq!(
        operator_room_call(&handler, &phone, "rooms.leave", params).unwrap(),
        committed
    );
    assert_eq!(state.store.get_room(&id).unwrap().unwrap().head_seq, head);
    let foreign = "rm_foreign_lifecycle";
    seed_operator_room(&state, foreign, RoomKind::Channel);
    let params = json!({"roomId":foreign,"sendId":"adjourn-retry"});
    let first = operator_room_call(&handler, &phone, "rooms.adjourn", params.clone()).unwrap();
    read_operator_receipt(&handler, &phone, &first, "adjourn");
    assert_eq!(
        operator_room_call(&handler, &phone, "rooms.adjourn", params).unwrap(),
        first
    );
    assert_eq!(
        operator_room_call(
            &handler,
            &phone,
            "rooms.adjourn",
            json!({"roomId":foreign,"sendId":"different"})
        )
        .unwrap_err(),
        "terminal"
    );
    let snapshot = state.store.get_room(foreign).unwrap().unwrap();
    assert_eq!(snapshot.room.state, RoomState::Adjourned);
    assert_eq!(
        snapshot.members.len(),
        1,
        "adjourn must not add an operator seat"
    );
    let mut open = prefrontal_core::rooms::types::CreateRoomInput::meeting("Open", vec![]);
    open.mode = RoomKind::Channel;
    open.join_policy = prefrontal_core::rooms::types::JoinPolicy::Open;
    let foreign_open = state
        .store
        .create_room_with_events(&RoomIdentity::new("opencode", "ses_room_host"), &open)
        .unwrap()
        .snapshot
        .room
        .room_id;
    let params = json!({"roomId":foreign_open,"sendId":"join-retry"});
    let joined = operator_room_call(&handler, &phone, "rooms.join", params.clone()).unwrap();
    assert_eq!(
        operator_room_call(&handler, &phone, "rooms.join", params).unwrap(),
        joined
    );
    let read = read_operator_receipt(&handler, &phone, &joined, "joined");
    let human = read["snapshot"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "human")
        .unwrap();
    assert_eq!(human["agentId"], Value::Null);
    assert_eq!(human["displayName"], "User");
}

#[tokio::test]
async fn rooms_operator_no_op_writes_refuse_without_appending_in_either_mode() {
    for shared in [false, true] {
        let (handler, route) = session_state_fixture("opencode", true).await;
        let state = handler.state().unwrap();
        let phone = operator_phone_route(&route);
        attach_hub(&state.store);
        seed_room_invitee_agent(&state, "Scout", "ses_scout");
        let created = operator_room_call(
            &handler,
            &phone,
            "rooms.create",
            json!({"title":"Fleet","invitees":[{"agent":"Scout"}]}),
        )
        .unwrap();
        let id = room_id(&created);
        assert_eq!(echo(&state, &route), HubIntake::Applied);
        if !shared {
            crate::room_hub_test_support::keep_fixture_local(
                &route.route_origin_path.join("store.sqlite"),
                &id,
            );
        }
        let refuse = |method: &str, params: Value, code: &str| {
            let before = state.store.get_room(&id).unwrap().unwrap();
            if shared {
                let sent = operator_room_call(&handler, &phone, method, params.clone()).unwrap();
                assert_eq!(sent["state"], "sending");
                assert_eq!(echo(&state, &route), HubIntake::Rejected);
                let rejected = operator_room_call(&handler, &phone, method, params).unwrap();
                assert_eq!(
                    rejected,
                    json!({"roomId":id,"eventId":sent["eventId"],"state":"rejected","reason":code})
                );
            } else {
                assert_eq!(
                    operator_room_call(&handler, &phone, method, params).unwrap_err(),
                    code
                );
            }
            let after = state.store.get_room(&id).unwrap().unwrap();
            assert_eq!(before.head_seq, after.head_seq);
            assert_eq!(before.members, after.members);
        };
        refuse(
            "rooms.invite",
            json!({"roomId":id,"invitee":{"agent":"Scout"},"sendId":"already-invited"}),
            "already_exists",
        );
        refuse(
            "rooms.join",
            json!({"roomId":id,"sendId":"already-present"}),
            "already_exists",
        );
        let params = json!({"roomId":id,"sendId":"leave"});
        let mut left = operator_room_call(&handler, &phone, "rooms.leave", params.clone()).unwrap();
        if shared {
            assert_eq!(echo(&state, &route), HubIntake::Applied);
            left["state"] = json!("committed");
        }
        assert_eq!(
            operator_room_call(&handler, &phone, "rooms.leave", params).unwrap(),
            left
        );
        refuse(
            "rooms.leave",
            json!({"roomId":id,"sendId":"already-left"}),
            "unknown_member",
        );
    }
}

#[tokio::test]
async fn rooms_operator_create_typed_title_registry_and_retired_parameter_refusals() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let phone = operator_phone_route(&route);
    let state = handler.state().unwrap();
    attach_hub(&state.store);
    seed_room_invitee_agent(&state, "Scout", "ses_scout");
    for (params, code) in [
        (json!({"title":" \n "}), "title_empty"),
        (json!({"title":"界".repeat(121)}), "title_too_long"),
        (
            json!({"title":"Fleet","invitees":[{"agent_id":"worker_unknown"}]}),
            "agent_unknown",
        ),
        (
            json!({"title":"Fleet","invitees":[{"external":{"session_id":"worker"}}]}),
            "operator_cannot_invite_external",
        ),
        (
            json!({"title":"Fleet","invitees":[{"agent":"Scout","role":"human"}]}),
            "operator_cannot_invite_human",
        ),
        (
            json!({"title":"Fleet","memberCap":1,"invitees":[{"agent":"Scout"}]}),
            "invalid_request",
        ),
    ] {
        assert_eq!(
            operator_room_call(&handler, &phone, "rooms.create", params).unwrap_err(),
            code
        );
    }
    let first = operator_room_call(
        &handler,
        &phone,
        "rooms.create",
        json!({"title":"界".repeat(120)}),
    )
    .unwrap();
    let second = operator_room_call(
        &handler,
        &phone,
        "rooms.create",
        json!({"title":"界".repeat(120)}),
    )
    .unwrap();
    assert_ne!(
        room_id(&first),
        room_id(&second),
        "duplicate titles remain allowed"
    );
    let params = json!({"title":"Fleet","invitees":[{"agent":"Future"}],"sendId":"refusal-retry"});
    let refused = exchange(&handler, &phone, "rooms.create", params.clone());
    seed_room_invitee_agent(&state, "Future", "ses_future");
    assert_eq!(exchange(&handler, &phone, "rooms.create", params), refused);
}

#[tokio::test]
async fn rooms_operator_refusal_messages_are_preserved_in_retry_records() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let phone = operator_phone_route(&route);
    let state = handler.state().unwrap();
    seed_room_invitee_agent(&state, "Scout", "ses_scout");
    for (params, code, message) in [
        (json!({"title":"  ","sendId":"empty-title"}), "title_empty", "A room title can't be empty."),
        (json!({"title":"界".repeat(121),"sendId":"long-title"}), "title_too_long", "A room title can have at most 120 characters."),
        (json!({"title":"Fleet","invitees":[{"external":{"session_id":"worker"}}],"sendId":"external"}), "operator_cannot_invite_external", "Only registered agents can be added to a room from the app. Name the agent, not a session."),
        (json!({"title":"Fleet","invitees":[{"agent_id":"worker_unknown"}],"sendId":"worker"}), "agent_unknown", "Only registry agents can be invited, by agent name or agent id."),
    ] {
        let first = exchange(&handler, &phone, "rooms.create", params.clone());
        assert_eq!(first["error"]["code"], code);
        assert_eq!(first["error"]["message"], message);
        assert_eq!(exchange(&handler, &phone, "rooms.create", params), first);
    }
    let first = exchange(
        &handler,
        &phone,
        "rooms.leave",
        json!({"roomId":"rm_missing","sendId":"leave-missing"}),
    );
    assert_eq!(first["error"]["code"], "not_found");
    assert_eq!(first["error"]["message"], "room rm_missing not found");
    seed_operator_room(&state, "rm_missing", RoomKind::Channel);
    let repeat = exchange(
        &handler,
        &phone,
        "rooms.leave",
        json!({"roomId":"rm_missing","sendId":"leave-missing"}),
    );
    assert_eq!(repeat, first);
    let minutes = json!({"summary":"x".repeat(prefrontal_core::rooms::types::MINUTES_MAX_BYTES)});
    let oversized = exchange(
        &handler,
        &phone,
        "rooms.adjourn",
        json!({"roomId":"rm_missing","minutes":minutes,"sendId":"oversized-minutes"}),
    );
    assert_eq!(oversized["error"]["code"], "payload_too_large");
    assert_eq!(
        oversized["error"]["message"],
        format!(
            "The adjourn minutes are larger than {} bytes. Shorten them and retry.",
            prefrontal_core::rooms::types::MINUTES_MAX_BYTES
        )
    );
}

#[tokio::test]
async fn rooms_operator_lifecycle_vectors_match_real_replies() {
    use sha2::{Digest, Sha256};
    let (handler, route) = session_state_fixture("opencode", true).await;
    let clock = prefrontal_core_store::InjectedClock::set(1_800_000_002_000);
    let phone = RouteContext {
        session: "ckios-vector-device".into(),
        ..operator_phone_route(&route)
    };
    let state = handler.state().unwrap();
    attach_hub(&state.store);
    state
        .store
        .cache_user_profile("", &json!({"token":"fixture", "user":{"name":"Robin"}}))
        .unwrap();
    let scout = seed_room_invitee_agent(&state, "Scout", "ses_vector_scout");
    seed_operator_room(&state, "rm_foreign_lifecycle", RoomKind::Channel);
    let mut samples = Vec::new();
    let create_params = json!({"title":"  Fleet  ","join_policy":"invite_only","member_cap":4,"sendId":"create-phone-1"});
    let empty = exchange(&handler, &phone, "rooms.create", create_params.clone());
    let empty_id = room_id(&empty["reply"]);
    samples.push(("create.json", empty));
    let sending = exchange(&handler, &phone, "rooms.list_for_user", json!({}));
    assert_eq!(sending["reply"]["pending"][0]["state"], "sending");
    assert_eq!(sending["reply"]["pending"][0]["roomId"], empty_id);
    assert_eq!(sending["reply"]["pending"][0]["sendId"], "create-phone-1");
    samples.push(("list-create-sending.json", sending));
    samples.push((
        "create-retry.json",
        exchange(&handler, &phone, "rooms.create", create_params.clone()),
    ));
    let mark_read = exchange(
        &handler,
        &phone,
        "rooms.mark_read",
        json!({"roomId":empty_id,"throughSeq":1}),
    );
    assert_eq!(mark_read["error"]["code"], "room_create_pending");
    samples.push(("room-create-pending.json", mark_read));
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    samples.push((
        "create-committed.json",
        exchange(&handler, &phone, "rooms.create", create_params),
    ));
    // Distinct creation times keep the served list order independent of minted ids.
    clock.set_now(1_800_000_003_000);
    let with_invitees = exchange(
        &handler,
        &phone,
        "rooms.create",
        json!({"title":"Fleet with agents","invitees":[{"agent":"Scout"}],"sendId":"create-phone-2"}),
    );
    let invited_id = room_id(&with_invitees["reply"]);
    samples.push(("create-invitees.json", with_invitees));
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    samples.push((
        "read.json",
        exchange(
            &handler,
            &phone,
            "rooms.read_for_user",
            json!({"roomId":invited_id,"sinceSeq":0}),
        ),
    ));
    samples.push((
        "list.json",
        exchange(&handler, &phone, "rooms.list_for_user", json!({})),
    ));
    samples.push(("forged-creator.json", exchange(&handler, &phone, "rooms.create", json!({"title":"Forged fields ignored","sendId":"create-phone-3","roomId":"rm_forged","harness":"forged","sessionId":"forged","callerDirectory":"/forged","createdBy":{"harness":"forged","sessionId":"forged"},"chairAgentId":"forged","chairDisplayName":"Impostor","callerOperatorAuthenticated":false,"callerOperatorDevice":{"harness":"forged","sessionId":"forged"}}))));
    let forged_id = room_id(&samples.last().unwrap().1["reply"]);
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    clock.set_now(1_800_000_003_100);
    samples.push((
        "invite.json",
        exchange(
            &handler,
            &phone,
            "rooms.invite",
            json!({"roomId":empty_id,"invitee":{"agent_id":scout},"sendId":"invite-phone-1"}),
        ),
    ));
    samples.push((
        "invite-retry.json",
        exchange(
            &handler,
            &phone,
            "rooms.invite",
            json!({"roomId":empty_id,"invitee":{"agent_id":scout},"sendId":"invite-phone-1"}),
        ),
    ));
    clock.set_now(1_800_000_003_200);
    samples.push((
        "leave.json",
        exchange(
            &handler,
            &phone,
            "rooms.leave",
            json!({"roomId":invited_id,"sendId":"leave-phone-1"}),
        ),
    ));
    samples.push((
        "leave-retry.json",
        exchange(
            &handler,
            &phone,
            "rooms.leave",
            json!({"roomId":invited_id,"sendId":"leave-phone-1"}),
        ),
    ));
    clock.set_now(1_800_000_003_300);
    samples.push((
        "adjourn.json",
        exchange(
            &handler,
            &phone,
            "rooms.adjourn",
            json!({"roomId":"rm_foreign_lifecycle","sendId":"adjourn-phone-1"}),
        ),
    ));
    samples.push((
        "adjourn-retry.json",
        exchange(
            &handler,
            &phone,
            "rooms.adjourn",
            json!({"roomId":"rm_foreign_lifecycle","sendId":"adjourn-phone-1"}),
        ),
    ));
    for (file, params) in [
        (
            "external-invitee.json",
            json!({"title":"Refused","invitees":[{"external":{"session_id":"worker"}}],"sendId":"create-external"}),
        ),
        (
            "unknown-worker.json",
            json!({"title":"Refused","invitees":[{"agent_id":"worker_unknown"}],"sendId":"create-worker"}),
        ),
        (
            "title-empty.json",
            json!({"title":"  ","sendId":"create-empty"}),
        ),
        (
            "title-too-long.json",
            json!({"title":"界".repeat(121),"sendId":"create-long"}),
        ),
        (
            "member-cap-camel-refused.json",
            json!({"title":"Full","memberCap":1,"invitees":[{"agent":"Scout"}],"sendId":"create-full"}),
        ),
    ] {
        let sample = exchange(&handler, &phone, "rooms.create", params);
        assert!(sample.get("error").is_some(), "{file}: {sample}");
        samples.push((file, sample));
    }
    samples.push((
        "adjourned-refusal.json",
        exchange(
            &handler,
            &phone,
            "rooms.adjourn",
            json!({"roomId":"rm_foreign_lifecycle","sendId":"adjourn-phone-2"}),
        ),
    ));
    let rejection_at = 1_800_000_004_000;
    let db_path = route.route_origin_path.join("store.sqlite");
    let apply =
        || crate::room_hub_test_support::echo_at_with(&state.store, &db_path, rejection_at, |_| {});
    while state
        .store
        .hub_room_outbox_head(rejection_at)
        .unwrap()
        .is_some()
    {
        apply();
    }
    clock.set_now(rejection_at);
    let create = |key| json!({"title":"Room with rejected create","sendId":key});
    let refused = exchange(&handler, &phone, "rooms.create", create("create-refused"));
    let refused_id = room_id(&refused["reply"]);
    assert_eq!(
        crate::room_hub_test_support::echo_at_with(
            &state.store,
            &db_path,
            rejection_at,
            crate::room_hub_test_support::duplicate_create_chair
        ),
        HubIntake::Rejected
    );
    let retry = exchange(&handler, &phone, "rooms.create", create("create-refused"));
    assert_eq!(retry["reply"]["state"], "rejected");
    assert_eq!(retry["reply"]["reason"], "already_exists");
    assert_eq!(retry["reply"]["eventId"], refused["reply"]["eventId"]);
    samples.push(("create-rejected-retry.json", retry));
    let list = || exchange(&handler, &phone, "rooms.list_for_user", json!({}));
    let rejected = list();
    assert_eq!(rejected["reply"]["pending"][0]["roomId"], refused_id);
    assert_eq!(rejected["reply"]["pending"][0]["reason"], "already_exists");
    assert_eq!(rejected["reply"]["pending"][0]["sendId"], "create-refused");
    assert_eq!(rejected, list());
    samples.push(("list-create-rejected.json", rejected));
    assert_eq!(
        exchange(&handler, &phone, "rooms.create", create("create-fresh"))["reply"]["state"],
        "sending"
    );
    assert_eq!(list()["reply"]["pending"].as_array().unwrap().len(), 2);
    assert_eq!(apply(), HubIntake::Applied);
    assert!(list()["reply"].get("pending").is_none());

    let db = rusqlite::Connection::open(&db_path).unwrap();
    let state_before: String = db
        .query_row(
            "SELECT state FROM rooms WHERE room_id=?1",
            [&forged_id],
            |row| row.get(0),
        )
        .unwrap();
    db.execute(
        "UPDATE rooms SET state='adjourned' WHERE room_id=?1",
        [&forged_id],
    )
    .unwrap();
    let pending = |method, params: Value| exchange(&handler, &phone, method, params);
    let invite = |key| json!({"roomId":forged_id,"invitee":{"agent_id":scout},"sendId":key});
    let leave = json!({"roomId":forged_id,"sendId":"leave-refused"});
    let read_pending = || {
        pending(
            "rooms.read_for_user",
            json!({"roomId":forged_id,"sinceSeq":1000}),
        )
    };
    for (method, params) in [
        ("rooms.invite", invite("invite-refused")),
        ("rooms.leave", leave),
    ] {
        let sent = pending(method, params.clone());
        assert_eq!(sent["reply"]["state"], "sending");
        let event_id = sent["reply"]["eventId"].as_str().unwrap();
        assert!(read_pending()["reply"]["pending"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["eventId"] == event_id && row["state"] == "sending"));
        assert_eq!(apply(), HubIntake::Rejected);
        let retry = pending(method, params);
        assert_eq!(retry["reply"]["state"], "rejected");
        assert_eq!(retry["reply"]["reason"], "terminal");
        assert_eq!(retry["reply"]["eventId"], event_id);
        let file = if method == "rooms.invite" {
            "invite-rejected-retry.json"
        } else {
            "leave-rejected-retry.json"
        };
        samples.push((file, retry));
    }
    let lifecycle = read_pending();
    let entries = lifecycle["reply"]["pending"].as_array().unwrap();
    assert_eq!(entries[0]["kind"], "invite");
    assert_eq!(entries[0]["reason"], "terminal");
    assert_eq!(entries[0]["sendId"], "invite-refused");
    assert_eq!(
        entries[0]["invitee"],
        json!({"agentId":scout,"displayName":"Scout"})
    );
    assert_eq!(entries[1]["kind"], "leave");
    assert_eq!(entries[1]["sendId"], "leave-refused");
    assert!(entries[1].get("invitee").is_none());
    assert_eq!(
        lifecycle["reply"]["pending"],
        read_pending()["reply"]["pending"]
    );
    samples.push(("read-lifecycle-rejected.json", lifecycle));
    db.execute(
        "UPDATE rooms SET state=?2 WHERE room_id=?1",
        (&forged_id, state_before),
    )
    .unwrap();
    assert_eq!(
        pending("rooms.invite", invite("invite-fresh"))["reply"]["state"],
        "sending"
    );
    assert_eq!(apply(), HubIntake::Applied);
    assert_eq!(
        read_pending()["reply"]["pending"].as_array().unwrap().len(),
        1
    );
    assert_eq!(read_pending()["reply"]["pending"][0]["kind"], "leave");
    clock.set_now(rejection_at + 86_400_000 - 1);
    assert_eq!(read_pending()["reply"]["pending"][0]["kind"], "leave");
    let expired_at = rejection_at + 86_400_000;
    clock.set_now(expired_at);
    assert!(read_pending()["reply"].get("pending").is_none());
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM room_hub_pending WHERE rejected=1",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        1,
        "expiry does not delete on read"
    );
    let dismiss = |key| {
        pending(
            "rooms.dismiss_rejected",
            json!({"roomId":forged_id,"sendId":key}),
        )
    };
    assert_eq!(
        dismiss("leave-refused")["reply"],
        json!({"dismissed":false})
    );
    db.execute(
        "UPDATE rooms SET state='adjourned' WHERE room_id=?1",
        [&forged_id],
    )
    .unwrap();
    for (method, params) in [
        ("rooms.invite", invite("dismiss-invite")),
        (
            "rooms.leave",
            json!({"roomId":forged_id,"sendId":"dismiss-leave"}),
        ),
    ] {
        assert_eq!(pending(method, params)["reply"]["state"], "sending");
        assert_eq!(
            crate::room_hub_test_support::echo_at_with(&state.store, &db_path, expired_at, |_| {}),
            HubIntake::Rejected
        );
    }
    assert_eq!(
        read_pending()["reply"]["pending"].as_array().unwrap().len(),
        2
    );
    assert_eq!(
        dismiss("dismiss-invite")["reply"],
        json!({"dismissed":true})
    );
    assert_eq!(
        read_pending()["reply"]["pending"][0]["sendId"],
        "dismiss-leave"
    );
    assert_eq!(dismiss("dismiss-leave")["reply"], json!({"dismissed":true}));
    assert!(read_pending()["reply"].get("pending").is_none());
    let keyless = pending("rooms.create", json!({"title":"Create without a send id"}));
    assert_eq!(keyless["reply"]["state"], "sending");
    let listed = list();
    let entry = &listed["reply"]["pending"][0];
    assert_eq!(entry["eventId"], keyless["reply"]["eventId"]);
    assert!(entry.get("sendId").is_none());
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    let delivery_at = Cell::new(1_800_000_005_000);
    let apply = || {
        crate::room_hub_test_support::echo_at_with(
            &state.store,
            &db_path,
            delivery_at.get(),
            |_| {},
        )
    };
    let commit = |method, params: Value| {
        let sending = exchange(&handler, &phone, method, params.clone());
        assert_eq!(sending["reply"]["state"], "sending", "{sending}");
        assert_eq!(apply(), HubIntake::Applied);
        let committed = exchange(&handler, &phone, method, params);
        assert_eq!(committed["reply"]["state"], "committed", "{committed}");
        assert_eq!(committed["reply"]["eventId"], sending["reply"]["eventId"]);
        committed
    };
    let reject = |method, params: Value, reason| {
        let sending = exchange(&handler, &phone, method, params.clone());
        assert_eq!(sending["reply"]["state"], "sending", "{sending}");
        assert_eq!(apply(), HubIntake::Rejected);
        let rejected = exchange(&handler, &phone, method, params);
        assert_eq!(rejected["reply"]["state"], "rejected", "{rejected}");
        assert_eq!(rejected["reply"]["reason"], reason, "{rejected}");
        assert_eq!(rejected["reply"]["eventId"], sending["reply"]["eventId"]);
        rejected
    };
    clock.set_now(delivery_at.get());
    let created = commit(
        "rooms.create",
        json!({"title":"Shared channel","sendId":"committed-create"}),
    );
    let shared_id = room_id(&created["reply"]);
    read_operator_receipt(&handler, &phone, &created["reply"], "enter");
    samples.push(("committed-create.json", created));
    for (file, method, params, kind) in [
        (
            "committed-post.json",
            "rooms.post",
            json!({"roomId":shared_id,"text":"From the phone","sendId":"committed-post"}),
            "post",
        ),
        (
            "committed-invite.json",
            "rooms.invite",
            json!({"roomId":shared_id,"invitee":{"agent":"Scout"},"sendId":"committed-invite"}),
            "invite",
        ),
        (
            "committed-leave.json",
            "rooms.leave",
            json!({"roomId":shared_id,"sendId":"committed-leave"}),
            "leave",
        ),
    ] {
        let sample = commit(method, params.clone());
        read_operator_receipt(&handler, &phone, &sample["reply"], kind);
        assert_eq!(exchange(&handler, &phone, method, params), sample);
        samples.push((file, sample));
    }
    // A fresh leave after already leaving is refused without appending an event.
    let head = state.store.get_room(&shared_id).unwrap().unwrap().head_seq;
    let leave_again = reject(
        "rooms.leave",
        json!({"roomId":shared_id,"sendId":"committed-leave-after-leaving"}),
        "unknown_member",
    );
    assert_eq!(
        state.store.get_room(&shared_id).unwrap().unwrap().head_seq,
        head,
        "a leave after leaving must not append an event"
    );
    samples.push(("committed-leave-after-leaving.json", leave_again));
    assert_eq!(
        exchange(
            &handler,
            &phone,
            "rooms.dismiss_rejected",
            json!({"roomId":shared_id,"sendId":"committed-leave-after-leaving"}),
        )["reply"],
        json!({"dismissed":true})
    );
    // Rejoining after leaving seats the operator again. The operator is still
    // a member, so joining back appends an enter event rather than a joined one.
    let join = commit(
        "rooms.join",
        json!({"roomId":shared_id,"sendId":"committed-join"}),
    );
    read_operator_receipt(&handler, &phone, &join["reply"], "enter");
    assert_eq!(
        exchange(
            &handler,
            &phone,
            "rooms.join",
            json!({"roomId":shared_id,"sendId":"committed-join"}),
        ),
        join
    );
    samples.push(("committed-join.json", join));
    // A fresh join while already present is refused without appending an event.
    let head = state.store.get_room(&shared_id).unwrap().unwrap().head_seq;
    let already_present = reject(
        "rooms.join",
        json!({"roomId":shared_id,"sendId":"committed-join-again"}),
        "already_exists",
    );
    assert_eq!(
        state.store.get_room(&shared_id).unwrap().unwrap().head_seq,
        head,
        "an already-present join must not append an event"
    );
    samples.push(("committed-join-already-present.json", already_present));
    // An untargeted Agree still appends a signal and returns a committed receipt.
    let agree = commit(
        "rooms.signal",
        json!({"roomId":shared_id,"kind":"ACK_AGREE","sendId":"committed-signal-agree"}),
    );
    let read = read_operator_receipt(&handler, &phone, &agree["reply"], "signal");
    let signal = read["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["eventId"] == agree["reply"]["eventId"])
        .expect("signal receipt event not found");
    assert_eq!(signal["body"]["kind"], "ACK_AGREE");
    assert!(signal.get("targetSeq").is_none());
    assert!(signal["body"].get("targetSeq").is_none());
    assert_eq!(
        exchange(
            &handler,
            &phone,
            "rooms.signal",
            json!({"roomId":shared_id,"kind":"ACK_AGREE","sendId":"committed-signal-agree"}),
        ),
        agree
    );
    samples.push(("committed-signal-agree.json", agree));

    let post_seq = read["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["kind"] == "post")
        .unwrap()["seq"]
        .as_i64()
        .unwrap();
    delivery_at.set(1_800_000_008_000);
    clock.set_now(delivery_at.get());
    let next_post = commit(
        "rooms.post",
        json!({"roomId":shared_id,"text":"A newer post","sendId":"committed-newer-post"}),
    );
    assert_eq!(next_post["reply"]["state"], "committed", "{next_post}");
    let read = read_operator_receipt(&handler, &phone, &next_post["reply"], "post");
    let newer_seq = read["snapshot"]["headSeq"].as_i64().unwrap();
    assert!(newer_seq > post_seq);
    let agree_params = |seq| json!({"roomId":shared_id,"kind":"ACK_AGREE","seq":seq,"sendId":"committed-agree-on-post"});
    let agree_on = |seq| exchange(&handler, &phone, "rooms.signal", agree_params(seq));
    let targeted_agree = commit("rooms.signal", agree_params(post_seq));
    assert_eq!(targeted_agree["reply"]["state"], "committed");
    assert_eq!(agree_on(post_seq), targeted_agree);
    assert_eq!(agree_on(newer_seq)["error"]["code"], "invalid_request");
    samples.push((
        "committed-signal-agree-on-post.json",
        targeted_agree.clone(),
    ));
    let mut read = exchange(
        &handler,
        &phone,
        "rooms.read_for_user",
        json!({"roomId":shared_id,"sinceSeq":newer_seq}),
    );
    let signal = &read["reply"]["events"][0];
    assert_eq!(signal["eventId"], targeted_agree["reply"]["eventId"]);
    assert_eq!(signal["kind"], "signal");
    assert_eq!(signal["body"]["targetSeq"], post_seq);
    assert_eq!(signal["targetSeq"], post_seq);
    let signal_seq = signal["seq"].as_i64().unwrap();
    assert_eq!(signal_seq, newer_seq + 1);
    let reaction = &read["reply"]["snapshot"]["board"][0]["cell"]["reaction"];
    assert_eq!(reaction["seq"], signal_seq);
    assert_eq!(reaction["targetSeq"], post_seq);
    // Keep the sample stable even though the signal carries its wall-clock admission time.
    let admitted_at = signal["createdAt"].as_i64().unwrap();
    for path in [
        "/reply/events/0/createdAt",
        "/reply/snapshot/members/0/updatedAt",
        "/reply/snapshot/room/updatedAt",
    ] {
        let value = read.pointer_mut(path).unwrap();
        assert_eq!(*value, admitted_at);
        *value = json!(delivery_at.get());
    }
    samples.push(("committed-signal-agree-timeline.json", read));

    for (seq, send_id) in [
        (signal_seq, "committed-agree-bad-target"),
        (0, "committed-agree-missing"),
    ] {
        let invalid = exchange(
            &handler,
            &phone,
            "rooms.signal",
            json!({"roomId":shared_id,"kind":"ACK_AGREE","seq":seq,"sendId":send_id}),
        );
        assert_eq!(invalid["error"]["code"], "signal_target_not_post");
        assert_eq!(invalid["error"]["detail"], json!({"seq":seq}));
        assert_eq!(
            state.store.get_room(&shared_id).unwrap().unwrap().head_seq,
            signal_seq
        );
        if seq == signal_seq {
            samples.push(("committed-signal-agree-bad-target.json", invalid));
        }
    }
    drop(clock);
    use crate::phone_watch::shared_room_app_reads::{
        pending_create_watch_samples, room_dismiss_rejected_samples,
    };
    let (watch_samples, watch_replacements) = pending_create_watch_samples().await;
    samples.extend(watch_samples);
    samples.extend(room_dismiss_rejected_samples(false).await);
    samples.extend(probe_mix::samples().await);
    samples.extend(readiness::hub_not_ready_samples().await);
    let root = rooms_operator_vector_root().join("lifecycle");
    let update = std::env::var_os("UPDATE_ROOMS_OPERATOR_VECTORS").is_some();
    let mut event_ids = std::collections::BTreeMap::new();
    for (_, sample) in &samples {
        if let Some(id) = sample["reply"]["eventId"].as_str() {
            let index = event_ids.len() + 1;
            event_ids
                .entry(id.to_owned())
                .or_insert_with(|| format!("<hub-event-{index}>"));
        }
    }
    let mut sums = String::new();
    for (file, sample) in samples {
        assert!(
            sample.get("reply").is_some()
                || sample.get("error").is_some()
                || sample.get("notice").is_some()
        );
        let mut text = serde_json::to_string_pretty(&sample)
            .unwrap()
            .replace(&shared_id, "<shared-room-id>")
            .replace(&empty_id, "<empty-room-id>")
            .replace(&invited_id, "<invited-room-id>")
            .replace(&forged_id, "<forged-room-id>")
            .replace(&refused_id, "<refused-room-id>")
            .replace(&scout, "<scout-agent-id>");
        for (id, label) in &event_ids {
            text = text.replace(id, label);
        }
        for (id, label) in &watch_replacements {
            text = text.replace(id, label);
        }
        assert!(
            !text.contains("TODO(user)"),
            "unfinished refusal text: {file}"
        );
        let bytes = format!("{text}\n");
        if update {
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join(file), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(root.join(file)).unwrap(),
            bytes.as_bytes(),
            "served reply drifted: {file}"
        );
        sums.push_str(&format!("{:x}  {file}\n", Sha256::digest(bytes.as_bytes())));
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}

#[tokio::test]
async fn room_signal_target_survives_hub_echo() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let start = prefrontal_base::bus::time::now_ms();
    let clock = prefrontal_core_store::InjectedClock::set(start);
    let phone = operator_phone_route(&route);
    let state = handler.state().unwrap();
    attach_hub(&state.store);
    let call = |method, params| exchange(&handler, &phone, method, params);
    let create = |title| {
        let opened = call("rooms.create", json!({"title":title,"sendId":title}));
        assert_eq!(opened["reply"]["state"], "sending");
        assert_eq!(echo(&state, &route), HubIntake::Applied);
        room_id(&opened["reply"])
    };
    let room = create("Test targeted signals");
    let other_room = create("Room without posts");
    let post = |text| {
        let sent = call(
            "rooms.post",
            json!({"roomId":room,"text":text,"sendId":text}),
        );
        assert_eq!(sent["reply"]["state"], "sending");
        assert_eq!(echo(&state, &route), HubIntake::Applied);
        state.store.get_room(&room).unwrap().unwrap().head_seq
    };
    let target_seq = post("First post");
    clock.set_now(start + 3_000);
    let later_seq = post("Second post");
    let signal = |room_id: &str, seq| {
        call(
            "rooms.signal",
            json!({"roomId":room_id,"kind":"ACK_AGREE","seq":seq,"sendId":"targeted-agree"}),
        )
    };
    let refused = signal(&other_room, target_seq);
    assert_eq!(refused["error"]["code"], "signal_target_not_post");
    assert_eq!(refused["error"]["detail"]["seq"], target_seq);
    assert!(state
        .store
        .hub_room_outbox_head(prefrontal_base::bus::time::now_ms())
        .unwrap()
        .is_none());

    let sent = signal(&room, target_seq);
    assert_eq!(sent["reply"]["state"], "sending");
    assert_eq!(signal(&room, target_seq), sent);
    assert_eq!(signal(&room, later_seq)["error"]["code"], "invalid_request");
    assert_eq!(echo(&state, &route), HubIntake::Applied);
    let committed = signal(&room, target_seq);
    assert_eq!(committed["reply"]["state"], "committed");
    assert_eq!(committed["reply"]["eventId"], sent["reply"]["eventId"]);
    let read = read_operator_receipt(&handler, &phone, &committed["reply"], "signal");
    let event = receipt_event(&read, &committed["reply"]);
    assert_eq!(event["seq"], later_seq + 1);
    assert_eq!(event["targetSeq"], target_seq);
    assert_eq!(event["body"]["targetSeq"], target_seq);
}

#[tokio::test]
async fn session_state_scoped_heads_keep_board_and_rooms_operations() {
    for harness in ["opencode", "pi"] {
        let (handler, route) = session_state_fixture(harness, true).await;
        let state = handler.state().unwrap();
        let mut post = json!({"harness":harness,"session":"ses_caller", "callerIsPrimary":false,
            "blockId":"status", "lane":"status", "kind":"status", "props":{"text":"Scoped"}, "sendId":"p1"});
        session_state_admit(&handler, Some(&route), "board.post", &mut post).unwrap();
        let posted = dispatch::dispatch(
            "board.post",
            post,
            &state.store,
            Some(&route.route_origin_path),
        )
        .unwrap();
        let agent = state
            .store
            .find_live_agent_id_by_residence_session(harness, "ses_caller")
            .unwrap()
            .unwrap();
        let board = dispatch::dispatch("board.state", json!({"agentId":agent}), &state.store, None)
            .unwrap();
        assert_eq!(board["servedSeq"], posted["seq"]);
        assert_eq!(board["blocks"][0]["props"]["text"], "Scoped");
        let mut create = json!({"harness":harness, "sessionId":"ses_caller", "callerDirectory":"/stale-bundle-origin", "roomId":"rm_scoped", "mode":"channel", "title":"Scoped", "invitees":[]});
        session_state_admit(&handler, Some(&route), "rooms.create", &mut create).unwrap();
        assert_eq!(create["callerDirectory"], json!(route.route_origin_path));
        attach_hub(&state.store);
        let create = dispatch_room(
            crate::operations::Op::RoomsCreate,
            create,
            &state.store,
            Some(&route.route_origin_path),
            None,
        )
        .unwrap();
        assert_eq!(create.value["state"], "sending");
        assert_eq!(
            echo(&state, &route),
            prefrontal_core_store::room_hub::HubIntake::Applied
        );
        let mut list = json!({});
        session_state_admit(&handler, Some(&route), "rooms.list", &mut list).unwrap();
        let rooms = dispatch_room(
            crate::operations::Op::RoomsList,
            list,
            &state.store,
            Some(&route.route_origin_path),
            None,
        )
        .unwrap();
        assert!(rooms.value.to_string().contains("rm_scoped"));
    }
}
