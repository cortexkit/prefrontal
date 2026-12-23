//! Invite-notice holder tests: a hub meeting invite enqueues only on the box
//! holding the invitee's inbox, and a re-keyed seat address does not duplicate
//! the notice. The invite body keeps the room id inside the notice preview cap.

use super::tests::runtime;
use super::*;

#[test]
fn invite_body_head_survives_the_notice_preview_cap() {
    let sample: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/template-datetime-v1/session-read-opencode2.json"
    ))
    .unwrap();
    let page = crate::llm_runner_consumer::read_page_from_wire_value(sample).unwrap();
    let mut reply = super::runner_transcript_page(page);
    let row = &mut reply["messages"][0];
    let notice_id = row["messageId"].as_str().unwrap().to_owned();
    row["text"] = serde_json::json!("Now: Wed 18 Nov 22:52Z");
    let mut user = row.clone();
    user["messageId"] = serde_json::json!("person-message");
    user.as_object_mut().unwrap().remove("notice");
    reply["messages"].as_array_mut().unwrap().push(user);
    let turns = super::ManagerRuntime::phone_message_transcript_turns(&reply);
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0].message_id, "person-message");
    let ids = std::collections::HashMap::from([
        (notice_id, "wrong-id".to_owned()),
        ("person-message".to_owned(), "person-id".to_owned()),
    ]);
    super::ManagerRuntime::decorate_phone_message_turns(&mut reply, &ids);
    assert!(reply["messages"][0].get("clientMessageId").is_none());
    assert_eq!(reply["messages"][1]["clientMessageId"], "person-id");
}

#[tokio::test]
async fn hub_invite_notice_is_only_enqueued_on_the_invitees_holder() {
    use prefrontal_core::rooms::{CreateRoomInput, InviteRoomInput, RoomInviteeInput};
    use prefrontal_core_store::bus_outbox::RoomAnnounceContext;
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
    use prefrontal_core_store::room_hub::HubRoomCommand;

    let origin = runtime();
    let holder = runtime();
    let holder_box = "fedcba9876543210fedcba9876543210";
    crate::room_hub_test_support::attach(&origin.store);
    holder.store.adopt_daemon_machine_id(holder_box, 1).unwrap();
    let agent_id = "agent_aaaaaaaa";
    let chair = RoomIdentity::new("opencode", "chair");
    let invitee = RoomIdentity::new("opencode", "invitee");
    holder
        .store
        .register_inbox_test_head(agent_id, &invitee.harness, &invitee.session_id)
        .unwrap();
    for (rt, status) in [(&origin, "held_elsewhere"), (&holder, "held_here")] {
        // Stale session evidence can still identify a project on the
        // non-holder, but it does not make the invitee deliverable there.
        let directory = "/tmp/hub-invitee";
        rt.store
            .upsert_primary_session_evidence_with_project_identity(
                &invitee.session_id,
                directory,
                &ProjectIdentitySnapshot::new(
                    directory,
                    format!("project-{agent_id}"),
                    false,
                    None,
                )
                .unwrap(),
                1,
            )
            .unwrap();
        rt.store
            .record_entorhinal_residence(&EntorhinalResidence {
                agent_id: agent_id.into(),
                status: status.into(),
                holder: None,
                holder_box: Some(holder_box.into()),
                holder_name: None,
                epoch: 1,
                observed_at_ms: 1,
            })
            .unwrap();
    }
    let room = "rm_hub_invite";
    let echo = || {
        crate::room_hub_test_support::echo_to_replica(
            &origin.store,
            &origin.core_ctx.sqlite_path,
            &holder.store,
        )
    };
    origin
        .store
        .admit_room_create(
            &chair,
            &CreateRoomInput {
                room_id: Some(room.into()),
                min_quorum: Some(1),
                ..CreateRoomInput::meeting(room, vec![])
            },
        )
        .unwrap();
    echo();
    let now = prefrontal_base::bus::time::now_ms();
    let mut seat = RoomInviteeInput::member(&invitee.harness, &invitee.session_id);
    seat.agent_id = Some(agent_id.into());
    origin
        .store
        .admit_room_state(
            room,
            HubRoomCommand::Invite {
                caller: chair.clone(),
                input: InviteRoomInput {
                    invitee: seat,
                    request_id: None,
                    now: Some(now),
                },
                operator: None,
            },
            now,
        )
        .unwrap()
        .unwrap();
    echo();

    for (rt, expected) in [(&origin, 0), (&holder, 1)] {
        let snapshot = rt.store.get_room(room).unwrap().unwrap();
        let invite = rt
            .store
            .list_room_events(room)
            .unwrap()
            .into_iter()
            .find(|event| event.kind == RoomEventKind::Invite)
            .unwrap();
        for _ in 0..2 {
            rt.process_room_delivery(
                Some(RoomAnnounceContext {
                    caller: chair.clone(),
                    caller_directory: String::new(),
                }),
                room.into(),
                snapshot.clone(),
                vec![invite.clone()],
            )
            .await
            .unwrap();
        }
        let count: i64 = rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM peer_messages WHERE to_session_id=?1",
                [&invitee.session_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, expected);
    }
}

#[test]
fn operator_room_invite_notice_names_the_person() {
    use prefrontal_core::rooms::{CreateRoomInput, RoomInviteeInput};
    use prefrontal_core_store::bus_outbox::RoomAnnounceContext;

    let rt = runtime();
    let chair = prefrontal_core_store::operator_identity();
    rt.store
        .cache_user_profile(
            "",
            &serde_json::json!({"token":"fixture", "user":{"name":"Example User"}}),
        )
        .unwrap();
    let agent_id = "agent_aaaaaaaa";
    rt.store
        .register_inbox_test_head(agent_id, "opencode", "invitee")
        .unwrap();
    let mut invitee = RoomInviteeInput::member("opencode", "invitee");
    invitee.agent_id = Some(agent_id.into());
    let mut input = CreateRoomInput::meeting("Named invitation", vec![invitee]);
    input.min_quorum = Some(1);
    let outcome = prefrontal_core_store::bus_outbox::with_room_announce_context(
        &RoomAnnounceContext {
            caller: chair.clone(),
            caller_directory: String::new(),
        },
        || rt.store.create_room_with_events(&chair, &input),
    )
    .unwrap();

    rt.rooms
        .enqueue_room_invite_notices(&chair, &outcome.snapshot, &outcome.events);
    let sender: (String, String) = rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .query_row(
            "SELECT from_name, from_session_id FROM peer_messages WHERE to_session_id='invitee'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(sender, ("Example User".into(), chair.session_id));
}

#[test]
fn hub_invite_notice_deduplicates_after_the_seat_address_changes() {
    use prefrontal_core::rooms::{CreateRoomInput, RoomInviteeInput};
    use prefrontal_core_store::room_hub::{HubIntake, HubRoomCommand};

    let rt = runtime();
    let store = &rt.store;
    let path = &rt.core_ctx.sqlite_path;
    let room = "rm_rekeyed_invite";
    let agent_id = "agent_aaaaaaaa";
    let chair = RoomIdentity::new("opencode", "chair");
    let stand_in = RoomIdentity::new("pi", "invite-placeholder");
    let current = RoomIdentity::new("opencode", "current-invitee");
    crate::room_hub_test_support::attach(store);
    store
        .register_inbox_test_head(agent_id, &current.harness, &current.session_id)
        .unwrap();
    let mut seat = RoomInviteeInput::member(&stand_in.harness, &stand_in.session_id);
    seat.agent_id = Some(agent_id.into());
    store
        .admit_room_create(
            &chair,
            &CreateRoomInput {
                room_id: Some(room.into()),
                ..CreateRoomInput::meeting(room, vec![seat])
            },
        )
        .unwrap();
    assert_eq!(
        crate::room_hub_test_support::echo(store, path),
        HubIntake::Applied
    );
    let mut invite = store
        .list_room_events(room)
        .unwrap()
        .into_iter()
        .find(|event| event.kind == RoomEventKind::Invite)
        .unwrap();
    let deliver = |event: &RoomEventRecord| {
        rt.rooms.enqueue_room_invite_notices(
            &chair,
            &store.get_room(room).unwrap().unwrap(),
            std::slice::from_ref(event),
        )
    };
    let count = || {
        rusqlite::Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM peer_messages WHERE to_session_id=?1",
                [&current.session_id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
    };
    deliver(&invite);
    assert_eq!(count(), 1);

    store
        .admit_room_state(
            room,
            HubRoomCommand::Seat {
                from: stand_in,
                to: current.clone(),
                agent_id: agent_id.into(),
                promote: false,
            },
            prefrontal_base::bus::time::now_ms(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        crate::room_hub_test_support::echo(store, path),
        HubIntake::Applied
    );
    deliver(&invite);
    invite.body["target"] = serde_json::to_value(&current).unwrap();
    deliver(&invite);
    assert_eq!(count(), 1);
}
