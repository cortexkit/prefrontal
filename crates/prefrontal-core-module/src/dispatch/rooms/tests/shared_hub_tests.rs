use super::*;
use prefrontal_core::rooms::RoomEventKind;
use prefrontal_core_store::room_hub::{HubIntake, HubRoomPayload};

#[test]
fn grant_stage_uses_the_replicated_seat_of_a_remote_member() {
    use prefrontal_core::rooms::{CreateRoomInput, RoomInviteeInput};
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };

    let (chair_store, path) = fresh_store_with_path("grant-chair");
    let (member_store, member_path) = fresh_store_with_path("grant-member");
    crate::room_hub_test_support::attach(&chair_store);
    member_store
        .adopt_daemon_machine_id("fedcba9876543210fedcba9876543210", 1)
        .unwrap();
    let chair = RoomIdentity::new("opencode", "chair");
    let member = RoomIdentity::new("opencode", "remote-member");
    let room = "rm_remote_grant";
    let agent = chair_store
        .create_agent_row(&CreateAgentRow {
            name: "Remote Member".into(),
            tag: "remote-member".into(),
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: chair_store
                    .ensure_local_machine_binding()
                    .unwrap()
                    .machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: r#"{"server":"local","session":"remote-member","version":1}"#.into(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE agent SET residence_machine_id=NULL,residence_harness=NULL,
                residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL WHERE agent_id=?1",
            [&agent.agent_id],
        )
        .unwrap();
    member_store
        .register_inbox_test_head(&agent.agent_id, &member.harness, &member.session_id)
        .unwrap();
    let mut seat = RoomInviteeInput::member(&member.harness, &member.session_id);
    seat.agent_id = Some(agent.agent_id.clone());
    chair_store
        .admit_room_create(
            &chair,
            &CreateRoomInput {
                room_id: Some(room.into()),
                min_quorum: Some(2),
                ..CreateRoomInput::meeting(room, vec![seat])
            },
        )
        .unwrap();
    let echo = |from: &SharedStore, db: &std::path::Path, to: &SharedStore| {
        crate::room_hub_test_support::echo_to_replica(from, db, to);
    };
    echo(&chair_store, &path, &member_store);
    let call = |store: &SharedStore, method, who: &RoomIdentity, args: Value| {
        let mut params = json!({
            "harness": who.harness, "sessionId": who.session_id, "roomId": room,
            "callerDirectory": prefrontal_test_support::scratch_root(),
        });
        params
            .as_object_mut()
            .unwrap()
            .extend(args.as_object().unwrap().clone());
        dispatch(
            Op::from_name(&format!("rooms.{method}")).unwrap(),
            params,
            store,
            None,
            None,
        )
        .unwrap();
    };
    call(&member_store, "rsvp", &member, json!({"rsvp":"accepted"}));
    echo(&member_store, &member_path, &chair_store);
    for _ in 0..2 {
        assert_eq!(
            chair_store
                .hub_room_stage_deadlines(prefrontal_base::bus::time::now_ms())
                .unwrap(),
            1
        );
        echo(&chair_store, &path, &member_store);
    }
    call(&chair_store, "enter", &chair, json!({}));
    echo(&chair_store, &path, &member_store);
    call(&member_store, "enter", &member, json!({}));
    echo(&member_store, &member_path, &chair_store);

    for (generation, (key, address)) in [
        ("target_agent_id", agent.agent_id.as_str()),
        ("target_agent", "Remote Member"),
    ]
    .into_iter()
    .enumerate()
    {
        call(
            &chair_store,
            "grant_stage",
            &chair,
            json!({(key):address, "expectedLeaseGeneration":generation}),
        );
        echo(&chair_store, &path, &member_store);
        for store in [&chair_store, &member_store] {
            assert_eq!(
                store.get_room(room).unwrap().unwrap().stage.unwrap().holder,
                member
            );
        }
        call(
            &member_store,
            "release_stage",
            &member,
            json!({"expectedGeneration":generation + 1, "reason":"test"}),
        );
        echo(&member_store, &member_path, &chair_store);
    }
}

#[test]
fn composite_room_tool_reports_a_meeting_create_waiting_for_the_hub() {
    let (store, path) = fresh_store_with_path("composite_meeting");
    crate::room_hub_test_support::attach(&store);
    let reply = dispatch(Op::RoomsTool, json!({
        "harness":"opencode", "sessionId":"chair", "callerDirectory":prefrontal_test_support::scratch_root(),
        "logicalCallId":"call-meeting-create", "tool":"meeting", "meetings":true,
        "input":{"action":"create", "title":"module meeting", "min_quorum":1,"invitees":[]}
    }), &store, None, None).unwrap();
    let text = reply.value["rendered_text"].as_str().unwrap();
    assert!(
        text.contains("rm_call-meeting-create is being created"),
        "{text}"
    );
    assert!(store.get_room("rm_call-meeting-create").unwrap().is_none());
    assert_eq!(
        crate::room_hub_test_support::echo(&store, &path),
        HubIntake::Applied
    );
    let snapshot = store.get_room("rm_call-meeting-create").unwrap().unwrap();
    assert_eq!(snapshot.room.mode, RoomKind::Meeting);
}

#[test]
fn room_tool_only_reports_the_hub_unreachable_for_pending_writes_during_an_outage() {
    let (store, path) = fresh_store_with_path("hub_tool_outage");
    crate::room_hub_test_support::attach(&store);
    let tool = |input, call_id| {
        dispatch(
            Op::RoomsTool,
            json!({
                "harness":"opencode", "sessionId":"chair", "callerDirectory":prefrontal_test_support::scratch_root(),
                "tool":"room", "logicalCallId":call_id, "input":input,
            }),
            &store,
            None,
            None,
        )
        .unwrap()
        .value["rendered_text"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    for (state, suffix, unreachable) in [
        (None, "connected", false),
        (Some("not_set_up"), "not-set-up", false),
        (Some("unreachable"), "unreachable", true),
        (Some("moving"), "moving", true),
    ] {
        store.set_room_hub_unavailable(None);
        let room = format!("rm_create-{suffix}");
        let create = tool(
            json!({"action":"create","title":"Hub state","invitees":[]}),
            format!("create-{suffix}"),
        );
        assert!(
            create.contains(&format!("{room} is being created")),
            "{create}"
        );
        store.set_room_hub_unavailable(state.map(str::to_owned));
        let post = || {
            tool(
                json!({"action":"post","room_id":room,"text":"Queued post"}),
                format!("post-{suffix}"),
            )
        };
        let pending_post = post();
        if unreachable {
            assert!(
                pending_post.starts_with("Queued: your other computers can't be reached"),
                "{pending_post}"
            );
        } else {
            assert_eq!(pending_post, "Sent.");
        }
        assert_eq!(
            crate::room_hub_test_support::echo(&store, &path),
            HubIntake::Applied
        );
        assert_eq!(
            crate::room_hub_test_support::echo(&store, &path),
            HubIntake::Applied
        );
        assert_eq!(post(), "Sent.", "already echoed, even if the hub is down");
    }
}

#[test]
fn room_tool_wait_invite_and_post_can_follow_an_unconfirmed_create() {
    let (store, path) = fresh_store_with_path("create_and_write");
    crate::room_hub_test_support::attach(&store);
    store
        .register_inbox_test_head("room-invitee", "opencode", "invitee")
        .unwrap();
    let room = "rm_follow-create";
    let params = || {
        json!({
            "harness":"opencode", "sessionId":"chair", "callerDirectory":prefrontal_test_support::scratch_root(),
            "roomId": room,
        })
    };
    let tool = |input, key| {
        let mut p = params();
        p.as_object_mut().unwrap().remove("roomId");
        p["input"] = input;
        p["tool"] = json!("room");
        p["logicalCallId"] = json!(key);
        dispatch(Op::RoomsTool, p, &store, None, None)
            .unwrap()
            .value["rendered_text"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let sent = tool(
        json!({"action":"create","title":"Before the echo","invitees":[]}),
        "follow-create",
    );
    assert!(sent.contains(&format!("{room} is being created")), "{sent}");
    let waiting = dispatch(Op::RoomsWaitStep, params(), &store, None, None).unwrap();
    assert_eq!(waiting.value["rendered_text"], sent);
    let refused = dispatch(Op::RoomsAck, params(), &store, None, None).unwrap_err();
    assert_eq!(refused.code, "room_create_pending");
    assert!(refused.retry_after_ms.is_some());

    let invite = tool(
        json!({"action":"invite","room_id":room,"invitees":[{"agent_id":"room-invitee"}]}),
        "before-echo-invite",
    );
    let post = tool(
        json!({"action":"post","room_id":room,"text":"Before the echo"}),
        "before-echo-post",
    );
    assert_eq!(invite, "Invited.");
    assert_eq!(post, "Sent.");
    assert!(store.get_room(room).unwrap().is_none());

    for _ in 0..3 {
        assert_eq!(
            crate::room_hub_test_support::echo(&store, &path),
            HubIntake::Applied
        );
    }
    let read = store
        .read(
            room,
            &RoomIdentity::new("opencode", "chair"),
            &ReadRoomInput {
                since_seq: 0,
                limit: None,
            },
        )
        .unwrap();
    let invite = read
        .events
        .iter()
        .position(|event| event.kind == RoomEventKind::Invite)
        .unwrap();
    let post = read
        .events
        .iter()
        .position(|event| event.kind == RoomEventKind::Post)
        .unwrap();
    assert!(invite < post, "invite must be applied before the post");
}

fn create_channel_with_invitation(store: &SharedStore, room: &str) {
    crate::room_hub_test_support::attach(store);
    let created = dispatch(
        Op::RoomsCreate,
        json!({
            "harness": "opencode", "sessionId": "chair",
            "callerDirectory": prefrontal_test_support::scratch_root(),
            "roomId": room, "mode": "channel", "title": "first post",
            "invitees": [{"identity": {"harness": "opencode", "sessionId": "member"}, "role": "member"}]
        }),
        store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(created.value["state"], "sending");
}

#[test]
fn room_wait_since_seq_serves_new_hub_echoes_and_reports_replica_head() {
    let (store, path) = fresh_store_with_path("hub_wait_page_head");
    let room = "rm_hub_wait_page_head";
    create_channel_with_invitation(&store, room);
    let echo = || {
        assert_eq!(
            crate::room_hub_test_support::echo(&store, &path),
            HubIntake::Applied
        )
    };
    // Each post comes back as one that was written some seconds ago.
    let echo_post = |age_ms| {
        assert_eq!(
            crate::room_hub_test_support::echo_at_with(&store, &path, now_ms(), |record| {
                assert!(matches!(record.payload, HubRoomPayload::Post { .. }));
                record.created_at -= age_ms;
            }),
            HubIntake::Applied
        );
    };
    echo();
    let post = |text, call_id| {
        let mut params = first_post_params(room, "member");
        params["input"]["text"] = json!(text);
        params["logicalCallId"] = json!(call_id);
        dispatch(Op::RoomsTool, params, &store, None, None).unwrap();
    };
    post("old hub post", "old-post");
    echo(); // The member's Enter precedes their first post.
    echo_post(10_000);

    let directory = prefrontal_test_support::scratch_root();
    let directory = directory.to_str().unwrap();
    let old_head = store
        .read(
            room,
            &RoomIdentity::new("opencode", "member"),
            &ReadRoomInput {
                since_seq: 0,
                limit: None,
            },
        )
        .unwrap()
        .snapshot
        .head_seq;
    let ack = json!({
        "harness": "opencode", "sessionId": "member",
        "callerDirectory": prefrontal_test_support::scratch_root(),
        "roomId": room, "ackSeq": old_head,
    });
    dispatch(Op::RoomsAck, ack, &store, None, None).unwrap();
    assert!(store.hub_room_outbox_head(now_ms()).unwrap().is_none());
    let from = old_head + 1;
    post("next hub post in full", "next-post");
    echo_post(5_000);
    post("newest hub post in full", "newest-post");
    echo_post(0);
    let head = from + 1;
    // A replay can leave an inert event physically after the visible transcript.
    Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at,hub_state)
             VALUES (?1,?2,'post','member','opencode','member','{\"text\":\"inert post\"}',1,'inert')",
            params![room, head + 1],
        )
        .unwrap();

    let text = immediate_room_wait_as(&store, "member", directory, room, None, Some(from));
    assert!(
        text.contains(&format!("[{from}] post member: next hub post in full")),
        "{text}"
    );
    assert!(
        text.contains(&format!("[{head}] post member: newest hub post in full")),
        "{text}"
    );
    assert!(
        text.lines()
            .any(|line| line == format!("head: {head} (this computer's copy of the shared room)")),
        "{text}"
    );
    assert!(
        text.lines()
            .any(|line| line == format!("page: posts {from}..={head} (asked from {from})")),
        "{text}"
    );
    assert!(
        !text.contains("ack_through=") && !text.contains("page continues"),
        "{text}"
    );
    let empty = immediate_room_wait_as(&store, "member", directory, room, None, Some(head + 1));
    assert!(
        empty.contains(&format!("no posts at or after seq {}", head + 1)),
        "{empty}"
    );
    assert!(
        empty
            .lines()
            .any(|line| line == format!("head: {head} (this computer's copy of the shared room)")),
        "{empty}"
    );
    for label in [
        "served_seq:",
        "saved ack",
        "ack_cursor=",
        "signal_watermark=",
    ] {
        assert!(!text.contains(label), "unexpected {label}: {text}");
        assert!(!empty.contains(label), "unexpected {label}: {empty}");
    }
    let member = room_member(&store, room, "member");
    assert_eq!((member.ack_cursor, member.served_seq), (old_head, head));
}

fn join_params(room: &str, session: &str) -> Value {
    json!({
        "harness": "opencode", "sessionId": session,
        "callerDirectory": prefrontal_test_support::scratch_root(),
        "tool": "room", "logicalCallId": "join-room",
        "input": {"action": "join", "room_id": room}
    })
}

#[test]
fn rooms_rotated_caller_leave_stops_ordinary_posts_in_wake_fold() {
    use cortexkit_role_agent_inbox::post::Attention;
    use prefrontal_core::rooms::{CreateRoomInput, RoomInviteeInput, RoomRsvp};
    use prefrontal_core_store::inbox::{InboxReadOutcome, InboxTarget, ROOM_POST};
    use prefrontal_core_store::room_hub::{HubWakeResidence, HubWakeScan};

    for shared in [true, false] {
        let (store, path) = fresh_store_with_path(if shared { "hub_leave" } else { "local_leave" });
        crate::room_hub_test_support::attach(&store);
        let echo = || crate::room_hub_test_support::echo(&store, &path);
        let room = "rm_rotated_leave";
        let agent = "agent_9000000000000102";
        let old = RoomIdentity::new("opencode", "member-before-rotation");
        let chair = RoomIdentity::new("opencode", "chair");
        store
            .register_inbox_test_head(agent, &old.harness, &old.session_id)
            .unwrap();
        let db = Connection::open(&path).unwrap();
        let rename = |name| {
            db.execute(
                "UPDATE agent SET name=?2 WHERE agent_id=?1",
                params![agent, name],
            )
            .unwrap()
        };
        rename("Leaver");
        let mut seat = RoomInviteeInput::member(&old.harness, &old.session_id);
        seat.agent_id = Some(agent.into());
        let mut create = CreateRoomInput::meeting(room, vec![seat]);
        create.room_id = Some(room.into());
        create.mode = RoomKind::Channel;
        store.admit_room_create(&chair, &create).unwrap();
        assert_eq!(echo(), HubIntake::Applied);
        if shared {
            store
                .hub_room_record_wake_start(store.hub_room_checkpoint().unwrap())
                .unwrap();
        } else {
            crate::room_hub_test_support::keep_fixture_local(&path, room);
        }

        let call = |op, session, extra: Value| {
            let mut params = json!({
                "harness": "opencode", "sessionId": session, "roomId": room,
                "callerDirectory": prefrontal_test_support::scratch_root(),
            });
            params
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            dispatch(
                Op::from_name(&format!("rooms.{op}")).unwrap(),
                params,
                &store,
                None,
                None,
            )
            .unwrap()
            .value
        };
        let apply = || {
            if shared {
                assert_eq!(echo(), HubIntake::Applied);
            }
        };
        for session in [&chair.session_id, &old.session_id] {
            call("enter", session.as_str(), json!({}));
            apply();
        }
        let caller = "member-after-rotation";
        store
            .register_inbox_test_head(agent, "opencode", caller)
            .unwrap();
        let member = || room_member(&store, room, &old.session_id);
        assert_eq!(member().agent_id.as_deref(), Some(agent));
        assert_eq!(member().rsvp, RoomRsvp::Accepted);
        assert!(!store.room_member_has_left(room, &member()).unwrap());

        let leave = |session| {
            dispatch(
                Op::RoomsTool,
                json!({
                    "harness":"opencode", "sessionId":session,
                    "callerDirectory":prefrontal_test_support::scratch_root(),
                    "tool":"room", "input":{"action":"leave", "room_id":room},
                }),
                &store,
                None,
                None,
            )
        };
        leave(caller).unwrap();
        apply();
        assert!(store.room_member_has_left(room, &member()).unwrap());

        let unseated = leave(&old.session_id)
            .err()
            .expect("the old session no longer owns the seat");
        assert_eq!(unseated.code, "unknown_member");
        assert!(unseated.message.contains("You have no seat in this room"));
        assert!(store.hub_room_outbox_head(now_ms()).unwrap().is_none());

        let at = now_ms();
        let post = |text: &str, offset| {
            with_room_announce_context(
                &RoomAnnounceContext {
                    caller: chair.clone(),
                    caller_directory: prefrontal_test_support::scratch_root()
                        .to_string_lossy()
                        .into(),
                },
                || {
                    store.admit_room_post(
                        room,
                        &chair,
                        &RoomPostInput {
                            text: text.into(),
                            reply_to_seq: None,
                            lease_generation: None,
                            send_id: None,
                            now: Some(at + offset),
                        },
                        false,
                        None,
                        &[],
                    )
                },
            )
            .unwrap();
            apply();
            if shared {
                let (_, through) = store
                    .hub_room_wake_batch(HubWakeScan::Full, "", 64)
                    .unwrap();
                store
                    .hub_room_resolve_wakes(
                        &[(
                            agent.into(),
                            HubWakeResidence::Held {
                                holder_box: "0123456789abcdef0123456789abcdef".into(),
                                generation: 1,
                            },
                        )],
                        through,
                        None,
                        now_ms(),
                    )
                    .unwrap();
            }
            store.drain_room_post_fanout(64).unwrap();
        };
        let folds = || {
            store
                .inbox_pending_items(&InboxTarget::Head(agent.into()))
                .unwrap()
                .into_iter()
                .filter(|item| item.family == ROOM_POST)
                .collect::<Vec<_>>()
        };
        post("ordinary post while out", 0);
        assert!(
            folds().is_empty(),
            "a left member must not get an ordinary fold"
        );
        post("@Leaver addressed post while out", 5_000);
        rename("NewName");
        assert_eq!(
            folds().first().map(|item| &item.notice.attention),
            Some(&Attention::Wake),
            "a direct mention still wakes the member"
        );
        let read_fold = || {
            let pending = folds();
            assert_eq!(
                pending.len(),
                1,
                "an addressed post still reaches the member"
            );
            let InboxReadOutcome::Read {
                fold: Some(fold), ..
            } = store
                .inbox_read_item(agent, &pending[0].item_id, at + 15_000)
                .unwrap()
            else {
                panic!("expected a room fold")
            };
            fold.snapshot.posts
        };
        let posts = read_fold();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0].body["text"], "@Leaver addressed post while out");
        assert!(posts[0].body.get("inboxAddressedWhileAway").is_none());
        assert!(store
            .list_room_events(room)
            .unwrap()
            .iter()
            .all(|event| event.body.get("inboxAddressedWhileAway").is_none()));
        if !shared {
            assert!(
                posts[0].addressed,
                "rename must not change the post-time address"
            );
        }

        call("join", caller, json!({}));
        apply();
        assert!(!store.room_member_has_left(room, &member()).unwrap());
        post("ordinary post after rejoin", 10_000);
        let posts = read_fold();
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[0].body["text"], "@Leaver addressed post while out");
        assert_eq!(posts[1].body["text"], "ordinary post after rejoin");

        let guest = "agent_0000000000000102";
        store
            .register_inbox_test_head(guest, "opencode", "guest")
            .unwrap();
        call(
            "invite",
            chair.session_id.as_str(),
            json!({"invitee":{"agent_id":guest}}),
        );
        apply();
        assert_eq!(
            room_member(&store, room, "guest").agent_id.as_deref(),
            Some(guest)
        );
    }
}

#[test]
fn hub_join_refuses_an_uninvited_caller_without_queueing_a_write() {
    let (store, path) = fresh_store_with_path("hub_join_uninvited");
    let room = "rm_hub_join_uninvited";
    create_channel_with_invitation(&store, room);
    assert_eq!(
        crate::room_hub_test_support::echo(&store, &path),
        HubIntake::Applied
    );

    let result = dispatch(
        Op::RoomsTool,
        join_params(room, "outsider"),
        &store,
        None,
        None,
    );
    let Err(error) = result else {
        panic!("expected a refusal for an uninvited caller");
    };
    assert_eq!(error.code, "join_policy_denied");
    assert!(error.message.contains("invite-only"), "{}", error.message);
    assert!(store.hub_room_outbox_head(now_ms()).unwrap().is_none());
}

#[test]
fn hub_join_reports_pending_until_the_invited_caller_is_seated_and_can_read() {
    let (store, path) = fresh_store_with_path("hub_join_invited");
    let room = "rm_hub_join_invited";
    create_channel_with_invitation(&store, room);
    let echo = || crate::room_hub_test_support::echo(&store, &path);
    assert_eq!(echo(), HubIntake::Applied);

    let join = || {
        dispatch(
            Op::RoomsTool,
            join_params(room, "member"),
            &store,
            None,
            None,
        )
        .unwrap()
        .value
    };
    let entered = || {
        store
            .get_room(room)
            .unwrap()
            .unwrap()
            .entered_members
            .contains(&RoomIdentity::new("opencode", "member"))
    };
    let pending = join();
    let text = pending["rendered_text"].as_str().unwrap();
    assert!(text.contains("isn't applied yet"), "{text}");
    assert_eq!(join(), pending, "retry before the echo");
    assert!(!entered());

    assert_eq!(echo(), HubIntake::Applied);
    assert!(entered());
    let read = dispatch(
        Op::RoomsRead,
        json!({
            "harness": "opencode", "sessionId": "member",
            "callerDirectory": prefrontal_test_support::scratch_root(),
            "roomId": room, "sinceSeq": 0
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert!(read.value["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|event| event["kind"] == "enter"));
    assert_eq!(join()["rendered_text"], "Joined.");
    assert!(store.hub_room_outbox_head(now_ms()).unwrap().is_none());
}

#[test]
fn hub_join_rejected_on_echo_notifies_only_its_caller() {
    use prefrontal_core::rooms::JoinPolicy;
    use prefrontal_core_store::inbox::InboxTarget;
    use prefrontal_core_store::room_hub::HubRoomCommand;

    let (store, path) = fresh_store_with_path("hub_join_rejected");
    let room = "rm_hub_join_rejected";
    let joiner = "ag_joiner";
    let bystander = "ag_bystander";
    store
        .register_inbox_test_head(joiner, "opencode", "joiner")
        .unwrap();
    store
        .register_inbox_test_head(bystander, "opencode", "bystander")
        .unwrap();
    create_channel_with_invitation(&store, room);
    let echo = || crate::room_hub_test_support::echo(&store, &path);
    assert_eq!(echo(), HubIntake::Applied);
    let set_policy = |policy| {
        store
            .admit_room_state(room, HubRoomCommand::Policy { policy }, now_ms())
            .unwrap()
            .unwrap()
    };
    set_policy(JoinPolicy::Open);
    assert_eq!(echo(), HubIntake::Applied);
    // The policy change is ahead of the join, but has not reached this copy yet.
    set_policy(JoinPolicy::InviteOnly);
    let join = || {
        dispatch(
            Op::RoomsTool,
            join_params(room, "joiner"),
            &store,
            None,
            None,
        )
        .unwrap()
        .value
    };
    join();
    assert_eq!(echo(), HubIntake::Applied);
    assert_eq!(echo(), HubIntake::Rejected);

    let notices = |agent: &str| {
        store
            .inbox_pending_items(&InboxTarget::Head(agent.into()))
            .unwrap()
    };
    let items = notices(joiner);
    assert_eq!(items.len(), 1, "the rejected join should notify the caller");
    let content = serde_json::to_string(&items[0].notice.content).unwrap();
    assert!(
        content.contains(room) && content.contains("join_policy_denied"),
        "{content}"
    );
    assert!(notices(bystander).is_empty());
    assert!(join()["rendered_text"]
        .as_str()
        .unwrap()
        .contains("rejected"));
    assert_eq!(notices(joiner).len(), 1);
}

#[test]
fn hub_join_publish_stamp_does_not_confirm_a_join_behind_a_released_delivery() {
    use prefrontal_core_store::inbox::InboxTarget;
    use prefrontal_core_store::room_hub::{
        hub_room_subject, HubRepairDisposition, HubRoomDelivery, HubRoomOpen,
    };

    let (store, path) = fresh_store_with_path("hub_join_queued_echo");
    let room = "rm_hub_join_queued_echo";
    let joiner = "ag_queued_joiner";
    store
        .register_inbox_test_head(joiner, "opencode", "member")
        .unwrap();
    create_channel_with_invitation(&store, room);
    let echo = || crate::room_hub_test_support::echo(&store, &path);
    assert_eq!(echo(), HubIntake::Applied);

    let held = HubRoomDelivery {
        stream_seq: store.hub_room_checkpoint().unwrap() + 1,
        subject: hub_room_subject(room).unwrap(),
        wire: Vec::new(),
    };
    let unavailable = HubRoomOpen::KeyUnavailable {
        room_id: room.into(),
    };
    assert_eq!(
        store
            .hub_room_intake(&held, &unavailable, now_ms())
            .unwrap(),
        HubIntake::Held
    );

    let params = join_params(room, "member");
    dispatch(Op::RoomsTool, params.clone(), &store, None, None).unwrap();
    assert_eq!(echo(), HubIntake::Queued);
    assert!(store.hub_room_release_held(room, now_ms()).unwrap());

    // The hub stored the join, but its echo never seated the caller here.
    let wire = json!({
        "harness": "opencode", "sessionId": "member",
        "callerDirectory": prefrontal_test_support::scratch_root(),
        "roomId": room, "sendId": params["logicalCallId"]
    });
    let retry = || {
        dispatch(Op::RoomsJoin, wire.clone(), &store, None, None)
            .unwrap()
            .value
    };
    assert_eq!(retry()["state"], "sending");

    assert_eq!(
        store.hub_room_repair(room, now_ms()).unwrap(),
        HubRepairDisposition::KeptLocal
    );
    assert!(!store
        .get_room(room)
        .unwrap()
        .unwrap()
        .entered_members
        .contains(&RoomIdentity::new("opencode", "member")));
    assert_eq!(retry()["state"], "rejected");
    let notices = store
        .inbox_pending_items(&InboxTarget::Head(joiner.into()))
        .unwrap();
    assert!(notices
        .iter()
        .any(|item| item.family == "room_hub_join_rejected"));
}

fn first_post_params(room: &str, session: &str) -> Value {
    json!({
        "harness": "opencode", "sessionId": session,
        "callerDirectory": prefrontal_test_support::scratch_root(),
        "tool": "room", "logicalCallId": "first-post",
        "input": {"action": "post", "room_id": room, "text": "first post from the invitee"}
    })
}

fn first_post_event_kinds(store: &SharedStore, room: &str) -> Vec<RoomEventKind> {
    store
        .list_room_events(room)
        .unwrap()
        .into_iter()
        .filter(|event| {
            event.author.as_member_key() == Some(RoomIdentity::new("opencode", "member"))
                && matches!(event.kind, RoomEventKind::Enter | RoomEventKind::Post)
        })
        .map(|event| event.kind)
        .collect()
}

#[test]
fn room_post_auto_enters_an_invited_member_once_in_a_local_channel() {
    let (store, path) = fresh_store_with_path("local_first_post");
    let room = "rm_local_first_post";
    create_channel_with_invitation(&store, room);
    crate::room_hub_test_support::make_local_fixture(&store, &path, room);
    assert!(first_post_event_kinds(&store, room).is_empty());

    let post = || {
        dispatch(
            Op::RoomsTool,
            first_post_params(room, "member"),
            &store,
            None,
            None,
        )
    };
    post().expect("an invited member can post before explicitly entering");
    assert!(store
        .get_room(room)
        .unwrap()
        .unwrap()
        .entered_members
        .contains(&RoomIdentity::new("opencode", "member")));
    post().expect("retry the same send id");
    assert_eq!(
        first_post_event_kinds(&store, room),
        [RoomEventKind::Enter, RoomEventKind::Post]
    );
}

#[test]
fn room_post_queues_enter_before_post_and_dedupes_a_retry_before_the_hub_echo() {
    let (store, path) = fresh_store_with_path("hub_first_post");
    let room = "rm_hub_first_post";
    create_channel_with_invitation(&store, room);
    let echo = || crate::room_hub_test_support::echo(&store, &path);
    assert_eq!(echo(), HubIntake::Applied);

    let post = || {
        dispatch(
            Op::RoomsTool,
            first_post_params(room, "member"),
            &store,
            None,
            None,
        )
        .unwrap()
        .value
    };
    let first = post();
    assert_eq!(first["rendered_text"], "Sent.");
    assert_eq!(post(), first, "retry before either write echoes");
    assert!(first_post_event_kinds(&store, room).is_empty());

    assert_eq!(echo(), HubIntake::Applied);
    assert_eq!(first_post_event_kinds(&store, room), [RoomEventKind::Enter]);
    assert_eq!(echo(), HubIntake::Applied);
    assert_eq!(
        first_post_event_kinds(&store, room),
        [RoomEventKind::Enter, RoomEventKind::Post]
    );
    assert_eq!(post()["rendered_text"], "Sent.");
    assert!(store.hub_room_outbox_head(now_ms()).unwrap().is_none());
}

#[test]
fn room_post_unconfirmed_past_grace_notifies_only_its_sender_once() {
    use prefrontal_core_store::inbox::InboxTarget;

    let (store, path) = fresh_store_with_path("hub_delayed_post_notice");
    let room = "rm_delayed_post";
    let sender = "ag_delayed_post_sender";
    let bystander = "ag_delayed_post_bystander";
    store
        .register_inbox_test_head(sender, "opencode", "member")
        .unwrap();
    store
        .register_inbox_test_head(bystander, "opencode", "bystander")
        .unwrap();
    create_channel_with_invitation(&store, room);
    let echo = || crate::room_hub_test_support::echo(&store, &path);
    assert_eq!(echo(), HubIntake::Applied);
    let send = |call_id: &str| {
        let mut input = first_post_params(room, "member");
        input["logicalCallId"] = json!(call_id);
        input["input"]["text"] = json!(format!("{call_id} post"));
        dispatch(Op::RoomsTool, input, &store, None, None)
            .unwrap()
            .value
    };
    send("confirmed");
    assert_eq!(echo(), HubIntake::Applied); // Enter.
    assert_eq!(echo(), HubIntake::Applied); // Post.
    let sending = send("delayed");
    let head = store.hub_room_outbox_head(now_ms()).unwrap().unwrap();
    let event = &head.record.event_id;
    // The sender reads one word; the event id stays in the outbox.
    assert_eq!(sending["rendered_text"], "Sent.");
    assert!(!event.is_empty());
    let sql = rusqlite::Connection::open(path).unwrap();
    let publish_state = || {
        let mut rows = sql.prepare("SELECT outbox_seq, attempts, published_at FROM bus_outbox WHERE family='hub_room' ORDER BY outbox_seq").unwrap();
        rows.query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Option<i64>>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
    };
    let original_publish_state = publish_state();

    let notices = |agent: &str| {
        store
            .inbox_pending_items(&InboxTarget::Head(agent.into()))
            .unwrap()
            .into_iter()
            .filter(|item| item.family == "room_hub_delayed_post")
            .collect::<Vec<_>>()
    };
    let grace = prefrontal_base::bus::health::ROOM_CONSUMER_GRACE_MS;
    let deadline = head.record.created_at + grace;
    store
        .hub_room_notice_delayed_posts(deadline, grace)
        .unwrap();
    assert!(notices(sender).is_empty());
    store
        .hub_room_notice_delayed_posts(deadline + 1, grace)
        .unwrap();
    store
        .hub_room_notice_delayed_posts(deadline + 2, grace)
        .unwrap();
    let items = notices(sender);
    assert_eq!(
        items.len(),
        1,
        "only the post still awaiting an echo needs a notice"
    );
    let content = serde_json::to_string(&items[0].notice.content).unwrap();
    assert!(
        content.contains(room) && content.contains(event),
        "{content}"
    );
    assert!(notices(bystander).is_empty());
    let after = store.hub_room_outbox_head(deadline + 2).unwrap().unwrap();
    assert_eq!(&after.record.event_id, event);
    assert_eq!(after.outbox_seq, head.outbox_seq);
    assert_eq!(publish_state(), original_publish_state);
}

#[test]
fn posts_withdrawn_by_a_room_gap_are_rejected_and_their_sender_told_once() {
    use prefrontal_core_store::inbox::InboxTarget;
    use prefrontal_core_store::room_hub::{
        hub_room_subject, HubRoomDelivery, HubRoomOpen, HubRoomPayload, HubRoomRecord,
    };

    let (store, path) = fresh_store_with_path("hub_gapped_pending_post");
    let room = "rm_gapped_pending_post";
    let sender = "ag_gapped_post_sender";
    store
        .register_inbox_test_head(sender, "opencode", "member")
        .unwrap();
    create_channel_with_invitation(&store, room);
    let echo = || crate::room_hub_test_support::echo(&store, &path);
    assert_eq!(echo(), HubIntake::Applied);
    let send = |call_id: &str| {
        let mut input = first_post_params(room, "member");
        input["logicalCallId"] = json!(call_id);
        input["input"]["text"] = json!(format!("{call_id} post"));
        dispatch(Op::RoomsTool, input, &store, None, None)
            .unwrap()
            .value
    };
    send("confirmed");
    assert_eq!(echo(), HubIntake::Applied); // Enter.
    assert_eq!(echo(), HubIntake::Applied); // Post.
    let gap_at = store.hub_room_checkpoint().unwrap() + 2;
    // One post reaches the hub, but its echo comes after the gap below.
    assert_eq!(send("published")["rendered_text"], "Sent.");
    let published = store.hub_room_outbox_head(now_ms()).unwrap().unwrap();
    store
        .hub_room_stamp(&published, gap_at + 3, now_ms())
        .unwrap();
    // The next one is still waiting to be published.
    assert_eq!(send("unpublished")["rendered_text"], "Sent.");
    let unpublished = store.hub_room_outbox_head(now_ms()).unwrap().unwrap();
    assert_ne!(unpublished.outbox_seq, published.outbox_seq);

    // A message from another computer arrives naming a predecessor this
    // computer never received: the room gaps.
    let sql = rusqlite::Connection::open(&path).unwrap();
    let received: i64 = sql
        .query_row(
            "SELECT received_through FROM room_hub_subject WHERE room_id=?1",
            [room],
            |row| row.get(0),
        )
        .unwrap();
    let record = HubRoomRecord {
        event_id: "other-computer-read".into(),
        room_id: room.into(),
        origin_box: "00000000000000000000000000000002".into(),
        created_at: now_ms(),
        payload: HubRoomPayload::Read {
            n: 1,
            event_id: None,
        },
        reseed: None,
    };
    let delivery = HubRoomDelivery {
        stream_seq: gap_at,
        subject: hub_room_subject(room).unwrap(),
        wire: Vec::new(),
    };
    let opened = HubRoomOpen::Opened(record.clear(1, received as u64 + 1), Box::new(record));
    assert_eq!(
        store.hub_room_intake(&delivery, &opened, now_ms()).unwrap(),
        HubIntake::Gapped
    );
    // The unpublished post is never published.
    assert!(store.hub_room_outbox_head(now_ms()).unwrap().is_none());

    // The unpublished post ends rejected for the gap instead of reading as
    // sending. The hub already stored the published one, so the other
    // computers have it: it is settled as sent, not rejected.
    let rejection: (bool, Option<String>) = sql
        .query_row(
            "SELECT rejected=1,rejection_reason FROM room_hub_pending WHERE event_id=?1",
            [&unpublished.record.event_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(rejection, (true, Some("gapped".into())));
    let published_pending: i64 = sql
        .query_row(
            "SELECT count(*) FROM room_hub_pending WHERE event_id=?1",
            [&published.record.event_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        published_pending, 0,
        "the stored post no longer reads as sending"
    );
    let published_unsettled: i64 = sql
        .query_row(
            "SELECT count(*) FROM room_hub_request WHERE event_id=?1 AND outcome<>'committed'",
            [&published.record.event_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        published_unsettled, 0,
        "the stored post's request is not rejected"
    );

    // Past the grace period, twice: the sender has exactly one notice, for the
    // unpublished post, saying it won't be delivered, and none saying a post
    // may still arrive.
    let grace = prefrontal_base::bus::health::ROOM_CONSUMER_GRACE_MS;
    for _ in 0..2 {
        store
            .hub_room_notice_delayed_posts(unpublished.record.created_at + grace + 1, grace)
            .unwrap();
    }
    let told: Vec<String> = store
        .inbox_pending_items(&InboxTarget::Head(sender.into()))
        .unwrap()
        .into_iter()
        .filter(|item| item.family == "room_hub_delayed_post")
        .map(|item| serde_json::to_string(&item.notice.content).unwrap())
        .collect();
    assert!(
        !told.iter().any(|text| text.contains("may still arrive")),
        "{told:?}"
    );
    assert_eq!(told.len(), 1, "{told:?}");
    let unpublished_event = unpublished.record.event_id.as_str();
    assert!(
        told[0].contains(unpublished_event) && told[0].contains("won't be delivered"),
        "{told:?}"
    );
}

/// A post this computer already published (the hub stored it:
/// `hub_room_stamp` runs only on a publish ack or after finding the message on
/// the hub) reached the hub with `prev` set to the hub's head, so every other
/// computer applies it. A later gap here settles it as sent; telling its
/// sender that it won't be delivered and to post it again would make a second
/// copy.
#[test]
fn a_post_the_hub_stored_is_settled_as_sent_after_a_gap() {
    use prefrontal_core_store::inbox::InboxTarget;
    use prefrontal_core_store::room_hub::{
        hub_room_subject, HubRoomDelivery, HubRoomOpen, HubRoomPayload, HubRoomRecord,
    };

    let (store, path) = fresh_store_with_path("r6_hub_published_post_gap");
    let room = "rm_r6_published_post_gap";
    let sender = "ag_r6_published_post_sender";
    store
        .register_inbox_test_head(sender, "opencode", "member")
        .unwrap();
    create_channel_with_invitation(&store, room);
    let echo = || crate::room_hub_test_support::echo(&store, &path);
    assert_eq!(echo(), HubIntake::Applied);
    let send = |call_id: &str| {
        let mut input = first_post_params(room, "member");
        input["logicalCallId"] = json!(call_id);
        input["input"]["text"] = json!(format!("{call_id} post"));
        dispatch(Op::RoomsTool, input, &store, None, None)
            .unwrap()
            .value
    };
    send("confirmed");
    assert_eq!(echo(), HubIntake::Applied); // Enter.
    assert_eq!(echo(), HubIntake::Applied); // Post.
    let gap_at = store.hub_room_checkpoint().unwrap() + 2;
    assert_eq!(send("published")["rendered_text"], "Sent.");
    let published = store.hub_room_outbox_head(now_ms()).unwrap().unwrap();
    // The hub stored the post; its echo has not come back yet.
    store
        .hub_room_stamp(&published, gap_at + 3, now_ms())
        .unwrap();

    let sql = rusqlite::Connection::open(&path).unwrap();
    let received: i64 = sql
        .query_row(
            "SELECT received_through FROM room_hub_subject WHERE room_id=?1",
            [room],
            |row| row.get(0),
        )
        .unwrap();
    let record = HubRoomRecord {
        event_id: "other-computer-read".into(),
        room_id: room.into(),
        origin_box: "00000000000000000000000000000002".into(),
        created_at: now_ms(),
        payload: HubRoomPayload::Read {
            n: 1,
            event_id: None,
        },
        reseed: None,
    };
    let delivery = HubRoomDelivery {
        stream_seq: gap_at,
        subject: hub_room_subject(room).unwrap(),
        wire: Vec::new(),
    };
    let opened = HubRoomOpen::Opened(record.clear(1, received as u64 + 1), Box::new(record));
    assert_eq!(
        store.hub_room_intake(&delivery, &opened, now_ms()).unwrap(),
        HubIntake::Gapped
    );

    let event = published.record.event_id.as_str();
    let pending: i64 = sql
        .query_row(
            "SELECT count(*) FROM room_hub_pending WHERE event_id=?1",
            [event],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        pending, 0,
        "the stored post neither reads as sending nor as rejected"
    );
    let told: Vec<String> = store
        .inbox_pending_items(&InboxTarget::Head(sender.into()))
        .unwrap()
        .into_iter()
        .filter(|item| item.family == "room_hub_delayed_post")
        .map(|item| serde_json::to_string(&item.notice.content).unwrap())
        .filter(|text| text.contains(event))
        .collect();
    assert!(
        !told.iter().any(|text| text.contains("won't be delivered")),
        "the hub stored post {event} at seq {} and other computers apply it, but its sender \
         was told to post it again: {told:?}",
        gap_at + 3
    );
}

/// While an earlier message from another computer is held in the room's queue
/// (its key is not available yet), this computer publishes a post. The hub
/// stores it, every other computer applies it, and its echo comes back here,
/// where it is queued behind the held message: `received_through` already
/// covers it. The operator then releases the held messages, which faults the
/// room and deletes its queue, echo included. Nothing can echo the post after
/// that, so the fault must settle it as sent like any other write the hub
/// stored, with no "won't be delivered" notice, and a later repair must not
/// turn it into a rejection.
#[test]
fn a_post_whose_echo_was_queued_is_not_left_sending_after_a_release() {
    use prefrontal_core_store::inbox::InboxTarget;
    use prefrontal_core_store::room_hub::{
        hub_room_subject, HubRepairDisposition, HubRoomDelivery, HubRoomOpen,
    };
    use rusqlite::OptionalExtension;

    let (store, path) = fresh_store_with_path("r7_queued_echo_release");
    let room = "rm_r7_queued_echo_release";
    let sender = "ag_r7_queued_echo_sender";
    store
        .register_inbox_test_head(sender, "opencode", "member")
        .unwrap();
    create_channel_with_invitation(&store, room);
    let echo = || crate::room_hub_test_support::echo(&store, &path);
    assert_eq!(echo(), HubIntake::Applied);
    let send = |call_id: &str| {
        let mut input = first_post_params(room, "member");
        input["logicalCallId"] = json!(call_id);
        input["input"]["text"] = json!(format!("{call_id} post"));
        dispatch(Op::RoomsTool, input, &store, None, None)
            .unwrap()
            .value
    };
    send("confirmed");
    assert_eq!(echo(), HubIntake::Applied); // Enter.
    assert_eq!(echo(), HubIntake::Applied); // Post.

    // Another computer's message arrives that this computer cannot open yet.
    let held_at = store.hub_room_checkpoint().unwrap() + 1;
    let held = HubRoomDelivery {
        stream_seq: held_at,
        subject: hub_room_subject(room).unwrap(),
        wire: Vec::new(),
    };
    let unavailable = HubRoomOpen::KeyUnavailable {
        room_id: room.into(),
    };
    assert_eq!(
        store
            .hub_room_intake(&held, &unavailable, now_ms())
            .unwrap(),
        HubIntake::Held
    );

    // This computer's post is published and stored; its echo queues behind
    // the held message.
    assert_eq!(send("queued")["rendered_text"], "Sent.");
    let posted = store.hub_room_outbox_head(now_ms()).unwrap().unwrap();
    let event = posted.record.event_id.clone();
    assert_eq!(echo(), HubIntake::Queued);
    let sql = rusqlite::Connection::open(&path).unwrap();
    let stored_at: i64 = sql
        .query_row(
            "SELECT stream_seq FROM bus_outbox WHERE outbox_seq=?1 AND published_at IS NOT NULL",
            [posted.outbox_seq],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored_at as u64, held_at + 1);

    // The operator releases the held messages.
    assert!(store.hub_room_release_held(room, now_ms()).unwrap());
    let state = || -> Option<(bool, Option<String>)> {
        sql.query_row(
            "SELECT rejected=1,rejection_reason FROM room_hub_pending WHERE event_id=?1",
            [&event],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .unwrap()
    };
    let outcome = || -> String {
        sql.query_row(
            "SELECT outcome FROM room_hub_request WHERE event_id=?1",
            [&event],
            |row| row.get(0),
        )
        .unwrap()
    };
    let after_release = state();
    let in_room: i64 = sql
        .query_row(
            "SELECT count(*) FROM room_events WHERE room_id=?1 AND event_id=?2",
            [room, event.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        after_release, None,
        "the hub stored post {event} at seq {stored_at} and the other computers apply it, but \
         after the release it still has a pending row {after_release:?} (copies in this \
         computer's room: {in_room})"
    );
    assert_eq!(outcome(), "committed");
    let withdrawn: Vec<String> = store
        .inbox_pending_items(&InboxTarget::Head(sender.into()))
        .unwrap()
        .into_iter()
        .filter(|item| item.family == "room_hub_delayed_post")
        .map(|item| serde_json::to_string(&item.notice.content).unwrap())
        .filter(|text| text.contains(event.as_str()))
        .collect();
    assert!(withdrawn.is_empty(), "{withdrawn:?}");

    // Repair keeps this computer's room local; the stored post stays settled.
    assert_eq!(
        store.hub_room_repair(room, now_ms()).unwrap(),
        HubRepairDisposition::KeptLocal
    );
    assert_eq!(state(), None);
    assert_eq!(
        outcome(),
        "committed",
        "repair rejected a post the hub stored"
    );
}

#[test]
fn room_post_still_refuses_left_and_uninvited_callers() {
    let (store, path) = fresh_store_with_path("refused_first_post");
    let room = "rm_refused_first_post";
    create_channel_with_invitation(&store, room);
    crate::room_hub_test_support::make_local_fixture(&store, &path, room);
    for op in [Op::RoomsEnter, Op::RoomsLeave] {
        dispatch(
            op,
            json!({
                "harness": "opencode", "sessionId": "member", "roomId": room,
                "callerDirectory": prefrontal_test_support::scratch_root(),
            }),
            &store,
            None,
            None,
        )
        .unwrap();
    }
    let head = store.get_room(room).unwrap().unwrap().head_seq;

    let refused = |session| match dispatch(
        Op::RoomsTool,
        first_post_params(room, session),
        &store,
        None,
        None,
    ) {
        Ok(_) => panic!("post from {session} should be refused"),
        Err(error) => error,
    };
    let left = refused("member");
    assert_eq!(left.code, "forbidden");
    assert_eq!(left.message, "room post: channel is active but the caller is not present; enter the channel before posting; your post was NOT recorded");
    let outsider = refused("outsider");
    assert_eq!(outsider.code, "unknown_member");
    assert_eq!(
        outsider.message,
        format!(
            "room post: opencode:outsider is not a member of {room}; your post was NOT recorded"
        )
    );
    assert_eq!(store.get_room(room).unwrap().unwrap().head_seq, head);
}

#[test]
fn create_appends_events_only_after_the_hub_echo() {
    let (store, path) = fresh_store_with_path("create_events");
    crate::room_hub_test_support::attach(&store);
    let mut params = caller_params();
    params["title"] = json!("demo");
    params["invitees"] = json!([]);
    // A solo meeting needs an explicit quorum of 1: the default (2) is
    // structurally unreachable with zero invitees and the create guard
    // refuses it (its refusal has its own store tests).
    params["minQuorum"] = json!(1);
    let out = dispatch(
        Op::RoomsCreate,
        params,
        &store,
        None,
        Some("route".to_string()),
    )
    .unwrap();
    let room = out.value["roomId"].as_str().unwrap();
    assert_eq!(out.value["state"], "sending");
    assert!(store.get_room(room).unwrap().is_none());
    assert_eq!(
        crate::room_hub_test_support::echo(&store, &path),
        prefrontal_core_store::room_hub::HubIntake::Applied
    );
    let read = store
        .read(
            room,
            &RoomIdentity::new("opencode", "chair"),
            &ReadRoomInput {
                since_seq: 0,
                limit: None,
            },
        )
        .unwrap();
    assert!(!read.events.is_empty());
}

#[test]
fn addressed_invitees_refuse_bare_sessions_before_create_is_queued() {
    let (store, path) = fresh_store_with_path("addressed-invitees");
    crate::room_hub_test_support::attach(&store);
    store
        .register_inbox_test_head("registry-seat", "opencode", "ext-seat")
        .unwrap();
    let mut create = caller_params();
    create["roomId"] = json!("rm_addressed_invitees");
    create["mode"] = json!("channel");
    create["title"] = json!("addressed invitees");
    create["invitees"] = json!([
        {"agent_id": "registry-seat", "role": "member"},
        {"agent_id": "registry-seat", "role": "member"},
        {"session_id": "bare-session", "role": "member"}
    ]);
    let (_, outcomes) = decode_create_input(
        create.clone(),
        &store,
        &RoomIdentity::new("opencode", "chair"),
    )
    .unwrap();
    let mut validation = json!({});
    attach_invitee_outcomes(&mut validation, &outcomes, false).unwrap();
    assert_eq!(validation["invitees"][0]["seated"]["seated"], "seated");
    assert_eq!(validation["invitees"][0]["notice"]["notice"], "queued");
    assert_eq!(
        validation["invitees"][1]["seated"]["seated"],
        "already_member"
    );
    assert_eq!(validation["invitees"][1]["notice"]["notice"], "skipped");
    assert_eq!(validation["invitees"][2]["seated"]["seated"], "refused");
    assert_eq!(
        validation["invitees"][2]["seated"]["refusal"]["code"],
        "external_required"
    );
    let created = dispatch(Op::RoomsCreate, create, &store, None, None).unwrap();
    assert_eq!(created.value["state"], "sending");
    assert_eq!(
        crate::room_hub_test_support::echo(&store, &path),
        prefrontal_core_store::room_hub::HubIntake::Applied
    );
    let snapshot = store.get_room("rm_addressed_invitees").unwrap().unwrap();
    assert!(snapshot
        .members
        .iter()
        .any(|member| member.identity.session_id == "ext-seat"));
    assert!(!snapshot
        .members
        .iter()
        .any(|member| member.identity.session_id == "bare-session"));

    let invited = dispatch(
        Op::RoomsInvite,
        json!({
            "harness": "opencode", "sessionId": "chair",
            "callerDirectory": prefrontal_test_support::scratch_root().to_string_lossy(),
            "roomId": "rm_addressed_invitees",
            "invitee": {"session_id": "also-bare", "role": "member"}
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(invited.value["invitees"][0]["seated"]["seated"], "refused");
    assert_eq!(
        invited.value["invitees"][0]["seated"]["refusal"]["code"],
        "external_required"
    );
}

#[test]
fn create_and_membership_mutations_ignore_caller_clocks() {
    let (store, path) = fresh_store_with_path("membership_server_clocks");
    crate::room_hub_test_support::attach(&store);
    let directory = prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .to_string();
    let create = dispatch(
        Op::RoomsCreate,
        json!({
            "harness": "opencode", "sessionId": "chair",
            "callerDirectory": directory, "roomId": "rm_membership_clocks",
            "mode": "channel", "joinPolicy": "open", "title": "clocks",
            "invitees": [], "now": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(create.value["state"], "sending");
    assert!(
        store
            .hub_room_outbox_head(0)
            .unwrap()
            .unwrap()
            .record
            .created_at
            > 1
    );
    crate::room_hub_test_support::make_local_fixture(&store, &path, "rm_membership_clocks");

    let invite = dispatch(
        Op::RoomsInvite,
        json!({
            "harness": "opencode", "sessionId": "chair",
            "callerDirectory": directory, "roomId": "rm_membership_clocks",
            "invitee": {"identity": {"harness": "opencode", "sessionId": "member"}, "role": "member"},
            "now": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_server_timestamp(&invite, "invite");
    assert_server_timestamp(&invite, "enter");
    let enter = dispatch(
        Op::RoomsEnter,
        json!({
            "harness": "opencode", "sessionId": "member",
            "callerDirectory": directory, "roomId": "rm_membership_clocks", "now": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert!(enter.value["events"].as_array().unwrap().is_empty());

    for (op, session_id, kind) in [
        (Op::RoomsLeave, "member", "leave"),
        (Op::RoomsJoin, "guest", "joined"),
    ] {
        let out = dispatch(
            op,
            json!({
                "harness": "opencode", "sessionId": session_id,
                "callerDirectory": directory, "roomId": "rm_membership_clocks", "now": 1
            }),
            &store,
            None,
            None,
        )
        .unwrap();
        assert_server_timestamp(&out, kind);
    }

    seed_local_create(
        &store,
        json!({
            "harness": "opencode", "sessionId": "chair",
            "callerDirectory": directory, "roomId": "rm_rsvp_clock",
            "title": "rsvp", "minQuorum": 2,
            "invitees": [{"identity": {"harness": "opencode", "sessionId": "rsvp-member"}, "role": "member"}]
        }),
        None,
    );
    let rsvp = dispatch(
        Op::RoomsRsvp,
        json!({
            "harness": "opencode", "sessionId": "rsvp-member",
            "callerDirectory": directory, "roomId": "rm_rsvp_clock",
            "rsvp": "accepted", "now": 1
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    assert_server_timestamp(&rsvp, "rsvp");
}
