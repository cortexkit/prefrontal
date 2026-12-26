use super::*;

mod board_proposals;
use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core::rooms::{
    EnterRoomInput, JoinPolicy, RoomEventKind, RoomMemberRole, RoomRsvp, RoomState, RoomStore,
    RoomStoreErrorCode,
};
use prefrontal_core_store::room_hub::{
    HubWakeResidence, HubWakeScan, HubWriteReply, HubWriteState,
};
use prefrontal_core_store::{OperatorRoomCaller, OperatorRoomMutationAction, RoomMemberTarget};
use serde_json::json;

fn create_input(room: &str, mode: RoomKind, invitees: Vec<RoomInviteeInput>) -> CreateRoomInput {
    CreateRoomInput {
        room_id: Some(room.into()),
        mode,
        join_policy: if mode == RoomKind::Channel {
            JoinPolicy::Open
        } else {
            JoinPolicy::InviteOnly
        },
        now: Some(100),
        ..CreateRoomInput::meeting(room, invitees)
    }
}

fn create(store: &AlfonsoCoreStore, room: &str, invitees: Vec<RoomInviteeInput>) -> HubWriteReply {
    let RoomPostAdmission::Echoed(reply) = store
        .admit_room_create(&chair(), &create_input(room, RoomKind::Channel, invitees))
        .unwrap()
    else {
        panic!("create must be queued")
    };
    assert_eq!(reply.room_id, room);
    assert_eq!(reply.state, HubWriteState::Sending);
    reply
}

fn operator() -> OperatorRoomCaller {
    OperatorRoomCaller {
        device: RoomIdentity::new("observer", "device"),
        display_name: "The person".into(),
    }
}

fn invite(identity: RoomIdentity, agent: Option<&str>) -> RoomInviteeInput {
    RoomInviteeInput {
        identity,
        agent_id: agent.map(str::to_owned),
        display_name: None,
        role: RoomMemberRole::Member,
        last_route: None,
    }
}

fn bind_agent(db: &Database, id: &str, identity: &RoomIdentity, box_id: &str) {
    db.sql.execute("INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
              VALUES (?1,?1,'fixture','assistant',?2,?3,json_object('session',?4),1,'live',100,100)", params![id,box_id,identity.harness,identity.session_id]).unwrap();
}

async fn settle(
    fleet: &Fleet,
    sender: &AlfonsoCoreStore,
    a: &AlfonsoCoreStore,
    b: &AlfonsoCoreStore,
) {
    while fleet.publish(sender).await.unwrap() {}
    fleet.receive_new(a).await;
    fleet.receive_new(b).await;
}

fn state(store: &AlfonsoCoreStore, room: &str, command: HubRoomCommand, now: i64) {
    assert_eq!(
        store
            .admit_room_state(room, command, now)
            .unwrap()
            .unwrap()
            .state,
        HubWriteState::Sending
    );
}

fn assert_parity(
    a: &AlfonsoCoreStore,
    b: &AlfonsoCoreStore,
    a_db: &Database,
    b_db: &Database,
    room: &str,
) {
    assert_eq!(a_db.records(room), b_db.records(room));
    assert_eq!(transcript(a, room), transcript(b, room));
    for (index, (n, _, _)) in a_db.records(room).iter().enumerate() {
        assert_eq!(*n, index as i64 + 1);
    }
}

fn name_agent(db: &Database, agent: &str, name: &str) {
    assert_eq!(
        db.sql
            .execute(
                "UPDATE agent_identity_replica_agent SET name=?2 WHERE agent_id=?1",
                params![agent, name]
            )
            .unwrap(),
        1
    );
}

fn register_named_chair(store: &AlfonsoCoreStore, db: &Database, name: &str) {
    let chair = chair();
    store
        .register_inbox_test_head(AGENT, &chair.harness, &chair.session_id)
        .unwrap();
    name_agent(db, AGENT, name);
}

fn stored_chair_name(db: &Database, room: &str) -> Option<String> {
    db.sql
        .query_row(
            "SELECT display_name FROM room_members WHERE room_id=?1 AND agent_id=?2",
            params![room, AGENT],
            |row| row.get(0),
        )
        .unwrap()
}

fn assert_chair_inbox_wake(store: &AlfonsoCoreStore) {
    let listing = store.inbox_listing(AGENT, 100_001).unwrap();
    let post = listing
        .entries
        .iter()
        .find(|entry| entry.item.family == "room_post")
        .expect("the chair should receive a room post fold");
    assert_eq!(post.item.notice.attention, Attention::Wake);
}

fn enter_at(now: i64) -> EnterRoomInput {
    EnterRoomInput {
        last_route: None,
        send_id: None,
        now: Some(now),
    }
}

#[test]
fn creator_mention_wakes_in_a_local_room() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let db = Database::new(&dir, "local-chair-mention");
    let store = db.open(BOX);
    let room = "rm_local_chair_mention";
    let author = RoomIdentity::new("opencode", "author");
    register_named_chair(&store, &db, "Creator");
    bind_agent(&db, REMOVED, &author, BOX);
    let input = CreateRoomInput {
        chair_agent_id: Some(AGENT.into()),
        ..create_input(
            room,
            RoomKind::Channel,
            vec![invite(author.clone(), Some(REMOVED))],
        )
    };
    let context = RoomAnnounceContext {
        caller: chair(),
        caller_directory: "/fixture".into(),
    };
    with_room_announce_context(&context, || store.create_room_with_events(&chair(), &input))
        .unwrap();
    store
        .enter_with_events(room, &author, &enter_at(3_000))
        .unwrap();
    store
        .admit_room_post(
            room,
            &author,
            &post_input("@Creator review", 7_000),
            false,
            None,
            &[],
        )
        .unwrap();
    assert_chair_inbox_wake(&store);
    assert_eq!(stored_chair_name(&db, room).as_deref(), Some("Creator"));
}

#[tokio::test]
async fn creator_name_is_replicated_by_hub_create() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "creator-name-origin");
    let b_db = Database::new(&dir, "creator-name-replica");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let fleet = Fleet::new();
    let room = "rm_hub_creator_name";
    register_named_chair(&a, &a_db, "Creator");
    let input = CreateRoomInput {
        chair_agent_id: Some(AGENT.into()),
        ..create_input(room, RoomKind::Channel, vec![])
    };
    assert!(matches!(
        a.admit_room_create(&chair(), &input).unwrap(),
        RoomPostAdmission::Echoed(_)
    ));
    settle(&fleet, &a, &a, &b).await;
    assert_parity(&a, &b, &a_db, &b_db, room);
    for db in [&a_db, &b_db] {
        assert_eq!(stored_chair_name(db, room).as_deref(), Some("Creator"));
    }

    let author = RoomIdentity::new("opencode", "replica-author");
    state(
        &b,
        room,
        HubRoomCommand::Join {
            caller: author.clone(),
            agent_id: None,
            input: enter_at(3_000),
            operator: None,
        },
        3_000,
    );
    settle(&fleet, &b, &a, &b).await;
    pending_id(
        b.admit_room_post(
            room,
            &author,
            &post_input("@Creator review", 7_000),
            false,
            None,
            &[],
        )
        .unwrap(),
    );
    settle(&fleet, &b, &a, &b).await;
    assert_parity(&a, &b, &a_db, &b_db, room);
    let event = transcript(&b, room).pop().unwrap();
    assert_eq!(event.kind, RoomEventKind::Post);
    assert_eq!(event.body["mentions"], json!([chair()]));
}

#[tokio::test]
async fn creator_mention_wakes_on_hub_replica_with_blank_seat_and_after_rename() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "creator-mention-origin");
    let b_db = Database::new(&dir, "creator-mention-holder");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let fleet = Fleet::new();
    let room = "rm_hub_creator_mention";
    let author = RoomIdentity::new("opencode", "author");
    bind_agent(&a_db, REMOVED, &author, BOX);
    // Create the room before loading the chair in the registry so the stored chair name is blank.
    channel(
        &a,
        room,
        Some(AGENT),
        vec![invite(author.clone(), Some(REMOVED))],
    );
    fleet.drain(&a).await;
    assert_eq!(fleet.receive_new(&a).await, [HubIntake::Applied]);
    fleet.receive_new(&b).await;
    register_named_chair(&a, &a_db, "Creator");
    register_named_chair(&b, &b_db, "Creator");
    for store in [&a, &b] {
        store.hub_room_box_id(100).unwrap();
        store.hub_room_record_wake_start(0).unwrap();
    }
    assert_eq!(stored_chair_name(&b_db, room), None);
    state(
        &a,
        room,
        HubRoomCommand::Enter {
            caller: author.clone(),
            input: enter_at(3_000),
        },
        3_000,
    );
    settle(&fleet, &a, &a, &b).await;

    for (name, now) in [("Creator", 7_000), ("Renamed", 11_000)] {
        // The sender's registry keeps the original name after the holder receives the rename.
        name_agent(&b_db, AGENT, name);
        pending_id(
            a.admit_room_post(
                room,
                &author,
                &post_input(&format!("@{name} review"), now),
                false,
                None,
                &[],
            )
            .unwrap(),
        );
        settle(&fleet, &a, &a, &b).await;
        assert_parity(&a, &b, &a_db, &b_db, room);
        let event = transcript(&b, room).pop().unwrap();
        assert_eq!(event.kind, RoomEventKind::Post);
        assert_eq!(event.body["mentions"], json!([]));
        for store in [&a, &b] {
            let (_, through) = store
                .hub_room_wake_batch(HubWakeScan::Full, "", 64)
                .unwrap();
            store
                .hub_room_resolve_wakes(
                    &[(
                        AGENT.into(),
                        HubWakeResidence::Held {
                            holder_box: REPLICA.into(),
                            generation: 1,
                        },
                    )],
                    through,
                    None,
                    100_001,
                )
                .unwrap();
        }
        let wake: bool = b_db
            .sql
            .query_row(
                "SELECT wake FROM room_post_fanout WHERE room_id=?1 AND seq=?2 AND agent_id=?3",
                params![room, event.seq, AGENT],
                |row| row.get(0),
            )
            .unwrap();
        assert!(wake, "@{name} must mark the chair's fold as a wake");
        assert_eq!(a_db.count("SELECT count(*) FROM room_post_fanout"), 0);
        b.drain_room_post_fanout(10).unwrap();
        assert_chair_inbox_wake(&b);
    }
}
#[tokio::test]
async fn queued_create_post_and_state_echoes_share_one_order_and_durable_outcomes() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "writer");
    let b_db = Database::new(&dir, "replica");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let fleet = Fleet::new();
    let room = "rm_live_writes";
    let other = "rm_second_chat";
    let participant = RoomIdentity::new("opencode", "participant");
    bind_agent(&b_db, REMOVED, &participant, REPLICA);
    let reply = create(&a, room, vec![invite(participant.clone(), Some(REMOVED))]);
    create(&a, other, vec![]);
    assert!(transcript(&a, room).is_empty());
    assert!(a
        .admit_room_create(&chair(), &create_input(room, RoomKind::Channel, vec![]))
        .is_err());
    let mut input = post_input("offline text", 2_000);
    input.send_id = Some("mobile-1".into());
    let post = || {
        a.admit_room_post(room, &chair(), &input, false, None, &[])
            .unwrap()
    };
    let id = pending_id(post());
    assert_eq!(pending_id(post()), id);
    let other_id = pending_id(
        a.admit_room_post(other, &chair(), &input, false, None, &[])
            .unwrap(),
    );
    assert_ne!(id, other_id);
    let pending = a.room_pending_writes(room, &chair()).unwrap();
    assert_eq!(pending[0].event_id, id);
    assert_eq!(pending[0].state, HubWriteState::Sending);
    settle(&fleet, &a, &a, &b).await;
    assert_eq!(a_db.records(room)[0].1, reply.event_id);
    assert_parity(&a, &b, &a_db, &b_db, room);
    let RoomPostAdmission::Echoed(committed) = post() else {
        panic!("a retry must recover the committed outcome")
    };
    assert_eq!(committed.state, HubWriteState::Committed);
    assert_eq!(committed.event_id, id);
    assert_eq!(fleet.records(room).await.len(), 2);
    // A rejected entry normally leaves only a receipt. Insert a hidden entry
    // row directly to check that it cannot make the participant present.
    for db in [&a_db, &b_db] {
        db.sql.execute("INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,
            body_json,created_at,event_id,hub_seq,hub_state,author_agent_id)
            VALUES (?1,4,'enter','member',?2,?3,'{}',2500,'inert-enter-fixture',2,'inert',?4)",
            params![room,participant.harness,participant.session_id,REMOVED]).unwrap();
    }
    state(
        &b,
        room,
        HubRoomCommand::Enter {
            caller: participant.clone(),
            input: EnterRoomInput {
                last_route: None,
                send_id: None,
                now: None,
            },
        },
        3_000,
    );
    settle(&fleet, &b, &a, &b).await;
    assert_eq!(
        transcript(&b, room).last().unwrap().kind,
        RoomEventKind::Enter
    );
    assert_eq!(transcript(&b, room).last().unwrap().seq, 5);
    state(
        &a,
        room,
        HubRoomCommand::Role {
            member: participant.clone(),
            previous: RoomMemberRole::Member,
            role: RoomMemberRole::Chair,
        },
        4_000,
    );
    settle(&fleet, &a, &a, &b).await;
    for db in [&a_db, &b_db] {
        assert_eq!(db.count("SELECT count(*) FROM room_members WHERE agent_id='agent_bbbbbbbb' AND role='chair'"), 1);
    }
    state(
        &a,
        room,
        HubRoomCommand::Role {
            member: participant.clone(),
            previous: RoomMemberRole::Chair,
            role: RoomMemberRole::Member,
        },
        4_001,
    );
    state(
        &a,
        room,
        HubRoomCommand::Leave {
            caller: participant.clone(),
            agent_id: Some(REMOVED.into()),
            operator: None,
        },
        4_002,
    );
    state(
        &a,
        room,
        HubRoomCommand::Remove {
            target: RoomMemberTarget::AgentId(REMOVED.into()),
            operator: operator(),
        },
        4_003,
    );
    state(
        &a,
        room,
        HubRoomCommand::Policy {
            policy: JoinPolicy::InviteOnly,
        },
        4_004,
    );
    let mut late = post_input("urgent from removed member", 5_000);
    late.send_id = Some("late".into());
    let rejected_id = pending_id(
        b.admit_room_post(room, &participant, &late, true, None, &[])
            .unwrap(),
    );
    settle(&fleet, &a, &a, &b).await;
    settle(&fleet, &b, &a, &b).await;
    assert_parity(&a, &b, &a_db, &b_db, room);
    for db in [&a_db, &b_db] {
        assert_eq!(
            db.count("SELECT count(*) FROM room_events WHERE hub_state='inert' AND kind='post'"),
            1
        );
        assert_eq!(
            db.count("SELECT count(*) FROM room_members WHERE agent_id='agent_bbbbbbbb'"),
            0
        );
        assert_eq!(db.count("SELECT count(*) FROM rooms WHERE room_id='rm_live_writes' AND join_policy='invite_only'"), 1);
    }
    drop(b);
    let b = b_db.open(REPLICA);
    let RoomPostAdmission::Echoed(rejected) = b
        .admit_room_post(room, &participant, &late, true, None, &[])
        .unwrap()
    else {
        panic!("a retry must recover the rejected outcome")
    };
    assert_eq!(rejected.state, HubWriteState::Rejected);
    assert_eq!(rejected.event_id, rejected_id);
    assert_eq!(rejected.reason.as_deref(), Some("unknown_member"));
    let clock = prefrontal_core_store::InjectedClock::set(100_000 + 86_400_000 - 1);
    for _ in 0..2 {
        let pending = b.room_pending_writes(room, &participant).unwrap();
        assert_eq!(pending[0].state, HubWriteState::Rejected);
        assert_eq!(pending[0].reason, rejected.reason);
    }
    assert!(b.room_pending_writes(room, &chair()).unwrap().is_empty());
    clock.set_now(100_000 + 86_400_000);
    assert!(b
        .room_pending_writes(room, &participant)
        .unwrap()
        .is_empty());
    assert!(!fleet.publish(&b).await.unwrap());
}

#[tokio::test]
async fn a_channel_burst_is_dated_so_that_every_computer_accepts_it() {
    use HubIntake::Applied;

    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "writer");
    let b_db = Database::new(&dir, "replica");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let fleet = Fleet::new();
    let room = "rm_channel_burst";
    let author = chair();
    let participant = RoomIdentity::new("opencode", "participant");
    bind_agent(&a_db, REMOVED, &participant, BOX);
    create(&a, room, vec![invite(participant.clone(), Some(REMOVED))]);
    settle(&fleet, &a, &a, &b).await;
    state(
        &a,
        room,
        HubRoomCommand::Enter {
            caller: participant.clone(),
            input: enter_at(3_000),
        },
        3_000,
    );
    settle(&fleet, &a, &a, &b).await;

    let start = 200_000;
    let send = |store: &AlfonsoCoreStore, member: &RoomIdentity, text: &str, at| {
        store.admit_room_post(room, member, &post_input(text, at), false, None, &[])
    };
    let assert_limited = |at: i64, retry_after: i64| {
        let refused = send(&a, &author, "one too many", at).unwrap_err().error;
        assert_eq!(refused.code, RoomStoreErrorCode::RateLimited);
        assert_eq!(refused.retry_after_ms, Some(retry_after));
    };
    // None of these has come back from the hub when the next one is written.
    for n in 1..=8 {
        pending_id(send(&a, &author, &format!("answer {n}"), start).unwrap());
    }
    assert_limited(start, 2_000);
    assert_limited(start + 1_999, 1);
    pending_id(send(&a, &participant, "another author", start).unwrap());
    pending_id(send(&a, &author, "answer 9", start + 2_000).unwrap());

    while fleet.publish(&a).await.unwrap() {}
    for store in [&a, &b] {
        assert_eq!(fleet.receive_new(store).await, [Applied; 10]);
    }
    assert_parity(&a, &b, &a_db, &b_db, room);
    // The rule on arrival refuses two posts of one author that are less than
    // two seconds apart, so the times are what makes them pass it.
    let times = |member: &RoomIdentity| -> Vec<i64> {
        transcript(&b, room)
            .into_iter()
            .filter(|event| {
                event.kind == RoomEventKind::Post
                    && event.author.as_member_key().as_ref() == Some(member)
            })
            .map(|event| event.created_at)
            .collect()
    };
    let expected: Vec<i64> = (0..9).map(|n| start + n * 2_000).collect();
    assert_eq!(times(&author), expected);
    assert_eq!(times(&participant), [start]);

    // Posts that have arrived count as well.
    assert_limited(start + 2_000, 2_000);
    pending_id(send(&a, &author, "answer 10", start + 4_000).unwrap());

    // The person's other computer can have a clock that runs an hour ahead.
    // Its post must not keep the author from posting here until then.
    let hour = 3_600_000;
    pending_id(send(&b, &author, "from the other computer", start + hour).unwrap());
    while fleet.publish(&b).await.unwrap() {}
    assert_eq!(fleet.receive_new(&a).await, [Applied]);
    pending_id(send(&a, &author, "answer 11", start + 30_000).unwrap());
}

#[tokio::test]
async fn channel_backlog_and_bursts_use_enqueue_time_on_each_replica() {
    use HubIntake::{Applied, Rejected};

    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "writer");
    let b_db = Database::new(&dir, "replica");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let fleet = Fleet::new();
    let room = "rm_channel_backlog";
    let author = chair();
    let participant = RoomIdentity::new("opencode", "participant");
    let colleague = RoomIdentity::new("opencode", "colleague");
    let other_authors = [(&participant, REMOVED), (&colleague, "agent_cccccccc")];
    for (member, id) in other_authors {
        bind_agent(&a_db, id, member, BOX);
    }
    create(
        &a,
        room,
        other_authors
            .map(|(member, id)| invite(member.clone(), Some(id)))
            .to_vec(),
    );
    settle(&fleet, &a, &a, &b).await;
    for (member, _) in other_authors {
        state(
            &a,
            room,
            HubRoomCommand::Enter {
                caller: member.clone(),
                input: EnterRoomInput {
                    last_route: None,
                    send_id: None,
                    now: None,
                },
            },
            3_000,
        );
    }
    settle(&fleet, &a, &a, &b).await;

    let start = 200_000;
    let end = start + 3_600_000;
    // A version that doesn't keep an author's posts apart dates each one when it is
    // written. Its records must be judged alike on every computer.
    let enqueue = |store: &AlfonsoCoreStore, db: &Database, member, text, at| {
        let id = pending_id(
            store
                .admit_room_post(room, member, &post_input(text, at), false, None, &[])
                .unwrap(),
        );
        for waiting in ["room_hub_pending", "bus_outbox"] {
            db.sql
                .execute(
                    &format!(
                        "UPDATE {waiting} SET payload_json=json_set(payload_json,'$.created_at',?1)
                         WHERE json_extract(payload_json,'$.event_id')=?2"
                    ),
                    params![at, id],
                )
                .unwrap();
        }
        id
    };
    let backlog = [
        (&author, "first delayed post", start, Applied),
        (&participant, "different author", start, Applied),
        (&colleague, "third author", start, Applied),
        (&author, "inside the cooldown", start + 1_999, Rejected),
        (&author, "at the cooldown boundary", start + 2_000, Applied),
        (&author, "an hour later", end, Applied),
        (&participant, "also an hour later", end, Applied),
        (
            &author,
            "just before a post already delivered",
            end + 2_001,
            Rejected,
        ),
    ];
    let mut expected_rejections = Vec::new();
    for (member, text, at, expected) in backlog {
        let id = enqueue(&a, &a_db, member, text, at);
        if expected == Rejected {
            expected_rejections.push((id, "rate_limited".to_owned()));
        }
    }

    // Let the other box publish newer posts from the same author before the backlog.
    // The nearest post to the last queued entry isn't the last one in hub order.
    enqueue(
        &b,
        &b_db,
        &author,
        "arrives before the nearby earlier post",
        end + 4_000,
    );
    enqueue(&b, &b_db, &author, "written much later", end + 7_200_000);
    let flush_at = end + 7_201_000;
    for (sender, expected) in [
        (&b, vec![Applied, Applied]),
        (&a, backlog.map(|(_, _, _, expected)| expected).to_vec()),
    ] {
        while publish_room_head(sender, &fleet.hub, &fleet.vault, &fleet.codec, flush_at)
            .await
            .unwrap()
        {}
        assert_eq!(fleet.receive_new_at(&a, flush_at).await, expected);
        assert_eq!(fleet.receive_new_at(&b, flush_at + 60_000).await, expected);
    }

    let rejected: Vec<(String, String)> = a_db
        .sql
        .prepare(
            "SELECT event_id,rejection_reason FROM room_hub_pending WHERE room_id=?1
             AND rejected=1 ORDER BY local_seq",
        )
        .unwrap()
        .query_map([room], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(rejected, expected_rejections);
    assert_parity(&a, &b, &a_db, &b_db, room);
}

#[tokio::test]
async fn operator_create_and_cross_box_push_survive_before_dispatch_restart() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "operator-origin");
    let b_db = Database::new(&dir, "post-origin");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    b.hub_room_box_id(99).unwrap();
    let fleet = Fleet::new();
    let room = "rm_operator_live";
    let author = RoomIdentity::new("opencode", "author");
    bind_agent(&b_db, AGENT, &author, REPLICA);
    let input = create_input(
        room,
        RoomKind::Channel,
        vec![invite(author.clone(), Some(AGENT))],
    );
    let response = a
        .mutate_operator_room(
            OperatorRoomMutationAction::Create(&input),
            None,
            &operator(),
        )
        .unwrap();
    assert_eq!(response["reply"]["state"], "sending");
    assert!(a.get_room(room).unwrap().is_none());
    settle(&fleet, &a, &a, &b).await;
    assert_parity(&a, &b, &a_db, &b_db, room);
    assert_eq!(b_db.records(room).len(), 3);
    let text = "@operator Please review this.";
    let id = pending_id(
        b.admit_room_post(room, &author, &post_input(text, 7_000), false, None, &[])
            .unwrap(),
    );
    assert!(fleet.publish(&b).await.unwrap());
    assert_eq!(fleet.receive_new(&a).await, vec![HubIntake::Applied]);
    assert_eq!(fleet.receive_new(&b).await, vec![HubIntake::Applied]);
    drop(a);
    let a = a_db.open(BOX);
    let intents = a.hub_room_push_intents(10).unwrap();
    assert_eq!(intents.len(), 1);
    assert!(b.hub_room_push_intents(10).unwrap().is_empty());
    assert_eq!(intents[0].2["events"][0]["body"]["text"], json!(text));
    assert_eq!(a_db.records(room).last().unwrap().1, id);
    assert!(fleet.receive_new(&a).await.is_empty());
    a.hub_room_finish_push(room, intents[0].1).unwrap();
    assert!(a.hub_room_push_intents(10).unwrap().is_empty());
}

#[tokio::test]
async fn stale_deadline_release_cannot_release_the_new_grant() {
    use prefrontal_core::rooms::{GrantStageInput, RsvpRoomInput};
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "meeting-origin");
    let b_db = Database::new(&dir, "second-driver");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let fleet = Fleet::new();
    let room = "rm_deadlines_live";
    let x = RoomIdentity::new("pi", "x");
    let y = RoomIdentity::new("pi", "y");
    let input = CreateRoomInput {
        chair_agent_id: Some(AGENT.into()),
        min_quorum: Some(1),
        stage_timeout_ms: Some(20),
        ..create_input(
            room,
            RoomKind::Meeting,
            vec![invite(x.clone(), None), invite(y.clone(), None)],
        )
    };
    assert!(matches!(
        a.admit_room_create(&chair(), &input).unwrap(),
        RoomPostAdmission::Echoed(_)
    ));
    settle(&fleet, &a, &a, &b).await;
    a_db.sql.execute("INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES (?1,'unclaimed',1,100)", [AGENT]).unwrap();
    for member in [&x, &y] {
        state(
            &a,
            room,
            HubRoomCommand::Rsvp {
                caller: member.clone(),
                input: RsvpRoomInput {
                    rsvp: RoomRsvp::Accepted,
                    now: None,
                },
            },
            200,
        );
    }
    settle(&fleet, &a, &a, &b).await;
    assert_eq!(b.hub_room_stage_deadlines(300).unwrap(), 0);
    assert_eq!(a.hub_room_stage_deadlines(300).unwrap(), 1);
    settle(&fleet, &a, &a, &b).await;
    assert_eq!(a.hub_room_stage_deadlines(301).unwrap(), 1);
    settle(&fleet, &a, &a, &b).await;
    assert_eq!(
        a.get_room(room).unwrap().unwrap().room.state,
        RoomState::Active
    );
    for member in [&x, &y] {
        state(
            &a,
            room,
            HubRoomCommand::Enter {
                caller: member.clone(),
                input: EnterRoomInput {
                    last_route: None,
                    send_id: None,
                    now: None,
                },
            },
            310,
        );
    }
    let grant = |target: RoomIdentity| HubRoomCommand::GrantStage {
        caller: chair(),
        input: GrantStageInput {
            target,
            send_id: None,
            expected_lease_generation: None,
            ack_seq: None,
            watermark_seq: None,
            now: None,
        },
    };
    state(&a, room, grant(x.clone()), 320);
    settle(&fleet, &a, &a, &b).await;
    assert_eq!(a.get_room(room).unwrap().unwrap().stage.unwrap().holder, x);
    b_db.sql.execute("INSERT INTO entorhinal_residence(agent_id,status,holder_box,epoch,observed_at_ms) VALUES (?1,'held_here',?2,2,340)", params![AGENT,REPLICA]).unwrap();
    assert_eq!(a.hub_room_stage_deadlines(341).unwrap(), 1);
    assert_eq!(b.hub_room_stage_deadlines(341).unwrap(), 1);
    settle(&fleet, &a, &a, &b).await;
    state(&a, room, grant(y.clone()), 342);
    settle(&fleet, &a, &a, &b).await;
    settle(&fleet, &b, &a, &b).await;
    assert_parity(&a, &b, &a_db, &b_db, room);
    assert_eq!(b.get_room(room).unwrap().unwrap().stage.unwrap().holder, y);
    assert_eq!(
        transcript(&a, room)
            .iter()
            .filter(|event| event.kind == RoomEventKind::StageRelease)
            .count(),
        1
    );
}

#[tokio::test]
async fn a_promoted_request_survives_a_seat_move_and_the_old_address_can_rejoin() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "promoter");
    let b_db = Database::new(&dir, "promotion-replica");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let fleet = Fleet::new();
    let room = "rm_seat_move";
    create(&a, room, vec![]);
    settle(&fleet, &a, &a, &b).await;
    let mut input = post_input("before the promotion", 2_000);
    input.send_id = Some("durable".into());
    let event_id = pending_id(
        a.admit_room_post(room, &chair(), &input, false, None, &[])
            .unwrap(),
    );
    assert!(a
        .set_room_member_agent_id(room, &chair(), Some(AGENT))
        .unwrap());
    bind_agent(&a_db, AGENT, &chair(), BOX);
    settle(&fleet, &a, &a, &b).await;
    let RoomPostAdmission::Echoed(post) = a
        .admit_room_post(room, &chair(), &input, false, None, &[])
        .unwrap()
    else {
        panic!("promotion must preserve the outcome")
    };
    assert_eq!(post.event_id, event_id);
    assert_eq!(post.state, HubWriteState::Committed);
    let destination = RoomIdentity::new("opencode", "moved-chair");
    for store in [&a, &b] {
        state(
            store,
            room,
            HubRoomCommand::Seat {
                from: chair(),
                to: destination.clone(),
                agent_id: AGENT.into(),
                promote: false,
            },
            4_000,
        );
    }
    settle(&fleet, &a, &a, &b).await;
    settle(&fleet, &b, &a, &b).await;
    state(
        &b,
        room,
        HubRoomCommand::Join {
            caller: chair(),
            agent_id: None,
            input: EnterRoomInput {
                last_route: None,
                send_id: None,
                now: None,
            },
            operator: None,
        },
        5_000,
    );
    settle(&fleet, &b, &a, &b).await;
    assert_parity(&a, &b, &a_db, &b_db, room);
    for store in [&a, &b] {
        let snapshot = store.get_room(room).unwrap().unwrap();
        assert_eq!(snapshot.members.len(), 2);
        assert!(snapshot
            .members
            .iter()
            .any(|m| m.identity == destination && m.agent_id.as_deref() == Some(AGENT)));
        assert!(snapshot
            .members
            .iter()
            .any(|m| m.identity == chair() && m.agent_id.is_none()));
    }
    let stamped: String = b_db
        .sql
        .query_row(
            "SELECT author_agent_id FROM room_events WHERE event_id=?1",
            [event_id],
            |row| row.get(0),
        )
        .unwrap();
    assert!(stamped.is_empty());
}

#[test]
fn pending_invite_uses_the_deployed_hub_invite_schema() {
    use prefrontal_core::rooms::{InviteRoomInput, PENDING_ROOM_SEAT_HARNESS};

    // The deployed reader deserializes an Invite's RoomIdentity as two
    // camelCase string fields, without restricting the harness name.
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct DeployedRecord {
        event_id: String,
        room_id: String,
        origin_box: String,
        created_at: i64,
        payload: DeployedPayload,
    }
    #[derive(serde::Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case")]
    enum DeployedPayload {
        State { command: DeployedCommand },
    }
    #[derive(serde::Deserialize)]
    #[serde(tag = "command", rename_all = "snake_case")]
    enum DeployedCommand {
        Invite { input: DeployedInvite },
    }
    #[derive(serde::Deserialize)]
    struct DeployedInvite {
        invitee: DeployedInvitee,
    }
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct DeployedInvitee {
        identity: DeployedIdentity,
        agent_id: String,
    }
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct DeployedIdentity {
        harness: String,
        session_id: String,
    }

    let record = HubRoomRecord {
        event_id: "ev_test_invite".into(),
        room_id: "rm_deployed_invite".into(),
        origin_box: BOX.into(),
        created_at: 300,
        reseed: None,
        payload: HubRoomPayload::State {
            command: Box::new(HubRoomCommand::Invite {
                caller: chair(),
                operator: None,
                input: InviteRoomInput {
                    invitee: invite(
                        RoomIdentity::new(PENDING_ROOM_SEAT_HARNESS, AGENT),
                        Some(AGENT),
                    ),
                    request_id: None,
                    now: None,
                },
            }),
        },
    };
    let decoded: DeployedRecord =
        serde_json::from_slice(&serde_json::to_vec(&record).unwrap()).unwrap();
    assert_eq!(
        (
            decoded.event_id,
            decoded.room_id,
            decoded.origin_box,
            decoded.created_at
        ),
        (
            record.event_id,
            record.room_id,
            record.origin_box,
            record.created_at
        )
    );
    let DeployedPayload::State {
        command: DeployedCommand::Invite { input },
    } = decoded.payload;
    assert_eq!(input.invitee.agent_id, AGENT);
    assert_eq!(input.invitee.identity.harness, PENDING_ROOM_SEAT_HARNESS);
    assert_eq!(input.invitee.identity.session_id, AGENT);
}

#[tokio::test]
async fn remote_invites_rekey_on_the_holder_after_catch_up() {
    use prefrontal_core::rooms::{InviteRoomInput, PENDING_ROOM_SEAT_HARNESS};
    use prefrontal_core_store::{
        entorhinal_residence::EntorhinalResidence,
        room_hub::{HubWakeResidence, HubWakeScan},
    };

    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "invite-origin");
    let b_db = Database::new(&dir, "invite-holder");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    b.hub_room_box_id(100).unwrap();
    for (store, status) in [(&a, "held_elsewhere"), (&b, "held_here")] {
        store
            .record_entorhinal_residence(&EntorhinalResidence {
                agent_id: AGENT.into(),
                status: status.into(),
                holder: Some(REPLICA.into()),
                holder_box: Some(REPLICA.into()),
                holder_name: None,
                epoch: 1,
                observed_at_ms: 100,
            })
            .unwrap();
    }
    let real = RoomIdentity::new("opencode", "the-holders-session");
    b.register_inbox_test_head(AGENT, &real.harness, &real.session_id)
        .unwrap();
    b_db.sql
        .execute("UPDATE agent SET name=?1 WHERE agent_id=?1", [AGENT])
        .unwrap();
    drop(b);

    let fleet = Fleet::new();
    let pending = RoomIdentity::new(PENDING_ROOM_SEAT_HARNESS, AGENT);
    let remote = || RoomInviteeInput {
        display_name: Some(AGENT.into()),
        ..invite(pending.clone(), Some(AGENT))
    };
    for (room, mode) in [
        ("rm_remote_create", "create"),
        ("rm_remote_tool", "tool"),
        ("rm_remote_operator", "operator"),
    ] {
        if mode == "create" {
            a.mutate_operator_room(
                OperatorRoomMutationAction::Create(&create_input(
                    room,
                    RoomKind::Channel,
                    vec![remote()],
                )),
                None,
                &operator(),
            )
            .unwrap();
        } else {
            create(&a, room, Vec::new());
            assert!(fleet.publish(&a).await.unwrap());
            assert_eq!(fleet.receive_new(&a).await, [HubIntake::Applied]);
            let input = InviteRoomInput {
                invitee: remote(),
                request_id: None,
                now: None,
            };
            if mode == "operator" {
                a.mutate_operator_room(
                    OperatorRoomMutationAction::Invite(room, &input),
                    None,
                    &operator(),
                )
                .unwrap();
            } else {
                state(
                    &a,
                    room,
                    HubRoomCommand::Invite {
                        caller: chair(),
                        input,
                        operator: None,
                    },
                    200,
                );
            }
        }
        assert!(fleet.publish(&a).await.unwrap());
        assert_eq!(fleet.receive_new(&a).await, [HubIntake::Applied]);
        let view = a.get_room(room).unwrap().unwrap();
        assert_eq!(
            view.members
                .iter()
                .find(|m| m.identity == pending)
                .unwrap()
                .rsvp,
            RoomRsvp::Invited
        );
        assert!(!view.entered_members.contains(&pending));
        assert!(a.hub_room_outbox_head(100_000).unwrap().is_none());
    }

    let room = "rm_remote_tool";
    pending_id(
        a.admit_room_post(
            room,
            &chair(),
            &post_input(&format!("@{AGENT} please review"), 7_000),
            false,
            None,
            &[],
        )
        .unwrap(),
    );
    assert!(fleet.publish(&a).await.unwrap());
    fleet.receive_new(&a).await;

    let b = b_db.open(REPLICA);
    let catch_up = fleet.receive_new(&b).await;
    assert!(catch_up.iter().all(|result| *result == HubIntake::Applied));
    let (_, through) = b.hub_room_wake_batch(HubWakeScan::Full, "", 64).unwrap();
    b.hub_room_record_wake_start(0).unwrap();
    b.hub_room_resolve_wakes(
        &[(
            AGENT.into(),
            HubWakeResidence::Held {
                holder_box: REPLICA.into(),
                generation: 1,
            },
        )],
        through,
        None,
        100_001,
    )
    .unwrap();
    assert_eq!(
        b_db.count(
            "SELECT count(*) FROM room_post_fanout WHERE agent_id='agent_aaaaaaaa' AND wake=1"
        ),
        1
    );
    assert!(!b
        .get_room(room)
        .unwrap()
        .unwrap()
        .entered_members
        .contains(&real));
    for identity in [&pending, &real] {
        assert!(b
            .admit_room_post(
                room,
                identity,
                &post_input("not joined", 7_000),
                false,
                None,
                &[]
            )
            .is_err());
        assert_eq!(
            b.ack(
                room,
                identity,
                &prefrontal_core::rooms::AckRoomInput {
                    ack_seq: 1,
                    watermark_seq: None,
                    now: None,
                }
            )
            .unwrap_err()
            .code
            .as_str(),
            "unknown_member"
        );
    }

    drop(b);
    let b = b_db.open(REPLICA);
    assert!(fleet.receive_new(&b).await.is_empty());
    let (_, original) = fleet.frames().into_iter().next().unwrap();
    assert_eq!(
        receive_room_delivery(&b, &fleet.vault, &fleet.codec, &original, 100_002)
            .await
            .unwrap(),
        HubIntake::Ignored
    );
    settle(&fleet, &b, &a, &b).await;
    for room in ["rm_remote_create", "rm_remote_tool", "rm_remote_operator"] {
        let records = fleet.records(room).await;
        assert_eq!(records.iter().filter(|record| matches!(&record.payload, HubRoomPayload::State { command } if matches!(command.as_ref(), HubRoomCommand::Seat { .. }))).count(), 1);
        assert_parity(&a, &b, &a_db, &b_db, room);
        let view = a.get_room(room).unwrap().unwrap();
        assert_eq!(
            view.members
                .iter()
                .find(|m| m.identity == real)
                .unwrap()
                .rsvp,
            RoomRsvp::Accepted
        );
        assert!(view.entered_members.contains(&real));
        assert!(!view.members.iter().any(|m| m.identity.is_pending_seat()));
    }
}

#[tokio::test]
async fn upgraded_holder_repairs_an_invite_below_its_checkpoint_once() {
    use prefrontal_core::rooms::PENDING_ROOM_SEAT_HARNESS;
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;

    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "invite-sender");
    let b_db = Database::new(&dir, "upgraded-holder");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let actual = RoomIdentity::new("opencode", "the-session-after-upgrade");
    b.register_inbox_test_head(AGENT, &actual.harness, &actual.session_id)
        .unwrap();
    b.record_entorhinal_residence(&EntorhinalResidence {
        agent_id: AGENT.into(),
        status: "held_here".into(),
        holder: Some(REPLICA.into()),
        holder_box: Some(REPLICA.into()),
        holder_name: None,
        epoch: 1,
        observed_at_ms: 100,
    })
    .unwrap();
    drop(b);

    let fleet = Fleet::new();
    let room = "rm_invite_consumed_before_upgrade";
    let pending = RoomIdentity::new(PENDING_ROOM_SEAT_HARNESS, AGENT);
    create(&a, room, vec![invite(pending.clone(), Some(AGENT))]);
    // Applying without a daemon identity skips the holder follow-up, just as
    // the old reader applied the invitation without reserving a Seat.
    let old = prefrontal_core_store::open_migrated_for_tests(&b_db.descriptor).unwrap();
    settle(&fleet, &a, &a, &old).await;
    let checkpoint = old.hub_room_checkpoint().unwrap();
    assert!(checkpoint > 0);
    assert_eq!(b_db.count("SELECT count(*) FROM room_hub_pending"), 0);
    assert!(old
        .get_room(room)
        .unwrap()
        .unwrap()
        .members
        .iter()
        .any(|m| m.identity == pending));
    drop(old);

    let b = b_db.open(REPLICA);
    assert_eq!(b.hub_room_checkpoint().unwrap(), checkpoint);
    assert!(fleet.receive_new(&b).await.is_empty());
    b.hub_room_repair_pending_seats(100_001).unwrap();
    b.hub_room_repair_pending_seats(100_002).unwrap();
    assert_eq!(b_db.count("SELECT count(*) FROM room_hub_pending"), 1);
    settle(&fleet, &b, &a, &b).await;
    b.hub_room_repair_pending_seats(100_003).unwrap();
    assert!(b.hub_room_outbox_head(100_003).unwrap().is_none());
    assert_eq!(fleet.records(room).await.len(), 2);
    assert_parity(&a, &b, &a_db, &b_db, room);
    assert!(a
        .get_room(room)
        .unwrap()
        .unwrap()
        .members
        .iter()
        .any(|m| m.identity == actual));
}

#[tokio::test]
async fn moved_invitee_is_seated_by_the_new_holder_with_the_same_effect_id() {
    use prefrontal_core::rooms::PENDING_ROOM_SEAT_HARNESS;
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;

    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "new-holder");
    let b_db = Database::new(&dir, "previous-holder");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let claim = |store: &AlfonsoCoreStore, box_id: &str, status: &str, epoch: i64| {
        store
            .record_entorhinal_residence(&EntorhinalResidence {
                agent_id: AGENT.into(),
                status: status.into(),
                holder: Some(box_id.into()),
                holder_box: Some(box_id.into()),
                holder_name: None,
                epoch,
                observed_at_ms: 100,
            })
            .unwrap();
    };
    claim(&b, REPLICA, "held_here", 1);
    b.register_inbox_test_head(AGENT, "opencode", "old-session")
        .unwrap();
    let fleet = Fleet::new();
    let room = "rm_move_before_seat";
    create(
        &a,
        room,
        vec![invite(
            RoomIdentity::new(PENDING_ROOM_SEAT_HARNESS, AGENT),
            Some(AGENT),
        )],
    );
    settle(&fleet, &a, &a, &b).await;
    let effect = b
        .hub_room_outbox_head(100_000)
        .unwrap()
        .unwrap()
        .record
        .event_id;

    claim(&b, BOX, "held_elsewhere", 2);
    claim(&a, BOX, "held_here", 2);
    a.register_inbox_test_head(AGENT, "opencode", "new-session")
        .unwrap();
    assert!(fleet.publish(&b).await.unwrap());
    assert!(b.hub_room_outbox_head(100_001).unwrap().is_none());
    assert_eq!(
        fleet.records(room).await.len(),
        1,
        "the former holder did not send its draft"
    );
    a.hub_room_repair_pending_seats(100_001).unwrap();
    assert_eq!(
        a.hub_room_outbox_head(100_002)
            .unwrap()
            .unwrap()
            .record
            .event_id,
        effect
    );
    settle(&fleet, &a, &a, &b).await;
    assert_eq!(fleet.records(room).await.len(), 2);
    assert_parity(&a, &b, &a_db, &b_db, room);
    let new_session = RoomIdentity::new("opencode", "new-session");
    assert!(b
        .get_room(room)
        .unwrap()
        .unwrap()
        .members
        .iter()
        .any(|m| m.identity == new_session));
}

#[tokio::test]
/// A room member with no registry agent receives no hub wake.
async fn valid_echo_fans_out_only_to_local_holders() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "local-holder");
    let b_db = Database::new(&dir, "replica");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let fleet = Fleet::new();
    let room = "rm_guest_live";
    let guest = RoomIdentity::new("opencode", "guest-session");
    let local = RoomIdentity::new("opencode", "local-agent");
    bind_agent(&a_db, AGENT, &local, BOX);
    bind_agent(&b_db, AGENT, &local, REPLICA);
    name_agent(&a_db, AGENT, "Local");
    name_agent(&b_db, AGENT, "Local");
    let input = create_input(
        room,
        RoomKind::Channel,
        vec![
            RoomInviteeInput {
                display_name: Some("Guest".into()),
                ..invite(guest, None)
            },
            RoomInviteeInput {
                display_name: Some("Local".into()),
                ..invite(local, Some(AGENT))
            },
        ],
    );
    a.mutate_operator_room(
        OperatorRoomMutationAction::Create(&input),
        None,
        &operator(),
    )
    .unwrap();
    assert!(a.get_room(room).unwrap().is_none());
    settle(&fleet, &a, &a, &b).await;
    pending_id(
        a.admit_room_post(
            room,
            &operator().device,
            &post_input("@Guest @Local please review", 7_000),
            false,
            Some(&operator()),
            &[],
        )
        .unwrap(),
    );
    settle(&fleet, &a, &a, &b).await;
    assert_parity(&a, &b, &a_db, &b_db, room);
    for store in [&a, &b] {
        store.hub_room_box_id(100).unwrap();
        store.hub_room_record_wake_start(0).unwrap();
        let (_, through) = store
            .hub_room_wake_batch(prefrontal_core_store::room_hub::HubWakeScan::Full, "", 64)
            .unwrap();
        store
            .hub_room_resolve_wakes(
                &[(
                    AGENT.into(),
                    prefrontal_core_store::room_hub::HubWakeResidence::Held {
                        holder_box: BOX.into(),
                        generation: 1,
                    },
                )],
                through,
                None,
                100_000,
            )
            .unwrap();
    }
    assert_eq!(
        a_db.count(
            "SELECT count(*) FROM room_post_fanout WHERE agent_id='agent_aaaaaaaa' AND wake=1"
        ),
        1
    );
    assert_eq!(b_db.count("SELECT count(*) FROM room_post_fanout"), 0);
    assert_eq!(
        a_db.count("SELECT count(*) FROM effect_intent WHERE target_session='guest-session'"),
        0
    );
    assert_eq!(
        b_db.count("SELECT count(*) FROM effect_intent WHERE target_session='guest-session'"),
        0
    );
}
