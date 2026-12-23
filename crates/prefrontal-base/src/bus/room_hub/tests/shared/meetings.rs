use super::*;
use prefrontal_core::rooms::store::RoomStore;
use prefrontal_core::rooms::{
    AdjournRoomInput, EnterRoomInput, RoomEventKind, RoomRsvp, RoomSignalInput, RsvpRoomInput,
    SignalKind, StartPolicy,
};
use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;

const CHAIR: &str = "agent_cccccccc";

#[tokio::test]
async fn hub_meeting_lifecycle_and_hand_obligations_reach_only_the_holder() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "chair");
    let b_db = Database::new(&dir, "member");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let fleet = Fleet::new();
    let chair = chair();
    let member = RoomIdentity::new("opencode", "member");
    for (store, local_box) in [(&a, BOX), (&b, REPLICA)] {
        for (agent_id, seat, holder) in [(CHAIR, &chair, BOX), (AGENT, &member, REPLICA)] {
            // A non-holder can still have the former process's residence before retirement.
            store
                .register_inbox_test_head(agent_id, &seat.harness, &seat.session_id)
                .unwrap();
            store
                .record_entorhinal_residence(&EntorhinalResidence {
                    agent_id: agent_id.into(),
                    status: if holder == local_box {
                        "held_here"
                    } else {
                        "held_elsewhere"
                    }
                    .into(),
                    holder: None,
                    holder_box: Some(holder.into()),
                    holder_name: None,
                    epoch: 5,
                    observed_at_ms: 1000,
                })
                .unwrap();
        }
    }
    let meeting = |room: &str, now, policy| {
        let mut seat = RoomInviteeInput::member(&member.harness, &member.session_id);
        seat.agent_id = Some(AGENT.into());
        CreateRoomInput {
            room_id: Some(room.into()),
            chair_agent_id: Some(CHAIR.into()),
            min_quorum: Some(2),
            start_policy: Some(policy),
            now: Some(now),
            ..CreateRoomInput::meeting(room, vec![seat])
        }
    };
    let room = "rm_hub_meeting";
    a.admit_room_create(&chair, &meeting(room, 1000, StartPolicy::StartWithout))
        .unwrap();
    sync(&fleet, &a, &b).await;
    stage(
        &b,
        room,
        HubRoomCommand::Rsvp {
            caller: member.clone(),
            input: RsvpRoomInput {
                rsvp: RoomRsvp::Accepted,
                now: Some(1010),
            },
        },
        1010,
    );
    sync(&fleet, &b, &a).await;
    assert_eq!(a.hub_room_stage_deadlines(1011).unwrap(), 1);
    sync(&fleet, &a, &b).await;
    let starting = lifecycle_targets(&a_db, &b_db, &a, room, RoomEventKind::Starting);
    assert_eq!(a.hub_room_stage_deadlines(1012).unwrap(), 1);
    sync(&fleet, &a, &b).await;

    for (store, other, caller, now) in [(&a, &b, &chair, 1020), (&b, &a, &member, 1030)] {
        stage(
            store,
            room,
            HubRoomCommand::Enter {
                caller: caller.clone(),
                input: EnterRoomInput {
                    now: Some(now),
                    last_route: None,
                    send_id: None,
                },
            },
            now,
        );
        sync(&fleet, store, other).await;
    }
    stage(
        &b,
        room,
        HubRoomCommand::Signal {
            caller: member.clone(),
            operator: None,
            input: RoomSignalInput {
                kind: SignalKind::RequestStage,
                seq: None,
                note: None,
                send_id: None,
                now: Some(1040),
            },
        },
        1040,
    );
    sync(&fleet, &b, &a).await;
    let hand_obligations = [
        a_db.count("SELECT count(*) FROM room_hand_obligation WHERE agent_id='agent_cccccccc'"),
        b_db.count("SELECT count(*) FROM room_hand_obligation"),
    ];

    stage(
        &a,
        room,
        HubRoomCommand::Adjourn {
            chair: chair.clone(),
            input: AdjournRoomInput {
                minutes: None,
                now: Some(1050),
            },
        },
        1050,
    );
    sync(&fleet, &a, &b).await;
    let adjourned = lifecycle_targets(&a_db, &b_db, &a, room, RoomEventKind::Adjourn);

    let room = "rm_cancelled_hub_meeting";
    a.admit_room_create(&chair, &meeting(room, 5000, StartPolicy::Cancel))
        .unwrap();
    sync(&fleet, &a, &b).await;
    let deadline = a.get_room(room).unwrap().unwrap().room.start_deadline_at;
    assert_eq!(a.hub_room_stage_deadlines(deadline + 1).unwrap(), 1);
    sync(&fleet, &a, &b).await;
    let cancelled = lifecycle_targets(&a_db, &b_db, &a, room, RoomEventKind::Cancelled);

    assert_eq!(
        ([starting, adjourned, cancelled], hand_obligations),
        (std::array::from_fn(|_| [vec![CHAIR.to_owned()], vec![AGENT.to_owned()]]), [1, 0]),
        "every lifecycle notice belongs on its member's holder, and the hand only on the chair's holder",
    );
}

fn stage(store: &AlfonsoCoreStore, room: &str, command: HubRoomCommand, now: i64) {
    store.admit_room_state(room, command, now).unwrap().unwrap();
}

async fn sync(fleet: &Fleet, sender: &AlfonsoCoreStore, other: &AlfonsoCoreStore) {
    while fleet.publish(sender).await.unwrap() {}
    let frame = fleet.frames().pop().unwrap().1;
    for store in [sender, other] {
        assert_eq!(fleet.receive_new(store).await, [HubIntake::Applied]);
        assert_eq!(
            receive_room_delivery(store, &fleet.vault, &fleet.codec, &frame, 100_001)
                .await
                .unwrap(),
            HubIntake::Ignored
        );
    }
}

fn lifecycle_targets(
    a: &Database,
    b: &Database,
    store: &AlfonsoCoreStore,
    room: &str,
    kind: RoomEventKind,
) -> [Vec<String>; 2] {
    let seq = transcript(store, room)
        .into_iter()
        .find(|event| event.kind == kind)
        .unwrap()
        .seq;
    [a, b].map(|db| {
        db.sql.prepare(
            "SELECT target_id FROM inbox_item WHERE family='room_lifecycle'
             AND json_extract(source_json,'$.room_id')=?1 AND json_extract(source_json,'$.event_seq')=?2",
        ).unwrap().query_map(params![room, seq], |row| row.get::<_, String>(0))
            .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap()
    })
}
