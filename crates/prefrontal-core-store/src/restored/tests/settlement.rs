use super::*;

#[test]
fn restored_sleep_only_holds_fonsos_for_this_computers_replacement_verdict() {
    use crate::{
        inbox::{DndLayerKey, MoveHoldOwner},
        replaced_computer::{Replacement, ReplacementState},
    };

    let root = ScratchDir::new("restored-replacement-sleep");
    let live_path = root.join("destination/store.db");
    let live = store(&live_path);
    let active = Replacement {
        id: "10".repeat(16),
        by: Some("Other computer".into()),
        at_ms: 20,
        state: ReplacementState::Replaced,
    };
    for (name, same, source_verdict, here, expected) in [
        ("elsewhere", false, true, None, false),
        ("here", false, false, Some(live_path.as_path()), true),
        ("same", true, true, None, true),
    ] {
        let backup = store(&root.join(format!("{name}/store.db")));
        backup
            .seed_board_boot_agent_for_tests("head", "chat", crate::agent_registry::AgentRole::Head)
            .unwrap();
        if source_verdict {
            backup
                .observe_computer_replacement(active.clone(), 22)
                .unwrap();
        }
        if same {
            backup
                .with_conn(|conn| {
                    conn.execute(
                        "DELETE FROM inbox_move_hold_claim WHERE claim='replaced'",
                        [],
                    )
                })
                .unwrap();
        }
        if here.is_some() {
            live.observe_computer_replacement(active.clone(), 23)
                .unwrap();
        }
        backup
            .put_to_rest_areas(&restored(same, here), &[Area::Inbox], &mut |_| {})
            .unwrap();
        assert_eq!(
            backup.active_computer_replacement().unwrap().is_some(),
            expected,
            "{name}"
        );
        let woke = backup
            .inbox_dnd_clear_for(
                &DndLayerKey::MoveHold("head".into()),
                41,
                MoveHoldOwner::Person,
            )
            .unwrap();
        let claims: Vec<_> = woke.held_by.iter().map(|hold| hold.claim).collect();
        assert_eq!(
            claims,
            if expected {
                vec![MoveHoldOwner::Replaced]
            } else {
                vec![]
            },
            "{name}"
        );
    }
}

#[test]
fn a_local_room_can_deliver_new_posts_after_a_reserved_delivery_is_abandoned() {
    let root = ScratchDir::new("restored-room-reservation");
    let backup = store(&root.join("store.db"));
    seed(&backup);
    backup.with_conn(|conn| conn.execute_batch(
        "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,
             delivery_mode,phase,created_at_ms) VALUES ('inbox-room','send-room','head','local-head','wake','broca','{}',1,'prompt','sending',25);
         UPDATE room_members SET inbox_claimed_attempt_id='inbox-room',inbox_claimed_through_seq=10,
              ack_cursor=4,served_seq=5,inbox_delivered_seq=6 WHERE room_id='local';"
    )).unwrap();
    backup
        .put_to_rest_areas(&restored(false, None), &[Area::Inbox], &mut |_| {})
        .unwrap();
    assert_eq!(
        scalar::<String>(
            &backup,
            "SELECT phase FROM inbox_attempt WHERE attempt_id='inbox-room'"
        ),
        "abandoned"
    );
    let positions = backup.with_conn(|conn| conn.query_row(
        "SELECT inbox_claimed_attempt_id,inbox_claimed_through_seq,ack_cursor,served_seq,inbox_delivered_seq
         FROM room_members WHERE room_id='local'", [],
        |r| Ok((r.get::<_,Option<String>>(0)?, r.get::<_,i64>(1)?, r.get::<_,i64>(2)?, r.get::<_,i64>(3)?, r.get::<_,i64>(4)?)),
    )).unwrap();
    assert_eq!(positions, (None, 0, 4, 5, 6));
}

#[test]
fn the_phones_registered_here_survive_restore_in_both_modes() {
    let catalog: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../prefrontal-core-module/engram-catalog.json"
    ))
    .unwrap();
    let excluded: BTreeSet<_> = catalog["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["entry_id"] == "prefrontal/store")
        .unwrap()["exclude_tables"]
        .as_array()
        .unwrap()
        .iter()
        .map(|name| name.as_str().unwrap())
        .collect();
    let decided = classes::HERE_IN_BOTH_MODES
        .iter()
        .chain(classes::NOT_IN_BACKUP_GONE)
        .copied()
        .collect();
    assert_eq!(excluded, decided);

    let root = ScratchDir::new("restored-phone-registration");
    let here_path = root.join("here/store.db");
    let here = store(&here_path);
    here.with_conn(|conn| {
        conn.execute_batch(
            "INSERT INTO push_sender_key_ack(phone_fingerprint,key_id,acknowledged_at)
              VALUES ('phone','0123456789abcdef',22);
          INSERT INTO push_phone_seal_key(phone_fingerprint,seal_key,noted_at)
              VALUES ('phone',lower(hex(zeroblob(32))),23);
          INSERT INTO push_phone_absence(phone_fingerprint,missing_since_ms) VALUES ('phone',24);",
        )
    })
    .unwrap();
    for same in [false, true] {
        let backup = store(&root.join(format!("copy-{same}/store.db")));
        backup
            .put_to_rest_areas(&restored(same, Some(&here_path)), &[], &mut |_| {})
            .unwrap();
        assert_eq!(
            scalar::<i64>(
                &backup,
                "SELECT acknowledged_at FROM push_sender_key_ack WHERE phone_fingerprint='phone'"
            ),
            22
        );
        assert_eq!(
            scalar::<i64>(
                &backup,
                "SELECT noted_at FROM push_phone_seal_key WHERE phone_fingerprint='phone'"
            ),
            23
        );
        assert_eq!(
            scalar::<i64>(
                &backup,
                "SELECT missing_since_ms FROM push_phone_absence WHERE phone_fingerprint='phone'"
            ),
            24
        );
    }
}

#[test]
fn local_meetings_waiting_to_start_are_cancelled_without_a_post_or_wake() {
    let root = ScratchDir::new("restored-local-meetings");
    let backup = store(&root.join("store.db"));
    seed(&backup);
    backup.with_conn(|conn| conn.execute_batch(
        "UPDATE rooms SET state='convened',next_driver_at=39 WHERE room_id='local';
         INSERT INTO rooms(room_id,title,created_by_harness,created_by_session_id,state,min_quorum,
              start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,max_meeting_lifetime_ms,
              start_policy,created_at,updated_at,state_changed_at,next_driver_at)
         VALUES ('starting','Starting','broca','local','starting',1,1,1,1,1,1,'manual',1,1,1,39),
                ('active','Active','broca','local','active',1,1,1,1,1,1,'manual',1,1,1,39);
         INSERT INTO room_members(room_id,member_key,harness,session_id,role,rsvp,created_at,updated_at,agent_id)
         VALUES ('starting','local-seat','broca','local','member','yes',1,1,'local-head');"
    )).unwrap();
    backup
        .put_to_rest_areas(&restored(false, None), &[Area::Rooms], &mut |_| {})
        .unwrap();
    assert_eq!(scalar::<i64>(&backup, "SELECT count(*) FROM rooms WHERE room_id IN('local','starting') AND state='cancelled' AND next_driver_at IS NULL"), 2);
    assert_eq!(
        scalar::<String>(&backup, "SELECT state FROM rooms WHERE room_id='active'"),
        "active"
    );
    assert_eq!(
        scalar::<String>(
            &backup,
            "SELECT event_id FROM room_events WHERE room_id='local'"
        ),
        "local-post"
    );
    assert_eq!(
        scalar::<i64>(
            &backup,
            "SELECT count(*) FROM room_events WHERE room_id IN('local','starting')"
        ),
        1
    );
    assert_eq!(scalar::<i64>(&backup, "SELECT count(*) FROM inbox_item"), 0);
}

#[test]
fn a_same_computer_restore_rewinds_the_bus_to_the_backups_acknowledgement() {
    use crate::bus_reader_position::ReaderStream;

    let root = ScratchDir::new("restored-bus-positions");
    for same in [true, false] {
        let backup = store(&root.join(format!("{same}/store.db")));
        backup
            .note_bus_reader_positions(&[(ReaderStream::Event, 16)])
            .unwrap();
        backup
            .put_to_rest_areas(&restored(same, None), &[], &mut |_| {})
            .unwrap();
        let expected = if same {
            vec![(ReaderStream::Event, 16)]
        } else {
            vec![]
        };
        assert_eq!(backup.bus_reader_positions().unwrap(), expected);
        assert_eq!(backup.pending_bus_reader_rewinds().unwrap(), expected);
    }
}
