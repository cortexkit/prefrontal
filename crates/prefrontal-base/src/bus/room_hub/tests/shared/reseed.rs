use super::*;
use prefrontal_core::rooms::{RoomEventKind, RoomMemberRole};
use prefrontal_core_store::room_hub::{HubRepairDisposition, HubRoomReseed};

const ROOM: &str = "rm_reseed";
const FREE: &str = "rm_reseed_free";
const OLD: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const NEW: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

struct Setup {
    a: AlfonsoCoreStore,
    b: AlfonsoCoreStore,
    a_db: Database,
    b_db: Database,
    old: Fleet,
    _dir: tempfile::TempDir,
}

impl Setup {
    async fn new() -> Self {
        let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let a_db = Database::new(&dir, "reseed-a");
        let b_db = Database::new(&dir, "reseed-b");
        let a = a_db.open(BOX);
        let b = b_db.open(REPLICA);
        for store in [&a, &b] {
            store.hub_room_box_id(1).unwrap().unwrap();
            store.hub_room_observe_hub(Some((OLD, 1)), 1).unwrap();
        }
        let old = Fleet::new();
        channel(&a, ROOM, None, vec![]);
        old.drain(&a).await;
        old.receive_new(&a).await;
        old.receive_new(&b).await;
        assert_eq!(a_db.mode(ROOM), "hub");
        assert_eq!(a_db.records(ROOM), b_db.records(ROOM));
        Self {
            a,
            b,
            a_db,
            b_db,
            old,
            _dir: dir,
        }
    }

    fn moved(&self) -> Fleet {
        move_to_new(&self.a);
        move_to_new(&self.b);
        Fleet::new()
    }
}

fn move_to_new(store: &AlfonsoCoreStore) {
    store.hub_room_observe_hub(Some((NEW, 2)), 50_000).unwrap();
}

fn ids(db: &Database) -> Vec<String> {
    db.records(ROOM).into_iter().map(|(_, id, _)| id).collect()
}

fn assert_seeded(db: &Database, store: &AlfonsoCoreStore) {
    assert_eq!(store.hub_room_reseed_remaining().unwrap(), 0);
    let state: (String, Option<String>) = db
        .sql
        .query_row(
            "SELECT seeded_hub_id,reseeding_hub_id FROM room_hub_store",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(state, (NEW.to_owned(), None));
}

async fn race(new: &Fleet, winner: &AlfonsoCoreStore, loser: &AlfonsoCoreStore) {
    assert!(new.stage(winner).await);
    assert!(new.stage(loser).await);
    assert!(new.publish(winner).await.unwrap());
    // The loser reads an empty subject, then hits the real first-writer guard.
    new.hub.hide_next_head.store(true, Ordering::Relaxed);
    assert!(new.publish(loser).await.unwrap());
    assert_eq!(new.hub.conflicts.load(Ordering::Relaxed), 1);
    assert_eq!(new.frames().len(), 1);
    assert!(!new.stage(loser).await);
    new.drain(winner).await;
    new.receive_new(winner).await;
    new.receive_new(loser).await;
    assert_eq!(
        new.records(ROOM)
            .await
            .iter()
            .filter(|r| r.claims_subject())
            .count(),
        1
    );
}

#[tokio::test]
async fn reseed_two_claimants_keep_identical_stable_event_ids() {
    let setup = Setup::new().await;
    let before = ids(&setup.a_db);
    let old_seed = setup.old.records(ROOM).await.remove(0).event_id;
    let new = setup.moved();
    assert_eq!(setup.b_db.mode(ROOM), "seeding");
    assert!(setup
        .b
        .bus_health()
        .unwrap()
        .room_hub_reseed
        .unwrap()
        .contains("1 rooms left"));
    race(&new, &setup.a, &setup.b).await;
    assert_ne!(new.records(ROOM).await.remove(0).event_id, old_seed);
    assert_eq!(setup.a_db.mode(ROOM), "hub");
    assert_eq!(setup.b_db.mode(ROOM), "hub");
    assert_eq!(ids(&setup.a_db), before);
    assert_eq!(ids(&setup.b_db), before);
    assert_eq!(setup.a_db.records(ROOM), setup.b_db.records(ROOM));
    assert_seeded(&setup.a_db, &setup.a);
    assert_seeded(&setup.b_db, &setup.b);
}

#[tokio::test]
async fn reseed_loser_applies_landed_suffix() {
    let setup = Setup::new().await;
    let post = pending_id(post_at_fence(&setup.a, ROOM, "landed on old hub", 10_000));
    setup.old.drain(&setup.a).await;
    setup.old.receive_new(&setup.a).await;
    assert!(!ids(&setup.b_db).contains(&post));
    let new = setup.moved();
    race(&new, &setup.a, &setup.b).await;
    assert_eq!(setup.b_db.mode(ROOM), "hub");
    assert_eq!(ids(&setup.b_db).last(), Some(&post));
    assert_eq!(setup.a_db.records(ROOM), setup.b_db.records(ROOM));
    assert_eq!(transcript(&setup.a, ROOM), transcript(&setup.b, ROOM));
}

fn stage_role(setup: &Setup, before: RoomMemberRole, after: RoomMemberRole, at: i64) {
    let record = HubRoomRecord {
        event_id: hub_room_event_id(ROOM, REPLICA, "fixture-role", &at.to_string()),
        room_id: ROOM.into(),
        origin_box: REPLICA.into(),
        created_at: at,
        payload: HubRoomPayload::State {
            command: Box::new(HubRoomCommand::Role {
                member: chair(),
                previous: before,
                role: after,
            }),
        },
        reseed: None,
    };
    setup.b.hub_room_enqueue(&record).unwrap();
}

async fn replay_copy(new: &Fleet, store: &AlfonsoCoreStore) {
    let job = store.hub_room_next_repair().unwrap().unwrap();
    let mut last = 0;
    for (_, frame) in new.frames() {
        if frame.subject == job.subject {
            last = frame.stream_seq;
            receive_repair_room_delivery(store, &new.vault, &new.codec, &job, &frame, 110_000)
                .await
                .unwrap();
        }
    }
    assert_ne!(last, 0);
    assert!(store.hub_room_finish_repair(&job, last, 120_000).unwrap());
    new.receive_new(store).await;
}

#[tokio::test]
async fn reseed_extra_posts_carry_original_author_time_and_cursor_and_one_state_notice() {
    let setup = Setup::new().await;
    let first = pending_id(post_at_fence(&setup.b, ROOM, "extra one", 10_000));
    let second = pending_id(post_at_fence(&setup.b, ROOM, "extra two", 13_000));
    stage_role(
        &setup,
        RoomMemberRole::Chair,
        RoomMemberRole::Member,
        14_000,
    );
    setup.old.drain(&setup.b).await;
    setup.old.receive_new(&setup.b).await;
    let extras: Vec<_> = transcript(&setup.b, ROOM)
        .into_iter()
        .filter(|e| e.kind == RoomEventKind::Post)
        .collect();
    assert_eq!(extras.len(), 2);
    setup
        .b_db
        .sql
        .execute(
            "INSERT INTO room_operator_read_position(room_id,read_seq,updated_at) VALUES (?1,?2,?3)
         ON CONFLICT(room_id) DO UPDATE SET read_seq=excluded.read_seq",
            params![ROOM, extras[1].seq, 15_000],
        )
        .unwrap();
    let new = setup.moved();
    race(&new, &setup.a, &setup.b).await;
    assert_eq!(setup.b_db.mode(ROOM), "seeding");
    assert!(!setup.b.hub_room_finish_carried_posts(15_000).unwrap());
    let intervening = pending_id(post_at_fence(&setup.a, ROOM, "new hub first", 60_000));
    assert!(new.publish(&setup.a).await.unwrap());
    new.drain(&setup.b).await;
    replay_copy(&new, &setup.b).await;
    new.receive_new(&setup.a).await;
    let events = transcript(&setup.b, ROOM);
    assert_eq!(events, transcript(&setup.a, ROOM));
    assert_eq!(setup.a_db.records(ROOM), setup.b_db.records(ROOM));
    let carried: Vec<_> = events
        .iter()
        .filter(|e| e.body.get("carried").is_some())
        .collect();
    assert_eq!(carried.len(), 2);
    for ((old, new), old_id) in extras.iter().zip(&carried).zip([&first, &second]) {
        assert_eq!(new.author, old.author);
        assert_eq!(new.created_at, old.created_at);
        assert_eq!(new.body["text"], old.body["text"]);
        assert_eq!(new.body["carried"]["eventId"], old_id.as_str());
        assert_eq!(new.body["carried"]["previousHubId"], OLD);
    }
    assert_eq!(
        ids(&setup.b_db)
            .iter()
            .filter(|id| **id == intervening)
            .count(),
        1
    );
    assert!(
        events
            .iter()
            .find(|e| e.body["text"] == "new hub first")
            .unwrap()
            .seq
            < carried[0].seq
    );
    assert_eq!(
        setup
            .b_db
            .count("SELECT read_seq FROM room_operator_read_position"),
        carried[1].seq
    );
    let notices: Vec<_> = events
        .iter()
        .filter(|event| event.body.get("notCarried").is_some())
        .collect();
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0].body["notCarried"]["count"], 1);
    assert!(notices[0].body["notCarried"]["differences"][0]
        .as_str()
        .unwrap()
        .contains("role"));
    assert_eq!(
        setup
            .b_db
            .count("SELECT count(*) FROM room_members WHERE role='chair'"),
        1
    );
    assert_seeded(&setup.b_db, &setup.b);
}

#[tokio::test]
async fn reseed_reverted_role_change_has_no_notice() {
    let setup = Setup::new().await;
    stage_role(
        &setup,
        RoomMemberRole::Chair,
        RoomMemberRole::Member,
        10_000,
    );
    stage_role(
        &setup,
        RoomMemberRole::Member,
        RoomMemberRole::Chair,
        11_000,
    );
    setup.old.drain(&setup.b).await;
    setup.old.receive_new(&setup.b).await;
    let new = setup.moved();
    race(&new, &setup.a, &setup.b).await;
    assert!(!new.publish(&setup.b).await.unwrap());
    assert!(!setup.b.hub_room_finish_carried_posts(11_000).unwrap());
    assert_eq!(setup.b_db.mode(ROOM), "hub");
    assert!(transcript(&setup.b, ROOM)
        .iter()
        .all(|e| e.body.get("notCarried").is_none()));
}

#[tokio::test]
async fn reseed_mismatched_event_id_collides_without_replacing_copy() {
    let setup = Setup::new().await;
    setup
        .b_db
        .sql
        .execute(
            "UPDATE room_events SET event_id='different' WHERE room_id=?1 AND seq=1",
            [ROOM],
        )
        .unwrap();
    let before = transcript(&setup.b, ROOM);
    let new = setup.moved();
    race(&new, &setup.a, &setup.b).await;
    assert_eq!(setup.b_db.mode(ROOM), "collided");
    assert_eq!(transcript(&setup.b, ROOM), before);
    assert_eq!(
        setup
            .b_db
            .count("SELECT count(*) FROM room_events WHERE event_id='different'"),
        1
    );
    assert_seeded(&setup.b_db, &setup.b);
}

#[tokio::test]
async fn reseed_live_write_waits_for_switched_and_old_receipts_cannot_stamp_it() {
    let setup = Setup::new().await;
    let id = pending_id(post_at_fence(&setup.a, ROOM, "still pending", 10_000));
    assert!(setup.old.publish(&setup.a).await.unwrap());
    let old_head = setup.old.frames().last().unwrap().1.stream_seq;
    let old_head_sql = i64::try_from(old_head).unwrap();
    setup.a_db.sql.execute(
        "INSERT INTO room_hub_receipt(room_id,event_id,hub_seq,outcome) VALUES (?1,?2,?3,'origin')",
        params![ROOM, id, old_head_sql],
    ).unwrap();
    setup.a_db.sql.execute(
        "INSERT INTO room_hub_residence(agent_id,holder_box,generation,hold_from_hub_seq) VALUES (?1,?2,1,?3)",
        params![AGENT, BOX, old_head_sql],
    ).unwrap();
    setup.a.hub_room_observe_hub(None, 40_000).unwrap();
    setup
        .a
        .hub_room_observe_hub(Some((OLD, 2)), 40_001)
        .unwrap();
    assert_eq!(
        setup.a.hub_room_receipt_seq(ROOM, &id).unwrap(),
        Some(old_head)
    );
    let new = setup.moved();
    assert_eq!(setup.a.hub_room_checkpoint().unwrap(), 0);
    assert_eq!(setup.a.hub_room_receipt_seq(ROOM, &id).unwrap(), None);
    assert_eq!(
        setup.a_db.count("SELECT count(*) FROM room_hub_residence"),
        0
    );
    assert!(!new.publish(&setup.a).await.unwrap());
    assert!(new.stage(&setup.a).await);
    assert!(new.publish(&setup.a).await.unwrap());
    assert!(!new.publish(&setup.a).await.unwrap());
    let during = pending_id(post_at_fence(&setup.a, ROOM, "during move", 51_000));
    new.drain(&setup.a).await;
    let records = new.records(ROOM).await;
    assert!(records[0].claims_subject());
    assert!(matches!(&records[records.len()-3].payload,
        HubRoomPayload::State { command } if matches!(command.as_ref(), HubRoomCommand::Switched { .. })));
    assert_eq!(records[records.len() - 2].event_id, id);
    assert_eq!(records.last().unwrap().event_id, during);
    new.receive_new(&setup.a).await;
    assert!(ids(&setup.a_db).contains(&id));
}

#[tokio::test]
async fn reseed_restart_after_lost_seed_ack_does_not_claim_again() {
    let Setup { a, a_db, _dir, .. } = Setup::new().await;
    move_to_new(&a);
    let new = Fleet::new();
    assert!(new.stage(&a).await);
    new.hub.lose_ack.store(true, Ordering::Relaxed);
    assert!(new.publish(&a).await.is_err());
    drop(a);
    let a = a_db.open(BOX);
    move_to_new(&a);
    new.drain(&a).await;
    new.receive_new(&a).await;
    assert_eq!(
        new.records(ROOM)
            .await
            .iter()
            .filter(|r| r.claims_subject())
            .count(),
        1
    );
    assert_eq!(new.hub.conflicts.load(Ordering::Relaxed), 0);
    assert_eq!(a_db.mode(ROOM), "hub");
    assert_seeded(&a_db, &a);
}

#[tokio::test]
async fn reseed_join_keeps_room_ids_and_faults_only_the_conflicting_room() {
    let setup = Setup::new().await;
    channel(&setup.b, FREE, None, vec![]);
    setup.old.drain(&setup.b).await;
    setup.old.receive_new(&setup.b).await;
    let new = Fleet::new();
    // The surviving fleet has an independently created room on ROOM's subject.
    let other_db = Database::new(&setup._dir, "surviving");
    let other = other_db.open(BOX);
    other.hub_room_enqueue(&create(ROOM)).unwrap();
    assert!(new.publish(&other).await.unwrap());
    move_to_new(&setup.b);
    new.drain(&setup.b).await;
    new.receive_new(&setup.b).await;
    assert_eq!(setup.b_db.mode(ROOM), "collided");
    assert_eq!(setup.b_db.mode(FREE), "hub");
    assert!(matches!(
        new.records(FREE).await[0].reseed,
        Some(HubRoomReseed::Snapshot { .. })
    ));
    assert_seeded(&setup.b_db, &setup.b);
    assert_eq!(
        setup.b.hub_room_repair(ROOM, 120_000).unwrap(),
        HubRepairDisposition::RebuildingCopy
    );
    assert_eq!(
        setup
            .b
            .hub_room_next_repair()
            .unwrap()
            .unwrap()
            .received_through,
        0
    );
}
