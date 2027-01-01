use super::*;
use crate::bus::room_hub::wakes;
use crate::entorhinal_session_service::SessionService;
use prefrontal_core::rooms::{RoomEventKind, RoomMemberRole};
use prefrontal_core_store::inbox::{InboxReadOutcome, InboxTarget};
use prefrontal_core_store::room_hub::{HubWakeResidence, HubWakeScan};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

const ROOM: &str = "room-with-residence";
const CHECK_AT: i64 = 100_001;

fn setup_room(a: &AlfonsoCoreStore) {
    channel(
        a,
        ROOM,
        None,
        vec![RoomInviteeInput {
            identity: RoomIdentity::new("opencode", "room-recipient"),
            agent_id: Some(AGENT.into()),
            display_name: Some("Recipient".into()),
            role: RoomMemberRole::Member,
            last_route: None,
        }],
    );
}

fn local_recipient(store: &AlfonsoCoreStore, db: &Database) {
    store
        .register_inbox_test_head(AGENT, "opencode", "room-recipient")
        .unwrap();
    db.sql
        .execute(
            "UPDATE agent SET name='Recipient' WHERE agent_id=?1",
            [AGENT],
        )
        .unwrap();
}

#[tokio::test]
async fn hub_post_from_a_first_bound_session_applies_with_the_replicated_seat() {
    use prefrontal_core_store::agent_registry::{AgentResidence, ResidenceHarness, ResidenceState};

    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "first-bind");
    let b_db = Database::new(&dir, "no-local-registry");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let fleet = Fleet::new();
    local_recipient(&a, &a_db);
    setup_room(&a);
    fleet.drain(&a).await;
    assert_eq!(fleet.receive_new(&a).await, [HubIntake::Applied]);
    a.admit_room_state(
        ROOM,
        HubRoomCommand::Enter {
            caller: RoomIdentity::new("opencode", "room-recipient"),
            input: prefrontal_core::rooms::EnterRoomInput {
                now: Some(1001),
                last_route: None,
                send_id: None,
            },
        },
        1001,
    )
    .unwrap()
    .unwrap();
    fleet.drain(&a).await;
    assert_eq!(fleet.receive_new(&a).await, [HubIntake::Applied]);
    fleet.receive_new(&b).await;
    a_db.sql
        .execute(
            "UPDATE agent SET residence_machine_id=NULL,residence_harness=NULL,
                residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL WHERE agent_id=?1",
            [AGENT],
        )
        .unwrap();
    let caller = RoomIdentity::new("opencode", "newly-bound-session");
    a.set_runner_head_residence(
        AGENT,
        None,
        &AgentResidence {
            machine_id: a.ensure_local_machine_binding().unwrap().machine_id,
            harness: ResidenceHarness::OpenCode,
            address_json: json!({"server":"local","session":caller.session_id,"version":1})
                .to_string(),
            epoch: 0,
            state: ResidenceState::Live,
        },
        90_000,
    )
    .unwrap();
    pending_id(
        a.admit_room_post(
            ROOM,
            &caller,
            &post_input("after first bind", 90_001),
            false,
            None,
            &[],
        )
        .unwrap(),
    );
    while fleet.publish(&a).await.unwrap() {}
    assert_eq!(fleet.receive_new(&a).await, [HubIntake::Applied]);
    assert_eq!(fleet.receive_new(&b).await, [HubIntake::Applied]);
    for db in [&a_db, &b_db] {
        let authors = db.sql.prepare(
            "SELECT author_session_id, author_agent_id FROM room_events WHERE room_id=?1 AND kind='post' AND hub_state IS NOT 'inert'",
        ).unwrap().query_map([ROOM], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
            .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
        assert_eq!(authors, [("room-recipient".to_owned(), AGENT.to_owned())]);
    }
}

fn heard(db: &Database) -> i64 {
    db.count(
        "SELECT (SELECT count(*) FROM room_post_fanout) +
       (SELECT count(*) FROM inbox_receipt WHERE delegated_source='room_post')",
    )
}

fn no_backfill(store: &AlfonsoCoreStore, db: &Database) {
    assert_eq!(
        store
            .inbox_backfill_room_facts(&InboxTarget::Head(AGENT.into()))
            .unwrap(),
        0
    );
    assert_eq!(
        db.count("SELECT count(*) FROM wake_fire WHERE source_kind='room_post'"),
        0
    );
}

fn cursors_at_head(db: &Database) {
    let member: (i64, i64, i64, Option<i64>, i64, i64, i64) = db
        .sql
        .query_row(
            "SELECT ack_cursor,signal_watermark,served_seq,folded_through_seq,inbox_delivered_seq,
                inbox_backfill_seq,inbox_backfill_through_seq
         FROM room_members WHERE agent_id=?1 AND room_id=?2",
            params![AGENT, ROOM],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            },
        )
        .unwrap();
    let n = db.count("SELECT max(seq) FROM room_events");
    assert_eq!(member, (n, n, n, Some(n), n, n, n));
}

fn head(fleet: &Fleet) -> u64 {
    fleet.hub.sequence.load(Ordering::Relaxed)
}

async fn start(store: &AlfonsoCoreStore, floor: u64) {
    store.hub_room_box_id(100).unwrap().unwrap();
    wakes::start(store, async { Ok(floor) }).await.unwrap();
}

fn held(box_id: &str, generation: i64) -> HubWakeResidence {
    HubWakeResidence::Held {
        holder_box: box_id.into(),
        generation,
    }
}

fn observe(store: &AlfonsoCoreStore, reading: HubWakeResidence, fleet: &Fleet) {
    let readings = [(AGENT.into(), reading)];
    let floor = store
        .hub_room_acquisition_needed(&readings)
        .unwrap()
        .then(|| head(fleet));
    let (_, through) = store
        .hub_room_wake_batch(HubWakeScan::Full, "", 64)
        .unwrap();
    store
        .hub_room_resolve_wakes(&readings, through, floor, CHECK_AT)
        .unwrap();
}

async fn posts(fleet: &Fleet, sender: &AlfonsoCoreStore, range: std::ops::Range<i64>) {
    for i in range {
        pending_id(post_at_fence(
            sender,
            ROOM,
            "@Recipient please review",
            9_000 + i * 4_000,
        ));
    }
    while fleet.publish(sender).await.unwrap() {}
}

#[tokio::test]
async fn reseeded_history_is_silent_and_preserves_origin_fanout() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "origin");
    let b_db = Database::new(&dir, "history");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    local_recipient(&a, &a_db);
    local_recipient(&b, &b_db);
    a.hub_room_observe_hub(Some((OLD_HUB, 1)), 1).unwrap();
    setup_room(&a);
    let old = Fleet::new();
    old.drain(&a).await;
    assert_eq!(old.receive_new(&a).await, [HubIntake::Applied]);
    let before = transcript(&a, ROOM).last().unwrap().seq;
    a_db.sql.execute(
        "WITH RECURSIVE counter(n) AS (VALUES (1) UNION ALL SELECT n+1 FROM counter WHERE n<1000)
         INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at,event_id,author_agent_id)
         SELECT ?1,?2+n,'post','member','pi','chair','{\"text\":\"old history\"}',2000+n,'old-post-'||n,'' FROM counter",
        params![ROOM, before],
    ).unwrap();
    let history = before + 1_000;
    a_db.sql.execute("INSERT INTO room_post_fanout(room_id,seq,agent_id,posted_at,wake,break_through,urgent,urgent_user_mention)
        VALUES (?1,?2,?3,3000,1,0,0,0)", params![ROOM,history,AGENT]).unwrap();
    let fleet = Fleet::new();
    a.hub_room_observe_hub(Some((NEW_HUB, 2)), 5_000).unwrap();
    start(&a, 0).await;
    start(&b, 0).await;
    fleet.drain(&a).await;
    fleet.receive_new(&a).await;
    fleet.receive_new(&b).await;
    observe(&b, held(REPLICA, 5), &fleet);
    assert_eq!(
        transcript(&b, ROOM)
            .iter()
            .filter(|e| e.kind == RoomEventKind::Post)
            .count(),
        1000
    );
    cursors_at_head(&b_db);
    no_backfill(&b, &b_db);
    assert_eq!(heard(&b_db), 0);
    assert_eq!(b_db.count("SELECT count(*) FROM room_hub_recipient"), 0);
    assert_eq!(
        b_db.count("SELECT count(*) FROM inbox_room_mandatory_post"),
        0
    );
    assert_eq!(a.drain_room_post_fanout(10).unwrap(), 1);
    assert_eq!(heard(&a_db), 1);

    posts(&fleet, &a, 0..1).await;
    fleet.receive_new(&b).await;
    observe(&b, held(REPLICA, 5), &fleet);
    assert_eq!(b.drain_room_post_fanout(10).unwrap(), 1);
    let listing = b.inbox_listing(AGENT, CHECK_AT).unwrap();
    let item = listing
        .entries
        .iter()
        .find(|entry| entry.item.family == "room_post")
        .unwrap();
    let InboxReadOutcome::Read {
        fold: Some(fold), ..
    } = b
        .inbox_read_item(AGENT, &item.item.item_id, CHECK_AT)
        .unwrap()
    else {
        panic!("first live post did not leave a readable fold");
    };
    assert_eq!(
        fold.snapshot
            .posts
            .iter()
            .map(|p| p.seq)
            .collect::<Vec<_>>(),
        [history + 1]
    );
    assert_eq!(fold.further_unread, 0);
}

#[tokio::test]
async fn persisted_startup_floor_survives_an_offline_restart_and_cold_start_fences_old_posts() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "origin");
    let b_db = Database::new(&dir, "offline-before-activation");
    let c_db = Database::new(&dir, "first-start-after-activation");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let c = c_db.open("ffffffffffffffffffffffffffffffff");
    local_recipient(&b, &b_db);
    local_recipient(&c, &c_db);
    start(&b, 0).await;
    drop(b);
    setup_room(&a);
    let fleet = Fleet::new();
    fleet.drain(&a).await;
    fleet.receive_new(&a).await;
    posts(&fleet, &a, 0..1).await;

    let b = b_db.open(REPLICA);
    wakes::start(&b, async {
        panic!("restart must reuse the persisted startup floor")
    })
    .await
    .unwrap();
    fleet.receive_new(&b).await;
    assert_eq!(heard(&b_db), 0);
    observe(&b, held(REPLICA, 8), &fleet);
    assert_eq!(heard(&b_db), 1);
    let frame = fleet.frames().pop().unwrap().1;
    assert_eq!(
        receive_room_delivery(&b, &fleet.vault, &fleet.codec, &frame, CHECK_AT)
            .await
            .unwrap(),
        HubIntake::Ignored
    );
    observe(&b, held(REPLICA, 8), &fleet);
    assert_eq!(heard(&b_db), 1);

    start(&c, head(&fleet)).await;
    fleet.receive_new(&c).await;
    observe(&c, held("ffffffffffffffffffffffffffffffff", 9), &fleet);
    assert_eq!(heard(&c_db), 0);
    posts(&fleet, &a, 1..2).await;
    fleet.receive_new(&c).await;
    observe(&c, held("ffffffffffffffffffffffffffffffff", 9), &fleet);
    assert_eq!(heard(&c_db), 1);
}

#[tokio::test]
async fn moves_fence_delayed_apply_and_missed_tenure_without_backfill_or_digest() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "first-holder");
    let b_db = Database::new(&dir, "lagging-holder");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    local_recipient(&a, &a_db);
    local_recipient(&b, &b_db);
    setup_room(&a);
    let fleet = Fleet::new();
    start(&a, 0).await;
    start(&b, 0).await;
    fleet.drain(&a).await;
    fleet.receive_new(&a).await;
    fleet.receive_new(&b).await;
    observe(&a, held(BOX, 1), &fleet);
    observe(&b, held(BOX, 1), &fleet);

    posts(&fleet, &a, 0..10).await;
    fleet.receive_new(&b).await;
    observe(&b, held(BOX, 1), &fleet);
    posts(&fleet, &a, 10..50).await;
    fleet.receive_new(&a).await;
    observe(&a, held(BOX, 1), &fleet);
    assert_eq!(a.drain_room_post_fanout(100).unwrap(), 50);
    assert_eq!(heard(&a_db), 50);

    observe(&b, held(REPLICA, 3), &fleet);
    observe(&a, held(REPLICA, 3), &fleet);
    fleet.receive_new(&b).await;
    observe(&b, held(REPLICA, 3), &fleet);
    cursors_at_head(&b_db);
    no_backfill(&b, &b_db);
    assert_eq!(heard(&b_db), 0);
    assert_eq!(
        b_db.count("SELECT count(*) FROM inbox_item WHERE family='room_post'"),
        0
    );

    posts(&fleet, &a, 50..54).await;
    fleet.receive_new(&b).await;
    observe(&b, held(REPLICA, 3), &fleet);
    assert_eq!(b.drain_room_post_fanout(10).unwrap(), 4);
    observe(&a, held(BOX, 4), &fleet);
    fleet.receive_new(&a).await;
    observe(&a, held(BOX, 4), &fleet);
    cursors_at_head(&a_db);
    no_backfill(&a, &a_db);
    // None of the 50 had been delivered, so their receipts went with the waiting notice.
    assert_eq!(heard(&a_db), 0);
    assert_eq!(
        a_db.count("SELECT count(*) FROM inbox_item WHERE family='room_post' AND state='pending'"),
        0
    );

    // The old holder misses the entire intervening tenure, including across a
    // process restart. Seeing its own box again at a newer generation still
    // means acquisition, not continuation of the previous tenure.
    drop(a);
    observe(&b, held(REPLICA, 7), &fleet);
    posts(&fleet, &b, 54..55).await;
    fleet.receive_new(&b).await;
    observe(&b, held(REPLICA, 7), &fleet);
    // The four posts that still waited went with the earlier stay.
    assert_eq!(heard(&b_db), 1);
    let a = a_db.open(BOX);
    observe(&a, held(BOX, 8), &fleet);
    fleet.receive_new(&a).await;
    observe(&a, held(BOX, 8), &fleet);
    cursors_at_head(&a_db);
    no_backfill(&a, &a_db);
    assert_eq!(heard(&a_db), 0);
    assert_eq!(
        a_db.count("SELECT count(*) FROM inbox_item WHERE family='room_post' AND state='pending'"),
        0
    );
}

#[tokio::test]
async fn unknown_residence_resolves_after_ack_and_restart_without_repeating_delivery() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "origin");
    let b_db = Database::new(&dir, "uncertain-local");
    let c_db = Database::new(&dir, "uncertain-away");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let c = c_db.open("ffffffffffffffffffffffffffffffff");
    local_recipient(&b, &b_db);
    local_recipient(&c, &c_db);
    setup_room(&a);
    let fleet = Fleet::new();
    start(&b, 0).await;
    start(&c, 0).await;
    fleet.drain(&a).await;
    fleet.receive_new(&a).await;
    posts(&fleet, &a, 0..1).await;
    for (store, db) in [(&b, &b_db), (&c, &c_db)] {
        fleet.receive_new(store).await;
        assert_eq!(store.hub_room_checkpoint().unwrap(), head(&fleet));
        observe(store, HubWakeResidence::Unknown, &fleet);
        assert_eq!(heard(db), 0);
        assert_eq!(
            db.count("SELECT count(*) FROM room_hub_recipient WHERE status='unknown'"),
            1
        );
    }
    b.hub_room_check_unresolved_wakes(699_999).unwrap();
    assert_eq!(b_db.count("SELECT count(*) FROM user_notice"), 0);
    b.hub_room_check_unresolved_wakes(700_000).unwrap();
    assert_eq!(b_db.count("SELECT count(*) FROM user_notice"), 1);
    drop((b, c));
    let b = b_db.open(REPLICA);
    let c = c_db.open("ffffffffffffffffffffffffffffffff");
    b_db.sql.execute("DELETE FROM user_notice", []).unwrap();
    b.hub_room_check_unresolved_wakes(700_001).unwrap();
    assert_eq!(b_db.count("SELECT count(*) FROM user_notice"), 0);
    for store in [&b, &c] {
        observe(store, held(REPLICA, 1), &fleet);
        observe(store, held(REPLICA, 1), &fleet);
        assert_eq!(store.hub_room_checkpoint().unwrap(), head(&fleet));
    }
    assert_eq!(b.drain_room_post_fanout(10).unwrap(), 1);
    assert_eq!(heard(&b_db), 1);
    assert_eq!(heard(&c_db), 0);
    assert_eq!(c_db.count("SELECT count(*) FROM room_hub_recipient"), 0);
}

#[tokio::test]
async fn unclaimed_is_silent_and_only_same_generation_resumes_deferred_wakes() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "origin");
    let b_db = Database::new(&dir, "holder");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    local_recipient(&b, &b_db);
    setup_room(&a);
    let fleet = Fleet::new();
    start(&b, 0).await;
    fleet.drain(&a).await;
    fleet.receive_new(&a).await;
    posts(&fleet, &a, 0..1).await;
    fleet.receive_new(&b).await;
    assert_unclaimed_is_silent(&b, &b_db, &fleet, 0);
    observe(&b, held(REPLICA, 7), &fleet);
    assert_eq!(heard(&b_db), 1);
    posts(&fleet, &a, 1..2).await;
    fleet.receive_new(&b).await;
    assert_unclaimed_is_silent(&b, &b_db, &fleet, 1);
    observe(&b, held(REPLICA, 7), &fleet);
    assert_eq!(heard(&b_db), 2);
    assert_eq!(b.drain_room_post_fanout(10).unwrap(), 2);

    let mut waiting = 2;
    for (post, next_generation) in [(2, 8), (3, 12)] {
        posts(&fleet, &a, post..post + 1).await;
        fleet.receive_new(&b).await;
        assert_unclaimed_is_silent(&b, &b_db, &fleet, waiting);
        observe(&b, held(REPLICA, next_generation), &fleet);
        // Any newer generation is an acquisition. It adds nothing, and takes back the
        // posts that still waited together with their receipts.
        waiting = 0;
        assert_eq!(heard(&b_db), waiting);
        cursors_at_head(&b_db);
    }
}

fn assert_unclaimed_is_silent(
    store: &AlfonsoCoreStore,
    db: &Database,
    fleet: &Fleet,
    delivered: i64,
) {
    observe(store, HubWakeResidence::Unclaimed, fleet);
    store.hub_room_check_unresolved_wakes(900_000).unwrap();
    assert_eq!(db.count("SELECT count(*) FROM user_notice"), 0);
    assert_eq!(
        db.count("SELECT count(*) FROM room_hub_recipient WHERE status='unclaimed'"),
        1
    );
    assert_eq!(heard(db), delivered);
}

struct WhereMany {
    calls: std::sync::atomic::AtomicUsize,
    fail: bool,
    omit: bool,
}

#[async_trait]
impl SessionService for WhereMany {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
        assert_eq!(method, "agent.where_many");
        assert_eq!(params["agentIds"], json!([AGENT]));
        self.calls.fetch_add(1, Ordering::Relaxed);
        if self.fail {
            return Err(ErrorBody::new("offline", "not available"));
        }
        if self.omit {
            return Ok(br#"{"result":{"agents":[]}}"#.to_vec());
        }
        // The reported status and the box holding the agent can disagree.
        // Only the box determines room wake ownership.
        Ok(json!({"result":{"agents":[{
            "agent_id":AGENT,"status":"held_elsewhere","holder":"legacy-address",
            "holder_box":REPLICA,"epoch":5,"known":true,"stale":false,"read_at_ms":CHECK_AT,
        }]}})
        .to_string()
        .into_bytes())
    }
}

fn land_room_fold(store: &AlfonsoCoreStore) {
    use prefrontal_core_store::inbox::{
        ActivityObservation, BytesCommit, BytesReply, ClaimReply, ClaimTrigger, InboxClaim,
        ReceiptOutcome, RenderedMember,
    };

    let target = InboxTarget::Head(AGENT.into());
    let epoch = store
        .inbox_target_residence(&target)
        .unwrap()
        .unwrap()
        .epoch;
    let item = store
        .inbox_pending_items(&target)
        .unwrap()
        .into_iter()
        .find(|item| item.family == "room_post")
        .unwrap();
    let ClaimReply::Claimed(claim) = store
        .inbox_claim(&InboxClaim {
            target,
            candidate_ids: vec![item.item_id.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: epoch,
            observation: ActivityObservation {
                boot_id: "fold-test".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: CHECK_AT,
        })
        .unwrap()
    else {
        panic!("expected a room-fold claim")
    };
    assert_eq!(claim.folds.len(), 1);
    let attempt_id = claim.attempt.attempt_id;
    assert_eq!(
        store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: attempt_id.clone(),
                members: vec![RenderedMember {
                    item_id: item.item_id,
                    kept: true,
                    render_failed: false,
                    counted_only: false
                }],
                bytes: vec![1],
                bytes_hash: "fold-test".into(),
                wire_request: json!({}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: CHECK_AT + 1,
            })
            .unwrap(),
        BytesReply::Ready
    );
    assert!(store.inbox_mark_sending(&attempt_id, CHECK_AT + 2).unwrap());
    store
        .inbox_receipt(&attempt_id, &ReceiptOutcome::Landed, CHECK_AT + 3)
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn room_hub_ack_and_recipient_commit_do_not_scan_tenure() {
    use prefrontal_core::rooms::AckRoomInput;
    use std::time::Duration;
    use tokio::time::sleep;

    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "origin");
    let b_db = Database::new(&dir, "recipient");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    local_recipient(&b, &b_db);
    setup_room(&a);
    let fleet = Fleet::new();
    start(&b, 0).await;
    fleet.drain(&a).await;
    fleet.receive_new(&a).await;
    fleet.receive_new(&b).await;
    observe(&b, held(REPLICA, 5), &fleet);
    b.take_hub_wake_scan_steps_for_test();
    // Leave one already-served event to acknowledge independently of a post.
    b_db.sql
        .execute(
            "UPDATE room_members SET served_seq=1,ack_cursor=0 WHERE agent_id=?1",
            [AGENT],
        )
        .unwrap();

    let service = WhereMany {
        calls: Default::default(),
        fail: false,
        omit: false,
    };
    tokio::select! {
        biased;
        result = wakes::run(&b, &service, || async { Ok(head(&fleet)) }) => panic!("{result:?}"),
        () = async {
            let tick = || sleep(Duration::from_secs(2));
            tick().await;
            let startup = b.take_hub_wake_scan_steps_for_test();
            assert!(matches!(startup.as_slice(), [(true, n)] if *n > 0), "{startup:?}");

            b.ack_with_events(ROOM, &RoomIdentity::new("opencode", "room-recipient"), &AckRoomInput {
                ack_seq: 1, watermark_seq: None, now: Some(CHECK_AT),
            }).unwrap();
            assert_eq!(b_db.count("SELECT ack_cursor FROM room_members WHERE agent_id='agent_aaaaaaaa'"), 1);
            tick().await;
            let ack = b.take_hub_wake_scan_steps_for_test();

            posts(&fleet, &a, 0..1).await;
            fleet.receive_new(&b).await;
            tick().await;
            let post = b.take_hub_wake_scan_steps_for_test();
            assert_eq!(heard(&b_db), 1, "the recipient must still be approved");
            assert!(ack.is_empty() && !post.is_empty() && post.iter().all(|(full, n)| !full && *n > 0),
                "expected no ACK scan and only recipient scans after a post; ACK={ack:?}, post={post:?}");

            let delivered = || b_db.count("SELECT inbox_delivered_seq FROM room_members WHERE agent_id='agent_aaaaaaaa'");
            let before_delivery = delivered();
            assert_eq!(b.drain_room_post_fanout(10).unwrap(), 1);
            land_room_fold(&b);
            assert!(delivered() > before_delivery);
            tick().await;
            assert!(b.take_hub_wake_scan_steps_for_test().is_empty(), "the delivered fold does not wake the census");

            sleep(Duration::from_secs(30)).await;
            assert!(b.take_hub_wake_scan_steps_for_test().iter().any(|(full, _)| *full), "the quiet backstop still runs a census");
            eprintln!("wake selection VM steps: startup={startup:?}, ACK={ack:?}, post={post:?}");
        } => {}
    }
}

#[tokio::test(start_paused = true)]
async fn room_hub_new_member_wakes_tenure_before_a_post() {
    use prefrontal_core::rooms::InviteRoomInput;
    use prefrontal_core_store::room_hub::HubRoomCommand;
    use std::time::Duration;
    use tokio::time::sleep;

    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "origin");
    let b_db = Database::new(&dir, "recipient");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    local_recipient(&b, &b_db);
    channel(&a, ROOM, None, vec![]);
    let fleet = Fleet::new();
    start(&b, 0).await;
    fleet.drain(&a).await;
    fleet.receive_new(&a).await;
    fleet.receive_new(&b).await;
    assert_eq!(b_db.mode(ROOM), "hub");

    let service = WhereMany {
        calls: Default::default(),
        fail: false,
        omit: false,
    };
    tokio::select! {
        biased;
        result = wakes::run(&b, &service, || async { Ok(head(&fleet)) }) => panic!("{result:?}"),
        () = async {
            sleep(Duration::from_secs(2)).await;
            assert_eq!(service.calls.load(Ordering::Relaxed), 0);
            a.admit_room_state(ROOM, HubRoomCommand::Invite {
                caller: RoomIdentity::new("pi", "chair"),
                input: InviteRoomInput {
                    invitee: RoomInviteeInput {
                        identity: RoomIdentity::new("opencode", "room-recipient"),
                        agent_id: Some(AGENT.into()), display_name: Some("Recipient".into()),
                        role: RoomMemberRole::Member, last_route: None,
                    },
                    request_id: None, now: Some(CHECK_AT),
                },
                operator: None,
            }, CHECK_AT).unwrap().unwrap();
            while fleet.publish(&a).await.unwrap() {}
            fleet.receive_new(&b).await;
            assert_eq!(b_db.count("SELECT count(*) FROM room_hub_recipient"), 0);
            sleep(Duration::from_secs(2)).await;
            assert_eq!(service.calls.load(Ordering::Relaxed), 1);
            assert_eq!(b_db.count("SELECT generation FROM room_hub_residence WHERE agent_id='agent_aaaaaaaa'"), 5);
        } => {}
    }
}

/// The announcement of a shared post finds nobody to tell, because its
/// recipients are approved only later. Approval itself must start their
/// delivery, all of it, long before the 30-second backstop.
#[tokio::test(start_paused = true)]
async fn approved_recipients_reach_their_inbox_without_waiting_for_a_timer() {
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::sleep;

    // One more post than `run_fanout` takes in a batch.
    const POSTS: i64 = 65;
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "origin");
    let b_db = Database::new(&dir, "recipient");
    let a = a_db.open(BOX);
    let b = Arc::new(b_db.open(REPLICA));
    local_recipient(&b, &b_db);
    setup_room(&a);
    let fleet = Fleet::new();
    start(&b, 0).await;
    fleet.drain(&a).await;
    fleet.receive_new(&a).await;
    fleet.receive_new(&b).await;
    observe(&b, held(REPLICA, 5), &fleet);

    let service = WhereMany {
        calls: Default::default(),
        fail: false,
        omit: false,
    };
    tokio::select! {
        biased;
        result = wakes::run(&b, &service, || async { Ok(head(&fleet)) }) => panic!("{result:?}"),
        () = crate::bus::room_hub::run_fanout(Arc::clone(&b)) => panic!("the fanout owner stopped"),
        () = async {
            sleep(Duration::from_secs(2)).await;
            posts(&fleet, &a, 0..POSTS).await;
            fleet.receive_new(&b).await;
            sleep(Duration::from_secs(5)).await;
            assert_eq!(b_db.count("SELECT count(*) FROM room_hub_recipient WHERE status<>'approved'"), 0);
            assert_eq!(b_db.count("SELECT count(*) FROM room_post_fanout"), 0);
            assert_eq!(
                b_db.count("SELECT count(*) FROM inbox_receipt WHERE delegated_source='room_post'"),
                POSTS,
                "each post is told once"
            );
            assert_eq!(
                b_db.count("SELECT count(*) FROM inbox_item WHERE family='room_post' AND state='pending' AND attention='wake'"),
                1
            );
        } => {}
    }
}

struct HandoffDuringRecipientPage<'a> {
    store: &'a AlfonsoCoreStore,
    advanced: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl SessionService for HandoffDuringRecipientPage<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
        use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;

        assert_eq!(method, "agent.where_many");
        let agents = params["agentIds"].as_array().unwrap();
        let advanced = self.advanced.load(Ordering::Relaxed);
        if agents.len() == 64 && !advanced {
            assert_eq!(
                agents[0], AGENT,
                "the handoff is behind the next page's cursor"
            );
            assert!(self
                .store
                .record_entorhinal_residence(&EntorhinalResidence {
                    agent_id: AGENT.into(),
                    status: "held_here".into(),
                    holder: Some(REPLICA.into()),
                    holder_box: Some(REPLICA.into()),
                    holder_name: None,
                    epoch: 6,
                    observed_at_ms: CHECK_AT,
                })
                .unwrap());
            self.advanced.store(true, Ordering::Relaxed);
        }
        let agents = agents
            .iter()
            .map(|agent| {
                let here = *agent == AGENT && advanced;
                let holder = if here { REPLICA } else { BOX };
                json!({"agent_id":agent,"status":if here { "held_here" } else { "held_elsewhere" },
                "holder":holder,"holder_box":holder,"epoch":if here { 6 } else { 5 },
                "known":true,"stale":false,"read_at_ms":CHECK_AT})
            })
            .collect::<Vec<_>>();
        Ok(serde_json::to_vec(&json!({"result":{"agents":agents}})).unwrap())
    }
}

#[tokio::test(start_paused = true)]
async fn room_hub_epoch_commit_during_recipient_paging_gets_its_own_census() {
    use std::time::Duration;
    use tokio::time::sleep;

    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "origin");
    let b_db = Database::new(&dir, "recipient");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    local_recipient(&b, &b_db);
    setup_room(&a);
    let fleet = Fleet::new();
    start(&b, 0).await;
    fleet.drain(&a).await;
    fleet.receive_new(&a).await;
    fleet.receive_new(&b).await;
    observe(&b, held(BOX, 5), &fleet);

    let service = HandoffDuringRecipientPage {
        store: &b,
        advanced: Default::default(),
    };
    let head_samples = std::cell::Cell::new(0);
    tokio::select! {
        biased;
        result = wakes::run(&b, &service, || async {
            head_samples.set(head_samples.get() + 1);
            Ok(head(&fleet))
        }) => panic!("{result:?}"),
        () = async {
            sleep(Duration::from_secs(2)).await;
            b.take_hub_wake_scan_steps_for_test();
            posts(&fleet, &a, 0..1).await;
            fleet.receive_new(&b).await;
            b_db.sql.execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<64)
                 INSERT INTO room_hub_recipient(room_id,seq,agent_id,hub_seq,posted_at,deferred_at,
                       wake,break_through,urgent,urgent_user_mention,status)
                 SELECT r.room_id,r.seq,printf('agent_b%07d',i),r.hub_seq,r.posted_at,r.deferred_at,
                        0,0,0,0,'unknown' FROM n, room_hub_recipient r WHERE r.agent_id=?1", [AGENT],
            ).unwrap();
            let floor = head(&fleet);
            sleep(Duration::from_secs(3)).await;
            let scans = b.take_hub_wake_scan_steps_for_test();
            assert!(matches!(scans.as_slice(), [(false, _), (false, _), (true, _), ..]), "{scans:?}");
            assert_eq!(head_samples.get(), 1);
            assert_eq!(b_db.count("SELECT generation FROM room_hub_residence WHERE agent_id='agent_aaaaaaaa'"), 6);
            assert_eq!(b_db.count("SELECT hold_from_hub_seq FROM room_hub_residence WHERE agent_id='agent_aaaaaaaa'"), i64::try_from(floor).unwrap());
            assert_eq!(heard(&b_db), 0, "the pre-acquisition post is not replayed");
            posts(&fleet, &a, 1..2).await;
            fleet.receive_new(&b).await;
            sleep(Duration::from_secs(2)).await;
            assert_eq!(heard(&b_db), 1, "the first post after acquisition is approved");
        } => {}
    }
}

#[tokio::test]
async fn several_applied_posts_use_one_fresh_read_and_unreachable_residence_waits() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "origin");
    let b_db = Database::new(&dir, "recipient");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    local_recipient(&b, &b_db);
    setup_room(&a);
    let fleet = Fleet::new();
    start(&b, 0).await;
    fleet.drain(&a).await;
    fleet.receive_new(&a).await;
    posts(&fleet, &a, 0..3).await;
    b_db.sql
        .execute(
            "INSERT INTO entorhinal_residence(agent_id,status,holder_box,epoch,observed_at_ms)
         VALUES (?1,'held_here',?2,5,100)",
            params![AGENT, REPLICA],
        )
        .unwrap();
    fleet.receive_new(&b).await;
    for (fail, omit) in [(true, false), (false, true), (false, false)] {
        let service = WhereMany {
            calls: Default::default(),
            fail,
            omit,
        };
        wakes::resolve_batch(
            &b,
            &service,
            HubWakeScan::Full,
            &mut String::new(),
            async { panic!("first observation needs no acquisition head") },
            CHECK_AT,
        )
        .await
        .unwrap();
        assert_eq!(service.calls.load(Ordering::Relaxed), 1);
        assert_eq!(heard(&b_db), if fail || omit { 0 } else { 3 });
    }
    assert_eq!(
        b_db.count("SELECT count(*) FROM room_post_fanout WHERE wake=1"),
        3
    );

    let (_, through) = b.hub_room_wake_batch(HubWakeScan::Full, "", 64).unwrap();
    posts(&fleet, &a, 3..4).await;
    fleet.receive_new(&b).await;
    b.hub_room_resolve_wakes(&[(AGENT.into(), held(REPLICA, 5))], through, None, CHECK_AT)
        .unwrap();
    assert_eq!(
        heard(&b_db),
        3,
        "a prior batch cannot authorize a later post"
    );
    observe(&b, held(REPLICA, 5), &fleet);
    assert_eq!(heard(&b_db), 4);
}

const LOCAL_GONE: &str = "agent_bbbbbbbb";
const MIRROR_GONE: &str = "agent_cccccccc";

#[derive(Default)]
struct RefusesGoneBatch {
    calls: std::sync::Mutex<Vec<Value>>,
    mirror_returned: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl SessionService for RefusesGoneBatch {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
        assert_eq!(method, "agent.where_many");
        let agents = params["agentIds"].as_array().unwrap();
        self.calls.lock().unwrap().push(params["agentIds"].clone());
        if !self.mirror_returned.load(Ordering::Relaxed)
            && agents
                .iter()
                .any(|id| id == LOCAL_GONE || id == MIRROR_GONE)
        {
            // A whole-call Entorhinal refusal in a normal response, not a local transport error.
            return Ok(
                br#"{"code":"gone","message":"gone","detail":{"reason":"deleted"}}"#.to_vec(),
            );
        }
        assert_eq!(agents.len(), 1);
        Ok(serde_json::to_vec(&json!({"result":{"agents":[{
            "agent_id":agents[0],"status":"held_here","holder":REPLICA,
            "holder_box":REPLICA,"epoch":5,"known":true,"stale":false,"read_at_ms":CHECK_AT,
        }]}}))
        .unwrap())
    }
}

#[tokio::test]
async fn gone_hub_members_do_not_block_other_room_wakes() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "origin");
    let b_db = Database::new(&dir, "recipient");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    local_recipient(&b, &b_db);
    b.register_inbox_test_head(LOCAL_GONE, "opencode", "local-gone")
        .unwrap();
    channel(
        &a,
        ROOM,
        None,
        [
            (AGENT, "room-recipient", "Recipient"),
            (LOCAL_GONE, "local-gone", "LocalGone"),
            (MIRROR_GONE, "mirror-gone", "MirrorGone"),
        ]
        .into_iter()
        .map(|(agent, session, name)| RoomInviteeInput {
            identity: RoomIdentity::new("opencode", session),
            agent_id: Some(agent.into()),
            display_name: Some(name.into()),
            role: RoomMemberRole::Member,
            last_route: None,
        })
        .collect(),
    );
    let fleet = Fleet::new();
    start(&b, 0).await;
    fleet.drain(&a).await;
    posts(&fleet, &a, 0..1).await;
    fleet.receive_new(&b).await;
    assert_eq!(b_db.mode(ROOM), "hub");
    assert_eq!(
        b_db.count("SELECT count(*) FROM room_hub_recipient WHERE agent_id='agent_bbbbbbbb' AND status='unknown'"),
        1,
        "the member had a deferred wake before deletion"
    );
    assert_eq!(
        b_db.count("SELECT count(*) FROM room_hub_recipient WHERE agent_id='agent_cccccccc'"),
        1,
        "a mirrored member with no local registry row has a deferred recipient"
    );
    b.hub_room_check_unresolved_wakes(900_000).unwrap();
    let active_incidents = || {
        b_db.count("SELECT count(*) FROM room_hub_incident WHERE fault='residence' AND active=1")
    };
    assert_eq!(active_incidents(), 1);
    b_db.sql
        .execute(
            "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=1 WHERE agent_id=?1",
            [LOCAL_GONE],
        )
        .unwrap();

    let service = RefusesGoneBatch::default();
    wakes::resolve_batch(
        &b,
        &service,
        HubWakeScan::Full,
        &mut String::new(),
        async { panic!("first observation needs no acquisition head") },
        900_000,
    )
    .await
    .unwrap();
    assert_eq!(
        heard(&b_db),
        1,
        "the healthy member's wake should be resolved"
    );
    assert_eq!(
        b_db.count("SELECT count(*) FROM room_hub_recipient WHERE agent_id<>'agent_aaaaaaaa'"),
        0
    );
    assert_eq!(active_incidents(), 0);
    assert_eq!(
        b.entorhinal_residence_agents().unwrap(),
        [AGENT, MIRROR_GONE]
    );
    assert!(
        !wakes::resolve_batch(
            &b,
            &service,
            HubWakeScan::Full,
            &mut String::new(),
            async { panic!("a deleted member needs no acquisition head") },
            901_000,
        )
        .await
        .unwrap(),
        "no work is left once the mirror's deletion is confirmed"
    );
    assert_eq!(
        *service.calls.lock().unwrap(),
        [
            json!([AGENT, MIRROR_GONE]),
            json!([AGENT]),
            json!([MIRROR_GONE])
        ]
    );

    posts(&fleet, &a, 1..2).await;
    fleet.receive_new(&b).await;
    wakes::resolve_batch(
        &b,
        &service,
        HubWakeScan::Full,
        &mut String::new(),
        async { panic!("the known holder needs no acquisition head") },
        902_000,
    )
    .await
    .unwrap();
    assert_eq!(heard(&b_db), 2);
    assert_eq!(service.calls.lock().unwrap().last(), Some(&json!([AGENT])));
    assert_eq!(
        b_db.count("SELECT count(*) FROM room_hub_recipient WHERE agent_id='agent_cccccccc'"),
        0
    );

    let (key, created_at, role, rsvp): (String, i64, String, String) = b_db.sql.query_row(
        "DELETE FROM room_members WHERE room_id=?1 AND agent_id=?2 RETURNING member_key,created_at,role,rsvp",
        params![ROOM, MIRROR_GONE], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    ).unwrap();
    b_db.sql.execute(
        "INSERT INTO room_members(room_id,member_key,harness,session_id,role,rsvp,created_at,updated_at,agent_id)
         VALUES (?1,?2,'opencode','mirror-gone',?5,?6,?3,?3,?4)",
        params![ROOM, key, created_at + 1, MIRROR_GONE, role, rsvp],
    ).unwrap();
    assert_eq!(
        b.hub_room_wake_batch(HubWakeScan::Full, "", 64).unwrap().0,
        [MIRROR_GONE]
    );
    wakes::resolve_batch(
        &b,
        &service,
        HubWakeScan::Full,
        &mut String::new(),
        async { panic!("a deleted member needs no acquisition head") },
        903_000,
    )
    .await
    .unwrap();
    assert!(b
        .hub_room_wake_batch(HubWakeScan::Full, "", 64)
        .unwrap()
        .0
        .is_empty());

    service.mirror_returned.store(true, Ordering::Relaxed);
    let mirror = [MIRROR_GONE.to_owned()];
    crate::entorhinal_residence::room_wake_readings(&b, &service, &mirror)
        .await
        .unwrap();
    assert_eq!(
        b.hub_room_wake_batch(HubWakeScan::Full, "", 64).unwrap().0,
        mirror
    );
}
