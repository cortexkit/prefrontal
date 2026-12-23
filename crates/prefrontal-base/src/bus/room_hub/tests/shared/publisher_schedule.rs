use super::*;

use futures_util::poll;
use prefrontal_core::rooms::RoomStore;
use std::{
    future::Future,
    sync::{atomic::AtomicBool, Arc},
    task::{Context, Wake, Waker},
};

use crate::bus::room_hub::run_publisher;

#[derive(Default)]
struct WakeFlag(AtomicBool);

impl Wake for WakeFlag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[tokio::test(start_paused = true)]
async fn idle_publisher_with_only_a_board_reads_only_at_start_and_the_backstop() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let db = Database::new(&dir, "idle-publisher");
    let store = db.open(BOX);
    store
        .mark_board_session_primary(&chair(), None, 1_000)
        .unwrap();
    let fleet = Fleet::new();
    let publisher = run_publisher(&store, &fleet.hub, &fleet.vault);
    tokio::pin!(publisher);

    let before = store.connection_access_call_count();
    assert!(poll!(&mut publisher).is_pending());
    let initial = store.connection_access_call_count() - before;
    assert!(
        initial > 0,
        "publisher must inspect committed work on startup"
    );
    for _ in 0..240 {
        tokio::time::advance(Duration::from_millis(250)).await;
        assert!(poll!(&mut publisher).is_pending());
    }
    let calls = store.connection_access_call_count() - before;
    assert!(calls > initial, "publisher missed its 30-second backstop");
    assert!(calls <= 9, "idle publisher acquired {calls} connections");
    assert!(fleet.frames().is_empty());
}

#[tokio::test(start_paused = true)]
async fn hub_create_wakes_the_idle_publisher_without_committing_locally() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let db = Database::new(&dir, "create-publisher");
    let store = db.open(BOX);
    store
        .create_room_with_events(
            &chair(),
            &CreateRoomInput {
                room_id: Some("legacy-local".into()),
                mode: RoomKind::Channel,
                ..CreateRoomInput::meeting("Legacy local channel", vec![])
            },
        )
        .unwrap();
    let fleet = Fleet::new();
    let publisher = run_publisher(&store, &fleet.hub, &fleet.vault);
    tokio::pin!(publisher);

    let flag = Arc::new(WakeFlag::default());
    let waker = Waker::from(Arc::clone(&flag));
    assert!(publisher
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    assert!(fleet.frames().is_empty());
    assert_eq!(db.mode("legacy-local"), "local");
    channel(&store, "channel", None, vec![]);

    assert!(
        flag.0.load(Ordering::Relaxed),
        "room create reservation did not notify the publisher task"
    );
    assert!(poll!(&mut publisher).is_pending());
    assert!(store.get_room("channel").unwrap().is_none());
    assert_eq!(fleet.frames().len(), 1, "expected one Create record");
    assert_eq!(fleet.receive_new(&store).await, [HubIntake::Applied]);
    assert_eq!(db.mode("channel"), "hub");
}

#[tokio::test(start_paused = true)]
async fn shared_room_post_outbox_insert_wakes_the_idle_publisher() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let db = Database::new(&dir, "post-publisher");
    let store = db.open(BOX);
    let fleet = Fleet::new();
    let room = "channel";
    channel(&store, room, None, vec![]);
    fleet.drain(&store).await;
    fleet.receive_new(&store).await;
    assert_eq!(db.mode(room), "hub");
    let before = fleet.frames().len();

    let publisher = run_publisher(&store, &fleet.hub, &fleet.vault);
    tokio::pin!(publisher);
    let flag = Arc::new(WakeFlag::default());
    let waker = Waker::from(Arc::clone(&flag));
    assert!(publisher
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    let post_id = pending_id(post_at_fence(&store, room, "shared post", 100_001));

    assert!(
        flag.0.load(Ordering::Relaxed),
        "post commit did not notify the publisher task"
    );
    assert!(poll!(&mut publisher).is_pending());
    let frames = fleet.frames();
    assert_eq!(
        frames.len(),
        before + 1,
        "post insert did not wake the publisher"
    );
    assert_eq!(frames.last().unwrap().0, hub_room_message_id(&post_id));
}

#[tokio::test]
async fn missing_subject_rejects_the_post_without_blocking_other_rooms() {
    use prefrontal_core_store::room_hub::HubWriteState;

    let _clock = prefrontal_core_store::InjectedClock::set(100_000);
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let db = Database::new(&dir, "missing-subject");
    let store = db.open(BOX);
    let fleet = Fleet::new();
    let lost = "lost-subject";
    let healthy = "healthy-subject";
    for room in [lost, healthy] {
        channel(&store, room, None, vec![]);
    }
    fleet.drain(&store).await;
    fleet.receive_new(&store).await;
    assert_eq!(db.mode(lost), "hub");
    assert_eq!(db.mode(healthy), "hub");
    let subject = hub_room_subject(lost).unwrap();
    fleet
        .hub
        .frames
        .lock()
        .unwrap()
        .retain(|(_, frame)| frame.subject != subject);

    let mut input = post_input("post to the lost subject", 100_001);
    input.send_id = Some("missing-subject-send".into());
    let post = || {
        store
            .admit_room_post(lost, &chair(), &input, false, None, &[])
            .unwrap()
    };
    let lost_id = pending_id(post());
    let healthy_id = pending_id(post_at_fence(&store, healthy, "unrelated post", 100_002));

    assert_eq!(fleet.publish(&store).await, Ok(true));
    assert_eq!(db.mode(lost), "gapped");
    let RoomPostAdmission::Echoed(reply) = post() else {
        panic!("a retry must recover the rejection");
    };
    assert_eq!(reply.event_id, lost_id);
    assert_eq!(reply.state, HubWriteState::Rejected);
    assert!(reply.reason.is_some_and(|reason| !reason.is_empty()));
    let pending = store.room_pending_writes(lost, &chair()).unwrap();
    assert_eq!(pending[0].state, HubWriteState::Rejected);

    assert_eq!(fleet.publish(&store).await, Ok(true));
    assert_eq!(
        fleet.frames().last().unwrap().0,
        hub_room_message_id(&healthy_id)
    );
    assert_eq!(fleet.receive_new(&store).await, [HubIntake::Applied]);
    assert!(store
        .room_pending_writes(healthy, &chair())
        .unwrap()
        .is_empty());
}
