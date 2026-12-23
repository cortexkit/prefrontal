use super::*;
use cortexkit_bus_trait::PublishReceipt;
use prefrontal_core_store::bus_outbox::OutboxRow;
use publisher::tests::Fixture;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

#[derive(Default)]
struct Recorder {
    calls: AtomicUsize,
    fail_first: bool,
}

#[async_trait::async_trait]
impl publisher::Publish for Recorder {
    async fn publish(&self, _: &OutboxRow, _: &str) -> Result<PublishReceipt, String> {
        let calls = self.calls.fetch_add(1, Relaxed);
        if self.fail_first && calls == 0 {
            return Err("unavailable".into());
        }
        Ok(PublishReceipt::new(1, false))
    }
}

fn empty_store() -> Fixture {
    let f = Fixture::new();
    f.store
        .with_board_write_for_test(|c| c.execute("DELETE FROM bus_outbox", []))
        .unwrap();
    f
}

fn enqueue(store: &AlfonsoCoreStore, family: &str) {
    store.with_board_write_for_test(|c| c.execute(
        "INSERT INTO bus_outbox(msg_id,family,subject,object_kind,object_key,object_key2,created_at,payload_json)
         VALUES (?1,?1,'ck.box_test.room.r.post','room_events','r','1',1,?2)",
        (family, (family == "board").then_some("{}")),
    )).unwrap();
}

#[tokio::test]
async fn quiet_ticks_dispatch_no_reads_even_with_hub_only_backlog() {
    let f = empty_store();
    let clock_start = Instant::now();
    let mut outbox = OutboxPass::new(&f.store, clock_start);
    let account = AccountNames::derive("box_test").unwrap();
    let publish = Recorder::default();
    enqueue(&f.store, "hub_room");
    let before = f.store.connection_access_call_count();
    let mut passes = 0;
    for tick in 0..=120 {
        let elapsed = SERVICE_INTERVAL * tick;
        passes += usize::from(
            outbox
                .drain_if_due(&f.store, &account, &publish, || {
                    (clock_start + elapsed, elapsed.as_millis() as i64)
                })
                .await
                .unwrap(),
        );
    }
    assert_eq!(
        passes, 2,
        "dispatch only at connect and the 30-second backstop"
    );
    assert_eq!(
        f.store.connection_access_call_count() - before,
        2,
        "one empty read per dispatched pass"
    );
    assert_eq!(publish.calls.load(Relaxed), 0);
    let hub = f.store.bus_lookup("hub_room").unwrap().unwrap();
    assert_eq!(
        (hub.attempts, hub.published_at, hub.last_error),
        (0, None, None)
    );
}

#[tokio::test(start_paused = true)]
async fn commit_between_empty_read_and_sleep_wakes_the_local_publisher() {
    let f = empty_store();
    let clock = || (Instant::now(), now_ms());
    let mut outbox = OutboxPass::new(&f.store, clock().0);
    let account = AccountNames::derive("box_test").unwrap();
    let publish = Recorder::default();
    assert!(outbox
        .drain_if_due(&f.store, &account, &publish, clock)
        .await
        .unwrap());
    assert_eq!(publish.calls.load(Relaxed), 0);
    let before = Instant::now();
    enqueue(&f.store, "room");
    outbox.wait_for_service_or_outbox().await;
    assert_eq!(
        Instant::now(),
        before,
        "a pending enqueue must beat the service tick"
    );
    assert!(outbox
        .drain_if_due(&f.store, &account, &publish, clock)
        .await
        .unwrap());
    assert_eq!(publish.calls.load(Relaxed), 1);
}

#[tokio::test]
async fn deferred_family_retries_on_its_deadline_without_an_enqueue() {
    let f = empty_store();
    enqueue(&f.store, "board");
    let start = Instant::now();
    let mut outbox = OutboxPass::new(&f.store, start);
    let account = AccountNames::derive("box_test").unwrap();
    let publish = Recorder {
        fail_first: true,
        ..Recorder::default()
    };
    assert!(outbox
        .drain_if_due(&f.store, &account, &publish, || (start, 0))
        .await
        .unwrap());
    let due = outbox
        .deferred_at
        .expect("the failed board row was deferred");
    assert!(due >= 1_000 && due < IDLE_BACKSTOP.as_millis() as i64);
    assert_eq!(publish.calls.load(Relaxed), 1);
    let before = f.store.connection_access_call_count();
    let tick = |ms| (start + Duration::from_millis(ms as u64), ms);
    assert_eq!(
        outbox.until_pass(tick(due - 1).0, due - 1),
        Duration::from_millis(1)
    );
    assert!(!outbox
        .drain_if_due(&f.store, &account, &publish, || tick(due - 1))
        .await
        .unwrap());
    assert_eq!(f.store.connection_access_call_count(), before);
    assert!(outbox
        .drain_if_due(&f.store, &account, &publish, || tick(due))
        .await
        .unwrap());
    assert_eq!(publish.calls.load(Relaxed), 2);
    let row = f.store.bus_lookup("board").unwrap().unwrap();
    assert_eq!((row.attempts, row.published_at), (2, Some(due)));
    assert_eq!(outbox.deferred_at, None);
}
