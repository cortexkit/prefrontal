use super::*;
use prefrontal_core_store::inbox::UNCONFIRMED_BOUND_MS;

const PMID: &str = "pm_handed_over";
const TEXT: &str = "Please check the build";

/// SENDER lives on A and AGENT on B. B has accepted one message from SENDER to
/// AGENT, and A has settled it. Returns when that was.
async fn handed_over() -> (BoxStore, BoxStore, FakeBus, i64) {
    let a = BoxStore::new(A);
    let b = BoxStore::new(B);
    for (rig, remote) in [(&a, AGENT), (&b, SENDER)] {
        rig.store
            .register_inbox_test_head(SENDER, "opencode", "local-sender")
            .unwrap();
        rig.store.inbox_test_mark_not_live(remote).unwrap();
        rig.claim(B, 2);
        rig.claim_agent(SENDER, A, 3);
    }
    let bus = FakeBus::default();
    let now = send(&a, &b, &bus, PMID).await;
    (a, b, bus, now)
}

/// SENDER sends AGENT a message. Returns when that was.
fn queue(rig: &BoxStore, pmid: &str) -> i64 {
    crate::agent_registry_ops::queue_peer_delivery(
        &rig.store,
        AGENT,
        pmid,
        None,
        None,
        false,
        "Alice",
        Some(SENDER),
        Some(&RoomIdentity::new("opencode", "local-sender")),
        TEXT,
        "high",
    )
    .unwrap();
    rig.store.get_message(pmid).unwrap().unwrap().created_at
}

async fn send(a: &BoxStore, b: &BoxStore, bus: &FakeBus, pmid: &str) -> i64 {
    let now = queue(a, pmid);
    a.pass(now);
    hand_over(a, b, bus, now).await;
    hand_over(b, a, bus, now).await;
    assert_eq!(delivery_state(a, pmid), "accepted_delivered");
    now
}

fn delivery_state(rig: &BoxStore, pmid: &str) -> String {
    let delivery = rig.store.get_agent_delivery(AGENT, pmid).unwrap().unwrap();
    delivery.state
}

async fn hand_over(from: &BoxStore, to: &BoxStore, bus: &FakeBus, now: i64) -> usize {
    let frames = from.publish(bus, now).await;
    for frame in &frames {
        assert_eq!(consume_at(to, frame, now).await, Settled::Ack);
    }
    frames.len()
}

fn item_on(rig: &BoxStore, now: i64) -> String {
    let entries = rig.store.inbox_listing(AGENT, now).unwrap().entries;
    assert_eq!(entries.len(), 1);
    entries[0].item.item_id.clone()
}

/// AGENT moves from one computer to another with the waiting `item`, which leaves
/// the first one. The record of the message itself doesn't travel.
fn move_item(from: &BoxStore, to: &BoxStore, item: &str) {
    const COLUMNS: [&str; 15] = [
        "item_id",
        "principal",
        "delegated_source",
        "target_kind",
        "target_id",
        "family",
        "source_json",
        "idempotency_key",
        "replace_key",
        "notice_json",
        "attention",
        "deliver_after_ms",
        "expires_at_ms",
        "state",
        "created_at_ms",
    ];
    let columns = COLUMNS.join(",");
    let row = from
        .store
        .with_board_write_for_test(|conn| {
            let row = conn.query_row(
                &format!("SELECT {columns} FROM inbox_item WHERE item_id=?1"),
                [item],
                |row| {
                    (0..COLUMNS.len())
                        .map(|column| row.get::<_, rusqlite::types::Value>(column))
                        .collect::<rusqlite::Result<Vec<_>>>()
                },
            )?;
            conn.execute("DELETE FROM inbox_receipt WHERE item_id=?1", [item])?;
            conn.execute("DELETE FROM inbox_item WHERE item_id=?1", [item])?;
            Ok(row)
        })
        .unwrap();
    to.store
        .with_board_write_for_test(|conn| {
            conn.execute(
                &format!(
                    "INSERT INTO inbox_item({columns}) VALUES({})",
                    ["?"; COLUMNS.len()].join(",")
                ),
                rusqlite::params_from_iter(row),
            )
        })
        .unwrap();
    assert_eq!(to.item(item).state.as_str(), "pending");
}

/// The inbox sent `item` and doesn't know whether it arrived.
fn mark_unconfirmed(rig: &BoxStore, item: &str) {
    rig.store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE inbox_item SET state='unconfirmed' WHERE item_id=?1",
                [item],
            )?;
            Ok(())
        })
        .unwrap();
}

/// The send of `item` got no answer, and none came within the time for it.
/// Returns when the computer gave up.
fn never_confirmed(rig: &BoxStore, item: &str) -> i64 {
    mark_unconfirmed(rig, item);
    let end = rig.item(item).created_at_ms + UNCONFIRMED_BOUND_MS;
    rig.store.inbox_reconcile_unconfirmed(end).unwrap();
    end
}

/// AGENT never takes its waiting message: `rig` gives up on it and has exactly
/// one bounce for SENDER, even if the checks for expired items and deliveries run
/// again.
fn assert_expires_with_one_bounce(rig: &BoxStore, item: &str, now: i64) {
    let end = now + 49 * HOUR;
    for _ in 0..2 {
        rig.store.inbox_sweep_stranded(end).unwrap();
        assert!(rig.store.expire_agent_deliveries(end).unwrap().is_empty());
    }
    assert_eq!(rig.item(item).retired_reason.as_deref(), Some("expired"));
    let [bounce]: [String; 1] = bounces(rig).try_into().expect("one bounce");
    let bounce = rig
        .store
        .get_agent_delivery(SENDER, &bounce)
        .unwrap()
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bounce.canonical_body_bytes).unwrap();
    assert_eq!(body["delivery_failure"]["delivery_id"], PMID);
    assert_eq!(body["delivery_failure"]["reason"], "delivery_ttl_expired");
    assert!(body["content"].as_str().unwrap().contains(TEXT), "{body}");
}

fn bounces(rig: &BoxStore) -> Vec<String> {
    rig.store
        .list_agent_deliveries_by_state(Some(SENDER), "accepted_queued")
        .unwrap()
        .into_iter()
        .map(|delivery| delivery.delivery_id)
        .collect()
}

#[tokio::test]
async fn giving_up_on_a_message_from_another_computer_tells_its_sender_there_once() {
    let unconfirmed = |b: &BoxStore, now: i64| never_confirmed(b, &item_on(b, now));
    let expired = |b: &BoxStore, now: i64| {
        let end = now + 49 * HOUR;
        b.store.inbox_sweep_stranded(end).unwrap();
        end
    };
    let never_accepted_by_the_next_computer = |b: &BoxStore, now: i64| {
        b.claim(C, 3);
        b.pass(now);
        b.stamp_pending_handoff(now);
        let end = now + RETENTION_MS + 1;
        b.pass(end);
        end
    };
    let cases: [(&dyn Fn(&BoxStore, i64) -> i64, &str); 3] = [
        (&unconfirmed, "delivery_attempts_exhausted"),
        (&expired, "delivery_ttl_expired"),
        (&never_accepted_by_the_next_computer, "handoff_expired"),
    ];
    for (give_up, reason) in cases {
        let (a, b, bus, now) = handed_over().await;
        let end = give_up(&b, now);
        let [bounce]: [String; 1] = bounces(&b).try_into().expect("one bounce");
        // The announcement on the computer's own bus admits every bounce.
        b.store.bus_produce_peer(SENDER, &bounce).unwrap();
        b.pass(end);
        hand_over(&b, &a, &bus, end).await;
        let told = a.store.inbox_listing(SENDER, end).unwrap().entries;
        assert_eq!(told.len(), 1, "{reason}");
        let Content::Text(text) = &told[0].item.notice.content else {
            panic!("a forwarded bounce is plain text");
        };
        assert!(
            text.text.contains(&format!("(reason: {reason})")) && text.text.contains(TEXT),
            "{}",
            text.text
        );

        hand_over(&a, &b, &bus, end).await;
        b.store.inbox_sweep_stranded(end + HOUR).unwrap();
        b.pass(end + HOUR);
        assert!(bounces(&b).is_empty(), "{reason}");
        assert_eq!(hand_over(&b, &a, &bus, end + HOUR).await, 0, "{reason}");
    }
}

#[tokio::test]
async fn a_later_message_does_not_silence_the_bounce_of_an_expired_one() {
    let (a, b, bus, now) = handed_over().await;
    let item = item_on(&b, now);
    b.store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE inbox_item SET expires_at_ms=?2,
                    notice_json=json_set(notice_json,'$.expires_at_ms',?2) WHERE item_id=?1",
                rusqlite::params![item, now],
            )?;
            Ok(())
        })
        .unwrap();
    let later = send(&a, &b, &bus, "pm_later").await;
    b.store.inbox_sweep_stranded(later).unwrap();
    assert_eq!(b.item(&item).retired_reason.as_deref(), Some("expired"));
    assert_eq!(bounces(&b).len(), 1);
}

#[tokio::test]
async fn a_message_from_another_computer_that_was_read_does_not_bounce() {
    let (_a, b, _bus, now) = handed_over().await;
    let item = item_on(&b, now);
    b.store.inbox_read_item(AGENT, &item, now).unwrap();
    assert_eq!(b.item(&item).state.as_str(), "retired");
    b.store.inbox_sweep_stranded(now + 49 * HOUR).unwrap();
    assert!(bounces(&b).is_empty());
}

#[tokio::test]
async fn giving_up_after_the_recipient_moved_on_to_a_third_computer_bounces_once() {
    let (_a, b, _bus, now) = handed_over().await;
    let c = BoxStore::new(C);
    c.store
        .register_inbox_test_head(SENDER, "opencode", "local-sender")
        .unwrap();
    c.store.inbox_test_mark_not_live(SENDER).unwrap();
    c.claim_agent(SENDER, A, 3);
    b.claim(C, 3);
    c.claim(C, 3);
    let item = item_on(&b, now);
    move_item(&b, &c, &item);
    assert!(c.store.get_message(PMID).unwrap().is_none());

    assert_expires_with_one_bounce(&c, &item, now);
}

#[tokio::test]
async fn giving_up_after_the_recipient_came_back_to_its_senders_computer_bounces_once() {
    let (a, b, _bus, now) = handed_over().await;
    a.claim(A, 3);
    b.claim(A, 3);
    let item = item_on(&b, now);
    move_item(&b, &a, &item);
    let message = a.store.get_message(PMID).unwrap().unwrap();
    assert!(message.delivered_at.is_some() && message.read_at.is_none());

    assert_expires_with_one_bounce(&a, &item, now);
    let message = a.store.get_message(PMID).unwrap().unwrap();
    assert!(message.discarded_at.is_some());
}

/// The recipient saw the message in the list of its messages while the inbox
/// still waited to hear whether its own send had arrived.
#[test]
fn a_message_delivered_on_its_senders_computer_does_not_bounce() {
    let a = BoxStore::new(A);
    a.store
        .register_inbox_test_head(SENDER, "opencode", "local-sender")
        .unwrap();
    let now = queue(&a, PMID);
    let item = item_on(&a, now);
    mark_unconfirmed(&a, &item);
    a.store
        .retire_listed_peer_wakes("local-target", &[PMID], now)
        .unwrap();
    assert_eq!(delivery_state(&a, PMID), "accepted_delivered");
    let message = a.store.get_message(PMID).unwrap().unwrap();
    assert!(message.delivered_at.is_some() && message.read_at.is_none());

    never_confirmed(&a, &item);
    assert_eq!(
        a.item(&item).retired_reason.as_deref(),
        Some("undeliverable")
    );
    assert!(bounces(&a).is_empty());
}
