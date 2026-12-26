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

async fn send(a: &BoxStore, b: &BoxStore, bus: &FakeBus, pmid: &str) -> i64 {
    crate::agent_registry_ops::queue_peer_delivery(
        &a.store,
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
    let now = a.store.get_message(pmid).unwrap().unwrap().created_at;
    a.pass(now);
    hand_over(a, b, bus, now).await;
    hand_over(b, a, bus, now).await;
    let delivery = a.store.get_agent_delivery(AGENT, pmid).unwrap().unwrap();
    assert_eq!(delivery.state, "accepted_delivered");
    now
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
    let unconfirmed = |b: &BoxStore, now: i64| {
        let item = item_on(b, now);
        b.store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE inbox_item SET state='unconfirmed' WHERE item_id=?1",
                    [&item],
                )?;
                Ok(())
            })
            .unwrap();
        let end = b.item(&item).created_at_ms + UNCONFIRMED_BOUND_MS;
        b.store.inbox_reconcile_unconfirmed(end).unwrap();
        end
    };
    let expired = |b: &BoxStore, now: i64| {
        let end = now + 49 * HOUR;
        b.store.inbox_sweep_stranded(end).unwrap();
        end
    };
    let never_accepted_by_the_next_computer = |b: &BoxStore, now: i64| {
        b.claim(C, 3);
        b.pass(now);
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
