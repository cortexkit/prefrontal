use crate::inbox::render::BATCH_BOUND_BYTES;
use crate::runtime_tests::others::inbox_runner_head_queue::Fixture;
use cortexkit_role_agent_inbox::post::Attention;
use cortexkit_role_agent_inbox::post::{Content, Notice};
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_store::inbox::InboxContext;
use prefrontal_core_store::inbox::InboxTarget;
use serde_json::json;

fn post(f: &Fixture, key: &str, text: &str, attention: Attention, due: u64) -> String {
    f.store
        .inbox_insert(
            &InboxContext::core("test", Attention::Wake),
            &InboxTarget::Head("head".into()),
            &Notice::new(key, Content::text(text), attention).with_deliver_after_ms(due),
            &[],
            2,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

#[tokio::test]
async fn oversized_tool_result_bundle_sends_a_prefix_then_the_remaining_items() {
    let f = Fixture::new(true);
    let scheduler = f.scheduler();
    f.activity(true, 2);
    let bodies = ["a".repeat(6144), "b".repeat(2304), "c".repeat(768)];
    let ids = bodies.each_ref().map(|text| {
        let id = post(&f, &text[..1], text, Attention::Wake, 3);
        f.conn
            .execute(
                "UPDATE inbox_item SET family='worker_notice' WHERE item_id=?1",
                [&id],
            )
            .unwrap();
        id
    });

    let first = f.send_due(&scheduler, 10).await.unwrap();
    {
        let sends = f.sender.sends.lock().unwrap();
        let prompt = sends[0]["prompt"].as_str().unwrap();
        assert!(
            prompt.len() <= 8 * 1024,
            "first prompt is {} bytes",
            prompt.len()
        );
        assert_eq!(sends[0]["delivery"], json!(["tool_result", "idle_start"]));
        assert!(prompt.contains(&bodies[0]));
        assert!(!prompt.contains(&bodies[1]));
        assert!(!prompt.contains(&bodies[2]));
    }
    assert_eq!(f.item(&ids[0]).attempt_id, Some(first.attempt_id));
    for id in &ids[1..] {
        assert_eq!(f.item(id).state, ItemState::Pending);
    }

    let second = f.send_due(&scheduler, 20).await.unwrap();
    let sends = f.sender.sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    let prompt = sends[1]["prompt"].as_str().unwrap();
    assert!(prompt.len() <= 8 * 1024);
    assert_eq!(sends[1]["delivery"], json!(["tool_result", "idle_start"]));
    assert!(!prompt.contains(&bodies[0]));
    assert!(prompt.find(&bodies[1]).unwrap() < prompt.find(&bodies[2]).unwrap());
    for id in &ids[1..] {
        assert_eq!(f.item(id).attempt_id, Some(second.attempt_id.clone()));
    }
}

#[tokio::test]
async fn oversized_mixed_bundle_does_not_queue_the_quiet_wake_first() {
    let f = Fixture::new(true);
    let scheduler = f.scheduler();
    f.activity(true, 2);
    let quiet_body = "q".repeat(4090);
    let quiet = post(&f, "quiet", &quiet_body, Attention::Wake, 3);
    f.conn
        .execute(
            "UPDATE inbox_item SET family='peer_message', source_json=json_set(source_json,'$.urgency','low') WHERE item_id=?1",
            [&quiet],
        )
        .unwrap();
    let mid_turn_body = "r".repeat(4090);
    let mid_turn = post(&f, "tool-result", &mid_turn_body, Attention::Wake, 4);
    f.conn
        .execute(
            "UPDATE inbox_item SET family='worker_notice' WHERE item_id=?1",
            [&mid_turn],
        )
        .unwrap();

    let first = f.send_due(&scheduler, 10).await.unwrap();
    {
        let sends = f.sender.sends.lock().unwrap();
        let prompt = sends[0]["prompt"].as_str().unwrap();
        assert!(prompt.contains(&mid_turn_body));
        assert!(!prompt.contains(&quiet_body));
        assert_eq!(sends[0]["delivery"], json!(["tool_result", "idle_start"]));
    }
    assert_eq!(f.item(&mid_turn).attempt_id, Some(first.attempt_id));
    assert_eq!(f.item(&quiet).state, ItemState::Pending);

    let second = f.send_due(&scheduler, 20).await.unwrap();
    let sends = f.sender.sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    assert!(sends[1]["prompt"].as_str().unwrap().contains(&quiet_body));
    assert!(sends[1].get("delivery").is_none());
    assert_eq!(f.item(&quiet).attempt_id, Some(second.attempt_id));
}

#[tokio::test]
async fn silent_item_due_first_does_not_block_a_ride_item() {
    let f = Fixture::new(true);
    let scheduler = f.scheduler();
    let silent_text = "s".repeat(15_360);
    let ride_text = "r".repeat(2_048);
    let silent = post(&f, "silent", &silent_text, Attention::Silent, 100);
    let ride = post(&f, "ride", &ride_text, Attention::Ride, 200);
    let wake = post(&f, "wake", "first wake", Attention::Wake, 300);

    let first = f.send_due(&scheduler, 10_000).await.unwrap();
    {
        let sends = f.sender.sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        let prompt = sends[0]["prompt"].as_str().unwrap();
        assert!(prompt.len() <= BATCH_BOUND_BYTES);
        assert!(prompt.contains(&ride_text));
        assert!(!prompt.contains(&silent_text));
    }
    assert_eq!(f.item(&ride).attempt_id, Some(first.attempt_id.clone()));
    assert_eq!(f.item(&wake).attempt_id, Some(first.attempt_id));
    assert_eq!(f.item(&silent).state, ItemState::Pending);
    assert!(f.item(&silent).attempt_id.is_none());

    // A newer idle observation admits another queued send. Wait beyond the
    // 60-second idle coalescing delay, then carry the silent notice with a new
    // wake because a silent notice cannot start a turn by itself.
    f.activity(false, 10_001);
    let next_wake = post(&f, "next-wake", "next wake", Attention::Wake, 10_002);
    let second = f.send_due(&scheduler, 80_000).await.unwrap();
    let sends = f.sender.sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    let prompt = sends[1]["prompt"].as_str().unwrap();
    assert!(prompt.len() <= BATCH_BOUND_BYTES);
    assert!(prompt.contains(&silent_text));
    assert!(!prompt.contains(&ride_text));
    assert_eq!(f.item(&silent).attempt_id, Some(second.attempt_id.clone()));
    assert_eq!(f.item(&next_wake).attempt_id, Some(second.attempt_id));
}

#[tokio::test]
async fn all_fitting_items_keep_the_existing_delivery_order() {
    let f = Fixture::new(true);
    let scheduler = f.scheduler();
    let silent = post(&f, "silent", "[silent-first-due]", Attention::Silent, 100);
    let ride = post(&f, "ride", "[ride-later-due]", Attention::Ride, 200);
    let wake = post(&f, "wake", "[wake-last-due]", Attention::Wake, 300);

    let bundle = f.send_due(&scheduler, 10_000).await.unwrap();
    let sends = f.sender.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    let prompt = sends[0]["prompt"].as_str().unwrap();
    assert!(prompt.len() <= BATCH_BOUND_BYTES);
    let wake_at = prompt.find("[wake-last-due]").unwrap();
    let silent_at = prompt.find("[silent-first-due]").unwrap();
    let ride_at = prompt.find("[ride-later-due]").unwrap();
    assert!(wake_at < silent_at && silent_at < ride_at);
    for item in [&wake, &silent, &ride] {
        assert_eq!(f.item(item).attempt_id, Some(bundle.attempt_id.clone()));
    }
}

#[tokio::test]
async fn wake_items_take_space_before_an_earlier_silent_item() {
    let f = Fixture::new(true);
    let scheduler = f.scheduler();
    let silent_text = "s".repeat(15_360);
    let wake_text = "w".repeat(2_048);
    let silent = post(&f, "silent", &silent_text, Attention::Silent, 100);
    let first_wake = post(&f, "first-wake", "first wake", Attention::Wake, 200);
    let later_wake = post(&f, "later-wake", &wake_text, Attention::Wake, 300);

    let bundle = f.send_due(&scheduler, 10_000).await.unwrap();
    let sends = f.sender.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    let prompt = sends[0]["prompt"].as_str().unwrap();
    assert!(prompt.len() <= BATCH_BOUND_BYTES);
    assert!(prompt.find("first wake").unwrap() < prompt.find(&wake_text).unwrap());
    assert!(!prompt.contains(&silent_text));
    for item in [&first_wake, &later_wake] {
        assert_eq!(f.item(item).attempt_id, Some(bundle.attempt_id.clone()));
    }
    assert_eq!(f.item(&silent).state, ItemState::Pending);
}
