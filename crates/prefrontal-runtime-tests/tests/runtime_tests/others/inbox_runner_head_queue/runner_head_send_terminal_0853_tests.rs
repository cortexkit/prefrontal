use crate::inbox::runner_head::verdict;
use crate::inbox::runner_head::Verdict;
use crate::inbox::scheduler::InboxScheduler;
use crate::llm_runner_consumer::send_terminal_0853_tests::{
    not_delivered_samples, pending_sample, sample,
};
use crate::runtime_tests::others::inbox_runner_head_queue::Fixture;
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_store::inbox::InboxAttempt;

use crate::llm_runner_consumer::send_terminal_0853_tests::send_not_delivered_v1_tests::sample as new_sample;

#[tokio::test]
async fn send_awaits_head_waits_and_requires_retraction_before_retry() {
    use serde_json::{json, Value};
    let f = Fixture::new(true);
    let item = f.sibling();
    let now = crate::clock::now_ms();
    let sample = |bytes| {
        let mut reply = serde_json::from_str::<Value>(bytes).unwrap()["result"].clone();
        reply["submission_id"] = json!("submission");
        reply["send_awaits"]["since_ms"] = json!(now);
        reply["send_awaits"]["deadline_ms"] = json!(now + 200_000);
        reply
    };
    *f.sender.send_reply.lock().unwrap() = sample(include_str!(
        "../../../../../prefrontal-core-module/tests/fixtures/send-awaits-v1/after/drain-send.json"
    ));
    *f.sender.status.lock().unwrap() = sample(include_str!(
        "../../../../../prefrontal-core-module/tests/fixtures/send-awaits-v1/after/recovered-send-status.json"
    ));
    let scheduler = f.scheduler();
    let first = f.send_due(&scheduler, now + 1).await.unwrap();
    f.adapter.reconcile_queued(now + 190_000).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    *f.sender.retract_reply.lock().unwrap() = json!("already_started");
    f.adapter.reconcile_queued(now + 205_000).await.unwrap();
    assert_eq!(
        f.item(&item).state,
        ItemState::InFlight,
        "a racing start does not permit a retry"
    );
    *f.sender.retract_reply.lock().unwrap() = json!("retracted");
    f.adapter.reconcile_queued(now + 235_000).await.unwrap();
    assert_returned(&f, &item, &first);
    assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn send_not_delivered_v1_01_02_pending_follows_send_status_then_returns_with_backoff() {
    let f = Fixture::new(true);
    let item = f.sibling();
    let now = crate::clock::now_ms();
    *f.sender.send_reply.lock().unwrap() = new_sample("01");
    *f.sender.status.lock().unwrap() = new_sample("01");
    assert_eq!(verdict(&Ok(new_sample("01"))), Verdict::Landed);
    let scheduler = f.scheduler();
    let first = f.send_due(&scheduler, now + 1).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    assert_eq!(
        f.store.inbox_runner_head_queued_attempts().unwrap()[0].attempt_id,
        first.attempt_id
    );
    assert_eq!(
        *f.sender.status_ids.lock().unwrap(),
        vec![first.send_id.clone()]
    );
    *f.sender.status.lock().unwrap() = new_sample("02");
    f.adapter.reconcile_queued(now + 2).await.unwrap();
    assert_returned(&f, &item, &first);
    assert!(f.send_due(&scheduler, now + 3).await.is_none());
    assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
    assert_eq!(
        *f.sender.status_ids.lock().unwrap(),
        vec![first.send_id.clone(), first.send_id.clone()]
    );
    assert_fresh_delivery(&f, &scheduler, &item, &first, now + 300_001).await;
}

#[tokio::test]
async fn send_not_delivered_v1_03_same_id_reply_is_refused_and_retries_with_fresh_ids() {
    let f = Fixture::new(true);
    let item = f.sibling();
    let now = crate::clock::now_ms();
    let reply = new_sample("03");
    assert_eq!(reply, new_sample("02"));
    assert_eq!(
        verdict(&Ok(reply.clone())),
        Verdict::Refused("not delivered: handover_failed".into())
    );
    *f.sender.send_reply.lock().unwrap() = reply;
    let scheduler = f.scheduler();
    let first = f.send_due(&scheduler, now + 1).await.unwrap();
    assert_returned(&f, &item, &first);
    assert!(f.sender.status_ids.lock().unwrap().is_empty());
    assert!(f.send_due(&scheduler, now + 2).await.is_none());
    assert_fresh_delivery(&f, &scheduler, &item, &first, now + 300_001).await;
}

fn assert_returned(f: &Fixture, item: &str, attempt: &InboxAttempt) {
    let item = f.item(item);
    assert_eq!(item.state, ItemState::Pending);
    assert_eq!(item.attempt_id, None);
    assert_eq!(
        f.store
            .inbox_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        prefrontal_core_store::inbox::AttemptPhase::Settled
    );
    assert!(f
        .store
        .inbox_runner_head_queued_attempts()
        .unwrap()
        .is_empty());
}

async fn assert_fresh_delivery(
    f: &Fixture,
    scheduler: &InboxScheduler,
    item: &str,
    first: &InboxAttempt,
    at: i64,
) {
    let landed = sample("steer delivered as turn with ref");
    *f.sender.send_reply.lock().unwrap() = landed.clone();
    *f.sender.status.lock().unwrap() = landed;
    let next = f.send_due(scheduler, at).await.unwrap();
    assert_ne!(first.attempt_id, next.attempt_id);
    assert_ne!(first.send_id, next.send_id);
    assert_eq!(f.item(item).state, ItemState::Landed);
    assert_eq!(
        f.item(item).attempt_id.as_deref(),
        Some(next.attempt_id.as_str())
    );
    let sends = f.sender.sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    assert_eq!(sends[0]["send_id"], first.send_id);
    assert_eq!(sends[1]["send_id"], next.send_id);
    assert_eq!(sends[0]["prompt"], sends[1]["prompt"]);
    assert!(sends[0]["prompt"].as_str().unwrap().contains("sibling"));
}

#[tokio::test]
async fn send_terminal_0853_direct_refusal_returns_pending_and_retries_only_with_fresh_ids() {
    for refusal in not_delivered_samples() {
        let f = Fixture::new(true);
        let item = f.sibling();
        let now = crate::clock::now_ms();
        *f.sender.send_reply.lock().unwrap() = refusal.clone();
        let scheduler = f.scheduler();
        let first = f.send_due(&scheduler, now + 1).await.unwrap();
        assert_returned(&f, &item, &first);
        assert!(f.sender.status_ids.lock().unwrap().is_empty());
        assert!(f.send_due(&scheduler, now + 2).await.is_none());
        assert_fresh_delivery(&f, &scheduler, &item, &first, now + 300_001).await;
        *f.sender.status.lock().unwrap() = refusal;
        f.adapter.reconcile_queued(now + 300_002).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Landed);
        assert!(f.sender.status_ids.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn reader_0854_pending_receipts_outlive_interrupted_or_cancelled_running_turn() {
    use crate::llm_runner_consumer::{
        decode_run_status_reply_for_test, reader_0854_tests::sample as new_sample,
        LlmRunnerLineageRunState,
    };
    for stopped in new_sample("stopped_runs").as_array().unwrap() {
        let f = Fixture::new(true);
        let item = f.sibling();
        let now = crate::clock::now_ms();
        *f.sender.send_reply.lock().unwrap() = new_sample("pending_send");
        *f.sender.status.lock().unwrap() = new_sample("pending_send");
        let scheduler = f.scheduler();
        let first = f.send_due(&scheduler, now + 1).await.unwrap();
        let status = decode_run_status_reply_for_test(stopped.clone());
        assert!(matches!(
            status.state,
            Some(LlmRunnerLineageRunState::Interrupted | LlmRunnerLineageRunState::Cancelled)
        ));
        f.activity(false, now + 2);
        for at in [now + 3, now + 300_001] {
            f.adapter.reconcile_queued(at).await.unwrap();
            assert_eq!(f.item(&item).state, ItemState::InFlight);
            assert_eq!(
                f.item(&item).attempt_id.as_deref(),
                Some(first.attempt_id.as_str())
            );
            assert_eq!(
                f.store.inbox_runner_head_queued_attempts().unwrap().len(),
                1
            );
            assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
        }
        *f.sender.status.lock().unwrap() = sample("steer delivered as turn with ref");
        f.adapter.reconcile_queued(now + 330_001).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Landed);
        assert!(f
            .sender
            .status_ids
            .lock()
            .unwrap()
            .iter()
            .all(|id| id == &first.send_id));
        assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn send_terminal_0853_queued_refusal_returns_pending_and_retries_only_with_fresh_ids() {
    use crate::llm_runner_consumer::send_terminal_0853_tests::vault_wait_v1_tests as vault;
    use serde_json::json;
    for refusal in not_delivered_samples() {
        let f = Fixture::new(true);
        let item = f.sibling();
        let now = crate::clock::now_ms();
        let is_vault = refusal["reason"] == vault::CODE;
        let [send, status] = if is_vault {
            vault::pending().map(|mut reply| {
                reply["send_awaits"]["since_ms"] = json!(now);
                reply["send_awaits"]["deadline_ms"] = json!(now + 300_000);
                reply
            })
        } else {
            [pending_sample(), pending_sample()]
        };
        *f.sender.send_reply.lock().unwrap() = send;
        *f.sender.status.lock().unwrap() = status;
        let scheduler = f.scheduler();
        let first = f.send_due(&scheduler, now + 1).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::InFlight);
        assert_eq!(
            f.store.inbox_runner_head_queued_attempts().unwrap()[0].attempt_id,
            first.attempt_id
        );
        assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
        *f.sender.status.lock().unwrap() = refusal;
        let refused_at = now + if is_vault { 300_000 } else { 2 };
        f.adapter.reconcile_queued(refused_at).await.unwrap();
        assert_returned(&f, &item, &first);
        assert!(
            f.send_due(&scheduler, refused_at + 1).await.is_none(),
            "a not_delivered status waits for the backoff, like a direct refusal"
        );
        assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
        assert_eq!(
            *f.sender.status_ids.lock().unwrap(),
            vec![first.send_id.clone(), first.send_id.clone()]
        );
        assert_fresh_delivery(&f, &scheduler, &item, &first, refused_at + 300_001).await;
        f.adapter
            .reconcile_queued(refused_at + 300_002)
            .await
            .unwrap();
        assert_eq!(f.sender.status_ids.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn runner_send_early_pending_allocation_stays_in_flight_until_send_status() {
    use crate::runner_send_early_samples::{self as samples, Outcome};
    for pending in samples::pending() {
        let f = Fixture::new(true);
        let item = f.sibling();
        let now = crate::clock::now_ms();
        // An ordinary idle-head wake is due only after the turn-end quiet window.
        f.activity(false, now - 60_001);
        let observation = f.store.runner_head_observation("head").unwrap();
        *f.sender.send_reply.lock().unwrap() = pending.value();
        *f.sender.status.lock().unwrap() = pending.value();
        let scheduler = f.scheduler();
        let first = f.send_due(&scheduler, now + 1).await.unwrap();
        assert_eq!(
            f.item(&item).state,
            ItemState::InFlight,
            "{}/{}",
            pending.set,
            pending.file
        );
        assert_eq!(
            f.store
                .inbox_attempt(&first.attempt_id)
                .unwrap()
                .unwrap()
                .phase,
            prefrontal_core_store::inbox::AttemptPhase::Sending
        );
        f.adapter.reconcile_queued(now + 2).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::InFlight);
        assert_eq!(
            f.store.inbox_runner_head_queued_attempts().unwrap().len(),
            1
        );
        assert!(f.send_due(&scheduler, now + 3).await.is_none());
        assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
        assert_eq!(
            *f.sender.status_ids.lock().unwrap(),
            vec![first.send_id.clone(); 2]
        );
        let errors: i64 = f
            .conn
            .query_row(
                "SELECT COUNT(*) FROM runner_head_turn_failures WHERE consecutive_errors > 0",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(errors, 0);
        assert_eq!(
            f.store.runner_head_observation("head").unwrap(),
            observation
        );
        *f.sender.status.lock().unwrap() = samples::sample("send-not-delivered-v4", "02");
        f.adapter.reconcile_queued(now + 30_002).await.unwrap();
        assert_returned(&f, &item, &first);
    }
    for sample in samples::sends() {
        let f = Fixture::new(true);
        let item = f.sibling();
        let now = crate::clock::now_ms();
        *f.sender.send_reply.lock().unwrap() = samples::sample("send-not-delivered-v4", "01");
        *f.sender.status.lock().unwrap() = samples::sample("send-not-delivered-v4", "01");
        let first = f.send_due(&f.scheduler(), now + 1).await.unwrap();
        *f.sender.status.lock().unwrap() = sample.value();
        f.adapter.reconcile_queued(now + 2).await.unwrap();
        let expected = match sample.outcome {
            Outcome::Pending | Outcome::Active => ItemState::InFlight,
            Outcome::NotDelivered => ItemState::Pending,
            Outcome::Unknown => ItemState::Unconfirmed,
            Outcome::Delivered => ItemState::Landed,
            _ => unreachable!(),
        };
        assert_eq!(
            f.item(&item).state,
            expected,
            "{}/{}",
            sample.set,
            sample.file
        );
        assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
        assert_eq!(
            *f.sender.status_ids.lock().unwrap(),
            vec![first.send_id.clone(); 2]
        );
    }
}
