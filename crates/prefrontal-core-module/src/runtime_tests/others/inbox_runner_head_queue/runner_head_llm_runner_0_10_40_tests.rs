//! llm-runner 0.10.40 send receipts through the runner-head inbox adapter: the
//! direct `session.send` reply and the queued `session.send_status` follow-up.
//! A turn or step receipt lands the attempt; a steer still waiting for its step
//! keeps it in flight.

use super::*;
use crate::runtime_tests::runner::llm_runner_reader_checks_0_10_40::send_cases;

const RUNNERS: [(&str, &str); 2] = [("broca", "broca"), ("opencode2", "thalamus-harness")];

#[tokio::test]
async fn broca_immediate_turn_lands_wake_and_releases_delivery_slot() {
    for sample in prefrontal_base::broca_immediate_turn_samples::samples() {
        let file = &sample.file;
        let f = Fixture::on_runner(true, "broca", "broca");
        let item = f.sibling();
        let direct = sample.method == "session.send";
        let ids = std::slice::from_ref(&item);
        let attempt = if direct {
            f.freeze_unreturned(ids)
        } else {
            f.freeze(ids)
        };
        assert_eq!(attempt.delivery_mode, RUNNER_HEAD_QUEUE, "{file}");
        let held = || {
            f.store
                .inbox_runner_head_queue_held(&attempt.target, attempt.residence_epoch, 10_000)
                .unwrap()
        };
        assert!(held(), "{file}: slot should be held before receipt");

        if direct {
            *f.sender.send_reply.lock().unwrap() = sample.body();
            f.adapter.deliver(attempt.clone()).await;
            assert!(f.sender.status_ids.lock().unwrap().is_empty(), "{file}");
        } else {
            *f.sender.status.lock().unwrap() = sample.body();
            f.adapter.reconcile_queued(10_000).await.unwrap();
            assert_eq!(
                *f.sender.status_ids.lock().unwrap(),
                [attempt.send_id.clone()],
                "{file}"
            );
        }
        assert_eq!(f.item(&item).state, ItemState::Landed, "{file}");
        assert_eq!(
            f.store
                .inbox_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap()
                .phase,
            AttemptPhase::Settled,
            "{file}"
        );
        assert!(
            !held(),
            "{file}: receipt should release the slot without a new idle observation"
        );
        assert_eq!(
            f.sender.sends.lock().unwrap().len(),
            usize::from(direct),
            "{file}"
        );
        println!("{file}: PASS (runner-head inbox landed and slot released)");
    }
}

fn cases() -> Vec<(Value, bool)> {
    let mut cases = Vec::new();
    for (group, delivered) in [
        ("immediate_starts", true),
        ("steer_before_step", false),
        ("steer_after_step", true),
    ] {
        for case in send_cases(group) {
            cases.push((case, delivered));
        }
    }
    cases
}

#[tokio::test]
async fn llm_runner_0_10_40_direct_send_reply_lands_only_on_a_final_receipt() {
    for (harness, runner) in RUNNERS {
        for (case, delivered) in cases() {
            let name = format!("{harness}: {}", case["name"].as_str().unwrap());
            let f = Fixture::on_runner(true, harness, runner);
            let item = f.sibling();
            let attempt = f.freeze_unreturned(std::slice::from_ref(&item));
            assert_eq!(attempt.delivery_mode, RUNNER_HEAD_QUEUE, "{name}");
            *f.sender.send_reply.lock().unwrap() = case["send"].clone();
            *f.sender.status.lock().unwrap() = case["send_status"].clone();

            f.adapter.deliver(attempt.clone()).await;
            let want = if delivered {
                ItemState::Landed
            } else {
                ItemState::InFlight
            };
            assert_eq!(f.item(&item).state, want, "{name}");
            let latest = f.store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap();
            let phase = if delivered {
                AttemptPhase::Settled
            } else {
                AttemptPhase::Sending
            };
            assert_eq!(latest.phase, phase, "{name}");
            assert_eq!(f.sender.sends.lock().unwrap().len(), 1, "{name}");
            assert!(f.sender.retracted.lock().unwrap().is_empty(), "{name}");
        }
    }
}

#[tokio::test]
async fn llm_runner_0_10_40_queued_send_status_lands_only_on_a_final_receipt() {
    for (harness, runner) in RUNNERS {
        for (case, delivered) in cases() {
            let name = format!("{harness}: {}", case["name"].as_str().unwrap());
            let f = Fixture::on_runner(true, harness, runner);
            let item = f.sibling();
            let attempt = f.freeze(std::slice::from_ref(&item));
            *f.sender.status.lock().unwrap() = case["send_status"].clone();

            f.adapter.reconcile_queued(10_000).await.unwrap();
            let want = if delivered {
                ItemState::Landed
            } else {
                ItemState::InFlight
            };
            assert_eq!(f.item(&item).state, want, "{name}");
            assert_eq!(
                *f.sender.status_ids.lock().unwrap(),
                [attempt.send_id.clone()],
                "{name}"
            );
            assert!(f.sender.sends.lock().unwrap().is_empty(), "{name}");
        }
    }
}

/// THALAMUS turn-receipt samples on a Third-Party Harnesses head: the first
/// send answers `pending`, so the attempt stays in flight; the `send_status`
/// turn receipt, read while the run is active or after it ended, lands it.
#[tokio::test]
async fn thalamus_turn_receipt_v1_lands_on_the_status_turn_receipt() {
    use crate::runtime_tests::runner::llm_runner_reader_checks_0_10_40::thalamus_turn_receipts;
    for (file, steps) in thalamus_turn_receipts() {
        let reply = |name: &str| {
            steps
                .iter()
                .find(|(step, _)| step == name)
                .unwrap()
                .1
                .clone()
        };
        for status_step in ["send_status_started", "send_status_ended"] {
            let name = format!("{file} / {status_step}");
            let f = Fixture::on_runner(true, "opencode2", "thalamus-harness");
            let item = f.sibling();
            let attempt = f.freeze_unreturned(std::slice::from_ref(&item));
            assert_eq!(attempt.delivery_mode, RUNNER_HEAD_QUEUE, "{name}");
            // The direct reply and the status read right after it are both the
            // pending first reply: nothing has reached the model yet.
            *f.sender.send_reply.lock().unwrap() = reply("send");
            *f.sender.status.lock().unwrap() = reply("send");
            f.adapter.deliver(attempt.clone()).await;
            assert_eq!(f.item(&item).state, ItemState::InFlight, "{name}");
            let latest = f.store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap();
            assert_eq!(latest.phase, AttemptPhase::Sending, "{name}");

            *f.sender.status.lock().unwrap() = reply(status_step);
            f.adapter.reconcile_queued(100_000).await.unwrap();
            assert_eq!(f.item(&item).state, ItemState::Landed, "{name}");
            assert_eq!(f.sender.sends.lock().unwrap().len(), 1, "{name}");
            assert!(f.sender.retracted.lock().unwrap().is_empty(), "{name}");
        }
    }
}
