use crate::inbox::runner_head::verdict;
use crate::inbox::runner_head::Verdict;
use crate::runtime_tests::others::inbox_runner_head_queue::Fixture;
use cortexkit_role_agent_inbox::read::ItemState;
use serde_json::Value;

#[tokio::test]
async fn send_promote_v2_pending_is_followed_without_resend_until_step_receipt() {
    for (host, sample) in crate::send_promote_v2_samples::samples() {
        let f = Fixture::new(true);
        let item = f.sibling();
        let now = crate::clock::now_ms();
        *f.sender.send_reply.lock().unwrap() = sample["session.send"].clone();
        *f.sender.status.lock().unwrap() = sample["session.send_status.pending"].clone();
        for reply in [
            "session.send",
            "session.send_status.pending",
            "session.send_status.landed",
        ] {
            assert_eq!(
                verdict(&Ok(sample[reply].clone())),
                Verdict::Landed,
                "{host} {reply}"
            );
        }

        let scheduler = f.scheduler();
        let attempt = f.send_due(&scheduler, now + 1).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::InFlight, "{host}");
        assert_eq!(
            f.sender.status_ids.lock().unwrap().as_slice(),
            &[attempt.send_id.clone()]
        );
        {
            let sends = f.sender.sends.lock().unwrap();
            assert!(sends[0].get("delivery").is_none(), "{host}");
            assert!(sends[0].get("delivery_order").is_none(), "{host}");
        }

        // Advancing past the receipt watchdog must not start another send while
        // the runner still holds the original submission behind a long turn.
        for at in [now + 300_001, now + 3_600_001] {
            f.adapter.reconcile_queued(at).await.unwrap();
            assert_eq!(f.item(&item).state, ItemState::InFlight, "{host}");
            assert_eq!(
                f.item(&item).attempt_id.as_deref(),
                Some(attempt.attempt_id.as_str())
            );
            assert!(f.send_due(&scheduler, at + 1).await.is_none(), "{host}");
            assert_eq!(f.sender.sends.lock().unwrap().len(), 1, "{host}");
        }

        *f.sender.status.lock().unwrap() = sample["session.send_status.landed"].clone();
        f.adapter.reconcile_queued(now + 3_630_001).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Landed, "{host}");
        assert!(f
            .store
            .inbox_runner_head_queued_attempts()
            .unwrap()
            .is_empty());
        assert!(f
            .sender
            .status_ids
            .lock()
            .unwrap()
            .iter()
            .all(|id| id == &attempt.send_id));
        assert_eq!(f.sender.sends.lock().unwrap().len(), 1, "{host}");
    }
}

#[test]
fn pi_attachments_recorded_send_verdict() {
    let body: Value = serde_json::from_slice(include_bytes!(
        "../../../../../../test-vectors/thalamus-pi-attachments-v1/send.json"
    ))
    .unwrap();
    assert_eq!(verdict(&Ok(body)), Verdict::Landed);
}
