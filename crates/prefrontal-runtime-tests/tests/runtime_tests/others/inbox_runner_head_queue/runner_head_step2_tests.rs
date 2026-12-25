use crate::inbox::runner_head::refusal_return_cause;
use crate::inbox::runner_head::verdict;
use crate::inbox::runner_head::Verdict;
use crate::not_delivered_step2_samples::{Sample, SAMPLES};
use crate::runtime_tests::others::inbox_runner_head_queue::Fixture;
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_store::inbox::AttemptPhase;
use prefrontal_core_store::inbox::ReturnCause;
use serde_json::Value;

#[tokio::test]
async fn not_delivered_step2_send_status_backs_off_proven_unsent_and_holds_unknown() {
    for sample in SAMPLES {
        let f = Fixture::new(true);
        let item = f.sibling();
        let attempt = f.freeze(&[item.clone()]);
        *f.sender.status.lock().unwrap() = Sample::value(sample.send_status);
        f.adapter.reconcile_queued(30_010).await.unwrap();
        assert_eq!(
            f.item(&item).state,
            if sample.proven_not_delivered {
                ItemState::Pending
            } else {
                ItemState::Unconfirmed
            },
            "{}",
            sample.name
        );
        assert_eq!(
            f.store
                .inbox_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap()
                .phase,
            AttemptPhase::Settled,
            "{}",
            sample.name
        );
        assert!(f.sender.sends.lock().unwrap().is_empty(), "{}", sample.name);
        assert!(
            f.send_due(&f.scheduler(), 30_011).await.is_none(),
            "{}",
            sample.name
        );
    }
}

#[tokio::test]
async fn not_delivered_step2_send_and_same_id_repeat_use_live_admission_reader() {
    for sample in SAMPLES {
        for body in [sample.send_first, sample.send_repeat] {
            let reply = Sample::value(body);
            let read: Value =
                cortexkit_role_llm_runner::wire::read_reply(&Sample::reply(body)).unwrap();
            assert_eq!(read, reply);
            let result = Ok(read);
            if reply["state"] == "not_delivered" {
                assert!(
                    matches!(verdict(&result), Verdict::Refused(_)),
                    "{}",
                    sample.name
                );
                assert!(matches!(
                    refusal_return_cause(&result, 10),
                    ReturnCause::Backoff
                ));
            } else if reply["state"] == "finished"
                && reply["delivered"]
                    .get("as")
                    .is_some_and(|as_| !matches!(as_.as_str(), Some("step" | "turn")))
            {
                // A finished send whose receipt says neither step nor turn may
                // never have reached the session, so it stays unconfirmed.
                assert!(
                    matches!(verdict(&result), Verdict::Unknown(_)),
                    "{}",
                    sample.name
                );
            } else {
                assert!(
                    matches!(verdict(&result), Verdict::Landed),
                    "{}",
                    sample.name
                );
            }
        }
    }
}
