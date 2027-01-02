use crate::inbox::runner_head::final_refusal;
use crate::inbox::runner_head::RunnerHeadAdapter;
use crate::inbox::runner_head::RunnerHeadSender;
use crate::inbox::scheduler::DeliveryOutcome;
use crate::runtime_tests::others::inbox_runner_head_queue::Fixture;
use crate::runtime_tests::others::inbox_runner_head_queue::Sender;
use async_trait::async_trait;
use cortexkit_role_agent_inbox::post::Attention;
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_store::dev_descriptor;
use prefrontal_core_store::inbox::InboxAttempt;
use prefrontal_core_store::inbox::InboxTarget;
use prefrontal_core_store::inbox::{
    ActivityObservation, AttemptPhase, ClaimReply, ClaimTrigger, InboxClaim, InboxContext,
};
use prefrontal_core_store::open_migrated_for_tests;
use prefrontal_core_store::user_notice::UserNotice;
use serde_json::json;
use serde_json::Value;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use subc_protocol::ErrorBody;

const ROUTING_REFUSALS: [&[u8]; 3] = [
    include_bytes!("../../../../../../test-vectors/broca-routing-unavailable-v1/routing_unavailable.no_decision_within_budget.json"),
    include_bytes!("../../../../../../test-vectors/broca-routing-unavailable-v1/routing_unavailable.unreachable.json"),
    include_bytes!("../../../../../../test-vectors/broca-routing-unavailable-v1/routing_unavailable.invalid_pick.json"),
];

struct RefusingSender {
    reply: Mutex<Result<Value, ErrorBody>>,
    status: Mutex<Option<Value>>,
    status_error: Mutex<Option<ErrorBody>>,
    sent_to: Mutex<Vec<String>>,
    result: Mutex<Result<Value, ErrorBody>>,
    run_status_ids: Mutex<Vec<String>>,
    status_ids: Mutex<Vec<String>>,
}

#[async_trait]
impl RunnerHeadSender for RefusingSender {
    async fn send(&self, agent: &str, _: Value) -> Result<Value, ErrorBody> {
        self.sent_to.lock().unwrap().push(agent.into());
        self.reply.lock().unwrap().clone()
    }

    async fn queued_status(&self, _: &str, send: &str) -> Result<Option<Value>, ErrorBody> {
        self.status_ids.lock().unwrap().push(send.into());
        if let Some(error) = self.status_error.lock().unwrap().clone() {
            return Err(error);
        }
        Ok(self.status.lock().unwrap().clone())
    }

    async fn run_result(&self, _: &str, run: &str) -> Result<Value, ErrorBody> {
        assert_eq!(run, "run-16");
        self.result.lock().unwrap().clone()
    }

    async fn run_status(&self, _: &str, run: &str) -> Result<Option<Value>, ErrorBody> {
        self.run_status_ids.lock().unwrap().push(run.into());
        self.result.lock().unwrap().clone().map(Some)
    }
}

fn setup() -> (Fixture, Arc<RefusingSender>, Arc<AtomicI64>) {
    setup_on_runner("opencode", "thalamus-harness")
}

fn setup_on_runner(harness: &str, runner: &str) -> (Fixture, Arc<RefusingSender>, Arc<AtomicI64>) {
    let mut f = Fixture::on_runner(false, harness, runner);
    let sender = Arc::new(RefusingSender {
        reply: Mutex::new(Err(ErrorBody::new("session_unconverted", "refused"))),
        status: Mutex::new(None),
        status_error: Mutex::default(),
        sent_to: Mutex::new(vec![]),
        result: Mutex::new(Err(ErrorBody::new("transient", "unavailable"))),
        run_status_ids: Mutex::default(),
        status_ids: Mutex::default(),
    });
    let clock = Arc::new(AtomicI64::new(10));
    f.adapter =
        RunnerHeadAdapter::new(f.store.clone(), sender.clone()).with_receipt_clock(clock.clone());
    (f, sender, clock)
}

async fn send_at(f: &Fixture, clock: &AtomicI64, agent: &str, now: i64) -> Option<InboxAttempt> {
    clock.store(now, Ordering::Relaxed);
    let scheduler = f.scheduler();
    let Ok(pending) = scheduler
        .claim_target(&InboxTarget::Head(agent.into()), false, now)
        .unwrap()
    else {
        return None;
    };
    let DeliveryOutcome::Sent { attempt_id } = scheduler.deliver(pending, now).unwrap() else {
        panic!("expected a send")
    };
    let attempt = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
    f.adapter.deliver(attempt.clone()).await;
    Some(attempt)
}

fn notice(f: &Fixture, agent: &str) -> Option<UserNotice> {
    f.store
        .get_user_notice_by_key(
            "system",
            "system",
            &format!("head-delivery-refusals:{agent}"),
        )
        .unwrap()
}

/// What the notice pass does every minute. The first refusal in these tests is at 10.
fn scan_refusals(f: &Fixture, now: i64) {
    f.store.scan_user_notice_delivery_refusals(now).unwrap();
}

fn account_notice_logs(logs: &crate::log_capture::LogCapture) -> Vec<String> {
    logs.entries()
        .into_iter()
        .filter_map(|(level, line)| {
            (level == tracing::Level::INFO
                && line.contains("filed a notice for a Fonso waiting for an account"))
            .then_some(line)
        })
        .collect()
}

fn notice_count(f: &Fixture) -> i64 {
    f.conn
        .query_row(
            "SELECT COUNT(*) FROM user_notice WHERE key LIKE 'head-delivery-refusals:%'",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

fn retry_at(f: &Fixture, item: &str) -> i64 {
    f.conn
        .query_row(
            "SELECT retry_at_ms FROM inbox_claim_block WHERE item_id=?1",
            [item],
            |r| r.get(0),
        )
        .unwrap()
}

/// When a head whose account has no room is tried again. The wait belongs to the head, not to
/// one of its items.
fn account_retry_at(f: &Fixture, agent: &str) -> i64 {
    f.conn
        .query_row(
            "SELECT account_retry_at_ms FROM runner_head_delivery_refusals WHERE agent_id=?1",
            [agent],
            |r| r.get(0),
        )
        .unwrap()
}

fn streak(f: &Fixture, agent: &str) -> Option<(i64, i64)> {
    use rusqlite::OptionalExtension;
    f.conn.query_row("SELECT consecutive_refusals,first_refused_at_ms FROM runner_head_delivery_refusals WHERE agent_id=?1", [agent], |r| Ok((r.get(0)?, r.get(1)?))).optional().unwrap()
}

/// Nobody is signed in at the provider of the head's model. The person reads what helps, and the
/// messages are tried again as soon as routing says that its supply changed.
#[tokio::test]
async fn a_missing_sign_in_is_named_and_its_messages_go_out_right_after_routings_notice() {
    let (f, sender, clock) = setup();
    let refusal = ErrorBody::new("provider_not_signed_in", "no usable sign-in")
        .with_detail(json!({"class":"permanent"}));
    *sender.reply.lock().unwrap() = Err(refusal);
    let item = f.sibling();
    send_at(&f, &clock, "head", 10).await.unwrap();
    let shown = notice(&f, "head").expect("waiting doesn't end it, so the person hears at once");
    assert_eq!(shown.title, "Head needs a sign-in.");
    assert_eq!(
        shown.body.unwrap(),
        "It works with test, and nobody is signed in there on this computer. Sign in, or give it another model. Its messages wait until then."
    );

    let early = retry_at(&f, &item) - 1;
    assert!(send_at(&f, &clock, "head", early).await.is_none());
    f.store.inbox_supply_changed(early).unwrap();
    *sender.reply.lock().unwrap() = Ok(
        json!({"state":"active", "run_id":"signed-in", "delivered":{"as":"turn", "ref":"signed-in"}}),
    );
    send_at(&f, &clock, "head", early).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Landed);
    assert!(notice(&f, "head").unwrap().resolved_at.is_some());
}

#[tokio::test]
async fn final_unknown_send_head_keeps_uncertainty_without_a_refusal_or_another_probe() {
    use crate::llm_runner_consumer::first_send_probe::test_broca::FINAL_UNKNOWN_SEND_ERROR;
    for after_lost_reply in [false, true] {
        let (f, sender, clock) = setup();
        let first = f.notice("uncertain");
        let refusal = || serde_json::from_str(FINAL_UNKNOWN_SEND_ERROR).unwrap();
        *sender.reply.lock().unwrap() = Err(if after_lost_reply {
            ErrorBody::new("runner_head_outcome_unknown", "reply lost")
        } else {
            refusal()
        });
        let attempt = send_at(&f, &clock, "head", 10).await.unwrap();
        if after_lost_reply {
            *sender.status_error.lock().unwrap() = Some(refusal());
            f.adapter.follow_queued(&attempt, 11, false).await.unwrap();
        }
        assert_eq!(f.item(&first).state, ItemState::Unconfirmed);
        assert!(streak(&f, "head").is_none());
        assert!(notice(&f, "head").is_none());
        let queries = sender.status_ids.lock().unwrap().len();
        assert_eq!(queries, usize::from(after_lost_reply));
        let next = f.notice("next");
        *sender.reply.lock().unwrap() =
            Ok(json!({"state":"active","delivered":{"as":"turn","ref":"next"}}));
        let sent = send_at(&f, &clock, "head", 12).await.unwrap();
        assert_ne!(attempt.send_id, sent.send_id);
        assert_eq!(f.item(&next).state, ItemState::Landed);
        assert_eq!(sender.sent_to.lock().unwrap().len(), 2);
        let restarted = RunnerHeadAdapter::new(f.store.clone(), sender.clone());
        restarted
            .reconcile_queued(12 + prefrontal_core_store::inbox::UNCONFIRMED_BOUND_MS)
            .await
            .unwrap();
        assert_eq!(sender.status_ids.lock().unwrap().len(), queries);
        assert_eq!(f.item(&first).state, ItemState::Retired);
    }
}

#[tokio::test]
async fn direct_runner_outcome_cannot_be_separated_from_its_return_stamp() {
    for (reply, expected, probes_for_legacy_runner) in [
        (
            Ok(json!({"state":"not_delivered", "reason":"retryable refusal"})),
            ItemState::Pending,
            false,
        ),
        (Ok(json!({"state":"active"})), ItemState::Landed, true),
        (
            Ok(
                json!({"state":"active", "run_id":"run-16", "delivered":{"as":"turn", "ref":"run-16"}}),
            ),
            ItemState::Landed,
            false,
        ),
        (
            Ok(json!({"state":"finished", "reason":"error"})),
            ItemState::Unconfirmed,
            false,
        ),
        (
            Err(ErrorBody::new("invalid_params", "final refusal")),
            ItemState::Pending,
            false,
        ),
    ] {
        for interrupted in [true, false] {
            let (f, sender, clock) = setup();
            let item = f.notice("atomic direct runner outcome");
            *sender.reply.lock().unwrap() = reply.clone();
            let attempt = f.freeze_unreturned(&[item.clone()]);
            assert_eq!(attempt.send_returned_at_ms, None);
            if interrupted {
                // Abort the outcome transaction. The return stamp must not
                // survive on its own and hide the attempt from boot recovery.
                f.conn
                    .execute_batch(
                        "CREATE TRIGGER interrupt_receipt BEFORE UPDATE OF phase ON inbox_attempt
                     WHEN NEW.phase='settled'
                     BEGIN SELECT RAISE(ABORT,'interrupted outcome'); END;",
                    )
                    .unwrap();
            }
            clock.store(10, Ordering::Relaxed);
            f.adapter.deliver(attempt.clone()).await;
            if interrupted {
                f.conn
                    .execute_batch("DROP TRIGGER interrupt_receipt")
                    .unwrap();
            }

            let restarted = RunnerHeadAdapter::new(f.store.clone(), sender.clone())
                .with_recovered_sends(f.open_sends());
            restarted.recover_unreturned(11).await.unwrap();
            restarted.reconcile_queued(11).await.unwrap();
            let attempt = f.store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap();
            assert_eq!(
                attempt.phase,
                AttemptPhase::Settled,
                "{reply:?}, interrupted={interrupted}"
            );
            if interrupted {
                assert_eq!(attempt.send_returned_at_ms, None);
                assert_eq!(f.item(&item).state, ItemState::Unconfirmed);
            } else {
                assert_eq!(attempt.send_returned_at_ms, Some(10));
                assert_eq!(f.item(&item).state, expected);
            }
            let status_reads = usize::from(probes_for_legacy_runner) + usize::from(interrupted);
            assert_eq!(
                *sender.status_ids.lock().unwrap(),
                vec![attempt.send_id; status_reads]
            );
        }
    }
}

#[tokio::test]
async fn a_live_runner_outcome_retries_its_transaction_without_resending() {
    use crate::inbox::runner_head::RUNNER_HEAD_ADAPTER;
    use crate::inbox::scheduler::{NoClaim, TargetKind};

    let (f, sender, _) = setup();
    let item = f.notice("atomic direct runner outcome");
    *sender.reply.lock().unwrap() =
        Ok(json!({"state":"active", "run_id":"run-16", "delivered":{"as":"turn", "ref":"run-16"}}));
    let attempt = f.freeze_unreturned(&[item.clone()]);
    f.conn
        .execute_batch(
            "CREATE TRIGGER interrupt_receipt BEFORE UPDATE OF phase ON inbox_attempt
           WHEN NEW.phase='settled'
           BEGIN SELECT RAISE(ABORT,'interrupted outcome'); END;",
        )
        .unwrap();
    let saved = || f.store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap();
    f.adapter.deliver(attempt.clone()).await;
    assert_eq!(saved().send_returned_at_ms, None);
    let first_retry = f.adapter.next_action_at(10).unwrap().unwrap();

    let target = InboxTarget::Head("head".into());
    let later = f.notice("another message");
    let scheduler = f.scheduler().with_adapter(
        TargetKind::Head,
        RUNNER_HEAD_ADAPTER,
        Arc::new(f.adapter.clone()),
    );
    assert_eq!(
        scheduler.claim_target(&target, false, 10).unwrap(),
        Err(NoClaim::CoalescingUntil(first_retry))
    );
    assert_eq!(f.item(&later).state, ItemState::Pending);

    f.adapter.reconcile_queued(first_retry).await.unwrap();
    assert_eq!(saved().send_returned_at_ms, None);
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    let second_retry = f.adapter.next_action_at(first_retry).unwrap().unwrap();
    assert!(second_retry - first_retry > first_retry - 10);

    f.conn
        .execute_batch("DROP TRIGGER interrupt_receipt")
        .unwrap();
    f.adapter.reconcile_queued(second_retry - 1).await.unwrap();
    assert_eq!(saved().send_returned_at_ms, None);
    f.adapter.reconcile_queued(second_retry).await.unwrap();
    assert_eq!(saved().send_returned_at_ms, Some(10));
    assert_eq!(saved().phase, AttemptPhase::Settled);
    assert_eq!(f.item(&item).state, ItemState::Landed);
    assert_eq!(*sender.sent_to.lock().unwrap(), ["head"]);
    assert!(sender.status_ids.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_answer_that_never_records_stops_blocking_the_head_after_a_minute() {
    use crate::inbox::runner_head::RUNNER_HEAD_ADAPTER;
    use crate::inbox::scheduler::{NoClaim, TargetKind};

    let (f, sender, _) = setup();
    let item = f.notice("unrecordable runner outcome");
    *sender.reply.lock().unwrap() =
        Ok(json!({"state":"active", "run_id":"run-16", "delivered":{"as":"turn", "ref":"run-16"}}));
    let attempt = f.freeze_unreturned(&[item]);
    f.conn
        .execute_batch(
            "CREATE TRIGGER refuse_receipt BEFORE UPDATE OF phase ON inbox_attempt
           WHEN NEW.phase='settled'
           BEGIN SELECT RAISE(ABORT,'refused outcome'); END;",
        )
        .unwrap();
    f.adapter.deliver(attempt.clone()).await;
    let target = InboxTarget::Head("head".into());
    let scheduler = f.scheduler().with_adapter(
        TargetKind::Head,
        RUNNER_HEAD_ADAPTER,
        Arc::new(f.adapter.clone()),
    );
    f.notice("another message");
    let held = |now| {
        matches!(
            scheduler.claim_target(&target, false, now).unwrap(),
            Err(NoClaim::CoalescingUntil(_))
        )
    };
    assert!(held(59_000));

    let mut now = 59_000;
    for _ in 0..4 {
        f.adapter.reconcile_queued(now).await.unwrap();
        now += 30_000;
    }
    assert!(!held(now));
    let saved = f.store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap();
    assert!(saved.send_returned_at_ms.is_some());
    assert_eq!(*sender.sent_to.lock().unwrap(), ["head"]);
}

#[tokio::test]
async fn broca_routing_refusal_error_frame_and_recovery_keep_inbox_items_pending() {
    for bytes in ROUTING_REFUSALS {
        for path in ["error frame", "restart", "lost reply", "finished reply"] {
            let (f, sender, clock) = setup_on_runner("broca", "broca");
            let body: ErrorBody = serde_json::from_slice(bytes).unwrap();
            let reason = body.detail.as_ref().unwrap()["reason"].as_str().unwrap();
            let run_id = "run-sid-Example000000000000106";
            *sender.reply.lock().unwrap() =
                Err(crate::runner_head_runtime::classify_start_call_error(
                    crate::runner_head::OP_SESSION_SEND,
                    subc_client_rs::CallError::Module(body.clone()),
                )
                .error);
            *sender.status.lock().unwrap() =
                Some(json!({"state":"finished", "reason":"error", "run_id":run_id}));
            *sender.result.lock().unwrap() = Ok(json!({"state":"error", "error":{
                "class":"transient", "provider_code":body.code, "message":body.message
            }}));
            let item = f.sibling();
            let other = f.notice("worker-completion");
            let first = match path {
                "restart" => {
                    let first = f.freeze_unreturned(&[item.clone(), other.clone()]);
                    f.adapter
                        .clone()
                        .with_recovered_sends(f.open_sends())
                        .recover_unreturned(10)
                        .await
                        .unwrap();
                    first
                }
                "lost reply" => {
                    *sender.reply.lock().unwrap() =
                        Err(crate::runner_head_runtime::classify_start_call_error(
                            crate::runner_head::OP_SESSION_SEND,
                            subc_client_rs::CallError::OutcomeUnknown("reply lost".into()),
                        )
                        .error);
                    let first = send_at(&f, &clock, "head", 10).await.unwrap();
                    assert_eq!(f.item(&item).state, ItemState::InFlight);
                    f.adapter.reconcile_queued(10).await.unwrap();
                    first
                }
                "finished reply" => {
                    *sender.reply.lock().unwrap() =
                        Ok(sender.status.lock().unwrap().clone().unwrap());
                    send_at(&f, &clock, "head", 10).await.unwrap()
                }
                _ => send_at(&f, &clock, "head", 10).await.unwrap(),
            };
            assert_eq!(f.item(&item).state, ItemState::Pending, "{reason}, {path}");
            assert_eq!(f.item(&other).state, ItemState::Pending, "{reason}, {path}");
            assert_eq!(retry_at(&f, &item), 5_010);
            assert_eq!(retry_at(&f, &other), 5_010);
            assert_eq!(notice_count(&f), 0);
            let run_reads = sender.run_status_ids.lock().unwrap().clone();
            let status_reads = sender.status_ids.lock().unwrap().clone();
            if path != "error frame" {
                assert_eq!(run_reads, [run_id]);
            } else {
                assert!(run_reads.is_empty());
            }
            assert_eq!(
                status_reads.is_empty(),
                matches!(path, "error frame" | "finished reply")
            );
            assert!(status_reads.iter().all(|id| id == &first.send_id));
            assert!(send_at(&f, &clock, "head", 5_009).await.is_none());
            *sender.reply.lock().unwrap() = Ok(
                json!({"state":"active", "run_id":"retry-run", "delivered":{"as":"turn", "ref":"retry-run"}}),
            );
            let retry = send_at(&f, &clock, "head", 5_010).await.unwrap();
            assert_ne!(retry.send_id, first.send_id);
            assert_eq!(f.item(&item).state, ItemState::Landed);
            assert_eq!(f.item(&other).state, ItemState::Landed);
        }
    }
}

#[tokio::test]
async fn thalamus_send_awaits_drain_head_follows_the_original_send_until_status_lands_it() {
    use crate::llm_runner_consumer::parse_envelope;
    use crate::runtime_tests::runner::thalamus_send_awaits_drain as drain;

    for wait_on_send in [true, false] {
        let (f, sender, clock) = setup_on_runner(drain::HARNESS, drain::MODULE);
        let item = f.sibling();
        *sender.reply.lock().unwrap() = Ok(if wait_on_send {
            parse_envelope("session.send", &drain::envelope(drain::SEND)).unwrap()
        } else {
            json!({"state":"pending", "submission_id":drain::SUBMISSION})
        });
        if !wait_on_send {
            *sender.status.lock().unwrap() = Some(
                parse_envelope("session.send_status", &drain::envelope(drain::STATUS)).unwrap(),
            );
        }
        let attempt = send_at(&f, &clock, "head", drain::SINCE).await.unwrap();
        // In the direct-reply case the immediate status RPC returned nothing.
        // The send reply alone keeps the inbox item in flight.
        assert_eq!(f.item(&item).state, ItemState::InFlight);
        assert_eq!(
            *sender.status_ids.lock().unwrap(),
            [attempt.send_id.clone()]
        );

        let refusal = || -> Option<(String, i64)> {
            use rusqlite::OptionalExtension;
            f.conn
                .query_row(
                    "SELECT reason, created_at_ms FROM inbox_target_refusal WHERE item_id=?1",
                    [&item],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .unwrap()
        };
        f.adapter
            .reconcile_queued(drain::SINCE + 180_001)
            .await
            .unwrap();
        assert_eq!(f.item(&item).state, ItemState::InFlight);
        assert_eq!(refusal(), None);

        // A missing status cannot erase a wait learned from either RPC.
        *sender.status.lock().unwrap() = None;
        let expires = drain::DEADLINE + 2_000;
        f.adapter.reconcile_queued(expires).await.unwrap();
        assert_eq!(
            refusal(),
            Some((
                "runner_unavailable: The send did not start by the runner's deadline (1970-01-01T00:27:40Z)"
                    .into(),
                expires,
            ))
        );
        assert_eq!(f.item(&item).state, ItemState::InFlight);

        *sender.status.lock().unwrap() = Some(json!({
            "state":"active", "run_id":"after-drain", "delivered":{"as":"turn", "ref":"after-drain"}
        }));
        f.adapter.reconcile_queued(expires + 30_001).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Landed);
        assert_eq!(*sender.sent_to.lock().unwrap(), ["head"]);
        assert_eq!(*sender.status_ids.lock().unwrap(), vec![attempt.send_id; 4]);
    }
}

#[tokio::test]
async fn spending_placement_changed_retires_words_and_makes_refused_notices_ride() {
    let (f, sender, clock) = setup_on_runner("broca", "broca");
    let body: ErrorBody = serde_json::from_slice(include_bytes!(
        "../../../../../../test-vectors/broca-spending-placement-v1/placement.session.send.reply.json"
    )).unwrap();
    let words = f.notice("person-message");
    f.conn
        .execute(
            "UPDATE inbox_item SET family='user_message',principal='user' WHERE item_id=?1",
            [&words],
        )
        .unwrap();
    *sender.reply.lock().unwrap() = Err(body);
    send_at(&f, &clock, "head", 10).await.unwrap();
    assert_eq!(f.item(&words).state, ItemState::Retired);

    let key = "head-delivery-refusals:head:spending";
    let notice = || {
        f.store
            .get_user_notice_by_key("system", "system", key)
            .unwrap()
            .unwrap()
    };
    let first = notice();
    assert!(first.title.ends_with(" waits for a new check of the cost."));
    assert!(first.body.unwrap().starts_with(
        "The approval from before doesn’t fit this work any more, so nothing was sent."
    ));
    assert!(send_at(&f, &clock, "head", 10_000).await.is_none());

    let refused_notice = f.notice_at("queued-notice", 10_001);
    let pending = json!({"state":"pending", "submission_id":"sub-5"});
    *sender.reply.lock().unwrap() = Ok(pending.clone());
    *sender.status.lock().unwrap() = Some(pending);
    send_at(&f, &clock, "head", 10_500).await.unwrap();
    let result = |bytes: &[u8]| serde_json::from_slice::<Value>(bytes).unwrap()["result"].clone();
    *sender.status.lock().unwrap() = Some(result(include_bytes!(
        "../../../../../../test-vectors/broca-spending-placement-v1/placement.session.send_status.reply.json"
    )));
    *sender.result.lock().unwrap() = Ok(result(include_bytes!(
        "../../../../../../test-vectors/broca-spending-placement-v1/placement.run.status.reply.json"
    )));
    f.adapter.reconcile_queued(10_501).await.unwrap();
    let item = f.item(&refused_notice);
    assert_eq!(item.state, ItemState::Pending);
    assert_eq!(item.notice.attention, Attention::Ride);
    assert_eq!(notice().update_count, first.update_count);
    assert!(send_at(&f, &clock, "head", 20_000).await.is_none());
    assert_eq!(sender.sent_to.lock().unwrap().len(), 2);

    let fresh = f.notice_at("new-waking-notice", 20_001);
    *sender.reply.lock().unwrap() =
        Ok(json!({"state":"active", "run_id":"landed", "delivered":{"as":"turn", "ref":"landed"}}));
    send_at(&f, &clock, "head", 20_500).await.unwrap();
    assert_eq!(f.item(&fresh).state, ItemState::Landed);
    assert_eq!(f.item(&refused_notice).state, ItemState::Landed);
    assert!(notice().resolved_at.is_some());
    assert_eq!(f.item(&words).state, ItemState::Retired);
}

#[tokio::test]
async fn recorded_broca_ordered_refusal_returns_items_for_retry() {
    let result = |bytes: &[u8]| -> Value {
        serde_json::from_slice::<Value>(bytes).unwrap()["result"].clone()
    };
    let pending = result(include_bytes!(
        "../../../../../../test-vectors/broca-ordered-refusal-v1/1.session_send.json"
    ));
    let finished = result(include_bytes!(
        "../../../../../../test-vectors/broca-ordered-refusal-v1/2.session_send_status.json"
    ));
    let run_status = result(include_bytes!(
        "../../../../../../test-vectors/broca-ordered-refusal-v1/4.run_status.json"
    ));
    let notice_body = |bytes: &[u8]| -> Value {
        let envelope: Value = serde_json::from_slice(bytes).unwrap();
        serde_json::from_str(envelope["body"].as_str().unwrap()).unwrap()
    };
    let pending_notice = notice_body(include_bytes!(
        "../../../../../../test-vectors/broca-ordered-refusal-v1/3a.send_state_pending.json"
    ));
    let finished_notice = notice_body(include_bytes!(
        "../../../../../../test-vectors/broca-ordered-refusal-v1/3b.send_state_finished.json"
    ));
    assert_eq!(pending_notice["state"], "pending");
    assert_eq!(finished_notice["state"], "finished");
    assert!(finished_notice.get("delivered").is_none());
    assert!(finished_notice.get("reason").is_none());
    assert_eq!(pending["state"], "pending");
    assert_eq!(finished["reason"], "error");
    assert_eq!(run_status["usage"]["steps"], 0);

    let (f, sender, clock) = setup_on_runner("broca", "broca");
    *sender.reply.lock().unwrap() = Ok(pending.clone());
    // The immediate status probe still sees the pending send.
    *sender.status.lock().unwrap() = Some(pending.clone());
    *sender.result.lock().unwrap() = Ok(run_status);
    let item = f.sibling();
    let other = f.notice("worker-completion");
    let first = send_at(&f, &clock, "head", 10).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    assert_eq!(f.item(&other).state, ItemState::InFlight);
    assert_eq!(*sender.status_ids.lock().unwrap(), [first.send_id.clone()]);
    assert!(sender.run_status_ids.lock().unwrap().is_empty());

    // The adapter has no send-state notice input; the finished notice supplies
    // no delivery evidence, and the items remain in flight until a status read.
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    assert_eq!(f.item(&other).state, ItemState::InFlight);
    *sender.status.lock().unwrap() = Some(finished.clone());
    f.adapter.reconcile_queued(11).await.unwrap();
    assert_eq!(
        *sender.status_ids.lock().unwrap(),
        [first.send_id.clone(), first.send_id.clone()]
    );
    assert_eq!(
        *sender.run_status_ids.lock().unwrap(),
        [finished["run_id"].as_str().unwrap()]
    );
    for id in [&item, &other] {
        assert_eq!(f.item(id).state, ItemState::Pending);
        assert_eq!(f.item(id).attempt_id, None);
        assert_eq!(retry_at(&f, id), 5_011);
    }
    assert!(send_at(&f, &clock, "head", 5_010).await.is_none());
    assert_eq!(sender.sent_to.lock().unwrap().len(), 1);
    *sender.status.lock().unwrap() = Some(pending);
    let retry = send_at(&f, &clock, "head", 5_011).await.unwrap();
    assert_ne!(retry.send_id, first.send_id);
    assert_eq!(sender.sent_to.lock().unwrap().len(), 2);
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    assert_eq!(f.item(&other).state, ItemState::InFlight);
}

#[tokio::test]
async fn thalamus_run_media_limit_head_status_settles_without_resending() {
    use crate::thalamus_run_media_limit_samples_tests::SAMPLES;

    for sample in SAMPLES {
        let (f, sender, _) = setup_on_runner(sample.harness, "thalamus-harness");
        let item = f.sibling();
        // Claim and freeze a send whose receipt was lost, so the adapter must
        // inspect its failed run instead of taking the already-delivered path.
        let attempt = f.freeze(std::slice::from_ref(&item));
        let result = sample.body("result", sample.result);
        let run = result["run_id"].as_str().unwrap();
        *sender.status.lock().unwrap() = Some(json!({
            "state":"finished", "reason":"error", "run_id":run,
        }));
        *sender.result.lock().unwrap() = Ok(sample.body("status", sample.status));
        f.adapter.reconcile_queued(10).await.unwrap();
        assert_eq!(
            *sender.status_ids.lock().unwrap(),
            [attempt.send_id],
            "{}",
            sample.harness
        );
        assert_eq!(
            *sender.run_status_ids.lock().unwrap(),
            [run],
            "{}",
            sample.harness
        );
        assert_eq!(
            f.item(&item).state,
            ItemState::Unconfirmed,
            "{}",
            sample.harness
        );
        assert_eq!(
            f.store
                .inbox_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap()
                .phase,
            AttemptPhase::Settled,
            "{}",
            sample.harness
        );
        assert_eq!(notice_count(&f), 0, "{}", sample.harness);
        assert!(
            sender.sent_to.lock().unwrap().is_empty(),
            "{}",
            sample.harness
        );
    }
}

#[tokio::test]
async fn agent_runner_finished_error_needs_a_receipt_to_land_or_a_refusal_to_retry() {
    for (receipt, expected) in [
        (Value::Null, ItemState::Unconfirmed),
        (json!({"as":"turn", "ref":"run-16"}), ItemState::Landed),
    ] {
        let (f, sender, _) = setup_on_runner("pi", "thalamus-harness");
        let item = f.sibling();
        let attempt = f.freeze(std::slice::from_ref(&item));
        *sender.status.lock().unwrap() = Some(json!({
            "state":"finished", "reason":"error", "run_id":"run-16", "delivered":receipt
        }));
        *sender.result.lock().unwrap() = Ok(json!({"state":"error", "error":{
            "class":"transient", "provider_code":"connection_error", "message":"connection lost"
        }}));
        f.adapter.reconcile_queued(10).await.unwrap();
        assert_eq!(f.item(&item).state, expected);
        assert_eq!(*sender.status_ids.lock().unwrap(), [attempt.send_id]);
        assert_eq!(
            sender.run_status_ids.lock().unwrap().is_empty(),
            !receipt.is_null()
        );
        assert!(sender.sent_to.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn final_session_refusal_keeps_items_and_holds_new_arrivals_with_capped_agent_backoff() {
    let (f, sender, clock) = setup();
    let item = f.sibling();
    let original = f.item(&item).notice.clone();
    let mut now = 10;
    for (index, delay) in [
        5_000, 10_000, 20_000, 40_000, 80_000, 160_000, 320_000, 640_000, 1_280_000, 1_800_000,
        1_800_000,
    ]
    .into_iter()
    .enumerate()
    {
        let attempt = send_at(&f, &clock, "head", now).await.unwrap();
        assert_eq!(
            f.store
                .inbox_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap()
                .phase,
            AttemptPhase::Settled
        );
        assert_eq!(f.item(&item).state, ItemState::Pending);
        assert_eq!(f.item(&item).notice, original);
        assert_eq!(retry_at(&f, &item), now + delay);
        assert_eq!(
            f.store.inbox_scheduler_next_action_at(now).unwrap(),
            Some(now + delay)
        );
        assert_eq!(streak(&f, "head"), Some((index as i64 + 1, 10)));
        assert_eq!(notice_count(&f), i64::from(index >= 6));

        let later = f.notice(&format!("later-{index}"));
        let epoch = f
            .store
            .inbox_target_residence(&InboxTarget::Head("head".into()))
            .unwrap()
            .unwrap()
            .epoch;
        assert_eq!(
            f.store
                .inbox_claim(&InboxClaim {
                    target: InboxTarget::Head("head".into()),
                    candidate_ids: vec![later.clone()],
                    trigger: ClaimTrigger::Wake,
                    expected_residence_epoch: epoch,
                    observation: ActivityObservation {
                        boot_id: "test".into(),
                        sequence: 1,
                        idle: true,
                        capabilities: json!({})
                    },
                    ride_only_ids: vec![],
                    now_ms: now + delay - 1,
                })
                .unwrap(),
            ClaimReply::NothingClaimable
        );
        assert!(send_at(&f, &clock, "head", now + delay - 1).await.is_none());
        assert_eq!(f.item(&later).state, ItemState::Pending);
        now += delay;
    }
    *sender.reply.lock().unwrap() = Ok(json!({"state":"active"}));
    send_at(&f, &clock, "head", now).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Landed);
    assert_eq!(streak(&f, "head"), None);
    assert_eq!(notice(&f, "head").unwrap().resolved_at, Some(now));

    *sender.reply.lock().unwrap() = Err(ErrorBody::new("session_unconverted", "refused again"));
    let next = f.notice("after-success");
    send_at(&f, &clock, "head", now + 1).await.unwrap();
    assert_eq!(retry_at(&f, &next), now + 1 + 5_000);
    assert_eq!(streak(&f, "head"), Some((1, now + 1)));
    assert_eq!(notice_count(&f), 1);
}

#[tokio::test]
async fn final_item_refusal_has_its_own_backoff_and_does_not_hold_a_valid_second_item() {
    let (f, sender, clock) = setup();
    *sender.reply.lock().unwrap() = Err(ErrorBody::new("invalid_params", "invalid body"));
    let bad = f.sibling();
    for (now, retry) in [
        (10, 5_010),
        (5_010, 15_010),
        (15_010, 35_010),
        (35_010, 75_010),
        (75_010, 155_010),
        (155_010, 315_010),
        (315_010, 635_010),
    ] {
        send_at(&f, &clock, "head", now).await.unwrap();
        assert_eq!(retry_at(&f, &bad), retry);
    }
    let first = notice(&f, "head").unwrap();
    assert_eq!(streak(&f, "head"), Some((7, 10)));

    let good = f.notice("valid-second-item");
    *sender.reply.lock().unwrap() = Ok(json!({"state":"active"}));
    send_at(&f, &clock, "head", 315_011).await.unwrap();
    assert_eq!(f.item(&good).state, ItemState::Landed);
    assert_eq!(f.item(&bad).state, ItemState::Pending);
    assert_eq!(retry_at(&f, &bad), 635_010);
    assert_eq!(notice(&f, "head").unwrap().id, first.id);
    assert_eq!(notice(&f, "head").unwrap().resolved_at, Some(315_011));
    assert_eq!(streak(&f, "head"), None);

    *sender.reply.lock().unwrap() = Err(ErrorBody::new("invalid_params", "still invalid"));
    send_at(&f, &clock, "head", 635_010).await.unwrap();
    assert_eq!(retry_at(&f, &bad), 1_275_010);
    assert_eq!(streak(&f, "head"), Some((1, 635_010)));
    assert_eq!(notice(&f, "head").unwrap().resolved_at, Some(315_011));
    assert_eq!(notice_count(&f), 1);
    *sender.reply.lock().unwrap() = Ok(json!({"state":"active"}));
    send_at(&f, &clock, "head", 1_275_010).await.unwrap();
    assert_eq!(f.item(&bad).state, ItemState::Landed);
    assert_eq!(streak(&f, "head"), None);
    let item_counters: i64 = f
        .conn
        .query_row("SELECT COUNT(*) FROM runner_head_item_refusals", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(item_counters, 0);
}

#[tokio::test]
async fn brief_runner_restart_retries_every_five_seconds_without_a_notice() {
    let (f, sender, clock) = setup();
    let item = f.sibling();
    for elapsed in (0..40_000).step_by(5_000) {
        let now = 10 + elapsed;
        let code = if elapsed == 15_000 {
            "runner_head_broca_describe_unavailable"
        } else {
            "module_reloading"
        };
        *sender.reply.lock().unwrap() = Err(ErrorBody::new(code, "runner restarting"));
        send_at(&f, &clock, "head", now).await.unwrap();
        assert_eq!(notice_count(&f), 0);
        assert_eq!(f.item(&item).state, ItemState::Pending);
        assert_eq!(retry_at(&f, &item), now + 5_000);
        assert_eq!(
            f.store.inbox_scheduler_next_action_at(now).unwrap(),
            Some(now + 5_000)
        );
        assert!(send_at(&f, &clock, "head", now + 4_999).await.is_none());
    }
    *sender.reply.lock().unwrap() = Ok(json!({"state":"active"}));
    send_at(&f, &clock, "head", 40_010).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Landed);
    assert_eq!(notice_count(&f), 0);
    assert_eq!(streak(&f, "head"), None);
}

#[tokio::test]
async fn persistent_transient_refusals_raise_one_notice_after_five_minutes() {
    let (f, sender, clock) = setup();
    let item = f.sibling();
    *sender.reply.lock().unwrap() = Err(ErrorBody::new("module_reloading", "runner restarting"));
    send_at(&f, &clock, "head", 10).await.unwrap();
    send_at(&f, &clock, "head", 300_009).await.unwrap();
    assert_eq!(notice_count(&f), 0);

    send_at(&f, &clock, "head", 305_009).await.unwrap();
    let raised = notice(&f, "head").unwrap();
    assert_eq!(raised.updated_at, 305_009);
    assert!(raised.resolved_at.is_none());
    assert_eq!(notice_count(&f), 1);
    send_at(&f, &clock, "head", 310_009).await.unwrap();
    assert_eq!(notice(&f, "head").unwrap().id, raised.id);
    assert_eq!(notice_count(&f), 1);

    *sender.reply.lock().unwrap() = Ok(json!({"state":"active"}));
    send_at(&f, &clock, "head", 315_009).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Landed);
    assert_eq!(notice(&f, "head").unwrap().resolved_at, Some(315_009));
    assert_eq!(streak(&f, "head"), None);
}

#[tokio::test]
async fn retryable_refusals_stay_fast_except_for_provider_account_hints() {
    for code in [
        "transient",
        "fetch_unavailable",
        "scope_not_synced",
        "session_released",
        "fork_busy",
        "fork_account_held",
        "routing_unavailable",
    ] {
        let (f, sender, clock) = setup();
        let mut error = ErrorBody::new(code, "temporarily refused");
        error.detail =
            Some(json!({"cause":"session_unconverted","class":"final","resets_at_ms":99_999}));
        *sender.reply.lock().unwrap() = Err(error);
        let item = f.sibling();
        send_at(&f, &clock, "head", 10).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Pending, "{code}");
        assert_eq!(retry_at(&f, &item), 5_010, "{code}");
        send_at(&f, &clock, "head", 5_010).await.unwrap();
        assert_eq!(retry_at(&f, &item), 10_010, "{code}");
        assert_eq!(notice_count(&f), 0, "{code}");
    }
    for code in ["account_selection_refused", "account_limit_exhausted"] {
        let (f, sender, clock) = setup();
        let mut error = ErrorBody::new(code, "waiting for account");
        error.detail = Some(json!({"resets_at_ms":99_999}));
        *sender.reply.lock().unwrap() = Err(error);
        let item = f.sibling();
        send_at(&f, &clock, "head", 10).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Pending);
        assert_eq!(account_retry_at(&f, "head"), 99_999);
        scan_refusals(&f, 300_009);
        assert_eq!(notice_count(&f), 0, "{code}");
        let logs = crate::log_capture::LogCapture::default();
        let capture = tracing::subscriber::set_default(logs.clone());
        scan_refusals(&f, 300_010);
        scan_refusals(&f, 360_010);
        drop(capture);
        let lines = account_notice_logs(&logs);
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains(&format!(" code={code}")), "{}", lines[0]);
        assert_eq!(notice(&f, "head").unwrap().update_count, 1);
    }
}

/// Routing is usually back within seconds, so a message that it left without an account goes out
/// again soon, and no one is told that the accounts are used up.
#[tokio::test]
async fn a_send_that_routing_didnt_answer_is_repeated_soon_and_holds_no_account() {
    for reason in ["unreachable", "no_decision_within_budget", "invalid_pick"] {
        let recorded = std::fs::read(format!(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/broca-silent-routing-v1/after/routing_unavailable.{}.json"
            ),
            reason
        ))
        .unwrap();
        for recorded in [None, Some(recorded)] {
            let (f, sender, clock) = setup();
            let error = recorded.map_or_else(
                || {
                    let mut error =
                        ErrorBody::new("account_selection_refused", "no account was chosen");
                    error.detail = Some(json!({"reason":reason,"class":"transient"}));
                    error
                },
                |bytes| serde_json::from_slice(&bytes).unwrap(),
            );
            *sender.reply.lock().unwrap() = Err(error);
            let item = f.sibling();
            send_at(&f, &clock, "head", 10).await.unwrap();
            assert_eq!(f.item(&item).state, ItemState::Pending, "{reason}");
            assert_eq!(retry_at(&f, &item), 5_010, "{reason}");
            let holds: i64 = f
                .conn
                .query_row(
                    "SELECT COUNT(*) FROM runner_head_delivery_refusals WHERE account_epoch IS NOT NULL",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(holds, 0, "{reason}");
            *sender.reply.lock().unwrap() = Ok(json!({"state":"active"}));
            send_at(&f, &clock, "head", 5_010).await.unwrap();
            assert_eq!(f.item(&item).state, ItemState::Landed, "{reason}");
        }
    }
}

#[tokio::test]
async fn spend_declined_head_holds_unread_notices_until_reset_or_new_run() {
    let sample: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("other-key-at-limit.json").unwrap(),
    )
    .unwrap();
    for (queued, reset) in [(false, Some(720_010)), (true, None)] {
        let (f, sender, clock) = setup_on_runner("broca", "broca");
        f.store.enable_inbox_account_gate();
        let item = f.sibling();
        let mut receipt = sample["send_status"].clone();
        receipt["detail"]["limit"]["reason"] = json!("declined");
        match reset {
            Some(at) => receipt["detail"]["limit"]["resets_at_ms"] = json!(at),
            None => {
                receipt["detail"]["limit"]
                    .as_object_mut()
                    .unwrap()
                    .remove("resets_at_ms");
            }
        }
        if queued {
            *sender.reply.lock().unwrap() =
                Ok(json!({"state":"pending", "submission_id":"declined"}));
            *sender.status.lock().unwrap() = Some(receipt);
        } else {
            *sender.reply.lock().unwrap() = Ok(receipt);
        }
        send_at(&f, &clock, "head", 10).await.unwrap();
        let deadline = reset.unwrap_or(10 + 24 * 60 * 60_000);
        assert_eq!(f.item(&item).state, ItemState::Pending);
        assert_eq!(account_retry_at(&f, "head"), deadline);
        f.store.inbox_supply_changed(100).unwrap();
        assert_eq!(account_retry_at(&f, "head"), deadline);
        assert!(f
            .store
            .inbox_account_wait(&InboxTarget::Head("head".into()))
            .unwrap()
            .is_none());
        let before_release = if queued { 300_019 } else { deadline - 1 };
        scan_refusals(&f, before_release);
        assert_eq!(notice_count(&f), 0);
        let peer = f.notice("arrived-during-decline");
        assert!(send_at(&f, &clock, "head", before_release).await.is_none());
        assert_eq!(sender.sent_to.lock().unwrap().len(), 1);

        let send_again = if queued {
            let binding = f.store.runner_head_binding("head").unwrap().unwrap();
            assert!(f
                .store
                .record_runner_head_observation(
                    &binding,
                    &prefrontal_core_store::runner_head::RunnerHeadObservation {
                        latest_started_run: Some("owner-started-run".into()),
                        ..Default::default()
                    }
                )
                .unwrap());
            300_020
        } else {
            deadline
        };
        *sender.reply.lock().unwrap() =
            Ok(json!({"state":"active", "delivered":{"as":"turn","ref":"next"}}));
        send_at(&f, &clock, "head", send_again).await.unwrap();
        assert_eq!(f.item(&peer).state, ItemState::Landed);
        assert_eq!(sender.sent_to.lock().unwrap().len(), 2);
    }
}

/// An account that is free again within five minutes sends the person nothing,
/// neither about the wait nor about its end.
#[tokio::test]
async fn an_account_wait_that_ends_within_five_minutes_raises_no_notice() {
    let (f, sender, clock) = setup();
    let mut error = ErrorBody::new("account_limit_exhausted", "waiting for account");
    error.detail = Some(json!({"resets_at_ms":99_999}));
    *sender.reply.lock().unwrap() = Err(error);
    let item = f.sibling();
    send_at(&f, &clock, "head", 10).await.unwrap();
    *sender.reply.lock().unwrap() = Ok(json!({"state":"active"}));
    send_at(&f, &clock, "head", 99_999).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Landed);
    // The run hasn't ended yet, so the account wait itself isn't over.
    assert_eq!(streak(&f, "head"), Some((1, 10)));
    scan_refusals(&f, 300_010);
    assert_eq!(notice_count(&f), 0);

    let binding = f.store.runner_head_binding("head").unwrap().unwrap();
    assert!(f
        .store
        .record_runner_head_observation(
            &binding,
            &prefrontal_core_store::runner_head::RunnerHeadObservation {
                latest_started_run: Some("recovered-run".into()),
                ..Default::default()
            }
        )
        .unwrap());
    f.store
        .observe_runner_head_turn_end(&binding, "recovered-run", None, 300_020, |_| {
            "recovered".into()
        })
        .unwrap();
    assert_eq!(streak(&f, "head"), None);
    assert_eq!(notice_count(&f), 0);
}

#[tokio::test]
async fn runner_release_honors_the_current_routes_account_delay() {
    use super::{DndLayerKey, ManualAdapter, Observer, RUNNER_HEAD_ADAPTER};
    use crate::inbox::release::{NoQuietHours, ReleaseDriver};
    use crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS;

    for change_model in [false, true] {
        let (f, sender, clock) = setup_on_runner("broca", "broca");
        let hold = DndLayerKey::MoveHold("head".into());
        f.store.inbox_dnd_set(&hold, 1_000_000, 1).unwrap().unwrap();
        let item = f.notice("held-account-wake");
        f.store.inbox_dnd_clear(&hold, 9).unwrap();
        let driver = || {
            ReleaseDriver::new(
                f.store.clone(),
                Arc::new(Observer { idle: false }),
                Arc::new(crate::inbox::family_a::CoreTemplates::new(f.store.clone())),
                Arc::new(NoQuietHours),
            )
            .with_adapter(
                RUNNER_HEAD_ADAPTER,
                Arc::new(ManualAdapter(Some(f.adapter.clone()))),
            )
        };
        let mut error: ErrorBody = serde_json::from_slice(include_bytes!(
            "../../../../../prefrontal-core-module/src/llm_runner_consumer/fixtures/account_selection_refused.pool_exhausted.json"
        ))
        .unwrap();
        error.detail.as_mut().unwrap()["retry_after_s"] = json!(900);
        error.detail.as_mut().unwrap()["retry_after_secs"] = json!(900.0);
        *sender.reply.lock().unwrap() = Err(crate::runner_head_runtime::classify_start_call_error(
            crate::runner_head::OP_SESSION_SEND,
            subc_client_rs::CallError::Module(error),
        )
        .error);
        assert_eq!(driver().run_pass(10).unwrap().sent, 1);
        let id = f.item(&item).attempt_id.unwrap();
        let first = f.store.inbox_attempt(&id).unwrap().unwrap();
        assert_eq!(first.trigger, ClaimTrigger::Release);
        f.adapter.deliver(first).await;
        let due = 10 + ACCOUNT_WAIT_RECHECK_MS;
        let is_stranded = |now: i64| {
            f.store
                .diagnostics_stranded_inbox(
                    now - crate::diagnostics_findings::STRANDED_INBOX_AGE_MS,
                    now,
                )
                .unwrap()
                .iter()
                .any(|row| row.item_id == item)
        };
        assert!((f.item(&item).notice.deliver_after_ms.unwrap_or(0) as i64) < due - 1);
        for now in [
            f.item(&item).created_at_ms + crate::diagnostics_findings::STRANDED_INBOX_AGE_MS,
            due - 1,
        ] {
            assert!(
                !is_stranded(now),
                "the current route is waiting for an account at {now}"
            );
        }
        for state in ["in_flight", "unconfirmed"] {
            f.conn
                .execute(
                    "UPDATE inbox_item SET state=?1 WHERE item_id=?2",
                    rusqlite::params![state, item],
                )
                .unwrap();
            assert!(is_stranded(due - 1), "{state} items already had a claim");
        }
        f.conn
            .execute(
                "UPDATE inbox_item SET state='pending' WHERE item_id=?1",
                [&item],
            )
            .unwrap();
        for now in [2_010, 4_010, due - 1] {
            let report = driver().run_pass(now).unwrap();
            assert_eq!(report.failures, 0);
            assert_eq!(
                report.claimed, 0,
                "release reclaimed before account retry at {now}"
            );
            assert_eq!(f.item(&item).state, ItemState::Pending);
            assert!(f.item(&item).attempt_id.is_none());
        }
        let now = if change_model {
            let mut binding = f.store.runner_head_binding("head").unwrap().unwrap();
            binding.plan["model"] = json!({"provider":"other","model":"other"});
            f.store.record_runner_head_plan(&binding, due - 1).unwrap();
            due - 1
        } else {
            due
        };
        assert!(
            is_stranded(now),
            "the account hold expired or names the old route"
        );
        f.conn
            .execute(
                "UPDATE runner_head_delivery_refusals SET retry_at_ms=?1 WHERE agent_id='head'",
                [now + 60_000],
            )
            .unwrap();
        assert!(is_stranded(now), "ordinary backoff is not an account hold");
        f.conn
            .execute(
                "UPDATE runner_head_delivery_refusals SET retry_at_ms=NULL WHERE agent_id='head'",
                [],
            )
            .unwrap();
        clock.store(now, Ordering::Relaxed);
        *sender.reply.lock().unwrap() = Ok(json!({"state":"active"}));
        assert_eq!(driver().run_pass(now).unwrap().sent, 1);
        let second = f.item(&item).attempt_id.unwrap();
        assert_ne!(id, second);
        f.adapter
            .deliver(f.store.inbox_attempt(&second).unwrap().unwrap())
            .await;
        assert_eq!(f.item(&item).state, ItemState::Landed);
        assert_eq!(driver().run_pass(now + 1).unwrap().claimed, 0);
        assert_eq!(sender.sent_to.lock().unwrap().len(), 2);
    }
}

fn queued_refusal_sample(bytes: &[u8]) -> Value {
    cortexkit_role_llm_runner::wire::read_reply(bytes).unwrap()
}

#[tokio::test]
async fn runner_head_inbox_treats_queued_start_account_refusal_like_an_error_frame() {
    use crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS;
    for directly_refused in [false, true] {
        let (f, sender, clock) = setup_on_runner("broca", "broca");
        let item = f.sibling();
        let mut error: ErrorBody = serde_json::from_slice(include_bytes!(
            "../../../../../prefrontal-core-module/src/llm_runner_consumer/fixtures/account_selection_refused.pool_exhausted.json"
        ))
        .unwrap();
        error.detail.as_mut().unwrap()["retry_after_s"] = json!(105_800);
        error.detail.as_mut().unwrap()["retry_after_secs"] = json!(105_800.0);
        let run_id = "run-sid-Example0000000000003e8";
        let outer_code;
        if directly_refused {
            outer_code = "account_selection_refused";
            *sender.reply.lock().unwrap() =
                Err(crate::runner_head_runtime::classify_start_call_error(
                    crate::runner_head::OP_SESSION_SEND,
                    subc_client_rs::CallError::Module(error),
                )
                .error);
        } else {
            outer_code = "account_limit_exhausted";
            *sender.reply.lock().unwrap() = Ok(queued_refusal_sample(include_bytes!(
                "../../../../../../test-vectors/broca-queued-refusal-v1/before.send.status.json"
            )));
            *sender.status.lock().unwrap() = Some(queued_refusal_sample(include_bytes!(
                "../../../../../../test-vectors/broca-queued-refusal-v1/after.send.status.json"
            )));
            let mut run_status = queued_refusal_sample(include_bytes!(
                "../../../../../../test-vectors/broca-queued-refusal-v1/after.run.status.json"
            ));
            run_status["error"] = error.detail.unwrap();
            run_status["error"]["provider_code"] = json!(outer_code);
            run_status["error"]["message"] = json!("routing refused account admission");
            *sender.result.lock().unwrap() = Ok(run_status);
        }

        let refused = send_at(&f, &clock, "head", 10).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Pending);
        assert!(f.item(&item).attempt_id.is_none());
        if !directly_refused {
            assert_eq!(*sender.run_status_ids.lock().unwrap(), [run_id]);
        }
        assert_eq!(notice_count(&f), 0);
        let logs = crate::log_capture::LogCapture::default();
        let capture = tracing::subscriber::set_default(logs.clone());
        scan_refusals(&f, 300_010);
        drop(capture);
        let opening = notice(&f, "head").unwrap();
        let lines = account_notice_logs(&logs);
        assert_eq!(lines.len(), 1);
        assert!(
            lines[0].contains(&format!(" code={outer_code}")),
            "{}",
            lines[0]
        );
        assert!(
            lines[0].contains("nested_code=account_pool_exhausted"),
            "{}",
            lines[0]
        );
        assert!(!opening.body.as_ref().unwrap().contains(outer_code));
        let other = f.notice("new-after-refusal");
        assert!(
            send_at(&f, &clock, "head", 10 + ACCOUNT_WAIT_RECHECK_MS - 1)
                .await
                .is_none()
        );
        assert_eq!(f.item(&other).state, ItemState::Pending);
        let next = send_at(&f, &clock, "head", 10 + ACCOUNT_WAIT_RECHECK_MS)
            .await
            .unwrap();
        assert_ne!(next.send_id, refused.send_id);
        assert_eq!(notice_count(&f), 1);
        assert_eq!(
            notice(&f, "head").unwrap().update_count,
            opening.update_count
        );

        let mut binding = f.store.runner_head_binding("head").unwrap().unwrap();
        binding.plan["model"] = json!({"provider":"other","model":"other"});
        f.store
            .record_runner_head_plan(&binding, 11 + ACCOUNT_WAIT_RECHECK_MS)
            .unwrap();
        *sender.reply.lock().unwrap() = Ok(json!({"state":"active"}));
        send_at(&f, &clock, "head", 12 + ACCOUNT_WAIT_RECHECK_MS)
            .await
            .unwrap();
        assert!(
            notice(&f, "head").unwrap().resolved_at.is_none(),
            "acceptance is not a completed run"
        );
        assert!(f
            .store
            .record_runner_head_observation(
                &binding,
                &prefrontal_core_store::runner_head::RunnerHeadObservation {
                    latest_started_run: Some("recovered-run".into()),
                    ..Default::default()
                }
            )
            .unwrap());
        for now in [13 + ACCOUNT_WAIT_RECHECK_MS, 14 + ACCOUNT_WAIT_RECHECK_MS] {
            f.store
                .observe_runner_head_turn_end(&binding, "recovered-run", None, now, |_| {
                    "recovered".into()
                })
                .unwrap();
        }
        assert_eq!(
            notice(&f, "head").unwrap().resolved_at,
            Some(13 + ACCOUNT_WAIT_RECHECK_MS)
        );
        let recovery = f
            .store
            .get_user_notice_by_key("system", "system", "head-delivery-refusals:head:recovered")
            .unwrap()
            .unwrap();
        assert_eq!(recovery.created_at, 13 + ACCOUNT_WAIT_RECHECK_MS);
        assert_eq!(notice_count(&f), 2);
    }
}

/// The runners' recordings of a message whose model can't be used. They refuse one that is
/// sent to an idle chat at once, and one that waited behind an answer when its turn comes.
/// Neither reached the model, so both wait here and the person reads the same.
#[tokio::test]
async fn a_message_whose_model_cant_be_used_waits_also_when_it_was_refused_in_the_queue() {
    macro_rules! recorded {
        ($code:literal, $file:literal) => {
            include_bytes!(concat!(
                "../../../../../../test-vectors/broca-model-refused-v1/",
                $code,
                ".",
                $file,
                ".reply.json"
            )) as &[u8]
        };
    }
    macro_rules! hosted {
        ($file:literal) => {
            include_bytes!(concat!(
                "../../../../../../test-vectors/thalamus-model-unavailable-v1.1/",
                $file,
                ".json"
            )) as &[u8]
        };
    }
    let waited = |bytes| queued_refusal_sample(bytes);
    // The hosted harnesses record bare bodies.
    let bare = |bytes| serde_json::from_slice::<Value>(bytes).unwrap();
    let recordings = [
        (
            "provider_not_signed_in",
            ("broca", "broca"),
            recorded!("provider_not_signed_in", "session.send"),
            waited(recorded!("provider_not_signed_in", "session.send_status")),
            waited(recorded!("provider_not_signed_in", "run.status")),
        ),
        (
            "model_unknown",
            ("broca", "broca"),
            recorded!("model_unknown", "session.send"),
            waited(recorded!("model_unknown", "session.send_status")),
            waited(recorded!("model_unknown", "run.status")),
        ),
        (
            "provider_not_signed_in",
            ("claude-code", "thalamus-harness"),
            hosted!("send-provider-not-signed-in"),
            bare(hosted!("send-status-provider-not-signed-in")),
            bare(hosted!("run-status-provider-not-signed-in")),
        ),
        (
            "model_unknown",
            ("claude-code", "thalamus-harness"),
            hosted!("send-model-unknown"),
            bare(hosted!("send-status-model-unknown")),
            bare(hosted!("run-status-model-unknown")),
        ),
    ];
    for (code, (harness, runner), refused, waited, run) in recordings {
        let mut notices = vec![];
        // An older runner calls the queued message finished with an error, a newer one says that
        // it never ran, also as the answer to a repeated send. The run's error names the cause.
        for in_queue in [
            None,
            Some("finished"),
            Some("not_delivered"),
            Some("repeated"),
        ] {
            let (f, sender, clock) = setup_on_runner(harness, runner);
            let item = f.sibling();
            if let Some(state) = in_queue {
                *sender.reply.lock().unwrap() =
                    Ok(json!({"state":"pending","submission_id":"waiting"}));
                let mut status = waited.clone();
                let repeated = state == "repeated";
                status["state"] = json!(if repeated { "not_delivered" } else { state });
                status["reason"] = json!(if state == "finished" {
                    "error"
                } else {
                    "start_refused"
                });
                if repeated {
                    *sender.reply.lock().unwrap() = Ok(status);
                } else {
                    *sender.status.lock().unwrap() = Some(status);
                }
                *sender.result.lock().unwrap() = Ok(run.clone());
            } else {
                *sender.reply.lock().unwrap() = Err(serde_json::from_slice(refused).unwrap());
            }
            send_at(&f, &clock, "head", 10).await.unwrap();
            assert_eq!(
                f.item(&item).state,
                ItemState::Pending,
                "{code} {in_queue:?}"
            );
            // A missing sign-in is told at once, and an unknown model when the message is
            // refused again after five minutes.
            if notice(&f, "head").is_none() {
                assert_eq!(code, "model_unknown", "{in_queue:?}");
                let later = retry_at(&f, &item).max(300_010);
                send_at(&f, &clock, "head", later).await.unwrap();
            }
            let shown = notice(&f, "head")
                .unwrap_or_else(|| panic!("{code} {in_queue:?}: streak {:?}", streak(&f, "head")));
            notices.push((shown.title, shown.body));

            let supplied = clock.load(std::sync::atomic::Ordering::SeqCst).max(300_020);
            f.store.inbox_supply_changed(supplied).unwrap();
            *sender.reply.lock().unwrap() = Ok(
                json!({"state":"active","run_id":"later","delivered":{"as":"turn","ref":"later"}}),
            );
            let again = retry_at(&f, &item).max(supplied);
            send_at(&f, &clock, "head", again).await.unwrap();
            assert_eq!(
                f.item(&item).state,
                ItemState::Landed,
                "{code} {in_queue:?}"
            );
        }
        assert_eq!(notices[0], notices[1], "{code}");
        assert_eq!(notices[0], notices[2], "{code}");
        assert_eq!(notices[0], notices[3], "{code}");
        if code == "provider_not_signed_in" {
            assert_eq!(notices[0].0, "Head needs a sign-in.");
        }
    }
}

/// Model Runner's recordings of a queued message that Model Routing refused an account when
/// its turn came, from before and after the runner says outright that it wasn't delivered.
#[tokio::test]
async fn a_queued_message_without_an_account_waits_alike_under_both_replies() {
    macro_rules! recorded {
        ($reply:literal, $case:literal) => {
            [
                include_bytes!(concat!(
                    "../../../../../../test-vectors/broca-refused-start-v1/",
                    $reply,
                    "/",
                    $case,
                    ".session.send_status.json"
                )) as &[u8],
                include_bytes!(concat!(
                    "../../../../../../test-vectors/broca-refused-start-v1/",
                    $reply,
                    "/",
                    $case,
                    ".run.status.json"
                )) as &[u8],
            ]
        };
    }
    for (case, replies) in [
        (
            "empty",
            [recorded!("old", "empty"), recorded!("new", "empty")],
        ),
        ("held", [recorded!("old", "held"), recorded!("new", "held")]),
        ("busy", [recorded!("old", "busy"), recorded!("new", "busy")]),
        (
            "cooldown",
            [recorded!("old", "cooldown"), recorded!("new", "cooldown")],
        ),
    ] {
        let waits = {
            let mut waits = vec![];
            for [sent, run] in replies {
                let (f, sender, clock) = setup_on_runner("broca", "broca");
                let item = f.sibling();
                *sender.reply.lock().unwrap() =
                    Ok(json!({"state":"pending","submission_id":"sub-sample-m1"}));
                *sender.status.lock().unwrap() = Some(queued_refusal_sample(sent));
                *sender.result.lock().unwrap() = Ok(queued_refusal_sample(run));
                send_at(&f, &clock, "head", 10).await.unwrap();
                assert_eq!(f.item(&item).state, ItemState::Pending, "{case}");
                assert!(f.item(&item).attempt_id.is_none(), "{case}");
                assert_eq!(notice_count(&f), 0, "{case}");
                waits.push((account_retry_at(&f, "head"), streak(&f, "head")));
            }
            waits
        };
        assert_eq!(waits[0], waits[1], "{case}");
        assert!(waits[0].0 > 10, "{case}");
    }
}

#[tokio::test]
async fn a_message_that_waited_in_a_program_switched_off_is_sent_again() {
    macro_rules! recorded {
        ($file:literal) => {
            serde_json::from_slice::<Value>(include_bytes!(concat!(
                "../../../../../../test-vectors/thalamus-message-ends-switched-off-v1/",
                $file,
                ".reply.json"
            )))
            .unwrap()
        };
    }
    let (f, sender, clock) = setup_on_runner("opencode2", "thalamus-harness");
    let item = f.sibling();
    *sender.reply.lock().unwrap() = Ok(json!({"state":"pending","submission_id":"waiting"}));
    *sender.status.lock().unwrap() = Some(recorded!("waited.session.send_status"));
    *sender.result.lock().unwrap() = Ok(recorded!("waited.run.status"));
    send_at(&f, &clock, "head", 10).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Pending);
    assert!(f.item(&item).attempt_id.is_none());

    *sender.reply.lock().unwrap() =
        Ok(json!({"state":"active","run_id":"later","delivered":{"as":"turn","ref":"later"}}));
    let again = retry_at(&f, &item);
    assert!(again > 10);
    send_at(&f, &clock, "head", again).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Landed);
}

/// Model Runner 0.4.292 refused a waiting message that kept the old model after the person
/// had picked another one. Its answer names no delivery, and only the run proves that
/// nothing started. That proof counts for every error code: a list of known codes lost the
/// notice.
#[tokio::test]
async fn a_waiting_message_refused_at_its_start_for_any_reason_is_sent_again() {
    for class in ["permanent", "transient"] {
        let (f, sender, clock) = setup_on_runner("broca", "broca");
        let item = f.sibling();
        *sender.reply.lock().unwrap() = Ok(json!({"state":"pending","submission_id":"sub-run"}));
        *sender.status.lock().unwrap() =
            Some(json!({"state":"finished","reason":"error","run_id":"refused"}));
        *sender.result.lock().unwrap() = Ok(json!({
            "state":"error","retries_used":0,"undelivered_steers":[],
            "usage":{"steps":0,"unreported_steps":0,"by_model":[]},
            "error":{"class":class,"provider_code":"open_failed","message":"the plan names another model"},
        }));
        send_at(&f, &clock, "head", 10).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Pending, "{class}");
        assert!(f.item(&item).attempt_id.is_none(), "{class}");

        *sender.reply.lock().unwrap() =
            Ok(json!({"state":"active","run_id":"later","delivered":{"as":"turn","ref":"later"}}));
        let again = retry_at(&f, &item);
        assert!(again > 10, "{class}");
        send_at(&f, &clock, "head", again).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Landed, "{class}");
    }
}

/// OpenCode 2, Claude Code, Pi and Antigravity run under one runner module. It leaves the
/// delivery out also when the program ended while the message was handed over, so only its
/// own word on the start proves anything.
#[tokio::test]
async fn a_queued_failure_of_another_program_is_sent_again_only_when_it_never_started() {
    for (started, code, expected) in [
        (Some("no"), "provider.internal", ItemState::Pending),
        (Some("no"), "account_selection_final", ItemState::Pending),
        (
            Some("yes"),
            "account_selection_final",
            ItemState::Unconfirmed,
        ),
        (
            Some("unknown"),
            "account_selection_final",
            ItemState::Unconfirmed,
        ),
        (None, "provider.internal", ItemState::Unconfirmed),
    ] {
        let (f, sender, clock) = setup_on_runner("opencode2", "thalamus-harness");
        let item = f.sibling();
        *sender.reply.lock().unwrap() = Ok(json!({"state":"pending","submission_id":"sub-run"}));
        *sender.status.lock().unwrap() =
            Some(json!({"state":"finished","reason":"error","run_id":"ended"}));
        let mut run = json!({
            "state":"error","undelivered_steers":[],
            "usage":{"steps":0,"unreported_steps":0,"by_model":[]},
            "error":{"class":"permanent","provider_code":code,"message":"it ended"},
        });
        if let Some(started) = started {
            run["error"]["detail"] = json!({"causes":[{
                "module":"llm-runner","code":"no_account_fits","group":"other","started":started,
            }]});
        }
        *sender.result.lock().unwrap() = Ok(run);
        send_at(&f, &clock, "head", 10).await.unwrap();
        assert_eq!(f.item(&item).state, expected, "{started:?}/{code}");
    }
}

/// The same code ends a run that never started and one that did, and `run.status` counts no
/// step in either. Only the delivery that `session.send_status` names tells them apart.
#[tokio::test]
async fn a_queued_open_failure_is_sent_again_only_without_a_delivery() {
    let sample = |bytes: &[u8]| serde_json::from_slice::<Value>(bytes).unwrap();
    for (status, run, expected) in [
        (
            sample(include_bytes!(
                "../../../../../../test-vectors/broca-queue-errors-v1/refused.session.send_status.result.json"
            )),
            sample(include_bytes!(
                "../../../../../../test-vectors/broca-queue-errors-v1/refused.run.status.result.json"
            )),
            ItemState::Pending,
        ),
        (
            sample(include_bytes!(
                "../../../../../../test-vectors/broca-queue-errors-v1/started.session.send_status.result.json"
            )),
            sample(include_bytes!(
                "../../../../../../test-vectors/broca-queue-errors-v1/started.run.status.result.json"
            )),
            ItemState::Landed,
        ),
    ] {
        let (f, sender, clock) = setup_on_runner("broca", "broca");
        let item = f.sibling();
        *sender.reply.lock().unwrap() = Ok(json!({"state":"pending","submission_id":"sub-run"}));
        *sender.status.lock().unwrap() = Some(status);
        *sender.result.lock().unwrap() = Ok(run);
        send_at(&f, &clock, "head", 10).await.unwrap();
        assert_eq!(f.item(&item).state, expected);
    }
}

#[tokio::test]
async fn runner_head_inbox_does_not_resend_an_account_error_after_the_run_worked() {
    let (f, sender, clock) = setup_on_runner("broca", "broca");
    let item = f.sibling();
    *sender.reply.lock().unwrap() = Ok(json!({"state":"pending","submission_id":"sub-run"}));
    *sender.status.lock().unwrap() =
        Some(json!({"state":"finished","reason":"error","run_id":"worked"}));
    *sender.result.lock().unwrap() = Ok(
        json!({"state":"error","usage":{"steps":1,"unreported_steps":0},"error":{"class":"transient","provider_code":"account_limit_exhausted"}}),
    );
    send_at(&f, &clock, "head", 10).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Unconfirmed);
    assert_eq!(notice_count(&f), 0);
}

#[tokio::test]
async fn thalamus_session_retention_inbox_retries_once_at_deletion() {
    let (f, sender, clock) = setup();
    let mut refusal: ErrorBody = serde_json::from_slice(include_bytes!(
        "../../../../../../test-vectors/thalamus-session-retention-v1/session-released.json"
    ))
    .unwrap();
    let delete_after = 60_010;
    let message = refusal.message.clone();
    refusal.detail = Some(json!({"delete_after_ms": delete_after}));
    *sender.reply.lock().unwrap() = Err(refusal);
    let item = f.sibling();
    send_at(&f, &clock, "head", 10).await.unwrap();
    assert_eq!(retry_at(&f, &item), delete_after);
    assert!(send_at(&f, &clock, "head", delete_after - 1)
        .await
        .is_none());
    assert_eq!(sender.sent_to.lock().unwrap().len(), 1);
    send_at(&f, &clock, "head", delete_after).await.unwrap();
    assert_eq!(sender.sent_to.lock().unwrap().len(), 2);
    assert!(send_at(&f, &clock, "head", delete_after + 600_000)
        .await
        .is_none());
    assert_eq!(notice_count(&f), 0);
    scan_refusals(&f, 300_010);
    assert!(notice(&f, "head")
        .unwrap()
        .body
        .unwrap()
        .ends_with(&format!("\n\n{message}")));
}

#[tokio::test]
async fn thalamus_session_retention_inbox_permanent_refusals_wait_for_the_owner() {
    for refusal in [
        serde_json::from_slice(include_bytes!(
            "../../../../../../test-vectors/thalamus-session-retention-v1/retention-conflict.json"
        ))
        .unwrap(),
        serde_json::from_slice(include_bytes!(
            "../../../../../../test-vectors/thalamus-session-retention-v1/scope-owner-mismatch.json"
        ))
        .unwrap(),
        ErrorBody::new("session_held_elsewhere", "session held by another writer"),
    ] {
        let (f, sender, clock) = setup();
        let code = refusal.code.clone();
        *sender.reply.lock().unwrap() = Err(refusal);
        let item = f.sibling();
        send_at(&f, &clock, "head", 10).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Pending);
        assert!(
            send_at(&f, &clock, "head", 10_000_000).await.is_none(),
            "{code}"
        );
        // Nothing is sent while the owner has to act, so only the scan can tell
        // the person.
        scan_refusals(&f, 300_009);
        assert_eq!(notice_count(&f), 0, "{code}");
        scan_refusals(&f, 300_010);
        let raised = notice(&f, "head").unwrap();
        assert!(raised.title.contains("on hold"), "{}", raised.title);
        assert!(raised.body.unwrap().contains("trying again doesn’t help"));

        // A start tries a head refused over its scope once more, because core
        // can take that scope over. The other two still wait for the owner.
        f.store.inbox_recover_attempts(10_000_001).unwrap();
        *sender.reply.lock().unwrap() = Ok(json!({"state":"active"}));
        let sent = send_at(&f, &clock, "head", 10_000_002).await.is_some();
        assert_eq!(sent, code == "scope_owner_mismatch", "{code}");
        if sent {
            assert_eq!(f.item(&item).state, ItemState::Landed);
            assert!(notice(&f, "head").unwrap().resolved_at.is_some());
        }
    }
}

#[tokio::test]
async fn session_retention_head_send_refusals_distinguish_final_and_retryable() {
    for bytes in [
        include_bytes!("../../../../../../test-vectors/broca-session-retention-1123/retention.conflict.send.json").as_slice(),
        include_bytes!("../../../../../../test-vectors/broca-session-retention-1123/retention.released.send.json").as_slice(),
    ] {
        let (f, sender, clock) = setup();
        let body: ErrorBody = serde_json::from_slice(bytes).unwrap();
        let deadline = body.detail.as_ref().and_then(|value| value["delete_after_ms"].as_i64());
        *sender.reply.lock().unwrap() = Err(body);
        let item = f.sibling();
        send_at(&f, &clock, "head", 10).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Pending);
        if let Some(deadline) = deadline {
            assert_eq!(retry_at(&f, &item), deadline);
            assert!(send_at(&f, &clock, "head", deadline - 1).await.is_none());
            assert_eq!(notice_count(&f), 0);
            *sender.reply.lock().unwrap() = Ok(json!({"state":"active"}));
            send_at(&f, &clock, "head", deadline).await.unwrap();
            assert_eq!(f.item(&item).state, ItemState::Landed);
        } else {
            assert!(send_at(&f, &clock, "head", 600_010).await.is_none());
            scan_refusals(&f, 600_010);
            assert_eq!(notice_count(&f), 1);
        }
    }
}

fn second_agent(f: &Fixture) -> String {
    f.store
        .register_inbox_test_head("other", "opencode", "other-session")
        .unwrap();
    let mut binding = f.store.runner_head_binding("head").unwrap().unwrap();
    binding.agent_id = "other".into();
    binding.native_session = "other-session".into();
    f.store.record_runner_head_plan(&binding, 1).unwrap();
    assert!(f
        .store
        .mark_runner_head_host_started("other", &binding.plan_identity, 1)
        .unwrap());
    assert!(f
        .store
        .mark_runner_head_adopted("other", &binding.plan_identity, 1)
        .unwrap());
    f.store
        .record_runner_head_observation(
            &binding,
            &prefrontal_core_store::runner_head::RunnerHeadObservation {
                busy: Some(true),
                current_run: Some("other-run".into()),
                observed_at_ms: Some(2),
                ..Default::default()
            },
        )
        .unwrap();
    f.store
        .inbox_insert(
            &InboxContext::core("test", Attention::Wake),
            &InboxTarget::Head("other".into()),
            &cortexkit_role_agent_inbox::post::Notice::new(
                "other-item",
                cortexkit_role_agent_inbox::post::Content::text("Sample message"),
                Attention::Wake,
            ),
            &[],
            2,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

#[tokio::test]
async fn final_refusal_notice_updates_one_key_survives_reload_and_resolves_independently_per_agent()
{
    let (mut f, sender, clock) = setup();
    let item = f.sibling();
    let other = second_agent(&f);
    send_at(&f, &clock, "head", 10).await.unwrap();
    assert_eq!(notice_count(&f), 0);
    assert_eq!(streak(&f, "head"), Some((1, 10)));

    // Release every writer handle before reopening, as a core restart does.
    let Fixture {
        _scratch,
        conn,
        store,
        sender: old_sender,
        adapter,
    } = f;
    drop(adapter);
    let old_sender = Arc::try_unwrap(old_sender).ok().unwrap();
    drop(old_sender.store);
    drop(store);
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "queue-test",
            _scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    let adapter =
        RunnerHeadAdapter::new(store.clone(), sender.clone()).with_receipt_clock(clock.clone());
    let old_sender = Arc::new(Sender {
        store: store.clone(),
        ..old_sender
    });
    f = Fixture {
        _scratch,
        conn,
        store,
        sender: old_sender,
        adapter,
    };
    assert_eq!(streak(&f, "head"), Some((1, 10)));
    assert!(send_at(&f, &clock, "head", 5_009).await.is_none());
    for now in [5_010, 15_010, 35_010, 75_010, 155_010] {
        send_at(&f, &clock, "head", now).await.unwrap();
        assert_eq!(notice_count(&f), 0);
    }
    send_at(&f, &clock, "head", 315_010).await.unwrap();
    let first = notice(&f, "head").unwrap();
    assert_eq!(first.subject_agent_id.as_deref(), Some("head"));
    assert_eq!(first.sender_kind, "system");
    assert_eq!(first.requested_severity, "attention");
    assert!(first.resolved_at.is_none());
    assert_eq!(notice_count(&f), 1);

    send_at(&f, &clock, "head", 635_010).await.unwrap();
    let updated = notice(&f, "head").unwrap();
    assert_eq!(updated.id, first.id);
    assert_eq!(updated.key, first.key);
    assert_eq!(updated.update_count, first.update_count + 1);
    assert_eq!(updated.updated_at, 635_010);
    assert_eq!(retry_at(&f, &item), 1_275_010);
    assert_eq!(streak(&f, "head"), Some((8, 10)));
    assert_eq!(notice_count(&f), 1);

    for elapsed in [0, 5_000, 15_000, 35_000, 75_000, 155_000, 315_000] {
        send_at(&f, &clock, "other", 635_011 + elapsed)
            .await
            .unwrap();
    }
    let second = notice(&f, "other").unwrap();
    assert_ne!(second.id, first.id);
    assert_ne!(second.key, first.key);
    assert_eq!(second.subject_agent_id.as_deref(), Some("other"));
    assert_eq!(notice_count(&f), 2);
    assert_eq!(retry_at(&f, &other), 1_270_011);

    *sender.reply.lock().unwrap() = Ok(json!({"state":"active"}));
    send_at(&f, &clock, "head", 1_275_010).await.unwrap();
    assert_eq!(notice(&f, "head").unwrap().id, first.id);
    assert_eq!(notice(&f, "head").unwrap().state, "resolved");
    assert_eq!(notice(&f, "head").unwrap().resolved_at, Some(1_275_010));
    assert!(notice(&f, "other").unwrap().resolved_at.is_none());
    assert_eq!(notice_count(&f), 2);
    let failed_turn_rows: i64 = f
        .conn
        .query_row("SELECT COUNT(*) FROM runner_head_turn_failures", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(failed_turn_rows, 0);
}

#[tokio::test]
async fn only_a_landed_queued_receipt_resolves_final_refusal_notice() {
    let (f, sender, clock) = setup();
    let item = f.sibling();
    *sender.reply.lock().unwrap() = Err(ErrorBody::new("transient", "temporarily refused"));
    send_at(&f, &clock, "head", 10).await.unwrap();
    send_at(&f, &clock, "head", 300_010).await.unwrap();
    let first = notice(&f, "head").unwrap();
    *sender.reply.lock().unwrap() = Ok(json!({"state":"pending", "submission_id":"submission"}));
    *sender.status.lock().unwrap() = Some(json!({"state":"pending", "submission_id":"submission"}));
    send_at(&f, &clock, "head", 305_010).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    assert!(notice(&f, "head").unwrap().resolved_at.is_none());
    assert_eq!(streak(&f, "head"), Some((2, 10)));
    *sender.status.lock().unwrap() =
        Some(json!({"state":"active", "delivered":{"as":"step","at":305_020}}));
    f.adapter.reconcile_queued(305_020).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Landed);
    assert_eq!(notice(&f, "head").unwrap().id, first.id);
    assert_eq!(notice(&f, "head").unwrap().resolved_at, Some(305_020));
    assert_eq!(streak(&f, "head"), None);
}

#[test]
fn final_classification_uses_outer_contract_codes_and_conservative_hold_scope() {
    use crate::llm_runner_consumer::refusal_rule::item_local_send_refusal;
    for code in [
        "session_unconverted",
        "unknown_runner_code",
        "account_selection_final",
        "context_ceiling",
        "invalid_params",
        "media_unsupported",
        "media_too_large",
    ] {
        let mut body = ErrorBody::new(code, "refused");
        body.detail = Some(json!({"class":"transient", "cause":"transient"}));
        assert!(final_refusal(&Err(body)).is_some(), "{code}");
    }
    for code in ["invalid_params", "media_unsupported", "media_too_large"] {
        assert!(item_local_send_refusal(code));
    }
    for code in [
        "session_unconverted",
        "unknown_runner_code",
        "context_ceiling",
    ] {
        assert!(!item_local_send_refusal(code));
    }
}

#[tokio::test]
async fn host_refused_attachment_retires_only_rejected_item_and_never_resends() {
    for queued in [false, true] {
        let (f, sender, clock) = setup();
        let refusal = crate::llm_runner_consumer::send_terminal_0853_tests::host_refused_samples()
            .remove(usize::from(queued));
        let bad = f.sibling();
        *sender.result.lock().unwrap() = Ok(json!({"error":{"cause":"attachment_unreadable"}}));
        *sender.reply.lock().unwrap() = Ok(if queued {
            json!({"state":"pending", "submission_id":"sub-5"})
        } else {
            refusal.clone()
        });
        *sender.status.lock().unwrap() = Some(if queued {
            json!({"state":"pending", "submission_id":"sub-5"})
        } else {
            refusal.clone()
        });
        send_at(&f, &clock, "head", 10).await.unwrap();
        if queued {
            *sender.status.lock().unwrap() = Some(refusal);
            f.adapter.reconcile_queued(11).await.unwrap();
        }
        assert_eq!(f.item(&bad).state, ItemState::Retired);
        let reason: String = f
            .conn
            .query_row(
                "SELECT reason FROM inbox_target_refusal WHERE item_id=?1",
                [&bad],
                |r| r.get(0),
            )
            .unwrap();
        assert!(reason.contains("host_refused") && reason.contains("attachment_unreadable"));
        assert!(send_at(&f, &clock, "head", 99_999_999).await.is_none());
        let good = f.notice("good");
        // The stub shares one status across send IDs, so replace the refused send's status.
        let admitted = json!({"state":"active", "run_id":"good-run"});
        *sender.reply.lock().unwrap() = Ok(admitted.clone());
        *sender.status.lock().unwrap() = Some(admitted);
        send_at(&f, &clock, "head", 100_000_000).await.unwrap();
        assert_eq!(f.item(&good).state, ItemState::InFlight);
        *sender.status.lock().unwrap() = Some(json!({
            "state":"active", "run_id":"good-run", "delivered":{"as":"turn", "ref":"good-run"}
        }));
        f.adapter.reconcile_queued(100_000_001).await.unwrap();
        assert_eq!(f.item(&good).state, ItemState::Landed);
        assert_eq!(f.item(&bad).state, ItemState::Retired);
        assert_eq!(sender.sent_to.lock().unwrap().len(), 2);
        assert_eq!(notice_count(&f), 1);
    }
}

#[tokio::test]
async fn host_refused_session_causes_and_failed_run_read_hold_agent_once_until_host_or_generation_changes(
) {
    for cause in [
        Some("host_configuration_invalid"),
        Some("host_version_unsupported"),
        Some("future_cause"),
        None,
    ] {
        for restart in [true, false] {
            let (f, sender, clock) = setup();
            let item = f.sibling();
            *sender.reply.lock().unwrap() = Ok(
                crate::llm_runner_consumer::send_terminal_0853_tests::host_refused_samples()
                    .remove(0),
            );
            if let Some(cause) = cause {
                *sender.result.lock().unwrap() = Ok(json!({"error":{"cause":cause}}));
            }
            let first = send_at(&f, &clock, "head", 10).await.unwrap();
            let later = f.notice("later");
            assert_eq!(f.item(&item).state, ItemState::Pending);
            assert!(send_at(&f, &clock, "head", 99_999_999).await.is_none());
            assert_eq!(f.item(&later).state, ItemState::Pending);
            assert_eq!(sender.sent_to.lock().unwrap().len(), 1);
            assert_eq!(notice_count(&f), 1);
            assert_eq!(streak(&f, "head"), Some((1, 10)));
            assert!(notice(&f, "head").unwrap().resolved_at.is_none());
            if restart {
                f.conn.execute("UPDATE runner_head_binding SET host_started_at_ms=20,updated_at_ms=20 WHERE agent_id='head'", []).unwrap();
            } else {
                let binding = f.store.runner_head_binding("head").unwrap().unwrap();
                let head = f.store.typed_runner_head("head").unwrap().unwrap();
                use prefrontal_core_store::runner_head_typed::{
                    JournalEntry, Policy, PreparedPlan, RefreshRequest,
                };
                assert!(f
                    .store
                    .reserve_typed_runner_head_refresh(
                        &binding,
                        &head,
                        &head.state,
                        &PreparedPlan::new(&binding.plan_identity, &binding.plan).unwrap(),
                        JournalEntry {
                            request: Some(RefreshRequest::default()),
                            policy: Some(Policy::Immediately),
                            ..Default::default()
                        },
                        None,
                        20,
                    )
                    .unwrap()
                    .is_some());
            }
            assert_eq!(notice(&f, "head").unwrap().resolved_at, Some(20));
            *sender.reply.lock().unwrap() = Ok(json!({"state":"active"}));
            let second = send_at(&f, &clock, "head", 100_000_000).await.unwrap();
            assert_ne!(first.send_id, second.send_id);
            assert_eq!(f.item(&item).state, ItemState::Landed);
            assert_eq!(f.item(&later).state, ItemState::Landed);
            assert_eq!(sender.sent_to.lock().unwrap().len(), 2);
        }
    }
}

#[tokio::test]
async fn finished_direct_unconfirmed_delivery_is_unknown_and_never_resent() {
    for delivered in [
        json!({"as":"unknown"}),
        json!({"as":"future"}),
        json!({"as":null}),
    ] {
        let (f, sender, clock) = setup();
        let item = f.sibling();
        *sender.reply.lock().unwrap() = Ok(json!({"state":"finished","delivered":delivered}));
        send_at(&f, &clock, "head", 10).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Unconfirmed);
        assert!(send_at(&f, &clock, "head", 99_999).await.is_none());
        assert_eq!(sender.sent_to.lock().unwrap().len(), 1);
    }
}

/// Model Runner's replies after it repaired a damaged chat with a message in its queue. It
/// can't tell whether the message got there, so it isn't sent a second time.
#[tokio::test]
async fn a_message_in_a_repaired_chat_is_never_sent_again() {
    macro_rules! recorded {
        ($method:literal) => {
            queued_refusal_sample(include_bytes!(concat!(
                "../../../../../../test-vectors/broca-unknown-delivery-v1/",
                $method,
                ".reply.json"
            )))
        };
    }
    for in_queue in [false, true] {
        let (f, sender, clock) = setup_on_runner("broca", "broca");
        let item = f.sibling();
        *sender.reply.lock().unwrap() = Ok(if in_queue {
            json!({"state":"pending","submission_id":"sub-r2"})
        } else {
            recorded!("session.send")
        });
        *sender.status.lock().unwrap() = Some(recorded!("session.send_status"));
        *sender.result.lock().unwrap() = Ok(recorded!("run.status"));
        send_at(&f, &clock, "head", 10).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Unconfirmed, "{in_queue}");
        assert!(send_at(&f, &clock, "head", 99_999).await.is_none());
        assert_eq!(sender.sent_to.lock().unwrap().len(), 1, "{in_queue}");
    }
}
