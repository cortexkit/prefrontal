use super::*;
use crate::llm_runner_consumer::catalog_policy::{
    CatalogContinuationTexts, CatalogPolicy, CatalogTrust, CatalogTrustReader,
};
use prefrontal_core_store::inbox::head_catalog::{
    HeadCatalogKind, HeadCatalogRefusalProof, HeadCatalogScope, HeadCatalogState,
};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

const START: i64 = 10_000;

struct Trust {
    reads: AtomicUsize,
    answer: Mutex<CatalogTrust>,
}

impl CatalogTrustReader for Trust {
    fn read(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CatalogTrust> + Send + '_>> {
        Box::pin(async {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.answer.lock().unwrap().clone()
        })
    }

    fn is_missing(&self) -> bool {
        *self.answer.lock().unwrap() == CatalogTrust::Absent
    }
}

#[derive(Default)]
struct Runner {
    sends: Mutex<Vec<Value>>,
    statuses_read: Mutex<Vec<String>>,
    sends_answer: Mutex<VecDeque<Result<Value, ErrorBody>>>,
    statuses: Mutex<VecDeque<Result<Option<Value>, ErrorBody>>>,
}

#[async_trait]
impl RunnerHeadSender for Runner {
    async fn send(&self, _: &str, request: Value) -> Result<Value, ErrorBody> {
        self.sends.lock().unwrap().push(request);
        self.sends_answer
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected session.send")
    }

    async fn queued_status(&self, _: &str, send: &str) -> Result<Option<Value>, ErrorBody> {
        self.statuses_read.lock().unwrap().push(send.to_owned());
        self.statuses
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Ok(None))
    }
}

fn sample() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../prefrontal-runners/test-vectors/runner-catalog-withdrawn.json"
    ))
    .unwrap()
}

fn refusal() -> ErrorBody {
    let wire = sample();
    let error = &wire["refused_sends"][0];
    ErrorBody::new(error["code"].as_str().unwrap(), "")
}

fn no_record() -> Result<Option<Value>, ErrorBody> {
    Err(ErrorBody::new("unknown_send", ""))
}

fn compose(
    f: &Fixture,
    runner: Arc<Runner>,
) -> (
    RunnerHeadAdapter,
    Arc<CatalogPolicy>,
    Arc<Trust>,
    Arc<AtomicI64>,
) {
    let trust = Arc::new(Trust {
        reads: AtomicUsize::new(0),
        answer: Mutex::new(CatalogTrust::Unavailable),
    });
    let clock = Arc::new(AtomicI64::new(START));
    let policy = Arc::new(CatalogPolicy::with_clock(
        trust.clone(),
        CatalogContinuationTexts::standard(),
        {
            let clock = clock.clone();
            move || clock.load(Ordering::Relaxed)
        },
    ));
    let adapter = RunnerHeadAdapter::new(f.store.clone(), runner)
        .with_receipt_clock(clock.clone())
        .with_head_catalog(Some(policy.clone()));
    (adapter, policy, trust, clock)
}

fn scheduler(
    f: &Fixture,
    adapter: RunnerHeadAdapter,
    policy: Option<Arc<CatalogPolicy>>,
) -> InboxScheduler {
    InboxScheduler::new(
        f.store.clone(),
        Arc::new(Observer { idle: false }),
        Arc::new(crate::inbox::family_a::CoreTemplates::new(f.store.clone())),
        Arc::new(NoFamilyRules),
    )
    .with_adapter(TargetKind::Head, RUNNER_HEAD_ADAPTER, Arc::new(adapter))
    .with_head_catalog(policy)
}

#[tokio::test]
async fn peer_expiry_uses_available_hours_for_wake_selection_and_catalog_dispatch() {
    use super::peer_wake_tests::{
        enqueue_peer, peer_fixture, peer_wake_ready_at, pending_peer, RECIPIENT,
    };
    const HOUR: i64 = 3_600_000;
    const OLD: &str = "pm_5555555555555555";
    for (pause, fresh) in [
        ("sleep", false),
        ("sleep", true),
        ("account", false),
        ("none", true),
    ] {
        let f = peer_fixture();
        enqueue_peer(&f, OLD, "Older message");
        let old = pending_peer(&f, OLD);
        if fresh {
            enqueue_peer(&f, "pm_6666666666666666", "New message");
        }
        let now = peer_wake_ready_at(&f);
        f.conn
            .execute(
                "UPDATE inbox_item SET created_at_ms=?2, expires_at_ms=?3,
                        notice_json=json_set(notice_json,'$.expires_at_ms',?3) WHERE item_id=?1",
                rusqlite::params![old.item_id, now - 60 * HOUR, now - 12 * HOUR],
            )
            .unwrap();
        let span = (now - 59 * HOUR, now - HOUR);
        let sleeps = if pause == "sleep" { vec![span] } else { vec![] };
        f.store.record_head_awake_clock(None, now, &sleeps);
        if pause == "account" {
            f.conn.execute("UPDATE runner_head_observation SET observation_json=json_set(observation_json,'$.account_pause_spans',json(?2)) WHERE agent_id=?1",
                [RECIPIENT, &json!([span]).to_string()]).unwrap();
        }
        let runner = Arc::new(Runner::default());
        let (adapter, policy, _, clock) = compose(&f, runner.clone());
        clock.store(now, Ordering::Relaxed);
        runner
            .sends_answer
            .lock()
            .unwrap()
            .push_back(Ok(json!({"state":"active","delivered":{"as":"turn"}})));
        let scheduler = f.scheduler().with_head_catalog(Some(policy));
        let target = &old.target;
        let claimed = scheduler
            .claim_target(target, false, now)
            .unwrap()
            .expect("a live peer should wake the runner");
        let DeliveryOutcome::Sent { attempt_id } = scheduler.deliver(claimed, now).unwrap() else {
            panic!("expected a send");
        };
        adapter
            .deliver(f.store.inbox_attempt(&attempt_id).unwrap().unwrap())
            .await;
        let sends = runner.sends.lock().unwrap();
        assert_eq!(sends.len(), 1, "{pause}, fresh={fresh}");
        let prompt = sends[0]["prompt"].as_str().unwrap();
        assert_eq!(
            prompt.matches("Older message").count(),
            usize::from(pause != "none")
        );
        assert_eq!(prompt.matches("New message").count(), usize::from(fresh));
        assert!(scheduler
            .claim_target(target, false, now + 60_001)
            .unwrap()
            .is_err());
    }
}

#[tokio::test]
async fn a_failed_dispatch_read_and_deferral_return_the_definitely_unsent_item() {
    static DENIED: AtomicUsize = AtomicUsize::new(0);
    let f = Fixture::new(true);
    let runner = Arc::new(Runner::default());
    let (adapter, _, _, clock) = compose(&f, runner.clone());
    let item = f.notice("dispatch-read-fails");
    let attempt = f.freeze_unreturned(&[item.clone()]);
    f.store.deny_sql_table_read("inbox_attempt", &DENIED);
    adapter.deliver(attempt.clone()).await;
    f.store.clear_sql_fault();
    assert!(DENIED.load(Ordering::SeqCst) != 0);
    assert!(runner.sends.lock().unwrap().is_empty());
    assert_eq!(f.item(&item).state, ItemState::InFlight);

    adapter.reconcile_queued(START + 30_000).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Pending);
    assert!(runner.statuses_read.lock().unwrap().is_empty());
    clock.store(START + 30_001, Ordering::Relaxed);
    runner.sends_answer.lock().unwrap().push_back(Ok(
        json!({"state":"active","delivered":{"as":"turn","ref":"run-16"}}),
    ));
    let sending = f.freeze_unreturned(&[item.clone()]);
    assert_ne!(sending.send_id, attempt.send_id);
    adapter.deliver(sending).await;
    assert_eq!(f.item(&item).state, ItemState::Landed);
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn direct_refusal_waits_for_its_due_check_and_readmits_original_once() {
    let f = Fixture::new(true);
    let runner = Arc::new(Runner::default());
    let (adapter, policy, trust, clock) = compose(&f, runner.clone());
    let item = f.notice("held-input");
    let attempt = f.freeze_unreturned(&[item.clone()]);
    runner
        .sends_answer
        .lock()
        .unwrap()
        .push_back(Err(refusal()));
    adapter.deliver(attempt.clone()).await;
    let scope = HeadCatalogScope::of_attempt(&attempt).unwrap();
    let row = || {
        f.store
            .inbox_head_catalog_hold(&scope, HeadCatalogKind::PendingInbox)
            .unwrap()
    };
    assert_eq!(row().unwrap().policy.state, HeadCatalogState::Waiting);
    let proof = f
        .store
        .inbox_head_catalog_attempt_proof(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert!(matches!(
        proof.proof,
        HeadCatalogRefusalProof::Direct { .. }
    ));
    assert_eq!(f.item(&item).state, ItemState::Pending);
    let target = &attempt.target;
    let ordinary = scheduler(&f, adapter.clone(), Some(policy));
    for now in (START..START + 30_000).step_by(2_000) {
        clock.store(now, Ordering::Relaxed);
        assert_eq!(
            adapter.reconcile_catalog_input(now, None).await.unwrap(),
            (Some(START + 30_000), false)
        );
        assert!(!ordinary.has_claimable_target(target, now).unwrap());
        assert!(ordinary.claim_target(target, false, now).unwrap().is_err());
    }
    assert_eq!(trust.reads.load(Ordering::Relaxed), 0);
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
    *trust.answer.lock().unwrap() = CatalogTrust::Verified {
        id: "verified".into(),
    };
    clock.store(START + 30_000, Ordering::Relaxed);
    assert!(
        adapter
            .reconcile_catalog_input(START + 30_000, None)
            .await
            .unwrap()
            .1
    );
    assert!(!scheduler(
        &f,
        RunnerHeadAdapter::new(f.store.clone(), runner.clone()),
        None
    )
    .has_claimable_target(target, START + 30_000)
    .unwrap());
    let claimed = ordinary
        .claim_target(target, false, START + 30_000)
        .unwrap()
        .unwrap();
    assert_eq!(claimed.claimed.items[0].item_id, item);
    assert_ne!(claimed.claimed.attempt.send_id, attempt.send_id);
    let successor = claimed.claimed.attempt.attempt_id.clone();
    runner.sends_answer.lock().unwrap().push_back(Ok(
        json!({"state":"active", "run_id":"run-next", "delivered":{"as":"turn","ref":"run-next"}}),
    ));
    ordinary.deliver(claimed, START + 30_000).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while f.item(&item).state != ItemState::Landed {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(runner.sends.lock().unwrap().len(), 2);
    assert!(runner.sends.lock().unwrap()[1]["prompt"]
        .as_str()
        .unwrap()
        .contains("held-input"));
    assert_eq!(
        f.store
            .inbox_head_catalog_attempt_proof(&attempt.attempt_id)
            .unwrap(),
        Some(proof)
    );
    assert_eq!(
        f.store
            .inbox_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .wire_request,
        attempt.wire_request
    );
    assert_eq!(
        f.item(&item).attempt_id.as_deref(),
        Some(successor.as_str())
    );
    assert!(row().is_none());
    assert!(f.store.inbox_pending_items(target).unwrap().is_empty());
}

#[tokio::test]
async fn queued_refusal_matches_the_fallback_and_survives_recovery() {
    let f = Fixture::new(true);
    let runner = Arc::new(Runner::default());
    let (adapter, policy, trust, clock) = compose(&f, runner.clone());
    let item = f.notice("saved-fallback");
    let attempt = f.freeze(&[item.clone()]);
    let fallback = format!("{}-text", attempt.send_id);
    let request = json!({"send_id": attempt.send_id, "prompt":"saved-fallback",
        "_core_media":{"fallback_reason":"media_unsupported", "lines":[]}});
    adapter.save_media(&attempt, &request).unwrap();
    let mut stale = sample()["runs"][0]["send_status"].clone();
    stale["send_id"] = json!(attempt.send_id);
    let queued = sample()["runs"][0]["send_status"].clone();
    runner
        .statuses
        .lock()
        .unwrap()
        .extend([Ok(Some(stale)), Ok(Some(queued.clone()))]);
    adapter.follow_queued(&attempt, START, false).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    assert!(f
        .store
        .inbox_head_catalog_attempt_proof(&attempt.attempt_id)
        .unwrap()
        .is_none());
    adapter.follow_queued(&attempt, START, false).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Pending);
    assert_eq!(
        *runner.statuses_read.lock().unwrap(),
        vec![fallback.clone(); 2]
    );
    assert_eq!(
        f.store
            .inbox_head_catalog_attempt_proof(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .proof,
        HeadCatalogRefusalProof::Queued {
            receipt: queued,
            submission_id: Some("sub-31".into()),
            run_id: Some("run-31".into())
        }
    );
    assert!(runner.sends.lock().unwrap().is_empty());
    let restart = RunnerHeadAdapter::new(f.store.clone(), runner.clone())
        .with_head_catalog(Some(policy))
        .with_receipt_clock(clock.clone());
    *trust.answer.lock().unwrap() = CatalogTrust::Verified {
        id: "cached-again".into(),
    };
    clock.store(START + 29_999, Ordering::Relaxed);
    assert_eq!(
        restart
            .reconcile_catalog_input(START + 29_999, None)
            .await
            .unwrap(),
        (Some(START + 30_000), false)
    );
    clock.store(START + 30_000, Ordering::Relaxed);
    assert!(
        restart
            .reconcile_catalog_input(START + 30_000, None)
            .await
            .unwrap()
            .1
    );
}

#[tokio::test]
async fn unknown_send_repeats_same_id_once_and_late_original_settles_without_trust() {
    let f = Fixture::new(true);
    let runner = Arc::new(Runner::default());
    let (adapter, _, trust, _) = compose(&f, runner.clone());
    let item = f.notice("late-original");
    let attempt = f.freeze_unreturned(&[item.clone()]);
    let adapter = adapter.with_recovered_sends(f.open_sends());
    runner
        .statuses
        .lock()
        .unwrap()
        .extend([no_record(), no_record()]);
    runner
        .sends_answer
        .lock()
        .unwrap()
        .push_back(Err(refusal()));
    adapter.recover_unreturned(START).await.unwrap();
    let scope = HeadCatalogScope::of_attempt(&attempt).unwrap();
    let hold = f
        .store
        .inbox_head_catalog_hold(&scope, HeadCatalogKind::PendingInbox)
        .unwrap()
        .unwrap();
    assert_eq!(
        hold.claimed_attempt_id.as_deref(),
        Some(attempt.attempt_id.as_str())
    );
    assert!(f
        .store
        .inbox_head_catalog_attempt_proof(&attempt.attempt_id)
        .unwrap()
        .is_none());
    adapter.reconcile_queued(START + 2_000).await.unwrap();
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
    assert_eq!(runner.sends.lock().unwrap()[0]["send_id"], attempt.send_id);
    runner
        .statuses
        .lock()
        .unwrap()
        .push_back(Ok(Some(json!({"state":"active", "run_id":"late-run",
        "delivered":{"as":"turn", "ref":"late-run"}}))));
    adapter.reconcile_queued(START + 32_000).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Landed);
    assert_eq!(
        f.item(&item).attempt_id.as_deref(),
        Some(attempt.attempt_id.as_str())
    );
    assert_eq!(
        f.store
            .inbox_head_catalog_hold(&scope, HeadCatalogKind::StoppedTurn)
            .unwrap()
            .unwrap()
            .policy
            .state,
        HeadCatalogState::Episode
    );
    assert_eq!(trust.reads.load(Ordering::Relaxed), 0);
}

/// A computer that stands still for a minute loses the message and its repeat as well.
#[tokio::test]
async fn a_lost_repeat_is_repeated_under_the_same_id_after_a_minute() {
    let f = Fixture::new(true);
    let runner = Arc::new(Runner::default());
    let (adapter, _, _, clock) = compose(&f, runner.clone());
    let item = f.notice("lost-twice");
    let attempt = f.freeze_unreturned(&[item.clone()]);
    let adapter = adapter.with_recovered_sends(f.open_sends());
    let pass = async |now: i64| {
        clock.store(now, Ordering::Relaxed);
        runner.statuses.lock().unwrap().push_back(no_record());
        adapter.reconcile_queued(now).await.unwrap();
        runner.sends.lock().unwrap().len()
    };
    let lost = ErrorBody::new("runner_head_outcome_unknown", "connection lost");
    runner.sends_answer.lock().unwrap().extend([
        Err(lost),
        Ok(json!({"state":"active", "run_id":"run-1",
            "delivered":{"as":"turn", "ref":"run-1"}})),
    ]);
    runner.statuses.lock().unwrap().push_back(no_record());
    adapter.recover_unreturned(START).await.unwrap();
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
    assert_eq!(pass(START + 30_000).await, 1, "too soon after the lost one");
    assert_eq!(pass(START + 62_000).await, 2);
    assert!(runner
        .sends
        .lock()
        .unwrap()
        .iter()
        .all(|request| request["send_id"] == attempt.send_id));
    assert_eq!(f.item(&item).state, ItemState::Landed);
}

#[tokio::test]
async fn queued_admission_is_durable_and_an_older_answer_never_settles_it() {
    let f = Fixture::new(true);
    let runner = Arc::new(Runner::default());
    let (adapter, policy, _, clock) = compose(&f, runner.clone());
    let item = f.notice("queued");
    let attempt = f.freeze(&[item.clone()]);
    let queued = sample()["runs"][0]["send_status"].clone();
    runner.statuses.lock().unwrap().extend([
        Ok(Some(
            json!({"state":"pending", "submission_id":"other-submission"}),
        )),
        Ok(Some(queued)),
        no_record(),
    ]);
    adapter.follow_queued(&attempt, START, false).await.unwrap();
    let restart = RunnerHeadAdapter::new(f.store.clone(), runner.clone())
        .with_head_catalog(Some(policy))
        .with_receipt_clock(clock);
    restart.reconcile_queued(START + 100).await.unwrap();
    restart.reconcile_queued(START + 30_100).await.unwrap();
    assert!(runner.sends.lock().unwrap().is_empty());
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    assert!(f
        .store
        .inbox_head_catalog_attempt_proof(&attempt.attempt_id)
        .unwrap()
        .is_none());
    assert_eq!(
        f.store
            .inbox_runner_head_submission(&attempt.attempt_id)
            .unwrap()
            .as_deref(),
        Some("other-submission")
    );
}

#[tokio::test]
async fn expired_probe_uses_queued_proof_but_no_record_never_returns_items() {
    for (catalog_enabled, status_is_proof) in [(true, true), (true, false), (false, false)] {
        let f = Fixture::new(true);
        let runner = Arc::new(Runner::default());
        let (adapter, _, _, _) = compose(&f, runner.clone());
        let adapter = if catalog_enabled {
            adapter
        } else {
            RunnerHeadAdapter::new(f.store.clone(), runner.clone())
        };
        let item = f.notice("expired-unconfirmed");
        let attempt = f.freeze(&[item.clone()]);
        f.store
            .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Unknown, START)
            .unwrap();
        runner
            .statuses
            .lock()
            .unwrap()
            .push_back(if status_is_proof {
                Ok(Some(sample()["runs"][0]["send_status"].clone()))
            } else {
                no_record()
            });
        adapter
            .reconcile_queued(START + UNCONFIRMED_BOUND_MS)
            .await
            .unwrap();
        assert_eq!(
            f.item(&item).state,
            if catalog_enabled && !status_is_proof {
                ItemState::Retired
            } else {
                ItemState::Pending
            }
        );
        assert_eq!(
            f.store
                .inbox_head_catalog_attempt_proof(&attempt.attempt_id)
                .unwrap()
                .is_some(),
            status_is_proof
        );
        assert!(runner.sends.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn unusable_final_status_ends_the_attempt_and_does_not_poll_again() {
    use crate::inbox::runner_head::{head_catalog_record, head_catalog_snapshot};
    use crate::llm_runner_consumer::catalog_policy::CatalogSend;

    for bound in [false, true] {
        for case in [
            "no capability",
            "scope error",
            "no record",
            "malformed",
            "older send",
            "other submission",
            "other run",
            "admission compare-and-set lost",
            "missing turn ref",
            "cannot advance",
        ] {
            let f = Fixture::new(true);
            let runner = Arc::new(Runner::default());
            let (adapter, policy, trust, clock) = compose(&f, runner.clone());
            let scheduler = scheduler(&f, adapter.clone(), Some(policy));
            let item = f.notice("input-with-no-confirmation");
            let original = f.freeze_unreturned(&[item.clone()]);
            let scope = HeadCatalogScope::of_attempt(&original).unwrap();
            let now = START + 31_000;
            let attempt = if bound {
                runner
                    .sends_answer
                    .lock()
                    .unwrap()
                    .push_back(Err(refusal()));
                adapter.deliver(original.clone()).await;
                clock.store(now, Ordering::Relaxed);
                *trust.answer.lock().unwrap() = CatalogTrust::Verified {
                    id: "released".into(),
                };
                assert!(adapter.reconcile_catalog_input(now, None).await.unwrap().1);
                let attempt = scheduler
                    .claim_target(&original.target, false, now)
                    .unwrap()
                    .unwrap()
                    .claimed
                    .attempt;
                let wire_request =
                    json!({"send_id":attempt.send_id,"prompt":"input-with-no-confirmation"});
                assert_eq!(
                    f.store
                        .inbox_commit_bytes(&BytesCommit {
                            attempt_id: attempt.attempt_id.clone(),
                            members: vec![RenderedMember {
                                item_id: item.clone(),
                                kept: true,
                                render_failed: false,
                                counted_only: false,
                            }],
                            bytes: b"input-with-no-confirmation".to_vec(),
                            bytes_hash: "hash".into(),
                            wire_request,
                            named_unconfirmed: vec![],
                            ride_only_ids: vec![],
                            now_ms: now,
                        })
                        .unwrap(),
                    BytesReply::Ready
                );
                assert!(f
                    .store
                    .inbox_mark_sending(&attempt.attempt_id, now)
                    .unwrap());
                attempt
            } else {
                original
            };
            let id = &attempt.attempt_id;
            let send = &attempt.send_id;
            f.store.inbox_mark_send_returned(id, now).unwrap();
            f.store
                .inbox_receipt(id, &ReceiptOutcome::Unknown, now)
                .unwrap();
            let sends_before_check = runner.sends.lock().unwrap().len();
            let known_run = "confirmed-run";
            let known_submission = "confirmed-submission";
            assert!(f
                .store
                .inbox_runner_head_record_admission(
                    id,
                    send,
                    Some(known_submission),
                    Some(known_run)
                )
                .unwrap());
            let valid = json!({"state":"active", "run_id":known_run, "delivered":{"as":"turn", "ref":known_run}});
            let answer = match case {
                "no capability" => Ok(None),
                "scope error" => Err(ErrorBody::new("runner_head_residence_changed", "")),
                "no record" => no_record(),
                "malformed" => Ok(Some(json!({"state":"active","delivered":{"as":"step"}}))),
                "older send" => Ok(Some(
                    json!({"state":"active","send_id":"prior-send", "run_id":known_run,
                    "delivered":{"as":"turn", "ref":known_run}}),
                )),
                "other submission" => Ok(Some(
                    json!({"state":"active","submission_id":"other-submission", "run_id":known_run,
                    "delivered":{"as":"turn", "ref":known_run}}),
                )),
                "other run" => Ok(Some(json!({"state":"active","run_id":"other-run",
                    "delivered":{"as":"turn", "ref":"other-run"}}))),
                "admission compare-and-set lost" => {
                    f.conn.execute_batch("CREATE TRIGGER reject_late_admission BEFORE UPDATE OF runner_submission_id ON inbox_attempt
                        BEGIN SELECT RAISE(IGNORE); END;").unwrap();
                    Ok(Some(valid))
                }
                "missing turn ref" => Ok(Some(
                    json!({"state":"active","run_id":known_run,"delivered":{"as":"turn"}}),
                )),
                "cannot advance" if bound => {
                    let row = f
                        .store
                        .inbox_head_catalog_bound_hold(id, send)
                        .unwrap()
                        .unwrap();
                    let mut hold = head_catalog_snapshot(&row).unwrap();
                    assert!(hold.bind_release_send(CatalogSend {
                        session_id: scope.native_session.clone(),
                        send_id: send.clone(),
                        submission_id: None,
                        run_id: None
                    }));
                    let record = head_catalog_record(&hold);
                    f.conn.execute("UPDATE head_catalog_hold SET revision=?2,policy_snapshot_json=?3 WHERE hold_id=?1",
                        rusqlite::params![record.hold_id, record.revision, record.snapshot]).unwrap();
                    Ok(Some(valid))
                }
                "cannot advance" => continue,
                _ => unreachable!(),
            };
            runner.statuses.lock().unwrap().push_back(answer);
            let final_at = now + UNCONFIRMED_BOUND_MS;
            adapter.reconcile_queued(final_at).await.unwrap();
            assert_eq!(
                f.item(&item).state,
                ItemState::Retired,
                "bound={bound}, {case}"
            );
            assert_eq!(
                f.item(&item).retired_reason.as_deref(),
                Some("undeliverable"),
                "bound={bound}, {case}"
            );
            assert!(
                f.store
                    .inbox_head_catalog_hold(&scope, HeadCatalogKind::PendingInbox)
                    .unwrap()
                    .is_none(),
                "bound={bound}, {case}"
            );
            adapter.reconcile_queued(final_at + 30_000).await.unwrap();
            assert_eq!(
                runner.statuses_read.lock().unwrap().as_slice(),
                [send.as_str()],
                "bound={bound}, {case}"
            );
            assert_eq!(
                runner.sends.lock().unwrap().len(),
                sends_before_check,
                "bound={bound}, {case}"
            );
            let ordinary = f.notice_at("ordinary-next", final_at);
            let claim = scheduler
                .claim_target(&attempt.target, false, final_at + 10_000)
                .unwrap()
                .unwrap_or_else(|reason| panic!("bound={bound}, {case}: {reason:?}"));
            assert_eq!(claim.claimed.items[0].item_id, ordinary);
        }
    }
}

#[tokio::test]
async fn sleep_release_and_immediate_wake_share_the_optional_catalog_gate() {
    for sleep_release in [false, true] {
        use crate::inbox::release::{ReleaseDriver, WakePolicyQuietHours};
        let f = Fixture::new(true);
        let runner = Arc::new(Runner::default());
        let (adapter, policy, trust, clock) = compose(&f, runner.clone());
        let item = f.notice("hold-cohort");
        let attempt = f.freeze_unreturned(&[item.clone()]);
        if sleep_release {
            let sleep = DndLayerKey::UserAgent("head".into());
            f.store
                .inbox_dnd_set(&sleep, START + 10_000, START - 1)
                .unwrap()
                .unwrap();
            runner
                .statuses
                .lock()
                .unwrap()
                .push_back(Ok(Some(sample()["runs"][0]["send_status"].clone())));
            f.store
                .inbox_mark_send_returned(&attempt.attempt_id, START)
                .unwrap();
            adapter.follow_queued(&attempt, START, false).await.unwrap();
            f.store.inbox_dnd_clear(&sleep, START + 10_000).unwrap();
        } else {
            runner
                .sends_answer
                .lock()
                .unwrap()
                .push_back(Err(refusal()));
            adapter.deliver(attempt.clone()).await;
        }
        let release = |enabled| {
            ReleaseDriver::new(
                f.store.clone(),
                Arc::new(Observer { idle: false }),
                Arc::new(crate::inbox::family_a::CoreTemplates::new(f.store.clone())),
                Arc::new(WakePolicyQuietHours::new(f.store.clone())),
            )
            .with_adapter(RUNNER_HEAD_ADAPTER, Arc::new(adapter.clone()))
            .with_head_catalog(if enabled { Some(policy.clone()) } else { None })
        };
        let wake = |enabled, now| {
            crate::inbox::runner_wake::drive_targets(
                &scheduler(
                    &f,
                    adapter.clone(),
                    if enabled { Some(policy.clone()) } else { None },
                ),
                std::slice::from_ref(&attempt.target),
                now,
            )
        };
        let now = START + 30_000;
        assert_eq!(wake(true, now - 1).sent, 0);
        assert_eq!(release(true).run_pass(now - 1).unwrap().next_due_ms, None);
        *trust.answer.lock().unwrap() = CatalogTrust::Verified {
            id: "released".into(),
        };
        clock.store(now, Ordering::Relaxed);
        assert!(adapter.reconcile_catalog_input(now, None).await.unwrap().1);
        assert_eq!(wake(false, now).sent, 0);
        assert_eq!(release(false).run_pass(now).unwrap().sent, 0);
        runner.sends_answer.lock().unwrap().push_back(Ok(json!({"state":"active", "run_id":"other-turn", "delivered":{"as":"step","ref":"step"}})));
        assert_eq!(
            if sleep_release {
                release(true).run_pass(now).unwrap().sent
            } else {
                wake(true, now).sent
            },
            1
        );
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while f.item(&item).state != ItemState::Landed {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}

fn landed_reply() -> Result<Value, ErrorBody> {
    Ok(json!({"state":"active", "run_id":"repeat-run",
        "delivered":{"as":"turn", "ref":"repeat-run"}}))
}

/// The runner has no record of the send and can't take its repeat right now.
#[tokio::test]
async fn a_lost_send_is_repeated_again_after_a_temporary_refusal_of_its_repeat() {
    let f = Fixture::new(true);
    let runner = Arc::new(Runner::default());
    let (adapter, _, _, clock) = compose(&f, runner.clone());
    let item = f.notice("lost-send");
    f.freeze_unreturned(&[item.clone()]);
    let adapter = adapter.with_recovered_sends(f.open_sends());
    runner
        .statuses
        .lock()
        .unwrap()
        .extend((0..6).map(|_| no_record()));
    runner
        .sends_answer
        .lock()
        .unwrap()
        .extend([Err(ErrorBody::new("module_warming", "")), landed_reply()]);
    adapter.recover_unreturned(START).await.unwrap();
    assert_eq!(runner.sends.lock().unwrap().len(), 1, "the first repeat");
    let retry = START + 32_000;
    for now in [retry, retry + UNCONFIRMED_BOUND_MS + 30_000] {
        clock.store(now, Ordering::Relaxed);
        adapter.reconcile_queued(now).await.unwrap();
    }
    let sends = runner.sends.lock().unwrap().len();
    let item = f.item(&item);
    assert_eq!(
        (sends, item.state, item.retired_reason.as_deref()),
        (2, ItemState::Landed, None),
        "a repeat refused for now must be tried again"
    );
}

/// The runner has no record of the send, and Sleep keeps core from repeating
/// it until the head wakes.
#[tokio::test]
async fn a_lost_send_held_by_sleep_is_repeated_when_the_head_wakes() {
    let f = Fixture::new(true);
    let runner = Arc::new(Runner::default());
    let (adapter, _, _, clock) = compose(&f, runner.clone());
    let item = f.notice("lost-before-sleep");
    f.freeze_unreturned(&[item.clone()]);
    let adapter = adapter.with_recovered_sends(f.open_sends());
    let sleep = DndLayerKey::UserAgent("head".into());
    let wake = START + 2 * UNCONFIRMED_BOUND_MS;
    f.store
        .inbox_dnd_set(&sleep, wake, START - 1)
        .unwrap()
        .unwrap();
    runner
        .statuses
        .lock()
        .unwrap()
        .extend((0..6).map(|_| no_record()));
    runner
        .sends_answer
        .lock()
        .unwrap()
        .push_back(landed_reply());
    adapter.recover_unreturned(START).await.unwrap();
    clock.store(START + 60_000, Ordering::Relaxed);
    adapter.reconcile_queued(START + 60_000).await.unwrap();
    assert!(
        runner.sends.lock().unwrap().is_empty(),
        "Sleep holds the repeat"
    );
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    f.store.inbox_dnd_clear(&sleep, wake).unwrap();
    clock.store(wake, Ordering::Relaxed);
    adapter.reconcile_queued(wake).await.unwrap();
    let sends = runner.sends.lock().unwrap().len();
    let item = f.item(&item);
    assert_eq!(
        (sends, item.state, item.retired_reason.as_deref()),
        (1, ItemState::Landed, None),
        "the head must get the message it slept through"
    );
}

/// The same lost send, but the head still has the record of a turn that an
/// earlier withdrawal had held.
#[tokio::test]
async fn a_lost_send_held_by_sleep_beside_an_earlier_episode_is_repeated_on_wake() {
    let f = Fixture::new(true);
    let runner = Arc::new(Runner::default());
    let (adapter, _, _, clock) = compose(&f, runner.clone());
    let earlier = f.freeze_unreturned(&[f.notice("earlier")]);
    let adapter = adapter.with_recovered_sends(f.open_sends());
    runner.statuses.lock().unwrap().extend([
        no_record(),
        Ok(Some(json!({"state":"active", "run_id":"earlier-run",
            "delivered":{"as":"turn", "ref":"earlier-run"}}))),
    ]);
    runner
        .sends_answer
        .lock()
        .unwrap()
        .push_back(Err(refusal()));
    adapter.recover_unreturned(START).await.unwrap();
    adapter.reconcile_queued(START + 2_000).await.unwrap();
    let scope = HeadCatalogScope::of_attempt(&earlier).unwrap();
    assert_eq!(
        f.store
            .inbox_head_catalog_hold(&scope, HeadCatalogKind::StoppedTurn)
            .unwrap()
            .unwrap()
            .policy
            .state,
        HeadCatalogState::Episode
    );
    assert_eq!(runner.sends.lock().unwrap().len(), 1, "the earlier repeat");

    let item = f.notice("lost-before-sleep");
    f.freeze_unreturned(&[item.clone()]);
    let adapter = adapter.with_recovered_sends(f.open_sends());
    let sleep = DndLayerKey::UserAgent("head".into());
    let wake = START + 2 * UNCONFIRMED_BOUND_MS;
    f.store
        .inbox_dnd_set(&sleep, wake, START + 2_500)
        .unwrap()
        .unwrap();
    runner
        .statuses
        .lock()
        .unwrap()
        .extend((0..6).map(|_| no_record()));
    runner
        .sends_answer
        .lock()
        .unwrap()
        .push_back(landed_reply());
    clock.store(START + 3_000, Ordering::Relaxed);
    adapter.recover_unreturned(START + 3_000).await.unwrap();
    clock.store(START + 60_000, Ordering::Relaxed);
    adapter.reconcile_queued(START + 60_000).await.unwrap();
    assert_eq!(
        (runner.sends.lock().unwrap().len(), f.item(&item).state),
        (1, ItemState::InFlight),
        "Sleep holds the repeat"
    );
    f.store.inbox_dnd_clear(&sleep, wake).unwrap();
    clock.store(wake, Ordering::Relaxed);
    adapter.reconcile_queued(wake).await.unwrap();
    let sends = runner.sends.lock().unwrap().len();
    let item = f.item(&item);
    assert_eq!(
        (sends, item.state, item.retired_reason.as_deref()),
        (2, ItemState::Landed, None),
        "the head must get the message it slept through"
    );
}

/// An account limit can last for hours. The repeat waits as long as the refusal
/// says, and that time is not taken for a send that vanished.
#[tokio::test]
async fn an_account_limit_on_a_repeat_does_not_use_up_its_hour() {
    let f = Fixture::new(true);
    let runner = Arc::new(Runner::default());
    let (adapter, _, _, clock) = compose(&f, runner.clone());
    let item = f.notice("lost-during-a-limit");
    f.freeze_unreturned(&[item.clone()]);
    let adapter = adapter.with_recovered_sends(f.open_sends());
    let limited = |until: i64| {
        ErrorBody::new("account_limit_exhausted", "").with_detail(json!({"resets_at_ms": until}))
    };
    let free_at = START + 2 * UNCONFIRMED_BOUND_MS;
    runner.statuses.lock().unwrap().push_back(no_record());
    runner
        .sends_answer
        .lock()
        .unwrap()
        .push_back(Err(limited(free_at)));
    adapter.recover_unreturned(START).await.unwrap();
    let mut now = START + 30_000;
    let mut repeats = 0;
    while now < free_at {
        clock.store(now, Ordering::Relaxed);
        runner.statuses.lock().unwrap().push_back(no_record());
        runner
            .sends_answer
            .lock()
            .unwrap()
            .push_back(Err(limited(free_at)));
        adapter.reconcile_queued(now).await.unwrap();
        repeats = runner.sends.lock().unwrap().len();
        runner.sends_answer.lock().unwrap().clear();
        assert_eq!(f.item(&item).state, ItemState::InFlight, "at {now}");
        now += 30_000;
    }
    assert!(
        (2..=10).contains(&repeats),
        "a limit of two hours was asked about {repeats} times"
    );
    clock.store(free_at + 15 * 60_000, Ordering::Relaxed);
    runner.statuses.lock().unwrap().push_back(no_record());
    runner
        .sends_answer
        .lock()
        .unwrap()
        .push_back(landed_reply());
    adapter
        .reconcile_queued(free_at + 15 * 60_000)
        .await
        .unwrap();
    assert_eq!(f.item(&item).state, ItemState::Landed);
}

/// The session that never got the send is gone, so nothing can land there late.
#[tokio::test]
async fn a_lost_send_goes_back_to_the_inbox_when_the_head_lives_in_another_session() {
    let f = Fixture::new(true);
    let runner = Arc::new(Runner::default());
    let (adapter, _, _, _) = compose(&f, runner.clone());
    let item = f.notice("lost-before-a-new-session");
    let attempt = f.freeze(&[item.clone()]);
    f.conn
        .execute(
            "UPDATE agent SET residence_epoch=residence_epoch+1 WHERE agent_id='head'",
            [],
        )
        .unwrap();
    runner.statuses.lock().unwrap().push_back(no_record());
    adapter
        .catalog_no_record_for_tests(&attempt, START)
        .await
        .unwrap();
    assert!(runner.sends.lock().unwrap().is_empty());
    assert_eq!(f.item(&item).state, ItemState::Pending);
}

#[tokio::test]
async fn folder_approval_refusal_on_a_repeat_returns_the_item_to_the_inbox() {
    let f = Fixture::new(true);
    let runner = Arc::new(Runner::default());
    let (adapter, _, _, _) = compose(&f, runner.clone());
    let item = f.notice("lost-before-folder-disapproval");
    let attempt = f.freeze_unreturned(&[item.clone()]);
    let adapter = adapter.with_recovered_sends(f.open_sends());
    runner.statuses.lock().unwrap().push_back(no_record());
    runner.sends_answer.lock().unwrap().push_back(Err(ErrorBody::new(
        prefrontal_core_store::inbox::FOLDER_NOT_APPROVED,
        "The folder /fixture isn't approved for Head's project any more, or another folder lies in its place.",
    )));
    adapter.recover_unreturned(START).await.unwrap();
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
    assert_eq!(f.item(&item).state, ItemState::Pending);
    let notice = f
        .store
        .get_user_notice_by_key("system", "system", "head-delivery-refusals:head")
        .unwrap()
        .expect("a repeat refusal reports the folder hold immediately");
    assert!(notice
        .title
        .ends_with(" waits until you approve its folder."));
    assert!(notice.resolved_at.is_none());
    assert!(f
        .store
        .inbox_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap()
        .send_returned_at_ms
        .is_some());
}

/// Without a trust file nothing would ever release a hold, so a refused message
/// gets the ordinary delay and notice.
#[tokio::test]
async fn without_a_trust_file_a_refused_message_takes_no_hold() {
    for held_before in [false, true] {
        for queued in [false, true] {
            let case = format!("held_before={held_before}, queued={queued}");
            let f = Fixture::new(true);
            let runner = Arc::new(Runner::default());
            let (adapter, policy, trust, clock) = compose(&f, runner.clone());
            let item = f.notice("refused-input");
            let mut attempt = f.freeze_unreturned(&[item.clone()]);
            let scope = HeadCatalogScope::of_attempt(&attempt).unwrap();
            let hold = || {
                f.store
                    .inbox_head_catalog_hold(&scope, HeadCatalogKind::PendingInbox)
                    .unwrap()
            };
            let mut now = START;
            if held_before {
                runner
                    .sends_answer
                    .lock()
                    .unwrap()
                    .push_back(Err(refusal()));
                adapter.deliver(attempt.clone()).await;
                assert_eq!(hold().unwrap().policy.state, HeadCatalogState::Waiting);
            }
            *trust.answer.lock().unwrap() = CatalogTrust::Absent;
            if held_before {
                now += 30_000;
                clock.store(now, Ordering::Relaxed);
                assert!(adapter.reconcile_catalog_input(now, None).await.unwrap().1);
                let claimed = scheduler(&f, adapter.clone(), Some(policy.clone()))
                    .claim_target(&attempt.target, false, now)
                    .unwrap()
                    .unwrap()
                    .claimed;
                attempt = claimed.attempt;
                f.store
                    .inbox_commit_bytes(&BytesCommit {
                        attempt_id: attempt.attempt_id.clone(),
                        members: vec![RenderedMember {
                            item_id: item.clone(),
                            kept: true,
                            render_failed: false,
                            counted_only: false,
                        }],
                        bytes: b"refused-input".to_vec(),
                        bytes_hash: "hash".into(),
                        wire_request: json!({"send_id":attempt.send_id,"prompt":"refused-input"}),
                        named_unconfirmed: vec![],
                        ride_only_ids: vec![],
                        now_ms: now,
                    })
                    .unwrap();
                assert!(f
                    .store
                    .inbox_mark_sending(&attempt.attempt_id, now)
                    .unwrap());
                attempt = f.store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap();
            }
            if queued {
                f.store
                    .inbox_mark_send_returned(&attempt.attempt_id, now)
                    .unwrap();
                let mut answer = sample()["runs"][0]["send_status"].clone();
                answer.as_object_mut().unwrap().remove("send_id");
                runner.statuses.lock().unwrap().push_back(Ok(Some(answer)));
                adapter.follow_queued(&attempt, now, false).await.unwrap();
            } else {
                runner
                    .sends_answer
                    .lock()
                    .unwrap()
                    .push_back(Err(refusal()));
                adapter.deliver(attempt.clone()).await;
            }
            assert!(hold().is_none(), "{case}");
            assert_eq!(f.item(&item).state, ItemState::Pending, "{case}");
            let ordinary = scheduler(&f, adapter, Some(policy));
            let target = &attempt.target;
            assert!(
                !ordinary.has_claimable_target(target, now + 1_000).unwrap(),
                "{case}: the ordinary delay applies"
            );
            assert!(
                ordinary
                    .has_claimable_target(target, now + 60 * 60_000)
                    .unwrap(),
                "{case}: the message goes out again"
            );
        }
    }
}
