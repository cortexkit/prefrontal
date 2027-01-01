use super::*;
use crate::inbox::runner_head::{head_catalog_record, head_catalog_snapshot};
use crate::llm_runner_consumer::catalog_policy::{
    CatalogContinuationTexts, CatalogHold, CatalogPolicy, CatalogSend, CatalogSurface,
    CatalogTrust, CatalogTrustReader,
};
use crate::runner_head_runtime::catalog_turn::Start;
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core_store::inbox::head_catalog::{
    HeadCatalogChange, HeadCatalogHold, HeadCatalogKind, HeadCatalogRefusal,
    HeadCatalogRefusalProof, HeadCatalogScope, HeadCatalogState,
};
use prefrontal_core_store::inbox::{
    ActivityObservation, BytesCommit, ClaimReply, ClaimTrigger, DndLayerKey, InboxAttempt,
    InboxClaim, InboxContext, InboxTarget, ReceiptOutcome, RenderedMember,
};
use std::sync::atomic::{AtomicI64, Ordering};

struct Verified;

impl CatalogTrustReader for Verified {
    fn read(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CatalogTrust> + Send + '_>> {
        Box::pin(async {
            CatalogTrust::Verified {
                id: "current".into(),
            }
        })
    }
}

fn policy_runtime(
    store: Arc<AlfonsoCoreStore>,
    root: &Path,
) -> (Arc<ManagerRuntime>, Arc<AtomicI64>) {
    policy_runtime_with_reader(store, root, Arc::new(Verified))
}

fn policy_runtime_with_reader(
    store: Arc<AlfonsoCoreStore>,
    root: &Path,
    reader: Arc<dyn CatalogTrustReader>,
) -> (Arc<ManagerRuntime>, Arc<AtomicI64>) {
    let clock = Arc::new(AtomicI64::default());
    let read = Arc::clone(&clock);
    let policy = Arc::new(CatalogPolicy::with_clock(
        reader,
        CatalogContinuationTexts::standard(),
        move || read.load(Ordering::Relaxed),
    ));
    let rt = ManagerRuntime::new_for_tests(
        store,
        root.join("absent-connection.json"),
        root.join("core.sqlite"),
        root.to_owned(),
    );
    (Arc::new(rt.with_catalog_policy(policy)), clock)
}

fn attempt(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    run: &str,
    now: i64,
) -> InboxAttempt {
    let target = InboxTarget::Head(binding.agent_id.clone());
    let item = post_input(store, &target, run, now);
    claim_item(store, target, item, run, now)
}

pub(super) fn post_input(
    store: &AlfonsoCoreStore,
    target: &InboxTarget,
    key: &str,
    now: i64,
) -> String {
    store
        .inbox_insert(
            &InboxContext::core("fixture_notice", Attention::Wake),
            target,
            &Notice::new(
                key,
                Content::text("original fixture input"),
                Attention::Wake,
            ),
            &[],
            now,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

fn claim_item(
    store: &AlfonsoCoreStore,
    target: InboxTarget,
    item: String,
    run: &str,
    now: i64,
) -> InboxAttempt {
    let attempt = sending_item(store, target, item, now);
    assert!(store
        .inbox_record_runner_run(&attempt.attempt_id, run)
        .unwrap());
    attempt
}

pub(super) fn sending_item(
    store: &AlfonsoCoreStore,
    target: InboxTarget,
    item: String,
    now: i64,
) -> InboxAttempt {
    let ClaimReply::Claimed(claim) = store
        .inbox_claim_with_head_catalog(
            &InboxClaim {
                expected_residence_epoch: store
                    .inbox_target_residence(&target)
                    .unwrap()
                    .unwrap()
                    .epoch,
                target,
                candidate_ids: vec![item.clone()],
                trigger: ClaimTrigger::UserInput,
                observation: ActivityObservation {
                    boot_id: "catalog-test".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: now,
            },
            None,
        )
        .unwrap()
    else {
        panic!("expected a runner inbox claim")
    };
    let attempt = claim.attempt;
    store
        .inbox_commit_bytes(&BytesCommit {
            attempt_id: attempt.attempt_id.clone(),
            members: vec![RenderedMember {
                item_id: item,
                kept: true,
                render_failed: false,
                counted_only: false,
            }],
            bytes_hash: "fixture-digest".into(),
            bytes: b"fixture-body".to_vec(),
            wire_request: json!({"send_id":attempt.send_id}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: now,
        })
        .unwrap();
    assert!(store.inbox_mark_sending(&attempt.attempt_id, now).unwrap());
    attempt
}

fn sample(index: usize, member: &str) -> Value {
    // The pinned runner fragments omit the reply envelope. The port provides
    // that envelope; individual tests add only correlation or a synthetic control.
    let wire: Value = serde_json::from_str(include_str!(
        "../../../../prefrontal-runners/test-vectors/runner-catalog-withdrawn.json"
    ))
    .unwrap();
    wire["runs"][index][member].clone()
}

fn receipt(port: &ScriptedPort, attempt: &InboxAttempt, value: Value) {
    port.catalog_receipts
        .lock()
        .unwrap()
        .insert(attempt.send_id.clone(), value);
}

fn status(port: &ScriptedPort, run: &str, value: Value) {
    port.catalog_status
        .lock()
        .unwrap()
        .insert(run.into(), value);
}

fn turn_receipt(run: &str) -> Value {
    json!({"state":"finished", "run_id":run, "delivered":{"as":"turn","ref":run}})
}

async fn head(
    sub: &RunnerHeadSubscription,
    port: &ScriptedPort,
    run: &str,
    state: &str,
    code: Option<Value>,
) {
    let mut read = json!({"history_version":0,"incarnation":"runner-one","last_run_state":{"run_id":run,"state":state}});
    if let Some(code) = code {
        read["last_run_error"] = code;
    }
    *port.head_response.lock().unwrap() = Ok(read);
    sub.reconcile_activity().await.unwrap();
}

async fn finish(sub: &RunnerHeadSubscription, port: &ScriptedPort, run: &str, mut result: Value) {
    result["run_id"] = json!(run);
    *port.result_response.lock().unwrap() = Some(result);
    sub.consume(
        serde_json::from_value(json!({"kind":"control", "cursor":{"opaque_position":6},
        "event":{"type":"run_finished","run_id":run,"reason":"error"}}))
        .unwrap(),
    )
    .await
    .unwrap();
}

fn stop(store: &AlfonsoCoreStore, attempt: &InboxAttempt) -> Option<HeadCatalogHold> {
    store
        .inbox_head_catalog_hold(
            &HeadCatalogScope::of_attempt(attempt).unwrap(),
            HeadCatalogKind::StoppedTurn,
        )
        .unwrap()
}

fn queue_refusal(
    rt: &ManagerRuntime,
    attempt: &InboxAttempt,
    run: &str,
    now: i64,
) -> HeadCatalogHold {
    // The pinned refusal names the run and submission; bind the fixture's
    // actual inbox send ID through the status request, not the reply.
    let mut raw = sample(0, "send_status");
    raw["run_id"] = json!(run);
    let scope = HeadCatalogScope::of_attempt(attempt).unwrap();
    let sent = CatalogSend {
        session_id: scope.native_session.clone(),
        send_id: attempt.send_id.clone(),
        submission_id: None,
        run_id: Some(run.into()),
    };
    let reply = serde_json::from_value(raw.clone()).unwrap();
    let blocked = rt
        .catalog_policy
        .as_ref()
        .unwrap()
        .queued_refusal(&sent, &sent, &reply)
        .unwrap();
    let hold = CatalogHold::new(format!("input:{}", attempt.attempt_id), blocked, now);
    assert_eq!(
        rt.store
            .inbox_head_catalog_refused(
                &attempt.attempt_id,
                &HeadCatalogRefusal {
                    send_id: sent.send_id,
                    proof: HeadCatalogRefusalProof::Queued {
                        receipt: raw,
                        submission_id: Some("sub-31".into()),
                        run_id: Some(run.into())
                    },
                },
                None,
                &head_catalog_record(&hold),
                false,
                now
            )
            .unwrap(),
        HeadCatalogChange::Applied
    );
    rt.store
        .inbox_head_catalog_hold(&scope, HeadCatalogKind::PendingInbox)
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn an_unverified_stop_is_reread_after_restart_and_posts_one_continuation() {
    let (scratch, store, binding) = fixture();
    let (rt, clock) = policy_runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let attempt = attempt(&store, &binding, "run-33", 10);
    let sub = chat_subscription(&rt, &binding, &port);
    // The short head has the code but neither full status nor a receipt can be read.
    head(
        &sub,
        &port,
        "run-33",
        "error",
        Some(sample(2, "last_run_error")),
    )
    .await;
    let unverified = stop(&store, &attempt).unwrap();
    assert_eq!(unverified.policy.state, HeadCatalogState::Unverified);
    assert!(unverified.continuation_item_id.is_none());
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .turn_end
            .unwrap()
            .run_id,
        "run-33"
    );
    drop(sub);

    // The inbox can land before the stopped turn observer restarts. The landed
    // row is not the proof: only the new send-status answer authorizes it.
    store
        .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, 11)
        .unwrap();
    receipt(&port, &attempt, turn_receipt("run-33"));
    status(&port, "run-33", sample(2, "status"));
    let sub = chat_subscription(&rt, &binding, &port);
    sub.reconcile_activity().await.unwrap();
    let waiting = stop(&store, &attempt).unwrap();
    assert_eq!(waiting.policy.state, HeadCatalogState::Waiting);
    assert_eq!(
        waiting.triggering_attempt_id.as_deref(),
        Some(attempt.attempt_id.as_str())
    );
    let saved = head_catalog_snapshot(&waiting).unwrap();
    assert_eq!(saved.block().completed_steps(), Some(1));
    let due = saved.next_check_at_ms().unwrap();
    assert_eq!(
        due, waiting.updated_at_ms,
        "replacement permits one immediate check"
    );
    clock.store(due, Ordering::Relaxed);
    assert!(sub.check_catalog_stop_for_tests(due).await);
    let released = stop(&store, &attempt).unwrap();
    let item = store
        .inbox_get(released.continuation_item_id.as_deref().unwrap())
        .unwrap()
        .unwrap();
    let text = rt
        .catalog_policy
        .as_ref()
        .unwrap()
        .continuation_text(CatalogSurface::Head)
        .unwrap();
    assert!(serde_json::to_value(item)
        .unwrap()
        .to_string()
        .contains(text));
    assert!(!text.contains("original fixture input"));
    sub.reconcile_activity().await.unwrap();
    assert_eq!(stop(&store, &attempt).unwrap(), released);

    let successor = claim_item(
        &store,
        InboxTarget::Head(binding.agent_id.clone()),
        released.continuation_item_id.unwrap(),
        "successor",
        due + 1,
    );
    assert_ne!(successor.send_id, attempt.send_id);
    receipt(&port, &successor, turn_receipt("successor"));
    head(&sub, &port, "successor", "active", None).await;
    let episode = stop(&store, &attempt).unwrap();
    assert_eq!(episode.policy.state, HeadCatalogState::Episode);
    assert!(
        episode.continuation_item_id.is_none(),
        "delivery clears the inbox gate"
    );

    let later_input = self::attempt(&store, &binding, "run-31", due + 2);
    let pending = queue_refusal(&rt, &later_input, "run-31", due + 2);
    drop(sub);
    let sub = chat_subscription(&rt, &binding, &port);
    let mut no_progress = sample(2, "status");
    no_progress["usage"]["steps"] = json!(0);
    status(&port, "successor", no_progress);
    head(
        &sub,
        &port,
        "successor",
        "error",
        Some(sample(2, "last_run_error")),
    )
    .await;
    let waiting_again = stop(&store, &attempt).unwrap();
    assert_eq!(waiting_again.policy.state, HeadCatalogState::Waiting);
    assert_eq!(waiting_again.policy.hold_id, episode.policy.hold_id);
    let retry = head_catalog_snapshot(&waiting_again).unwrap();
    assert_eq!(retry.block().completed_steps(), Some(0));
    assert_eq!(
        retry.next_check_at_ms(),
        Some(waiting_again.updated_at_ms + 60_000)
    );
    assert_eq!(
        store
            .inbox_head_catalog_hold(&pending.scope, pending.kind)
            .unwrap(),
        Some(pending)
    );
}

#[tokio::test]
async fn only_the_turn_receipt_and_caller_wait_authorize_a_stop() {
    for (delivery, party, allowed) in [
        (Some("turn"), "caller", true),
        (Some("turn"), "runner", false),
        (Some("step"), "caller", false),
        (None, "caller", false),
    ] {
        let (scratch, store, binding) = fixture();
        let (rt, _) = policy_runtime(store.clone(), scratch.path());
        let (port, _) = port();
        let attempt = attempt(&store, &binding, "run-32", 10);
        store
            .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, 11)
            .unwrap();
        let mut reply = json!({"state":"finished","run_id":"run-32"});
        if let Some(delivery) = delivery {
            reply["delivered"] =
                json!({"as":delivery,"ref":if delivery == "turn" { "run-32" } else { "step-12" }});
        }
        receipt(&port, &attempt, reply);
        let mut full = sample(1, "status");
        full["awaits"]["party"] = json!(party);
        status(&port, "run-32", full);
        let sub = chat_subscription(&rt, &binding, &port);
        finish(&sub, &port, "run-32", sample(1, "result")).await;
        assert_eq!(
            stop(&store, &attempt).is_some(),
            allowed,
            "{delivery:?}, {party}"
        );
    }
}

#[tokio::test]
async fn independent_start_survives_a_later_unresolved_or_refused_start_and_restart() {
    for independent in [false, true] {
        let (scratch, store, binding) = fixture();
        let (rt, clock) = policy_runtime(store.clone(), scratch.path());
        let (port, _) = port();
        let a = attempt(&store, &binding, "run-32", 10);
        receipt(&port, &a, turn_receipt("run-32"));
        store
            .inbox_receipt(&a.attempt_id, &ReceiptOutcome::Landed, 11)
            .unwrap();
        let sub = chat_subscription(&rt, &binding, &port);
        head(&sub, &port, "run-32", "active", None).await;
        if independent {
            head(&sub, &port, "interactive-b", "active", None).await;
        }
        let c = attempt(&store, &binding, "run-31", 12);
        receipt(
            &port,
            &c,
            json!({"state":"pending","run_id":"run-31","submission_id":"sub-31"}),
        );
        head(&sub, &port, "run-31", "active", None).await;
        drop(sub);
        let reading = store.runner_head_observation(&binding.agent_id).unwrap();
        assert_eq!(
            reading.catalog_starts.unwrap().effective_run.as_deref(),
            Some(if independent {
                "interactive-b"
            } else {
                "run-32"
            })
        );
        let sub = chat_subscription(&rt, &binding, &port);
        status(&port, "run-32", sample(1, "status"));
        finish(&sub, &port, "run-32", sample(1, "result")).await;
        assert_eq!(stop(&store, &a).is_none(), independent);
        if !independent {
            let due = head_catalog_snapshot(&stop(&store, &a).unwrap())
                .unwrap()
                .next_check_at_ms()
                .unwrap();
            clock.store(due, Ordering::Relaxed);
            assert!(
                !sub.check_catalog_stop_for_tests(due).await,
                "a newer pending receipt cannot be bypassed"
            );
        }
        receipt(&port, &c, sample(0, "send_status"));
        let held = queue_refusal(&rt, &c, "run-31", 20);
        status(&port, "run-31", sample(0, "status"));
        head(
            &sub,
            &port,
            "run-31",
            "error",
            Some(sample(0, "last_run_error")),
        )
        .await;
        if independent {
            assert!(stop(&store, &a).is_none());
        } else {
            assert!(
                sub.check_catalog_stop_for_tests(clock.load(Ordering::Relaxed))
                    .await
            );
            assert_eq!(
                stop(&store, &a).unwrap().triggering_run_id.as_deref(),
                Some("run-32")
            );
        }
        assert_eq!(
            store
                .inbox_head_catalog_hold(&held.scope, held.kind)
                .unwrap(),
            Some(held)
        );
    }
}

#[tokio::test]
async fn a_codeless_head_must_read_the_run_before_counting_a_failure() {
    let (scratch, store, binding) = fixture();
    let (rt, _) = policy_runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let sub = chat_subscription(&rt, &binding, &port);
    let notice = || {
        store
            .get_user_notice_by_key(
                "system",
                "system",
                &format!("head-turn-failures:{}", binding.agent_id),
            )
            .unwrap()
    };
    let failure =
        json!({"class":"permanent","provider_code":"real_error","message":"error fixture"});
    head(&sub, &port, "failure-one", "error", Some(failure.clone())).await;
    head(&sub, &port, "failure-two", "error", Some(failure.clone())).await;
    head(&sub, &port, "run-32", "error", None).await;
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .turn_end
            .unwrap()
            .run_id,
        "failure-two"
    );
    assert!(notice().is_none());
    status(&port, "run-32", sample(1, "status"));
    sub.reconcile_activity().await.unwrap();
    assert!(notice().is_none());
    status(
        &port,
        "failure-three",
        json!({"state":"error","error":{"class":"permanent","message":"codeless fixture"}}),
    );
    head(&sub, &port, "failure-three", "error", None).await;
    assert!(notice()
        .unwrap()
        .title
        .ends_with("its last 3 turns ended with an error."));
}

#[test]
fn an_observation_from_before_catalog_recovery_still_loads() {
    let observation: prefrontal_core_store::runner_head::RunnerHeadObservation =
        serde_json::from_value(json!({"busy":true,"latest_started_run":"older"})).unwrap();
    assert_eq!(observation.latest_started_run.as_deref(), Some("older"));
    assert_eq!(observation.catalog_starts, None);
}

#[tokio::test]
async fn receipt_read_that_races_a_new_send_is_unreadable() {
    let (scratch, store, binding) = fixture();
    let (rt, _) = policy_runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let original = attempt(&store, &binding, "run-32", 10);
    receipt(&port, &original, turn_receipt("run-32"));
    store
        .inbox_receipt(&original.attempt_id, &ReceiptOutcome::Landed, 11)
        .unwrap();

    let (new_store, new_binding) = (store.clone(), binding.clone());
    *port.on_catalog_status.lock().unwrap() = Some(Box::new(move || {
        // A send recorded during the read is not part of its original snapshot.
        let target = InboxTarget::Head(new_binding.agent_id);
        let item = post_input(&new_store, &target, "second-input", 12);
        sending_item(&new_store, target, item, 12);
    }));
    let subscription = chat_subscription(&rt, &binding, &port);
    let start = subscription.catalog_start_for_tests("run-32").await;
    assert!(
        matches!(start, Start::Unreadable),
        "stale receipt list returned {start:?}"
    );
}

#[tokio::test]
async fn a_turn_receipt_for_another_run_is_not_its_start() {
    let (scratch, store, binding) = fixture();
    let (rt, _) = policy_runtime(store.clone(), scratch.path());
    let (port, _) = port();
    // Keep the send in flight without a recorded run so status matching alone
    // cannot tell which run this receipt started. The turn ref supplies that.
    let target = InboxTarget::Head(binding.agent_id.clone());
    let item = post_input(&store, &target, "second-input", 12);
    let other = sending_item(&store, target, item, 12);
    receipt(&port, &other, turn_receipt("another-run"));
    let subscription = chat_subscription(&rt, &binding, &port);
    let start = subscription.catalog_start_for_tests("run-32").await;
    assert!(
        matches!(start, Start::Independent),
        "another run's receipt returned {start:?}"
    );
    status(&port, "run-32", sample(1, "status"));
    head(
        &subscription,
        &port,
        "run-32",
        "error",
        Some(sample(1, "last_run_error")),
    )
    .await;
    assert!(stop(&store, &other).is_none());
}

async fn waiting_stop(
    sub: &RunnerHeadSubscription,
    port: &ScriptedPort,
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
) -> HeadCatalogHold {
    let original = attempt(store, binding, "run-32", 10);
    receipt(port, &original, turn_receipt("run-32"));
    store
        .inbox_receipt(&original.attempt_id, &ReceiptOutcome::Landed, 11)
        .unwrap();
    status(port, "run-32", sample(1, "status"));
    head(
        sub,
        port,
        "run-32",
        "error",
        Some(sample(1, "last_run_error")),
    )
    .await;
    let waiting = stop(store, &original).unwrap();
    assert_eq!(waiting.policy.state, HeadCatalogState::Waiting);
    waiting
}

struct OnTrustRead(Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl CatalogTrustReader for OnTrustRead {
    fn read(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CatalogTrust> + Send + '_>> {
        Box::pin(async {
            let action = self.0.lock().unwrap().take().expect("one due trust read");
            action();
            CatalogTrust::Verified {
                id: "current".into(),
            }
        })
    }
}

#[tokio::test]
async fn a_new_turn_during_the_trust_read_prevents_release() {
    let (scratch, store, binding) = fixture();
    let (port, _) = port();
    let port_for_read = port.clone();
    let reader = Arc::new(OnTrustRead(Mutex::new(Some(Box::new(move || {
        // Change the runner's actual head only. The subscription has not
        // observed this start yet, so the store would still accept a write with the old hold.
        *port_for_read.head_response.lock().unwrap() =
            Ok(json!({"history_version":0,"incarnation":"runner-one",
            "last_run_state":{"run_id":"new-interactive-turn","state":"active"}}));
    })))));
    let (rt, clock) = policy_runtime_with_reader(store.clone(), scratch.path(), reader.clone());
    let sub = chat_subscription(&rt, &binding, &port);
    let row = waiting_stop(&sub, &port, &store, &binding).await;
    let due = head_catalog_snapshot(&row)
        .unwrap()
        .next_check_at_ms()
        .unwrap();
    clock.store(due, Ordering::Relaxed);
    let candidates = rt.stopped_catalog_candidates(due).await.unwrap();
    assert_eq!(candidates.len(), 1);
    let (_, released) = rt
        .check_stopped_catalog_turns_using(candidates, None, due, Some(port.as_ref()))
        .await
        .unwrap();
    assert!(
        reader.0.lock().unwrap().is_none(),
        "the trust read installed the newer turn"
    );
    assert!(
        !released,
        "verified trust cannot release a now-obsolete stop"
    );
    assert!(store
        .inbox_head_catalog_hold(&row.scope, row.kind)
        .unwrap()
        .is_none());
    assert!(store
        .inbox_pending_signals(&InboxTarget::Head(binding.agent_id))
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn sleep_excludes_a_waiting_stop_until_the_head_wakes() {
    let (scratch, store, binding) = fixture();
    let (rt, _) = policy_runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let sub = chat_subscription(&rt, &binding, &port);
    let waiting = waiting_stop(&sub, &port, &store, &binding).await;
    let due = head_catalog_snapshot(&waiting)
        .unwrap()
        .next_check_at_ms()
        .unwrap();
    let layer = DndLayerKey::UserAgent(binding.agent_id);
    store
        .inbox_dnd_set(&layer, due + 60_000, due - 1)
        .unwrap()
        .unwrap();
    assert!(
        rt.stopped_catalog_candidates(due).await.unwrap().is_empty(),
        "a sleeping head must not enter the trust batch"
    );
    assert_eq!(
        store
            .inbox_head_catalog_hold(&waiting.scope, waiting.kind)
            .unwrap()
            .as_ref(),
        Some(&waiting)
    );
    store.inbox_dnd_clear(&layer, due + 1).unwrap();
    let candidates = rt.stopped_catalog_candidates(due + 1).await.unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].0, waiting);
}

fn accepted_plan(revision: Option<&str>) -> Value {
    let mut params = json!({"options":{}});
    if let Some(revision) = revision {
        params["options_revision"] = json!(revision);
    }
    json!({"system_text_items":[{"provider":prefrontal_core::MODULE_ID,"params":params}]})
}

#[derive(Default)]
struct CatalogDispatchPort {
    sends: Mutex<Vec<Value>>,
    recompositions: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl RunnerHeadPort for CatalogDispatchPort {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        match method {
            "session.head" => Ok(
                json!({"history_version":0,"incarnation":"runner-one","last_run_state":{"run_id":"run-32","state":"error"}}),
            ),
            "session.send" => {
                self.sends.lock().unwrap().push(params);
                Ok(json!({"state":"active","run_id":"continued"}))
            }
            _ => panic!("unexpected runner call {method}"),
        }
    }

    async fn recompose_plan(
        &self,
        _: &RunnerHeadBinding,
        _: &Value,
        _: bool,
    ) -> Result<Option<crate::fetch_plan::plan::FetchPlan>, ErrorBody> {
        self.recompositions.fetch_add(1, Ordering::SeqCst);
        Ok(None)
    }
}

#[test]
fn ordinary_inbox_send_does_not_reload_the_attempt_body() {
    use crate::inbox::runner_head::{RunnerHeadAdapter, RunnerHeadSender};
    use prefrontal_core_store::inbox::read_metrics::measure_inbox_reads;
    use tokio::sync::Notify;

    struct Sender {
        wire: Notify,
        sent: Mutex<Option<Value>>,
        runtime: Arc<ManagerRuntime>,
    }

    #[async_trait]
    impl RunnerHeadPort for Sender {
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, "session.send");
            *self.sent.lock().unwrap() = Some(params);
            self.wire.notify_one();
            std::future::pending().await
        }
    }

    #[async_trait]
    impl RunnerHeadSender for Sender {
        async fn send(&self, head: &str, request: Value) -> Result<Value, ErrorBody> {
            let result = self
                .runtime
                .runner_head_catalog_send_using(head, request, self, &json!({}))
                .await;
            assert!(result.is_ok(), "head send was refused: {result:?}");
            result
        }
    }

    let (scratch, store, binding) = fixture_on_runner_with_plan(
        "opencode",
        "thalamus-harness",
        accepted_plan(None),
        "plan-current".into(),
    );
    let (runtime, _) = policy_runtime(store.clone(), scratch.path());
    let target = InboxTarget::Head(binding.agent_id);
    let now = crate::clock::now_ms();
    let item = post_input(&store, &target, "ordinary-send", now);
    let mut attempt = sending_item(&store, target, item, now);
    let send_id = attempt.send_id.clone();
    let request =
        json!({"send_id":send_id,"prompt":"Fixture input",(crate::message_marks::USER_TURN):true});
    assert!(store
        .inbox_save_runner_request(&attempt.attempt_id, &send_id, &request)
        .unwrap());
    attempt.wire_request = Some(request);
    let sender = Arc::new(Sender {
        runtime: runtime.clone(),
        wire: Notify::new(),
        sent: Mutex::new(None),
    });
    let adapter = RunnerHeadAdapter::new(store, sender.clone())
        .with_head_catalog(runtime.catalog_policy.clone());
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // Stop at the RPC boundary so receipt handling is not counted as dispatch.
    let (_, reads) = measure_inbox_reads(|| {
        executor.block_on(async {
            tokio::select! {
                () = adapter.deliver(attempt) => panic!("adapter did not reach session.send"),
                () = sender.wire.notified() => (),
            }
        })
    });
    let sent = sender.sent.lock().unwrap();
    let sent = sent.as_ref().unwrap();
    assert_eq!(sent["send_id"], send_id);
    assert_eq!(sent["prompt"], "Fixture input");
    let loads = |operation| {
        reads
            .get(&("inbox".into(), operation))
            .map_or(0, |row| row.calls)
    };
    assert_eq!(
        (loads("attempt_full_row"), loads("attempt_send_projection")),
        (0, 5),
        "(full, narrow) inbox attempt loads before session.send"
    );
}

async fn released_attempt(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    rt: &Arc<ManagerRuntime>,
    clock: &AtomicI64,
) -> (HeadCatalogHold, InboxAttempt) {
    let (port, _) = port();
    let sub = chat_subscription(rt, binding, &port);
    let waiting = waiting_stop(&sub, &port, store, binding).await;
    let due = head_catalog_snapshot(&waiting)
        .unwrap()
        .next_check_at_ms()
        .unwrap();
    clock.store(due, Ordering::Relaxed);
    assert!(sub.check_catalog_stop_for_tests(due).await);
    let released = store
        .inbox_head_catalog_hold(&waiting.scope, waiting.kind)
        .unwrap()
        .unwrap();
    assert_eq!(released.policy.state, HeadCatalogState::Released);
    let attempt = sending_item(
        store,
        InboxTarget::Head(binding.agent_id.clone()),
        released.continuation_item_id.unwrap(),
        due,
    );
    let bound = store
        .inbox_head_catalog_bound_hold(&attempt.attempt_id, &attempt.send_id)
        .unwrap()
        .unwrap();
    (bound, attempt)
}

#[tokio::test]
async fn dispatch_rejects_a_continuation_without_its_bound_hold_but_sends_ordinary_input() {
    let (scratch, store, binding) = fixture_on_runner_with_plan(
        "opencode",
        "thalamus-harness",
        accepted_plan(None),
        "plan-current".into(),
    );
    let (rt, clock) = policy_runtime(store.clone(), scratch.path());
    let (bound, continuation) = released_attempt(&store, &binding, &rt, &clock).await;
    let now = clock.load(Ordering::Relaxed) + 1;
    assert_eq!(
        store.inbox_head_catalog_retire(&bound, now).unwrap(),
        HeadCatalogChange::Applied
    );
    assert!(store
        .inbox_head_catalog_bound_hold(&continuation.attempt_id, &continuation.send_id)
        .unwrap()
        .is_none());
    assert!(store
        .runner_head_catalog_continuation(&continuation.attempt_id)
        .unwrap());

    let wire = CatalogDispatchPort::default();
    // Test dispatch with no bound hold directly: the later liveness checks
    // can also reject this retired attempt.
    assert!(
        !rt.catalog_dispatch_current(&wire, &continuation.attempt_id, None, now, false)
            .await
            .unwrap(),
        "a continuation without its hold must not pass dispatch"
    );
    assert!(rt
        .runner_head_catalog_send_using(
            &binding.agent_id,
            json!({"send_id":continuation.send_id,"prompt":"obsolete"}),
            &wire,
            &json!({})
        )
        .await
        .is_err());
    assert!(wire.sends.lock().unwrap().is_empty());

    let target = InboxTarget::Head(binding.agent_id.clone());
    let item = post_input(&store, &target, "ordinary-input", now);
    let ordinary = sending_item(&store, target, item, now);
    rt.runner_head_catalog_send_using(
        &binding.agent_id,
        json!({"send_id":ordinary.send_id,"prompt":"Fixture input"}),
        &wire,
        &json!({}),
    )
    .await
    .unwrap();
    let sent = wire.sends.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["send_id"], ordinary.send_id);
}

#[tokio::test]
async fn a_catalog_continuation_sends_without_recomposing_the_retired_plan() {
    use crate::persona::revision::{SourceRevisionPayload, StoredTemplateBundle};
    use prefrontal_core_store::{
        PersonaActivationInput, PersonaPointerWrite, PersonaRevisionWrite,
    };

    let payload = SourceRevisionPayload {
        schema: crate::persona::PERSONA_SOURCE_REVISION_V1.into(),
        role: "alfonso".into(),
        layers: vec![],
        manifest: json!({}),
        extends: vec![],
        skills: vec![],
        catalog_pin: None,
    };
    let revision = payload.source_revision_hash();
    let (scratch, store, binding) = fixture_on_runner_with_plan(
        "opencode",
        "thalamus-harness",
        accepted_plan(Some(&revision)),
        "retired-plan".into(),
    );
    let mut templates = crate::persona::TemplateBundle::new("saved");
    templates.add_source("saved", "Fixture persona");
    store
        .commit_persona_activation(&PersonaActivationInput {
            actor_subject: "operator".into(),
            actor_id: "fixture".into(),
            selector: format!("agent:{}", binding.agent_id),
            reason: "seed an accepted retired persona".into(),
            created_at: 3,
            changes: vec![PersonaPointerWrite {
                target: format!("agent:{}", binding.agent_id),
                role: payload.role.clone(),
                source_revision_hash: revision.clone(),
            }],
            expected_active: None,
            revisions: vec![PersonaRevisionWrite {
                source_revision_hash: revision,
                role: payload.role.clone(),
                payload_json: payload.canonical_json(),
                template_bundle_json: serde_json::to_string(&StoredTemplateBundle::from(
                    &templates,
                ))
                .unwrap(),
                created_at: 3,
            }],
            renders: vec![],
            fail_after_pointer_writes: None,
        })
        .unwrap();
    assert!(
        crate::runner_head_runtime::option_delivery::plan_predates_cutover(&store, &binding.plan)
            .unwrap()
    );
    let (rt, clock) = policy_runtime(store.clone(), scratch.path());
    let (_, continuation) = released_attempt(&store, &binding, &rt, &clock).await;
    let text = rt
        .catalog_policy
        .as_ref()
        .unwrap()
        .continuation_text(CatalogSurface::Head)
        .unwrap();
    let wire = CatalogDispatchPort::default();
    let reply = rt
        .runner_head_catalog_send_using(
            &binding.agent_id,
            json!({"send_id":continuation.send_id,"prompt":text}),
            &wire,
            &json!({"capabilities":[cortexkit_role_llm_runner::capabilities::SESSION_CHANGE]}),
        )
        .await;
    assert_eq!(
        wire.recompositions.load(Ordering::SeqCst),
        0,
        "a catalog continuation must not recompose the accepted plan"
    );
    assert_eq!(reply.unwrap()["run_id"], "continued");
    assert_eq!(wire.sends.lock().unwrap().len(), 1);
    let saved = store
        .runner_head_binding(&binding.agent_id)
        .unwrap()
        .unwrap();
    assert_eq!(saved.plan_identity, binding.plan_identity);
    assert_eq!(saved.plan, binding.plan);
}

struct AnsweringSender(Result<Value, ErrorBody>);

#[async_trait]
impl crate::inbox::runner_head::RunnerHeadSender for AnsweringSender {
    async fn send(&self, _: &str, _: Value) -> Result<Value, ErrorBody> {
        self.0.clone()
    }
}

/// Send a released continuation to a runner that answers `answer`. Returns the
/// hold and the head's waiting messages afterwards, the continuation, and the
/// time of the send.
async fn answer_continuation(
    reader: Arc<dyn CatalogTrustReader>,
    answer: Result<Value, ErrorBody>,
) -> (
    prefrontal_core_store::ScratchDir,
    Arc<AlfonsoCoreStore>,
    Option<HeadCatalogHold>,
    Vec<String>,
    String,
    i64,
) {
    let (scratch, store, binding) = fixture();
    let (rt, clock) = policy_runtime_with_reader(store.clone(), scratch.path(), reader);
    let (bound, attempt) = released_attempt(&store, &binding, &rt, &clock).await;
    let sent_at = clock.load(Ordering::Relaxed);
    let attempt = store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap();
    crate::inbox::runner_head::RunnerHeadAdapter::new(
        store.clone(),
        Arc::new(AnsweringSender(answer)),
    )
    .with_receipt_clock(clock)
    .with_head_catalog(rt.catalog_policy.clone())
    .deliver(attempt)
    .await;
    let hold = store
        .inbox_head_catalog_hold(&bound.scope, HeadCatalogKind::StoppedTurn)
        .unwrap();
    let waiting = store
        .inbox_pending_items(&InboxTarget::Head(binding.agent_id.clone()))
        .unwrap()
        .into_iter()
        .map(|item| item.item_id)
        .collect();
    let continuation = bound.continuation_item_id.unwrap();
    (scratch, store, hold, waiting, continuation, sent_at)
}

/// The catalog is trusted again, but the runner can't take the continuation yet.
#[tokio::test]
async fn a_continuation_refused_for_now_keeps_its_stopped_turn() {
    for answer in [
        Err(ErrorBody::new("module_warming", "try again later")),
        Err(ErrorBody::new("account_limit_exhausted", "try again later")),
        Ok(json!({"state":"not_delivered", "reason":"run_ended"})),
    ]
    .into_iter()
    .chain(
        ["spend_check_unavailable", "spending_unsettled"]
            .into_iter()
            .flat_map(|code| {
                [
                    Err(ErrorBody::new(code, "try again later")),
                    Ok(json!({"state":"not_delivered", "reason":code})),
                ]
            }),
    ) {
        let (_scratch, store, hold, waiting, continuation, sent_at) =
            answer_continuation(Arc::new(Verified), answer.clone()).await;
        let hold = hold.unwrap_or_else(|| panic!("{answer:?} ended the stopped turn"));
        assert_eq!(hold.policy.state, HeadCatalogState::Released, "{answer:?}");
        assert_eq!(hold.claimed_attempt_id, None, "{answer:?}");
        assert_eq!(waiting, [continuation.clone()], "{answer:?}");
        // The same continuation goes out again after the refusal's delay.
        let target = InboxTarget::Head(hold.scope.agent_id.clone());
        let again = sending_item(&store, target, continuation, sent_at + 60 * 60_000);
        assert!(store
            .inbox_head_catalog_bound_hold(&again.attempt_id, &again.send_id)
            .unwrap()
            .is_some());
    }
}

#[tokio::test]
async fn a_continuation_refused_for_good_ends_its_stopped_turn() {
    for answer in [
        Err(ErrorBody::new("invalid_params", "")),
        Ok(json!({"state":"not_delivered",
            "reason":cortexkit_role_llm_runner::send::REASON_HOST_REFUSED})),
    ] {
        let (_scratch, _store, hold, waiting, _, _) =
            answer_continuation(Arc::new(Verified), answer.clone()).await;
        assert_eq!((hold, waiting), (None, vec![]), "{answer:?}");
    }
}

/// A trust file that is there until the first check looks for it.
#[derive(Default)]
struct Vanishing(std::sync::atomic::AtomicBool);

impl CatalogTrustReader for Vanishing {
    fn read(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CatalogTrust> + Send + '_>> {
        self.0.store(true, Ordering::Relaxed);
        Box::pin(async { CatalogTrust::Absent })
    }

    fn is_missing(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

#[tokio::test]
async fn a_stopped_turn_whose_trust_file_went_missing_still_gets_its_continuation() {
    for refusal in [
        Err(ErrorBody::new("catalog_withdrawn", "")),
        Ok(json!({"state":"not_delivered", "reason":"catalog_withdrawn"})),
    ] {
        // The continuation went out: `answer_continuation` needs the release.
        let (_scratch, _store, hold, waiting, continuation, _) =
            answer_continuation(Arc::new(Vanishing::default()), refusal.clone()).await;
        let hold = hold.expect("the stopped turn still needs its continuation");
        assert_eq!(hold.policy.state, HeadCatalogState::Released, "{refusal:?}");
        assert_eq!(hold.claimed_attempt_id, None, "{refusal:?}");
        assert_eq!(waiting, [continuation], "it waits for the ordinary retry");
    }
}

#[tokio::test]
async fn without_a_trust_file_a_stopped_turn_is_an_ordinary_failure() {
    let (scratch, store, binding) = fixture();
    let reader = Vanishing(std::sync::atomic::AtomicBool::new(true));
    let (rt, _) = policy_runtime_with_reader(store.clone(), scratch.path(), Arc::new(reader));
    let (port, _) = port();
    let sub = chat_subscription(&rt, &binding, &port);
    let original = attempt(&store, &binding, "run-32", 10);
    receipt(&port, &original, turn_receipt("run-32"));
    status(&port, "run-32", sample(1, "status"));
    head(
        &sub,
        &port,
        "run-32",
        "error",
        Some(sample(1, "last_run_error")),
    )
    .await;
    assert!(stop(&store, &original).is_none());
    let reading = store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(reading.turn_end.unwrap().run_id, "run-32");
}
