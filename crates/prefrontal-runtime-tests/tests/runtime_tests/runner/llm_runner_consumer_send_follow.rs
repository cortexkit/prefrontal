use crate::llm_runner_consumer::{
    abort_session_on, bind_identity, decode_run_status_reply_for_test, decode_send_reply_for_test,
    hold_worker_send, map_status_snapshot, now_ms, parse_envelope, parse_run_state,
    run_state_has_ended, ConsumerAbortWire, LlmRunnerConsumer, LlmRunnerConsumerError,
    LlmRunnerDeliveredAs, LlmRunnerEffectExecutor, LlmRunnerLineageRunState, LlmRunnerRunState,
    LlmRunnerSendFollow, LlmRunnerSendReply, LlmRunnerSendResponse, OpenedSessions, PendingSteer,
    QueuedSendPoll, RawCallTransport, RawSendRequest, RecordedSend, SendDelivery, SendRefusal,
    MAX_INBOX_STEP_RECEIPTS, MAX_OPENED_SESSIONS, OP_RUN_CANCEL, OP_RUN_STATUS, OP_SESSION_READ,
    OP_SESSION_RETRACT, OP_SESSION_SEND, RAW_OPENS_SESSION_KEY,
};
use prefrontal_base::runner_restart_resume_samples as restart_samples;
use prefrontal_core::effects::DispatchOutcome;
use prefrontal_core::harness::HarnessRunObservation;
use prefrontal_core::manager::session_status::{CanonicalStatus, TerminalKind};
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

#[path = "vault_wait_worker_tests.rs"]
mod vault_wait_worker_tests;

struct ScriptedRunner {
    replies: Mutex<VecDeque<Value>>,
    sends: Mutex<Vec<Value>>,
    statuses: Mutex<Vec<Value>>,
    run_reads: Mutex<Vec<String>>,
    send_status: bool,
    no_retract: std::sync::atomic::AtomicBool,
    wal: Mutex<Option<PathBuf>>,
    admitted_sessions: Mutex<BTreeSet<String>>,
    baseline_reads: std::sync::atomic::AtomicUsize,
    cancels: Mutex<Vec<String>>,
    retract_replies: Mutex<VecDeque<Value>>,
    retracts: Mutex<Vec<Value>>,
    run_status_reply: Mutex<Option<Value>>,
}

impl ScriptedRunner {
    fn new(replies: impl IntoIterator<Item = Value>, send_status: bool) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into_iter().collect()),
            sends: Mutex::default(),
            statuses: Mutex::default(),
            run_reads: Mutex::default(),
            send_status,
            no_retract: Default::default(),
            wal: Mutex::default(),
            admitted_sessions: Mutex::default(),
            baseline_reads: Default::default(),
            cancels: Mutex::default(),
            retract_replies: Mutex::default(),
            retracts: Mutex::default(),
            run_status_reply: Mutex::default(),
        })
    }

    fn consumer(self: &Arc<Self>) -> Arc<LlmRunnerConsumer> {
        Arc::new(
            crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
                self.clone(),
            ),
        )
    }

    fn next(&self) -> Value {
        if let Some(path) = self.wal.lock().unwrap().as_ref() {
            return serde_json::from_slice::<Value>(&std::fs::read(path).unwrap()).unwrap()
                ["result"]
                .clone();
        }
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected follow-up")
    }
}

impl RawCallTransport for ScriptedRunner {
    fn call<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let non_broca = matches!(target, RouteTarget::ManagementSurface { module_id }
                if module_id == "thalamus-harness");
            let result = match request["method"].as_str().unwrap() {
                "role.describe" if non_broca => {
                    let mut capabilities = Vec::new();
                    if !self.no_retract.load(std::sync::atomic::Ordering::SeqCst) {
                        capabilities.push("retract");
                    }
                    if self.send_status {
                        capabilities.extend(["send_status", "run_cancel"]);
                    }
                    json!({"majors":[{"version":"llm-runner/v1"}], "capabilities":capabilities})
                }
                "role.describe" => json!({"majors":[{"version":"llm-runner/v1"}],
                    "capabilities": if self.send_status { vec!["delivery_order", "send_status", "retract", "run_cancel"] } else { vec!["delivery_order", "retract", "run_cancel"] }}),
                OP_SESSION_SEND => {
                    self.sends.lock().unwrap().push(request["params"].clone());
                    self.admitted_sessions
                        .lock()
                        .unwrap()
                        .insert(identity.session.clone());
                    let result = self.next();
                    if result["error"] == "outcome_unknown" {
                        return Err(CallError::OutcomeUnknown("lost admission receipt".into()));
                    }
                    if result["error"].is_object() {
                        return Err(CallError::Module(
                            serde_json::from_value(result["error"].clone()).unwrap(),
                        ));
                    }
                    result
                }
                "session.baseline" => {
                    self.baseline_reads
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if self
                        .admitted_sessions
                        .lock()
                        .unwrap()
                        .contains(&identity.session)
                    {
                        json!({"state":"ready", "baseline":{"items":[],"tool_names":[]}})
                    } else {
                        json!({"state":"not_yet"})
                    }
                }
                "session.send_status" => {
                    self.statuses
                        .lock()
                        .unwrap()
                        .push(request["params"].clone());
                    let result = self.next();
                    if result["error"] == "unknown_send" {
                        return Err(CallError::Module(
                            serde_json::from_value(
                                json!({"code":"unknown_send","message":"unrecorded send"}),
                            )
                            .unwrap(),
                        ));
                    }
                    if result["error"].is_object() {
                        return Err(CallError::Module(
                            serde_json::from_value(result["error"].clone()).unwrap(),
                        ));
                    }
                    result
                }
                OP_RUN_STATUS => {
                    let Some(run) = request["params"]["run_id"].as_str().map(str::to_owned) else {
                        if let Some(reply) = self.run_status_reply.lock().unwrap().clone() {
                            return Ok(serde_json::to_vec(&json!({"result":reply})).unwrap());
                        }
                        return Ok(serde_json::to_vec(&json!({"result":{"state":"idle"}})).unwrap());
                    };
                    self.run_reads.lock().unwrap().push(run.clone());
                    if let Some(reply) = self.run_status_reply.lock().unwrap().clone() {
                        reply
                    } else if run.starts_with("sub-") {
                        self.replies
                            .lock()
                            .unwrap()
                            .pop_front()
                            .unwrap_or(json!({"state":"unknown"}))
                    } else if run == "run-X" || run == "run-R" {
                        json!({"run_id":run,"state":"completed","final_step_finish_reason":"stop","undelivered_steers":[]})
                    } else {
                        json!({"state":"unknown"})
                    }
                }
                "run.result" => {
                    let mut reply = self.run_status_reply.lock().unwrap().clone();
                    let reply = reply.as_mut().expect("scripted run.result");
                    // Unlike `run.status`, `run.result` always names its run.
                    if reply["run_id"].is_null() {
                        reply["run_id"] = request["params"]["run_id"].clone();
                    }
                    reply.take()
                }
                OP_SESSION_READ => {
                    json!({"history_version":1,"incarnation":"record-test","messages":[{"ordinal":1,"mid":"m1","message":{"role":"assistant","content":[{"type":"text","text":"answer"}]}}], "lineage_state":{"state":"completed","last_run_id":"run-R"}})
                }
                OP_SESSION_RETRACT => {
                    self.retracts
                        .lock()
                        .unwrap()
                        .push(request["params"].clone());
                    if non_broca && request["params"].get("send_id").is_some() {
                        return Err(CallError::Module(subc_protocol::ErrorBody::new(
                            "invalid_params",
                            "invalid or unsupported parameter send_id",
                        )));
                    }
                    if request["params"]["submission_id"] == "opaque-stop-ticket" {
                        return self
                            .retract_replies
                            .lock()
                            .unwrap()
                            .pop_front()
                            .map_or_else(
                                || Err(CallError::OutcomeUnknown("lost retract response".into())),
                                |result| Ok(serde_json::to_vec(&json!({"result":result})).unwrap()),
                            );
                    }
                    self.retract_replies
                        .lock()
                        .unwrap()
                        .pop_front()
                        .unwrap_or_else(|| json!("not_pending"))
                }
                OP_RUN_CANCEL => {
                    self.cancels
                        .lock()
                        .unwrap()
                        .push(request["params"]["run_id"].as_str().unwrap().to_owned());
                    json!("ack")
                }
                other => panic!("unexpected call {other}"),
            };
            Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
        })
    }
}

fn pending() -> Value {
    json!({"state":"pending","submission_id":"sub-not-a-run"})
}
fn delivered(as_: &str, run: &str) -> Value {
    json!({"state":"finished","run_id":run,"reason":"completed","delivered":{"as":as_,"ref":run}})
}
fn recorded(root: &Path) -> RecordedSend {
    RecordedSend {
        send_id: "send-S".into(),
        project_root: Some(root.to_owned()),
        scope: None,
        request: json!({"send_id":"send-S","prompt":"keep working","model":{"provider":"xai","model":"grok-test"},"delivery":["steer","idle_start"]}).into(),
    }
}

#[tokio::test]
async fn worker_inbox_send_follow_retries_only_a_proven_prewrite_refusal() {
    use crate::inbox::broca::{follow_verdict, BrocaVerdict, UnsentCause};

    let capture = |bytes: &[u8]| serde_json::from_slice::<Value>(bytes).unwrap()["result"].clone();
    let finished = capture(include_bytes!(
        "../../../../../test-vectors/broca-queued-refusal-v1/after.send.status.json"
    ));
    let status = capture(include_bytes!(
        "../../../../../test-vectors/broca-queued-refusal-v1/after.run.status.json"
    ));
    let run = finished["run_id"].as_str().unwrap();
    let mut ambiguous = status.clone();
    ambiguous["error"] = json!({"class":"transient","provider_code":"connection_lost"});
    let root = Path::new("/worker-project");
    let send = recorded(root);
    for (status, verdict) in [
        (status, BrocaVerdict::Unsent(UnsentCause::Backoff)),
        (ambiguous, BrocaVerdict::Unconfirmed),
    ] {
        let runner = ScriptedRunner::new([finished.clone()], true);
        *runner.run_status_reply.lock().unwrap() = Some(status);
        let reply = runner
            .consumer()
            .follow_send_receipt(root, "session", None, &send.request)
            .await;
        assert_eq!(follow_verdict(&reply), verdict);
        assert_eq!(
            *runner.statuses.lock().unwrap(),
            [json!({"send_id":send.send_id})]
        );
        assert_eq!(*runner.run_reads.lock().unwrap(), [run]);
        assert!(runner.sends.lock().unwrap().is_empty());
    }

    let refusal: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/broca-routing-unavailable-v1/routing_unavailable.unreachable.json"
    )).unwrap();
    let runner = ScriptedRunner::new([json!({"error":refusal})], false);
    let reply = runner
        .consumer()
        .follow_send_receipt(root, "session", None, &send.request)
        .await;
    assert_eq!(
        follow_verdict(&reply),
        BrocaVerdict::Unsent(UnsentCause::Backoff)
    );
    let sends = runner.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0]["send_id"], send.send_id);
    assert_eq!(sends[0]["prompt"], send.request["prompt"]);
    assert!(runner.run_reads.lock().unwrap().is_empty());
}

#[tokio::test]
async fn send_status_reads_keep_caller_attribution() {
    use crate::bus::broca_run_events::{read_as, BrocaRunEvents};
    let runner = ScriptedRunner::new([pending(), delivered("turn", "run-X")], true);
    let consumer = runner.consumer();
    let hub = Arc::new(BrocaRunEvents::default());
    hub.attached();
    consumer.set_read_events(&hub);
    let response = read_as(
        "queued_send",
        consumer.follow_send(Path::new("/status"), "worker", "send-S", None, None),
    )
    .await
    .unwrap();
    assert_eq!(response.run_id(), Some("run-X"));
    assert_eq!(runner.statuses.lock().unwrap().len(), 2);
    assert!(runner.sends.lock().unwrap().is_empty());
    let counts = hub.health()["read_calls"].clone();
    assert_eq!(counts["attached/queued_send/session.send_status"], 2);
    assert_eq!(counts.as_object().unwrap().len(), 1);
}

#[test]
fn inbox_step_receipts_are_bounded_and_session_specific() {
    let runner = ScriptedRunner::new([], true);
    let consumer = runner.consumer();
    let root = Path::new("/status");
    for index in 0..=MAX_INBOX_STEP_RECEIPTS {
        consumer.note_inbox_step_receipt(root, "worker", &format!("send-{index}"));
    }
    assert_eq!(
        consumer.inbox_step_receipts.lock().unwrap().len(),
        MAX_INBOX_STEP_RECEIPTS
    );
    assert!(!consumer.inbox_send_joined_step(root, "worker", "send-0"));
    assert!(consumer.inbox_send_joined_step(root, "worker", "send-1"));
    assert!(!consumer.inbox_send_joined_step(root, "other", "send-1"));
    assert!(!consumer.inbox_send_joined_step(Path::new("/other"), "worker", "send-1"));
    assert!(runner.sends.lock().unwrap().is_empty());
    assert!(runner.statuses.lock().unwrap().is_empty());
}

async fn pending_abort_fixture(
    runner: &Arc<ScriptedRunner>,
) -> (
    prefrontal_test_support::ScratchDir,
    Arc<AlfonsoCoreStore>,
    Arc<LlmRunnerConsumer>,
) {
    let scratch = prefrontal_test_support::ScratchDir::new("abort-follow");
    let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
        &scratch, "worker",
    );
    let consumer = Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
            runner.clone(),
        )
        .with_worker_store(store.clone()),
    );
    let send = recorded(scratch.path());
    let receipt = consumer
        .send_call(
            scratch.path(),
            "worker",
            None,
            OP_SESSION_SEND,
            send.request.as_ref().clone(),
        )
        .await
        .unwrap();
    let mut state = LlmRunnerRunState {
        last_send: Some(send.clone()),
        ..Default::default()
    };
    state.journal_run_send(scratch.path(), "worker", send);
    state.record_send_reply(
        "send-S",
        SendDelivery::Queue,
        parse_envelope(OP_SESSION_SEND, &receipt).unwrap(),
    );
    store
        .set_task_substrate_run_json(
            "bg_scope_refusal",
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    (scratch, store, consumer)
}

#[tokio::test]
async fn retracted_pending_send_clears_admission_wait_and_refusal_without_a_status_read() {
    let runner = ScriptedRunner::new([pending()], true);
    runner
        .retract_replies
        .lock()
        .unwrap()
        .push_back(json!("retracted"));
    let (scratch, store, consumer) = pending_abort_fixture(&runner).await;
    store
        .record_owned_send_refusal("worker", "send-S", &json!({"code":"old-refusal"}))
        .unwrap();
    let state = parse_run_state(&store.get_task("bg_scope_refusal").unwrap().unwrap());
    let wire = ConsumerAbortWire {
        consumer: &consumer,
        project_root: scratch.path(),
        session: "worker",
    };
    let (outcome, _) = abort_session_on(&wire, scratch.path(), "worker", &state)
        .await
        .unwrap();
    assert!(
        matches!(outcome, DispatchOutcome::Result { .. }),
        "{outcome:?}"
    );
    assert!(runner.statuses.lock().unwrap().is_empty());
    let conn = rusqlite::Connection::open(scratch.path().join("store.sqlite")).unwrap();
    for table in [
        "owned_execution_pending_send",
        "owned_execution_send_refusal",
    ] {
        let count: i64 = conn
            .query_row(
                &format!(
                    "SELECT count(*) FROM {table} WHERE session_id='worker' AND send_id='send-S'"
                ),
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
    }
}

#[tokio::test]
async fn worker_abort_checkpoints_runner_owned_submission_before_retracting() {
    use crate::effect_dispatch::EffectExecutor;
    use crate::llm_runner_consumer::SendStopTarget;
    let runner = ScriptedRunner::new(
        [json!({"state":"pending","submission_id":"opaque-stop-ticket"})],
        true,
    );
    let (scratch, store) = unconfirmed_worker_abort(&runner);
    let executor = || {
        LlmRunnerEffectExecutor::new(
            non_broca_consumer(&runner),
            store.clone(),
            scratch.path().into(),
            Default::default(),
        )
    };
    let payload = json!({"target_session_id":"worker"});
    let (first, _) = executor()
        .execute_effect("abort-opaque", "abort_session", payload.clone(), None)
        .await
        .unwrap();
    assert!(matches!(first, DispatchOutcome::OutcomeUnknown));
    let state = parse_run_state(&store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert_eq!(
        state.abort_send_targets.get("send-S"),
        Some(&SendStopTarget::Pending("opaque-stop-ticket".into()))
    );
    runner
        .retract_replies
        .lock()
        .unwrap()
        .push_back(json!("retracted"));
    let (after_restart, _) = executor()
        .execute_effect("abort-opaque", "abort_session", payload, None)
        .await
        .unwrap();
    assert!(matches!(after_restart, DispatchOutcome::Result { .. }));
    assert_eq!(
        *runner.statuses.lock().unwrap(),
        [json!({"send_id":"send-S"})]
    );
    assert_eq!(
        *runner.retracts.lock().unwrap(),
        [
            json!({"submission_id":"opaque-stop-ticket"}),
            json!({"submission_id":"opaque-stop-ticket"})
        ]
    );
    assert!(runner.sends.lock().unwrap().is_empty());
}

fn unconfirmed_worker_abort(
    _runner: &Arc<ScriptedRunner>,
) -> (prefrontal_test_support::ScratchDir, Arc<AlfonsoCoreStore>) {
    let scratch = prefrontal_test_support::ScratchDir::new("abort-opaque");
    let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
        &scratch, "worker",
    );
    let send = recorded(scratch.path());
    let state = LlmRunnerRunState {
        queued_send_ids: vec![send.send_id.clone()],
        send_requests: [(send.send_id.clone(), send)].into(),
        ..Default::default()
    };
    store
        .set_task_substrate_run_json(
            "bg_scope_refusal",
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    (scratch, store)
}

#[tokio::test]
async fn worker_abort_started_unknown_or_unavailable_status_never_guesses_a_submission() {
    use crate::effect_dispatch::EffectExecutor;
    for (reply, declared, cancel) in [
        (
            json!({"state":"active","run_id":"runner-owned-run"}),
            true,
            true,
        ),
        (json!({"error":"unknown_send"}), true, false),
        (Value::Null, false, false),
    ] {
        let runner = ScriptedRunner::new(declared.then_some(reply), declared);
        let (scratch, store) = unconfirmed_worker_abort(&runner);
        for _ in 0..2 {
            let executor = LlmRunnerEffectExecutor::new(
                runner.consumer(),
                store.clone(),
                scratch.path().into(),
                Default::default(),
            );
            let (outcome, _) = executor
                .execute_effect(
                    "abort-status",
                    "abort_session",
                    json!({"target_session_id":"worker"}),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(
                matches!(outcome, DispatchOutcome::Deferred { .. }),
                !declared,
                "{outcome:?}"
            );
        }
        assert_eq!(runner.statuses.lock().unwrap().len(), usize::from(declared));
        assert_eq!(
            *runner.cancels.lock().unwrap(),
            if cancel {
                vec!["runner-owned-run"]
            } else {
                vec![]
            }
        );
        assert!(runner.retracts.lock().unwrap().is_empty());
        assert!(runner.sends.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn refused_owner_resume_in_the_legacy_queue_settles_abort_without_waiting_for_a_run() {
    use crate::effect_dispatch::EffectExecutor;
    let runner = ScriptedRunner::new([json!({"error":"unknown_send"})], true);
    let scratch = prefrontal_test_support::ScratchDir::new("refused-resume-abort");
    let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
        &scratch, "worker",
    );
    let consumer = Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
            runner.clone(),
        )
        .with_worker_store(store.clone()),
    );
    let send_id = "owner-resume-bg_held-0000000000001";
    let send = RecordedSend {
        send_id: send_id.into(),
        request: json!({"send_id":send_id,"prompt":"continue"}).into(),
        project_root: Some(scratch.path().to_owned()),
        scope: None,
    };
    let state = LlmRunnerRunState {
        active_run_id: Some("run-X".into()),
        latest_run_id: Some("run-X".into()),
        queued_send_ids: vec![send_id.into()],
        last_send: Some(send.clone()),
        last_send_refusal: Some(SendRefusal {
            send_id: send_id.into(),
            at: now_ms(),
            reason: "invalid_params: route_decision_id is fixed for the active run".into(),
        }),
        ..Default::default()
    };
    store
        .set_task_substrate_run_json(
            "bg_scope_refusal",
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    assert!(
        !state.has_known_queued_delivery(),
        "a refused admission owns no pending delivery"
    );
    assert!(!state.has_pending_delivery(false));
    assert!(!state.holds_ended_run());
    let mut ambiguous = state.clone();
    ambiguous.unknown_send_ids.insert(send_id.into());
    assert!(
        ambiguous.has_pending_delivery(false),
        "a prior unknown admission must retain strict deduplication"
    );
    assert!(!ambiguous.prune_refused_admissions());
    let mut admitted = state.clone();
    admitted
        .run_sends
        .insert("earlier-run".into(), send.clone());
    assert!(
        admitted.has_known_queued_delivery(),
        "a later refusal cannot erase an earlier admitted send"
    );
    assert!(!admitted.prune_refused_admissions());
    let followed = consumer
        .follow_send_for_abort(scratch.path(), "worker", send_id, Some(&send))
        .await
        .unwrap();
    assert!(
        matches!(followed, LlmRunnerSendResponse::NotDelivered { .. }),
        "unknown_send is expected for a refused admission, not a future run"
    );
    let executor = LlmRunnerEffectExecutor::new(
        consumer,
        store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    let (outcome, _) = executor
        .execute_effect(
            "abort-refused-resume",
            "abort_session",
            json!({"target_session_id":"worker"}),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(outcome, DispatchOutcome::Result { .. }),
        "abort must settle at once, not remain sent_pending: {outcome:?}"
    );
    assert_eq!(*runner.cancels.lock().unwrap(), ["run-X"]);
    assert!(
        runner.statuses.lock().unwrap().is_empty(),
        "never wait for a refused send to resolve to a run"
    );
    assert!(runner.sends.lock().unwrap().is_empty());
    let fresh = parse_run_state(&store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert!(
        fresh.queued_send_ids.is_empty(),
        "refusal cleanup must survive another recovery pass"
    );
}

#[tokio::test]
async fn worker_abort_reconciles_late_admission_after_restart_without_resending() {
    use crate::effect_dispatch::{dispatch_one, EffectDispatchInput, EffectExecutor};
    use prefrontal_core::effects::{store::EffectStore, EpochMirror};
    let runner = ScriptedRunner::new(
        [
            pending(),
            pending(),
            json!({"state":"active", "run_id":"late-run"}),
        ],
        true,
    );
    let (scratch, store, consumer) = pending_abort_fixture(&runner).await;
    let executor = LlmRunnerEffectExecutor::new(
        consumer,
        store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    let input = EffectDispatchInput {
        effect_id: "abort-late".into(),
        task_id: Some("bg_scope_refusal".into()),
        effect_type: "abort_session".into(),
        target_session: Some("worker".into()),
        owner_provider: "substrate:broca".into(),
        transport: None,
        payload: json!({"target_session_id":"worker"}),
        reconcile_deadline: Some(i64::MAX),
    };
    let first = dispatch_one(
        store.as_ref(),
        &executor,
        &Mutex::new(EpochMirror::new()),
        &input,
        now_ms(),
    )
    .await
    .unwrap();
    assert!(
        matches!(first.outcome, DispatchOutcome::Deferred { .. }),
        "{first:?}"
    );
    let intent = store.get_intent("abort-late").unwrap().unwrap();
    assert!(
        intent.settled_at.is_none(),
        "an unresolved cancellation must survive restart"
    );
    let restarted = LlmRunnerEffectExecutor::new(
        runner.consumer(),
        store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    let (outcome, _) = restarted
        .execute_effect(
            &intent.effect_id,
            &intent.effect_type,
            serde_json::from_str(&intent.payload_json).unwrap(),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(outcome, DispatchOutcome::Result { .. }),
        "{outcome:?}"
    );
    assert!(runner
        .cancels
        .lock()
        .unwrap()
        .iter()
        .any(|run| run == "late-run"));
    assert_eq!(
        runner.sends.lock().unwrap().len(),
        1,
        "abort must not replay session.send even on an older runner"
    );
    assert_eq!(runner.statuses.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn worker_abort_deadline_records_cancel_unconfirmed_with_send_id() {
    use crate::effect_dispatch::{dispatch_one, EffectDispatchInput};
    use prefrontal_core::effects::{store::EffectStore, EpochMirror};
    let runner = ScriptedRunner::new([pending(), pending()], true);
    let (scratch, store, consumer) = pending_abort_fixture(&runner).await;
    let executor = LlmRunnerEffectExecutor::new(
        consumer,
        store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    let input = EffectDispatchInput {
        effect_id: "abort-expired".into(),
        task_id: Some("bg_scope_refusal".into()),
        effect_type: "abort_session".into(),
        target_session: Some("worker".into()),
        owner_provider: "substrate:broca".into(),
        transport: None,
        payload: json!({"target_session_id":"worker"}),
        reconcile_deadline: Some(now_ms() - 1),
    };
    let result = dispatch_one(
        store.as_ref(),
        &executor,
        &Mutex::new(EpochMirror::new()),
        &input,
        now_ms(),
    )
    .await
    .unwrap();
    assert!(
        matches!(result.outcome, DispatchOutcome::Terminal { .. }),
        "{result:?}"
    );
    let intent = store.get_intent("abort-expired").unwrap().unwrap();
    assert_eq!(intent.error_code.as_deref(), Some("cancel_unconfirmed"));
    assert_eq!(
        serde_json::from_str::<Value>(intent.error_json.as_deref().unwrap()).unwrap()["send_ids"],
        json!(["send-S"])
    );
}

#[tokio::test]
async fn worker_abort_refused_send_read_stops_reconciliation_as_unconfirmed() {
    use crate::effect_dispatch::{dispatch_one, EffectDispatchInput};
    use prefrontal_core::effects::{store::EffectStore, EpochMirror};
    let runner = ScriptedRunner::new(
        [
            pending(),
            json!({"error":{"code":"session_closed","message":"session is closed"}}),
        ],
        true,
    );
    let (scratch, store, consumer) = pending_abort_fixture(&runner).await;
    let mut state = parse_run_state(&store.get_task("bg_scope_refusal").unwrap().unwrap());
    state.active_run_id = Some("known-run".into());
    store
        .set_task_substrate_run_json(
            "bg_scope_refusal",
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    let executor = LlmRunnerEffectExecutor::new(
        consumer,
        store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    let result = dispatch_one(
        store.as_ref(),
        &executor,
        &Mutex::new(EpochMirror::new()),
        &EffectDispatchInput {
            effect_id: "abort-refused-read".into(),
            task_id: Some("bg_scope_refusal".into()),
            effect_type: "abort_session".into(),
            target_session: Some("worker".into()),
            owner_provider: "substrate:broca".into(),
            transport: None,
            payload: json!({"target_session_id":"worker"}),
            reconcile_deadline: Some(i64::MAX),
        },
        now_ms(),
    )
    .await
    .unwrap();
    assert_eq!(&*runner.cancels.lock().unwrap(), &["known-run"]);
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
    assert_eq!(runner.statuses.lock().unwrap().len(), 1);
    assert!(
        matches!(result.outcome, DispatchOutcome::Terminal { .. }),
        "a refused send read kept the abort polling: {result:?}"
    );
    let intent = store.get_intent("abort-refused-read").unwrap().unwrap();
    assert!(intent.settled_at.is_some());
    assert_eq!(intent.error_code.as_deref(), Some("cancel_unconfirmed"));
}

#[tokio::test]
async fn short_call_abort_on_non_broca_follows_an_unacknowledged_send_to_its_run() {
    let runner = ScriptedRunner::new([json!({"state":"active", "run_id":"late-run"})], true);
    let consumer = non_broca_consumer(&runner);
    let lease = crate::llm_runner_consumer::EphemeralSessionRoutes::new(
        consumer.clone(),
        Path::new("/short"),
        "oneshot",
    );
    let mut guard = crate::llm_runner_consumer::service_items::AbandonedSendGuard::new(
        consumer.clone(),
        Path::new("/short"),
        "oneshot",
        "send-short",
        lease,
    );
    guard.abort().await.unwrap();
    assert!(runner.retracts.lock().unwrap().is_empty());
    assert_eq!(runner.statuses.lock().unwrap().len(), 1);
    assert_eq!(&*runner.cancels.lock().unwrap(), &["late-run"]);
    assert!(runner.sends.lock().unwrap().is_empty());
}

#[tokio::test]
async fn short_call_abort_on_send_status_only_runner_skips_pending_without_submission_id() {
    let runner = ScriptedRunner::new([json!({"state":"pending"})], true);
    runner
        .no_retract
        .store(true, std::sync::atomic::Ordering::SeqCst);
    crate::manager_runtime::abort_llm_oneshot(
        &non_broca_consumer(&runner),
        Path::new("/short"),
        "oneshot",
        None,
        None,
        Some("send-short"),
        std::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(runner.statuses.lock().unwrap().len(), 1);
    assert!(runner.retracts.lock().unwrap().is_empty());
    assert!(runner.cancels.lock().unwrap().is_empty());
}

#[tokio::test]
async fn short_call_abort_on_retract_only_runner_requires_the_pending_receipt() {
    let runner = ScriptedRunner::new([], false);
    let consumer = non_broca_consumer(&runner);
    let root = Path::new("/short");
    let mut guard = crate::llm_runner_consumer::service_items::AbandonedSendGuard::new(
        consumer.clone(),
        root,
        "oneshot",
        "send-short",
        crate::llm_runner_consumer::EphemeralSessionRoutes::new(consumer.clone(), root, "oneshot"),
    );
    guard.abort().await.unwrap();
    assert!(runner.retracts.lock().unwrap().is_empty());

    runner
        .retract_replies
        .lock()
        .unwrap()
        .push_back(json!("retracted"));
    crate::manager_runtime::abort_llm_oneshot(
        &consumer,
        root,
        "oneshot",
        None,
        Some("confirmed-pending"),
        Some("send-short"),
        std::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(
        &*runner.retracts.lock().unwrap(),
        &[json!({"submission_id":"confirmed-pending"})]
    );
    assert!(runner.statuses.lock().unwrap().is_empty());
    assert!(runner.cancels.lock().unwrap().is_empty());
}

fn non_broca_consumer(runner: &Arc<ScriptedRunner>) -> Arc<LlmRunnerConsumer> {
    Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
            runner.clone(),
        )
        .with_worker_placement_for_test(
            prefrontal_core::manager::substrate::WorkerPlacement::new(
                "thalamus-harness",
                Some("opencode2"),
            ),
        ),
    )
}

#[tokio::test]
async fn short_call_abort_follows_late_admission_without_resending() {
    let runner = ScriptedRunner::new(
        [
            pending(),
            json!({"state":"active", "run_id":"late-short-run"}),
        ],
        true,
    );
    let consumer = runner.consumer();
    crate::manager_runtime::abort_llm_oneshot(
        &consumer,
        Path::new("/short"),
        "oneshot",
        None,
        Some("sub-pending"),
        Some("send-short"),
        std::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(&*runner.cancels.lock().unwrap(), &["late-short-run"]);
    assert_eq!(runner.statuses.lock().unwrap().len(), 2);
    assert!(
        runner.sends.lock().unwrap().is_empty(),
        "cleanup must not admit the cancelled send"
    );
}

#[tokio::test]
async fn short_call_abort_deadline_reports_cancel_unconfirmed() {
    let runner = ScriptedRunner::new([], true);
    let error = crate::manager_runtime::abort_llm_oneshot(
        &runner.consumer(),
        Path::new("/short"),
        "oneshot",
        None,
        Some("sub-pending"),
        Some("send-short"),
        std::time::Instant::now(),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("cancel_unconfirmed"), "{error}");
    assert!(error.to_string().contains("send-short"), "{error}");
    assert!(runner.statuses.lock().unwrap().is_empty());
}

#[tokio::test]
async fn short_call_abort_stops_reading_unknown_or_refused_sends() {
    let mut read_counts = Vec::new();
    for reply in [
        json!({"error":"unknown_send"}),
        json!({"error":{"code":"session_closed","message":"session is closed"}}),
    ] {
        let runner = ScriptedRunner::new(std::iter::repeat_n(reply.clone(), 100), true);
        let outcome = crate::manager_runtime::abort_llm_oneshot(
            &runner.consumer(),
            Path::new("/short"),
            "oneshot",
            Some("known-run"),
            Some("sub-pending"),
            Some("send-short"),
            std::time::Instant::now() + Duration::from_millis(500),
        )
        .await;
        if reply["error"] == "unknown_send" {
            outcome.unwrap();
        } else {
            let error = outcome.unwrap_err();
            assert!(error.to_string().contains("cancel_unconfirmed"), "{error}");
        }
        assert_eq!(&*runner.cancels.lock().unwrap(), &["known-run"]);
        assert!(runner.sends.lock().unwrap().is_empty());
        let reads = runner.statuses.lock().unwrap().len();
        eprintln!("abort unchanged {reply}: {reads} session.send_status reads");
        read_counts.push(reads);
    }
    assert_eq!(
        read_counts,
        [1, 1],
        "abort re-read an answered or refused send"
    );
}

#[tokio::test]
async fn short_call_abort_pending_reads_have_exponential_delay() {
    let runner = ScriptedRunner::new(std::iter::repeat_n(pending(), 100), true);
    let error = crate::manager_runtime::abort_llm_oneshot(
        &runner.consumer(),
        Path::new("/short"),
        "oneshot",
        None,
        Some("sub-pending"),
        Some("send-short"),
        std::time::Instant::now() + Duration::from_millis(800),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("cancel_unconfirmed"), "{error}");
    assert!(runner.sends.lock().unwrap().is_empty());
    let reads = runner.statuses.lock().unwrap().len();
    eprintln!("abort pending for 800ms: {reads} session.send_status reads");
    assert!(
        (2..=4).contains(&reads),
        "unchanged pending send was read {reads} times"
    );
}

#[tokio::test]
async fn short_call_abort_retracts_the_submission_named_by_send_status() {
    let runner = ScriptedRunner::new([pending()], true);
    runner
        .retract_replies
        .lock()
        .unwrap()
        .push_back(json!("retracted"));
    crate::manager_runtime::abort_llm_oneshot(
        &runner.consumer(),
        Path::new("/short"),
        "oneshot",
        None,
        None,
        Some("send-short"),
        std::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(runner.statuses.lock().unwrap().len(), 1);
    assert_eq!(
        &*runner.retracts.lock().unwrap(),
        &[json!({"submission_id":"sub-not-a-run"})]
    );
    assert!(runner.retract_replies.lock().unwrap().is_empty());
    assert!(
        runner.cancels.lock().unwrap().is_empty(),
        "a confirmed retraction starts no run to cancel"
    );
    assert!(runner.sends.lock().unwrap().is_empty());
}

async fn queued_worker(
    runner: &Arc<ScriptedRunner>,
) -> (
    prefrontal_test_support::ScratchDir,
    Arc<crate::manager_runtime::ManagerRuntime>,
    Arc<LlmRunnerConsumer>,
) {
    let scratch = prefrontal_test_support::ScratchDir::new("send-follow");
    let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
        &scratch, "worker",
    );
    let consumer = Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
            runner.clone(),
        )
        .with_worker_store(store.clone()),
    );
    let send = recorded(scratch.path());
    let mut state = LlmRunnerRunState {
        active_run_id: Some("run-X".into()),
        latest_run_id: Some("run-X".into()),
        queued_send_ids: vec![send.send_id.clone()],
        last_send: Some(send.clone()),
        ..Default::default()
    };
    state.journal_run_send(scratch.path(), "worker", send.clone());
    let bytes = consumer
        .send_call(
            scratch.path(),
            "worker",
            None,
            OP_SESSION_SEND,
            send.request.as_ref().clone(),
        )
        .await
        .unwrap();
    state.record_send_reply(
        &send.send_id,
        SendDelivery::Steer,
        parse_envelope(OP_SESSION_SEND, &bytes).unwrap(),
    );
    assert_eq!(
        state.latest_run_id.as_deref(),
        Some("run-X"),
        "a submission is not a run"
    );
    store
        .set_task_substrate_run_json(
            "bg_scope_refusal",
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    let runtime = Arc::new(crate::manager_runtime::ManagerRuntime::new_for_tests(
        store,
        scratch.path().join("conn.json"),
        scratch.path().join("store.sqlite"),
        scratch.path().to_owned(),
    ));
    runtime
        .work
        .set_llm_runner_consumer_for_test(consumer.clone());
    (scratch, runtime, consumer)
}

#[tokio::test]
async fn completed_steer_journal_clears_work_prompt_and_sidekick_admission_waits() {
    let scratch = prefrontal_test_support::ScratchDir::new("completed-steer-receipts");
    let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
        &scratch, "worker",
    );
    let runner = ScriptedRunner::new([], true);
    let executor = LlmRunnerEffectExecutor::new(
        runner.consumer(),
        store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    let completed: Vec<String> = ["work-prompt-followup", "sidekick-answer-result"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    for id in completed.iter().map(String::as_str).chain(["unresolved"]) {
        store
            .record_owned_send_refusal("worker", id, &json!({"code":"old-refusal"}))
            .unwrap();
    }
    executor
        .update_run_state(
            "bg_scope_refusal",
            LlmRunnerRunState {
                completed_steers: completed,
                ..Default::default()
            },
        )
        .unwrap();
    let conn = rusqlite::Connection::open(scratch.path().join("store.sqlite")).unwrap();
    for table in [
        "owned_execution_pending_send",
        "owned_execution_send_refusal",
    ] {
        let remaining = conn
            .prepare(&format!(
                "SELECT send_id FROM {table} WHERE session_id='worker'"
            ))
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(remaining, ["unresolved"]);
    }
}

#[tokio::test]
async fn confirmed_queued_steer_clears_admission_wait_before_poll_backoff() {
    let runner = ScriptedRunner::new([pending(), pending()], true);
    let (scratch, runtime, consumer) = queued_worker(&runner).await;
    let executor = LlmRunnerEffectExecutor::new(
        consumer,
        runtime.store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    executor.follow_queued_sends("worker").await.unwrap();
    assert_eq!(runner.statuses.lock().unwrap().len(), 1);
    let mut state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    state
        .completed_steers
        .push(state.queued_send_ids[0].clone());
    runtime
        .store
        .set_task_substrate_run_json(
            "bg_scope_refusal",
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();

    executor.follow_queued_sends("worker").await.unwrap();

    assert_eq!(
        runner.statuses.lock().unwrap().len(),
        1,
        "a cached receipt needs no new poll"
    );
    let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert!(state.queued_send_ids.is_empty());
    let pending: i64 = rusqlite::Connection::open(scratch.path().join("store.sqlite"))
        .unwrap()
        .query_row(
            "SELECT count(*) FROM owned_execution_pending_send WHERE session_id='worker'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(pending, 0);
}

async fn assert_worker_settles(runner: Arc<ScriptedRunner>, run: &str) {
    let (scratch, runtime, _) = queued_worker(&runner).await;
    let conn = rusqlite::Connection::open(scratch.path().join("store.sqlite")).unwrap();
    let pending = || {
        conn.query_row(
            "SELECT count(*) FROM owned_execution_pending_send WHERE session_id='worker'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(pending(), 1);
    let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
    let (status, snapshot) = runtime
        .work
        .llm_runner_status_snapshot_for_task(runtime.work_context().ports, &task, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.run_id.as_deref(), Some(run));
    assert_eq!(
        status,
        CanonicalStatus::Idle,
        "the worker must not fail as an unknown provisional run"
    );
    let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert!(state.queued_send_ids.is_empty() && state.queued_submission_ids.is_empty());
    assert_eq!(pending(), 0);
    assert_eq!(&*runner.run_reads.lock().unwrap(), &[run]);
    let sends = runner.sends.lock().unwrap();
    assert!(
        sends.iter().all(|send| send == &sends[0]),
        "resends must preserve the entire request"
    );
}

#[tokio::test]
async fn queued_steer_follows_joined_run_and_does_not_fail_worker_at_turn_end() {
    assert_worker_settles(
        ScriptedRunner::new([pending(), delivered("step", "run-X")], false),
        "run-X",
    )
    .await;
}

#[tokio::test]
async fn queued_idle_start_follows_receipted_run() {
    assert_worker_settles(
        ScriptedRunner::new([pending(), delivered("turn", "run-R")], false),
        "run-R",
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn queued_refusal_finishes_worker_and_retires_poll_backoff() {
    use crate::broca_queued_refusal_samples::sample;
    let runner = ScriptedRunner::new(
        [
            sample("before.send.status.json"),
            sample("before.send.status.json"),
            sample("after.send.status.json"),
        ],
        true,
    );
    *runner.run_status_reply.lock().unwrap() = Some(sample("after.run.status.json"));
    let (scratch, runtime, consumer) = queued_worker(&runner).await;
    let executor = LlmRunnerEffectExecutor::new(
        consumer.clone(),
        runtime.store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    executor.follow_queued_sends("worker").await.unwrap();
    assert_eq!(runner.statuses.lock().unwrap().len(), 1);
    executor.follow_queued_sends("worker").await.unwrap();
    assert_eq!(
        runner.statuses.lock().unwrap().len(),
        1,
        "pending reads must back off"
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
    let (status, snapshot) = runtime
        .work
        .llm_runner_status_snapshot_for_task(runtime.work_context().ports, &task, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        status,
        CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed
        }
    );
    assert_eq!(
        snapshot.error.as_ref().unwrap()["provider_code"],
        "routing_unavailable"
    );
    assert_eq!(snapshot.error.as_ref().unwrap()["class"], "transient");
    let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert!(state.queued_send_ids.is_empty());
    assert!(state.queued_submission_ids.is_empty());
    assert!(consumer.queued_send_polls.lock().unwrap().is_empty());
    for _ in 0..3 {
        executor.follow_queued_sends("worker").await.unwrap();
    }
    assert_eq!(runner.statuses.lock().unwrap().len(), 2);
    assert_eq!(
        runner.sends.lock().unwrap().len(),
        1,
        "failed admissions must not be blindly resent"
    );
}

#[tokio::test]
async fn queued_refusal_read_only_and_abort_follow_decode_terminal_send() {
    use crate::broca_queued_refusal_samples::sample;
    let runner = ScriptedRunner::new(
        [
            sample("before.send.status.json"),
            sample("after.send.status.json"),
            sample("after.send.status.json"),
        ],
        true,
    );
    let consumer = runner.consumer();
    let root = Path::new("/status");
    let before = consumer
        .read_send_status_once(root, "worker", None, "send-S")
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        before,
        LlmRunnerSendFollow::Reply(LlmRunnerSendReply {
            response: LlmRunnerSendResponse::Pending { .. },
            ..
        })
    ));
    let after = consumer
        .read_send_status_once(root, "worker", None, "send-S")
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(after, LlmRunnerSendFollow::Reply(LlmRunnerSendReply { response: LlmRunnerSendResponse::Finished { reason, .. }, delivered: None, .. }) if reason == "error")
    );
    let aborted = consumer
        .follow_send_for_abort(root, "worker", "send-S", None)
        .await
        .unwrap();
    assert!(matches!(aborted, LlmRunnerSendResponse::Finished { reason, .. } if reason == "error"));
    assert_eq!(runner.statuses.lock().unwrap().len(), 3);
    assert!(runner.sends.lock().unwrap().is_empty());
}

#[tokio::test]
async fn queued_refusal_unknown_send_retires_failed_admission_without_resend() {
    use crate::broca_queued_refusal_samples::sample;
    let runner = ScriptedRunner::new(
        [
            sample("before.send.status.json"),
            sample("after.send.status.json"),
        ],
        true,
    );
    *runner.run_status_reply.lock().unwrap() = Some(sample("after.run.status.json"));
    let (_scratch, runtime, _) = queued_worker(&runner).await;
    mark_queued_send_unknown(&runtime);
    let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
    let (status, snapshot) = runtime
        .work
        .llm_runner_status_snapshot_for_task(runtime.work_context().ports, &task, "worker")
        .await
        .unwrap()
        .unwrap();
    let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert!(
        state.queued_send_ids.is_empty(),
        "a terminal admission refusal remained queued"
    );
    assert!(state.unknown_send_ids.is_empty());
    assert_eq!(
        status,
        CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed
        }
    );
    assert_eq!(
        snapshot.error.as_ref().unwrap()["provider_code"],
        "routing_unavailable"
    );
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn queued_refusal_attached_abort_stops_following_without_resending() {
    use crate::broca_queued_refusal_samples::sample;
    let runner = ScriptedRunner::new(
        [
            sample("before.send.status.json"),
            sample("after.send.status.json"),
        ],
        true,
    );
    let consumer = runner.consumer();
    crate::manager_runtime::abort_llm_oneshot(
        &consumer,
        Path::new("/short"),
        "oneshot",
        None,
        sample("before.send.status.json")["submission_id"].as_str(),
        Some("send-short"),
        std::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(runner.statuses.lock().unwrap().len(), 2);
    assert!(
        runner.cancels.lock().unwrap().is_empty(),
        "the receipt already says the run ended"
    );
    assert!(runner.sends.lock().unwrap().is_empty());
}

#[tokio::test]
async fn queued_refusal_unknown_confirmation_is_failure_not_delivered() {
    use crate::broca_queued_refusal_samples::sample;
    let runner = ScriptedRunner::new([sample("after.send.status.json")], true);
    *runner.run_status_reply.lock().unwrap() = Some(sample("after.run.status.json"));
    let scratch = prefrontal_test_support::ScratchDir::new("queued-refusal-confirmation");
    let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
        &scratch, "worker",
    );
    let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
    let mut send = recorded(scratch.path());
    Arc::make_mut(&mut send.request)
        .as_object_mut()
        .unwrap()
        .remove("delivery");
    let mut state = LlmRunnerRunState {
        last_send: Some(send),
        unknown_send_ids: ["send-S".into()].into(),
        ..Default::default()
    };
    let executor = LlmRunnerEffectExecutor::new(
        runner.consumer(),
        store,
        scratch.path().to_owned(),
        Default::default(),
    );
    let outcome = executor
        .confirm_unknown_send_landed(&task, "worker", "send-S", &mut state)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(outcome, DispatchOutcome::Terminal { error_code: Some(ref code), .. } if code == "routing_unavailable"),
        "{outcome:?}"
    );
    assert!(state.unknown_send_ids.is_empty());
    assert!(runner.sends.lock().unwrap().is_empty());
}

#[tokio::test]
async fn restart_pause_confirms_unknown_send_read_only() {
    for (reply, run_id, delivered) in restart_samples::send_cases() {
        assert_restart_unknown_confirmation(reply, run_id, delivered).await;
    }
}

async fn assert_restart_unknown_confirmation(reply: Value, expected_run: &str, delivered: bool) {
    let runner = ScriptedRunner::new([reply], true);
    let scratch = prefrontal_test_support::ScratchDir::new("restart-send-confirmation");
    let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
        &scratch, "worker",
    );
    let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
    let mut send = recorded(scratch.path());
    Arc::make_mut(&mut send.request)
        .as_object_mut()
        .unwrap()
        .remove("delivery");
    let mut state = LlmRunnerRunState {
        last_send: Some(send),
        unknown_send_ids: ["send-S".into()].into(),
        ..Default::default()
    };
    let executor = LlmRunnerEffectExecutor::new(
        runner.consumer(),
        store,
        scratch.path().to_owned(),
        Default::default(),
    );
    let outcome = executor
        .confirm_unknown_send_landed(&task, "worker", "send-S", &mut state)
        .await
        .unwrap()
        .unwrap();
    match outcome {
        DispatchOutcome::Result { result_json } if delivered => assert_eq!(
            serde_json::from_str::<Value>(&result_json).unwrap()["answer_delivery"],
            "delivered"
        ),
        DispatchOutcome::WaitingOnRun { run_id } if !delivered => {
            assert_eq!(run_id, expected_run);
        }
        other => panic!("unexpected outcome (turn receipt present: {delivered}): {other:?}"),
    }
    assert_eq!(state.current_run_id(), Some(expected_run));
    assert!(state.unknown_send_ids.is_empty());
    assert!(state.pending_steers.is_empty());
    assert_eq!(
        &*runner.statuses.lock().unwrap(),
        &[json!({"send_id":"send-S"})]
    );
    assert!(runner.sends.lock().unwrap().is_empty());
}

#[tokio::test]
async fn restart_resend_keeps_the_original_run_and_admitting_send() {
    for (reply, run_id, _) in restart_samples::send_cases() {
        assert_restart_recorded_resend(reply, run_id).await;
    }
}

async fn assert_restart_recorded_resend(reply: Value, run_id: &str) {
    let runner = ScriptedRunner::new([reply], true);
    let scratch = prefrontal_test_support::ScratchDir::new("restart-recorded-send");
    let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
        &scratch, "worker",
    );
    let task_id = "bg_scope_refusal";
    let mut send = recorded(scratch.path());
    Arc::make_mut(&mut send.request)
        .as_object_mut()
        .unwrap()
        .remove("delivery");
    let mut state = LlmRunnerRunState::default();
    state.journal_run_send(scratch.path(), "worker", send.clone());
    state.record_send_reply(
        &send.send_id,
        SendDelivery::Queue,
        LlmRunnerSendResponse::Active {
            run_id: run_id.into(),
        },
    );
    let executor = LlmRunnerEffectExecutor::new(
        runner.consumer(),
        store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    executor.update_run_state(task_id, state).unwrap();
    executor
        .resend_recorded_send("worker", &send)
        .await
        .unwrap();
    let state = parse_run_state(&store.get_task(task_id).unwrap().unwrap());
    assert_eq!(state.current_run_id(), Some(run_id));
    assert_eq!(state.run_sends.get(run_id), Some(&send));
    assert!(state.unknown_send_ids.is_empty());
    assert!(state.queued_send_ids.is_empty());
    let sends = runner.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0]["send_id"], send.send_id);
    assert_eq!(sends[0]["prompt"], send.request["prompt"]);
}

#[tokio::test]
async fn restart_pause_stops_keyed_follow_up_after_one_resend() {
    for (reply, run_id, _) in restart_samples::send_cases() {
        let runner = ScriptedRunner::new([reply], false);
        let root = Path::new("/restart-follow");
        let send = recorded(root);
        let response = runner
            .consumer()
            .follow_send(root, "worker", &send.send_id, Some(&send), None)
            .await
            .unwrap();
        assert!(response.paused());
        assert_eq!(response.run_id(), Some(run_id));
        let sends = runner.sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0]["send_id"], send.send_id);
        assert_eq!(sends[0]["prompt"], send.request["prompt"]);
        assert!(runner.statuses.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn send_terminal_0853_unknown_confirmation_rearms_terminal_refusal_with_a_fresh_send() {
    use crate::effect_dispatch::EffectExecutor;
    for refusal in crate::llm_runner_consumer::send_terminal_0853_tests::not_delivered_samples() {
        let runner = ScriptedRunner::new(
            [
                json!({"error":"outcome_unknown"}),
                refusal,
                crate::llm_runner_consumer::send_terminal_0853_tests::sample(
                    "steer delivered as turn with ref",
                ),
            ],
            true,
        );
        let scratch = prefrontal_test_support::ScratchDir::new("terminal-send-confirmation");
        let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
            &scratch, "worker",
        );
        let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
        let mut send = recorded(scratch.path());
        Arc::make_mut(&mut send.request)
            .as_object_mut()
            .unwrap()
            .remove("delivery");
        let consumer = runner.consumer();
        assert!(consumer
            .send_frozen(scratch.path(), "worker", &send.request.to_string())
            .await
            .is_err());
        let mut state = LlmRunnerRunState {
            last_send: Some(send),
            unknown_send_ids: ["send-S".into()].into(),
            ..Default::default()
        };
        let executor = LlmRunnerEffectExecutor::new(
            consumer,
            store,
            scratch.path().to_owned(),
            Default::default(),
        );
        let outcome = executor
            .confirm_unknown_send_landed(&task, "worker", "send-S", &mut state)
            .await
            .unwrap();
        assert!(matches!(outcome, Some(DispatchOutcome::OutcomeUnknown)));
        assert!(state.unknown_send_ids.is_empty());
        let replay = &state.pending_steers["send-S"];
        assert!(replay.replaying);
        assert_ne!(replay.request["send_id"], "send-S");
        assert_eq!(replay.request["prompt"], "keep working");
        assert!(replay.request.get("delivery").is_none());
        assert_eq!(runner.sends.lock().unwrap().len(), 1);
        assert_eq!(runner.statuses.lock().unwrap().len(), 1);
        assert_eq!(runner.statuses.lock().unwrap()[0]["send_id"], "send-S");
        assert!(runner.run_reads.lock().unwrap().is_empty());
        let replay_id = replay.request["send_id"].clone();
        let (outcome, _) = executor
            .execute_effect(
                "send-S",
                "prompt_session",
                json!({"target_session_id":"worker", "parts":[{"type":"text","text":"keep working"}],
                    "model":{"provider":"xai","model":"grok-test"}}),
                None,
            )
            .await
            .unwrap();
        assert!(
            matches!(outcome, DispatchOutcome::Result { .. }),
            "{outcome:?}"
        );
        let sends = runner.sends.lock().unwrap();
        assert_eq!(sends.len(), 2);
        assert_eq!(sends[0]["send_id"], "send-S");
        assert_eq!(sends[1]["send_id"], replay_id);
        assert_ne!(sends[0]["send_id"], sends[1]["send_id"]);
        assert_eq!(sends[0]["prompt"], sends[1]["prompt"]);
    }
}

#[tokio::test]
async fn send_terminal_0853_unknown_confirmation_keeps_unknown_ambiguous() {
    let runner = ScriptedRunner::new(
        [crate::llm_runner_consumer::send_terminal_0853_tests::sample("steer unknown with ref")],
        true,
    );
    let scratch = prefrontal_test_support::ScratchDir::new("unknown-send-confirmation");
    let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
        &scratch, "worker",
    );
    let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
    let mut send = recorded(scratch.path());
    Arc::make_mut(&mut send.request)
        .as_object_mut()
        .unwrap()
        .remove("delivery");
    let mut state = LlmRunnerRunState {
        last_send: Some(send),
        unknown_send_ids: ["send-S".into()].into(),
        ..Default::default()
    };
    let executor = LlmRunnerEffectExecutor::new(
        runner.consumer(),
        store,
        scratch.path().to_owned(),
        Default::default(),
    );
    assert!(executor
        .confirm_unknown_send_landed(&task, "worker", "send-S", &mut state)
        .await
        .unwrap()
        .is_none());
    assert!(state.unknown_send_ids.contains("send-S"));
    assert!(state.pending_steers.is_empty());
    assert!(runner.sends.lock().unwrap().is_empty());
    assert_eq!(runner.statuses.lock().unwrap().len(), 1);
    assert!(runner.run_reads.lock().unwrap().is_empty());
}

#[tokio::test]
async fn reader_0854_pending_worker_send_survives_stopped_turn_and_is_followed_to_delivery() {
    for mut stopped in crate::llm_runner_consumer::reader_0854_tests::sample("stopped_runs")
        .as_array()
        .unwrap()
        .clone()
    {
        stopped["run_id"] = json!("run-X");
        let runner = ScriptedRunner::new(
            [
                crate::llm_runner_consumer::reader_0854_tests::sample("pending_send"),
                crate::llm_runner_consumer::reader_0854_tests::sample("pending_send"),
                delivered("turn", "run-R"),
            ],
            true,
        );
        *runner.run_status_reply.lock().unwrap() = Some(stopped);
        let (scratch, runtime, consumer) = queued_worker(&runner).await;
        let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
        let mut state = parse_run_state(&task);
        state.pending_steers.insert(
            "send-S".into(),
            PendingSteer {
                request: state.last_send.as_ref().unwrap().request.as_ref().clone(),
                ..Default::default()
            },
        );
        runtime
            .store
            .set_task_substrate_run_json(
                "bg_scope_refusal",
                Some(&serde_json::to_string(&state).unwrap()),
                now_ms(),
            )
            .unwrap();
        let status = consumer
            .status_snapshot(scratch.path(), "worker", Some("run-X"))
            .await
            .unwrap();
        assert!(matches!(
            status.state,
            Some(LlmRunnerLineageRunState::Interrupted | LlmRunnerLineageRunState::Cancelled)
        ));
        let executor = LlmRunnerEffectExecutor::new(
            consumer,
            runtime.store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        assert_eq!(
            executor
                .follow_noncompleted_run_steers("worker")
                .await
                .unwrap(),
            0
        );
        let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert_eq!(state.queued_send_ids, ["send-S"]);
        assert!(state.pending_steers.contains_key("send-S"));
        assert!(state.undelivered_owner_steers.is_empty());
        assert!(state.last_send_refusal.is_none());
        executor.follow_queued_sends("worker").await.unwrap();
        let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert!(state.queued_send_ids.is_empty());
        assert_eq!(state.latest_run_id.as_deref(), Some("run-R"));
        assert_eq!(runner.statuses.lock().unwrap().len(), 2);
        assert!(runner
            .statuses
            .lock()
            .unwrap()
            .iter()
            .all(|request| request["send_id"] == "send-S"));
        assert_eq!(runner.sends.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn send_terminal_0853_worker_queue_ignores_allocated_run_and_rearms_a_fresh_send() {
    for refusal in crate::llm_runner_consumer::send_terminal_0853_tests::not_delivered_samples() {
        let runner = ScriptedRunner::new(
            [
                crate::llm_runner_consumer::send_terminal_0853_tests::pending_sample(),
                refusal,
            ],
            true,
        );
        let (scratch, runtime, consumer) = queued_worker(&runner).await;
        let executor = LlmRunnerEffectExecutor::new(
            consumer,
            runtime.store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        executor.follow_queued_sends("worker").await.unwrap();
        let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert_eq!(state.active_run_id.as_deref(), Some("run-X"));
        assert_eq!(state.latest_run_id.as_deref(), Some("run-X"));
        assert!(state.queued_send_ids.is_empty() && state.queued_submission_ids.is_empty());
        let replay = &state.pending_steers["send-S"];
        assert!(replay.replaying);
        assert_ne!(replay.request["send_id"], "send-S");
        assert!(replay.request.get("delivery").is_none());
        assert_eq!(runner.sends.lock().unwrap().len(), 1);
        assert_eq!(runner.statuses.lock().unwrap().len(), 1);
        assert!(runner.run_reads.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn host_unavailable_runner_v1_steer_timeout_and_replay_leave_open_run_active() {
    for file in ["01-session-send-status.json", "05-same-send-id-replay.json"] {
        let terminal =
            crate::llm_runner_consumer::send_terminal_0853_tests::host_unavailable_runner_v1_tests::sample(file);
        let open_run = terminal["run_id"].as_str().unwrap().to_owned();
        let runner = ScriptedRunner::new(
            [
                crate::llm_runner_consumer::send_terminal_0853_tests::pending_sample(),
                terminal,
            ],
            true,
        );
        let (scratch, runtime, consumer) = queued_worker(&runner).await;
        let mut task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
        let original_task_state = task.task_state.clone();
        let mut before = parse_run_state(&task);
        // The capture is an own-send timeout. This separate setup models a steer
        // joining a still-open run, using the same run ID as the terminal receipt.
        before.active_run_id = Some(open_run.clone());
        before.latest_run_id = Some(open_run.clone());
        runtime
            .store
            .set_task_substrate_run_json(
                "bg_scope_refusal",
                Some(&serde_json::to_string(&before).unwrap()),
                now_ms(),
            )
            .unwrap();
        let executor = LlmRunnerEffectExecutor::new(
            consumer,
            runtime.store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        executor.follow_queued_sends("worker").await.unwrap();
        task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
        assert_eq!(
            task.task_state, original_task_state,
            "a steer timeout must not fail its worker"
        );
        let after = parse_run_state(&task);
        assert_eq!(
            after.active_run_id.as_deref(),
            Some(open_run.as_str()),
            "{file}"
        );
        assert_eq!(after.latest_run_id, before.latest_run_id);
        assert_eq!(
            after.run_sends.keys().collect::<Vec<_>>(),
            before.run_sends.keys().collect::<Vec<_>>()
        );
        assert_eq!(
            serde_json::to_value(&after.usage).unwrap(),
            serde_json::to_value(&before.usage).unwrap()
        );
        assert_eq!(after.completed_steers, before.completed_steers);
        assert!(after.ended_run.is_none());
        assert!(after.control_terminal_run_id.is_none());
        assert!(!after.abort_initiated);
        assert!(after.run_paused_failure.is_none());
        assert!(after.queued_send_ids.is_empty());
        assert!(after.queued_submission_ids.is_empty());
        assert_eq!(after.pending_steers.len(), 1);
        assert!(after.pending_steers["send-S"].replaying);
        assert_ne!(after.pending_steers["send-S"].request["send_id"], "send-S");
        let settled = task.substrate_run_json.clone();
        let task_state = task.task_state.clone();
        executor.follow_queued_sends("worker").await.unwrap();
        let repeated = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
        assert_eq!(
            repeated.substrate_run_json, settled,
            "no duplicate accounting or fresh replay ID"
        );
        assert_eq!(repeated.task_state, task_state);
        assert_eq!(
            runner.sends.lock().unwrap().len(),
            1,
            "no send after terminal receipt"
        );
        assert_eq!(
            runner.statuses.lock().unwrap().len(),
            1,
            "old ID is no longer followed"
        );
        assert!(
            runner.run_reads.lock().unwrap().is_empty(),
            "send non-delivery is not a run ending"
        );
    }
}

#[tokio::test]
async fn host_unavailable_noncompleted_steer_is_terminal_but_keeps_instruction_text() {
    for refusal in crate::llm_runner_consumer::send_terminal_0853_tests::not_delivered_samples() {
        let runner = ScriptedRunner::new(std::iter::repeat_n(refusal.clone(), 3), true);
        let scratch = prefrontal_test_support::ScratchDir::new("terminal-noncompleted-steer");
        let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
            &scratch, "worker",
        );
        let send = recorded(scratch.path());
        let state = LlmRunnerRunState {
            last_send: Some(send.clone()),
            pending_steers: [(
                "owner-effect".into(),
                PendingSteer {
                    request: send.request.as_ref().clone(),
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        };
        store
            .set_task_substrate_run_json(
                "bg_scope_refusal",
                Some(&serde_json::to_string(&state).unwrap()),
                now_ms(),
            )
            .unwrap();
        for _ in 0..2 {
            let executor = LlmRunnerEffectExecutor::new(
                runner.consumer(),
                store.clone(),
                scratch.path().to_owned(),
                Default::default(),
            );
            assert_eq!(
                executor
                    .follow_noncompleted_run_steers("worker")
                    .await
                    .unwrap(),
                0
            );
        }
        let state = parse_run_state(&store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert_eq!(state.pending_steers["owner-effect"].request, *send.request);
        assert!(!state.pending_steers["owner-effect"].replaying);
        assert_eq!(
            state.undelivered_send_reasons["send-S"],
            refusal["reason"].as_str().unwrap()
        );
        assert!(state.completed_steers.is_empty());
        assert_eq!(
            runner.statuses.lock().unwrap().len(),
            1,
            "a terminal send must not be followed twice, including after restart"
        );
        assert!(runner.sends.lock().unwrap().is_empty());
        let executor = LlmRunnerEffectExecutor::new(
            runner.consumer(),
            store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        assert_eq!(executor.follow_ended_run_steers("worker").await.unwrap(), 1);
        let state = parse_run_state(&store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert!(state.pending_steers.is_empty());
        assert_eq!(state.undelivered_owner_steers, ["keep working"]);
        assert_eq!(runner.statuses.lock().unwrap().len(), 1);
        assert!(runner.sends.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn queued_refusal_terminal_steer_follow_settles_instead_of_waiting_or_replaying() {
    use crate::broca_queued_refusal_samples::sample;
    for completed in [false, true] {
        let runner = ScriptedRunner::new([sample("after.send.status.json")], true);
        *runner.run_status_reply.lock().unwrap() = Some(sample("after.run.status.json"));
        let scratch = prefrontal_test_support::ScratchDir::new("queued-refusal-ended-steer");
        let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
            &scratch, "worker",
        );
        let send = recorded(scratch.path());
        let state = LlmRunnerRunState {
            last_send: Some(send.clone()),
            pending_steers: [(
                "send-S".into(),
                PendingSteer {
                    request: Arc::unwrap_or_clone(send.request),
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        };
        store
            .set_task_substrate_run_json(
                "bg_scope_refusal",
                Some(&serde_json::to_string(&state).unwrap()),
                now_ms(),
            )
            .unwrap();
        let executor = LlmRunnerEffectExecutor::new(
            runner.consumer(),
            store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        let settled = if completed {
            executor.follow_ended_run_steers("worker").await
        } else {
            executor.follow_noncompleted_run_steers("worker").await
        }
        .unwrap();
        assert_eq!(
            settled, 1,
            "terminal admission refusal cannot wait for a delivery receipt"
        );
        let state = parse_run_state(&store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert!(state.pending_steers.is_empty());
        assert!(state
            .last_send_refusal
            .as_ref()
            .is_some_and(|refusal| refusal.reason.contains("routing_unavailable")));
        assert!(runner.sends.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn queued_refusal_run_reader_entry_points_preserve_error_and_terminal_state() {
    use crate::broca_queued_refusal_samples::sample;
    for name in ["before.run.status.json", "after.run.status.json"] {
        let runner = ScriptedRunner::new([], true);
        let reply = sample(name);
        *runner.run_status_reply.lock().unwrap() = Some(reply.clone());
        let consumer = runner.consumer();
        let root = Path::new("/status");
        let run = "run-sid-Example0000000000003e8";
        let snapshots = [
            consumer
                .status_snapshot(root, "worker", Some(run))
                .await
                .unwrap(),
            consumer
                .status_snapshot_in(root, "worker", Some(run), None)
                .await
                .unwrap(),
            consumer
                .run_or_session_status_snapshot(root, "worker", Some(run))
                .await
                .unwrap(),
            consumer
                .prompt_status_snapshot(root, "worker")
                .await
                .unwrap(),
        ];
        for snapshot in snapshots {
            assert_eq!(
                run_state_has_ended(snapshot.state),
                name.starts_with("after")
            );
            assert_eq!(snapshot.error.as_ref(), reply.get("error"));
            assert_ne!(map_status_snapshot(&snapshot, false), CanonicalStatus::Idle);
        }
        assert_eq!(
            consumer
                .confirm_cancel_target_ended(root, "worker", run)
                .await
                .unwrap()
                .is_miss(),
            name.starts_with("before")
        );
    }
}

#[tokio::test]
async fn direct_and_queued_admission_waits_resume_the_frozen_worker_prompt() {
    use crate::effect_dispatch::EffectExecutor;
    use prefrontal_base::llm_runner_consumer::refused_send::read_slot_prompt;
    use prefrontal_core::effects::{EffectStatus, EffectStore, RecordIntentInput};
    use std::sync::atomic::{AtomicI64, Ordering::Relaxed};

    for (code, queued) in [
        ("concurrency_full", false),
        ("concurrency_full", true),
        ("account_limit_exhausted", true),
        ("routing_unavailable", false),
        ("routing_unavailable", true),
    ] {
        let now = now_ms();
        let reset = now + 60_000;
        let detail = match code {
            "concurrency_full" => {
                json!({"class":"transient","resets_at_ms":reset,"retry_after_secs":2})
            }
            "account_limit_exhausted" => {
                json!({"class":"transient","resets_at_ms":reset,"retry_after_secs":12.5})
            }
            _ => json!({"class":"transient"}),
        };
        let runner = if queued {
            let runner = ScriptedRunner::new(
                [
                    pending(),
                    json!({"state":"finished","run_id":"refused-run","reason":"error"}),
                    delivered("turn", "run-R"),
                ],
                true,
            );
            let mut error = detail.clone();
            error["provider_code"] = json!(code);
            *runner.run_status_reply.lock().unwrap() =
                Some(json!({"state":"error","run_id":"refused-run","error":error}));
            runner
        } else {
            ScriptedRunner::new(
                [
                    json!({"error":{"code":code,"message":code,"detail":detail}}),
                    delivered("turn", "run-R"),
                ],
                true,
            )
        };
        let scratch = prefrontal_test_support::ScratchDir::new("admission-wait");
        let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
            &scratch, "worker",
        );
        let payload = json!({"target_session_id":"worker","parts":[{"type":"text","text":"frozen turn"}],"model":{"providerID":"openai","modelID":"gpt-5"}});
        let id = "reviving-prompt";
        store
            .record_intent(
                &RecordIntentInput {
                    effect_id: id.into(),
                    task_id: Some("bg_scope_refusal".into()),
                    effect_type: "prompt_session".into(),
                    target_session: Some("worker".into()),
                    owner_provider: prefrontal_core::manager::BROCA_SUBSTRATE_OWNER.into(),
                    intent_epoch: 0,
                    transport: None,
                    payload_json: payload.to_string(),
                    reconcile_deadline: None,
                },
                now,
            )
            .unwrap();
        let clock = Arc::new(AtomicI64::new(now));
        let executor = LlmRunnerEffectExecutor::new(
            runner.consumer(),
            store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        )
        .with_account_retry_clock_for_test(clock.clone());
        let send = || executor.execute_effect(id, "prompt_session", payload.clone(), None);
        let (initial, _) = send().await.unwrap();
        assert_eq!(
            initial,
            DispatchOutcome::OutcomeUnknown,
            "{code} queued={queued}"
        );
        if queued {
            executor.follow_queued_sends("worker").await.unwrap();
        }

        let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
        let kept = read_slot_prompt(&task)
            .expect("an admission refusal keeps the send")
            .refused_sends
            .remove(0);
        let mut due = match code {
            "concurrency_full" => reset,
            "account_limit_exhausted" => now + 12_500,
            _ => now + 1_000,
        };
        assert_eq!(kept.refusal["code"], code);
        assert_eq!(kept.retry_at, due);
        assert_eq!(task.task_state.as_deref(), Some("running"));
        assert_ne!(
            store.get_intent(id).unwrap().unwrap().status,
            EffectStatus::Terminal
        );
        if code != "routing_unavailable" {
            assert_eq!(
                store.get_intent(id).unwrap().unwrap().next_reconcile_at,
                Some(due)
            );
        }
        clock.store(due - 1, Relaxed);
        assert_eq!(send().await.unwrap().0, DispatchOutcome::OutcomeUnknown);
        assert_eq!(
            runner.sends.lock().unwrap().len(),
            1,
            "no send before the admission wait ends"
        );
        let outage_retries = if code == "routing_unavailable" { 4 } else { 0 };
        for retry in 1..=outage_retries {
            let run = format!("refused-run-{retry}");
            if queued {
                *runner.run_status_reply.lock().unwrap() = Some(json!({
                    "state":"error", "run_id":run, "error":{"provider_code":code, "class":"transient"},
                }));
                let mut replies = runner.replies.lock().unwrap();
                replies.push_front(json!({"state":"finished","run_id":run,"reason":"error"}));
                replies.push_front(pending());
            } else {
                runner
                    .replies
                    .lock()
                    .unwrap()
                    .push_front(json!({"error":{"code":code,"message":code}}));
            }
            clock.store(due, Relaxed);
            assert_eq!(send().await.unwrap().0, DispatchOutcome::OutcomeUnknown);
            if queued {
                executor.follow_queued_sends("worker").await.unwrap();
            }
            due += 1_000_i64 << retry;
            let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
            let retained = read_slot_prompt(&task).unwrap().refused_sends.remove(0);
            assert_eq!(retained.attempts, retry);
            assert_eq!(retained.first_refused_at, now);
            assert_eq!(retained.retry_at, due);
            assert_eq!(task.task_state.as_deref(), Some("running"));
        }
        clock.store(due, Relaxed);
        assert!(matches!(
            send().await.unwrap().0,
            DispatchOutcome::Result { .. }
        ));
        let sends = runner.sends.lock().unwrap();
        assert_eq!(sends.len(), 2 + outage_retries as usize);
        let wire_ids: BTreeSet<_> = sends
            .iter()
            .map(|send| send["send_id"].as_str().unwrap())
            .collect();
        assert_eq!(wire_ids.len(), if queued { sends.len() } else { 1 });
        for next in &sends[1..] {
            let mut first = sends[0].clone();
            first["send_id"] = next["send_id"].clone();
            assert_eq!(&first, next, "only a recorded send's wire ID may change");
        }
        assert!(read_slot_prompt(&store.get_task("bg_scope_refusal").unwrap().unwrap()).is_none());
    }
}

#[tokio::test]
async fn queued_admission_wait_does_not_replay_a_delivered_turn() {
    let runner = ScriptedRunner::new(
        [
            pending(),
            json!({"state":"finished","run_id":"run-R","reason":"error","delivered":{"as":"turn","ref":"run-R"}}),
        ],
        true,
    );
    *runner.run_status_reply.lock().unwrap() = Some(json!({
        "state":"error", "run_id":"run-R", "error":{"provider_code":"account_limit_exhausted"},
    }));
    let (scratch, runtime, consumer) = queued_worker(&runner).await;
    let executor = LlmRunnerEffectExecutor::new(
        consumer,
        runtime.store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    executor.follow_queued_sends("worker").await.unwrap();
    assert!(
        runner.run_reads.lock().unwrap().is_empty(),
        "the delivery receipt rules out a failed admission"
    );
    let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
    assert!(prefrontal_base::llm_runner_consumer::refused_send::read_slot_prompt(&task).is_none());
    assert!(parse_run_state(&task).queued_send_ids.is_empty());
}

#[tokio::test]
async fn queued_refusal_effect_receipt_is_terminal_not_successful_admission() {
    use crate::broca_queued_refusal_samples::sample;
    use crate::effect_dispatch::EffectExecutor;
    let runner = ScriptedRunner::new([sample("after.send.status.json")], true);
    *runner.run_status_reply.lock().unwrap() = Some(sample("after.run.status.json"));
    let scratch = prefrontal_test_support::ScratchDir::new("queued-refusal-effect");
    let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
        &scratch, "worker",
    );
    let executor = LlmRunnerEffectExecutor::new(
        runner.consumer(),
        store,
        scratch.path().to_owned(),
        Default::default(),
    );
    let (outcome, _) = executor.execute_effect("send-S", "prompt_session", json!({"target_session_id":"worker", "parts":[{"type":"text","text":"work"}], "model":{"providerID":"openai","modelID":"gpt-5"}}), None).await.unwrap();
    assert!(
        matches!(outcome, DispatchOutcome::Terminal { error_code: Some(ref code), .. } if code == "routing_unavailable"),
        "{outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn queued_pending_then_steered_retries_with_backoff() {
    let runner = ScriptedRunner::new([pending(), pending(), delivered("step", "run-X")], false);
    let (_scratch, runtime, _) = queued_worker(&runner).await;
    let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
    let (status, _) = runtime
        .work
        .llm_runner_status_snapshot_for_task(runtime.work_context().ports, &task, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, CanonicalStatus::Active);
    assert_eq!(runner.sends.lock().unwrap().len(), 2);
    tokio::time::advance(Duration::from_secs(1)).await;
    let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
    let (status, snapshot) = runtime
        .work
        .llm_runner_status_snapshot_for_task(runtime.work_context().ports, &task, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, CanonicalStatus::Idle);
    assert_eq!(snapshot.run_id.as_deref(), Some("run-X"));
    let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert!(state.queued_send_ids.is_empty() && state.queued_submission_ids.is_empty());
    let sends = runner.sends.lock().unwrap();
    assert_eq!(sends.len(), 3);
    assert!(sends.iter().all(|send| send == &sends[0]));
}

#[tokio::test(start_paused = true)]
async fn queued_send_reads_back_off_across_passes_and_refresh_on_run_events() {
    use crate::bus::broca_run_events::{self, BrocaRunEvents, RunEventKind, RunEventNotice};
    for (reply, kind) in [
        (pending(), RunEventKind::Ended),
        (
            json!({"state":"paused","run_id":"run-X","pause_reason":"restart"}),
            RunEventKind::Started,
        ),
    ] {
        let runner = ScriptedRunner::new(
            std::iter::once(pending()).chain(std::iter::repeat_n(reply.clone(), 1024)),
            true,
        );
        let (scratch, runtime, consumer) = queued_worker(&runner).await;
        let events = Arc::new(BrocaRunEvents::default());
        consumer.set_read_events(&events);
        let follow = || {
            let executor = LlmRunnerEffectExecutor::new(
                consumer.clone(),
                runtime.store.clone(),
                scratch.path().to_owned(),
                Default::default(),
            );
            async move { executor.follow_queued_sends("worker").await.unwrap() }
        };
        // The runtime creates a fresh executor on each pass; the read budget must survive it.
        for _ in 0..64 {
            follow().await;
            tokio::time::advance(Duration::from_millis(100)).await;
        }
        let reads = runner.statuses.lock().unwrap().len();
        eprintln!("queued {reply} across 64 passes: {reads} session.send_status reads");
        assert!(
            (1..=7).contains(&reads),
            "64 passes re-read an unchanged send {reads} times"
        );
        let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert_eq!(state.queued_send_ids, ["send-S"]);
        assert!(state.unknown_send_ids.is_empty());
        runner.replies.lock().unwrap().clear();
        runner
            .replies
            .lock()
            .unwrap()
            .push_back(delivered("step", "run-X"));
        let mut notice = RunEventNotice {
            kind,
            run_id: "run-X".into(),
            session_ref: "unrelated-session".into(),
            epoch: "epoch".into(),
            seq: 1,
            event_key: "event".into(),
        };
        events.apply(&notice);
        follow().await;
        assert_eq!(runner.statuses.lock().unwrap().len(), reads);
        notice.session_ref = broca_run_events::session_ref_for(scratch.path(), "worker");
        events.apply(&notice);
        follow().await;
        assert_eq!(runner.statuses.lock().unwrap().len(), reads + 1);
        let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert!(state.queued_send_ids.is_empty());
        follow().await;
        assert_eq!(
            runner.statuses.lock().unwrap().len(),
            reads + 1,
            "a delivered steer was followed twice"
        );
        assert_eq!(
            runner.sends.lock().unwrap().len(),
            1,
            "a queued steer was resent"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn queued_send_status_paused_stays_pending_until_delivery() {
    let runner = ScriptedRunner::new(
        [
            pending(),
            json!({"state":"paused","run_id":"run-X","pause_reason":"restart"}),
            delivered("step", "run-X"),
        ],
        true,
    );
    let (scratch, runtime, consumer) = queued_worker(&runner).await;
    let executor = LlmRunnerEffectExecutor::new(
        consumer.clone(),
        runtime.store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    let request = Arc::unwrap_or_clone(recorded(scratch.path()).request);
    consumer
        .raw_send_requests
        .lock()
        .await
        .entry((scratch.path().to_owned(), "worker".into()))
        .or_default()
        .insert(
            "send-S".into(),
            RawSendRequest {
                input: request.clone(),
                wire: request,
            },
        );
    executor.follow_queued_sends("worker").await.unwrap();
    let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
    let state = parse_run_state(&task);
    assert_eq!(state.queued_send_ids, ["send-S"]);
    assert_eq!(state.queued_submission_ids, ["sub-not-a-run"]);
    assert!(state.unknown_send_ids.is_empty());
    assert!(consumer
        .pending_raw_send(scratch.path(), "worker", "send-S")
        .await
        .is_some());
    tokio::time::advance(Duration::from_secs(1)).await;
    executor.follow_queued_sends("worker").await.unwrap();
    let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert!(state.queued_send_ids.is_empty());
    assert!(state.queued_submission_ids.is_empty());
    assert_eq!(runner.statuses.lock().unwrap().len(), 2);
}

async fn assert_not_delivered(reason: &str) {
    let runner = ScriptedRunner::new([pending(), json!({"state":reason})], false);
    let (scratch, runtime, consumer) = queued_worker(&runner).await;
    let executor = LlmRunnerEffectExecutor::new(
        consumer,
        runtime.store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    executor.follow_queued_sends("worker").await.unwrap();
    let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert!(state.queued_send_ids.is_empty() && state.queued_submission_ids.is_empty());
    let replay = &state.pending_steers["send-S"];
    assert!(replay.replaying);
    assert_ne!(replay.request["send_id"], "send-S");
    assert!(
        replay.request.get("delivery").is_none(),
        "not delivered is re-armed as a fresh queued admission"
    );
    assert!(runner.run_reads.lock().unwrap().is_empty());
}

#[tokio::test]
async fn queued_retracted_is_not_delivered_and_rearmed() {
    assert_not_delivered("retracted").await;
}
#[tokio::test]
async fn queued_superseded_is_not_delivered_and_rearmed() {
    assert_not_delivered("superseded").await;
}
#[tokio::test]
async fn queued_expired_is_not_delivered_and_rearmed() {
    assert_not_delivered("expired").await;
}

#[tokio::test]
async fn queued_resend_is_answered_from_wal_after_broca_restart() {
    let runner = ScriptedRunner::new([pending()], false);
    let (scratch, runtime, _) = queued_worker(&runner).await;
    let path = scratch.path().join("broca-receipt.json");
    std::fs::write(
        &path,
        include_str!("../../../../prefrontal-core-module/tests/fixtures/broca/send_reply.ordered_resend_step.json")
            .replace("@RUN_ID@", "run-X"),
    )
    .unwrap();
    runner.replies.lock().unwrap().clear();
    *runner.wal.lock().unwrap() = Some(path);
    let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
    let (status, snapshot) = runtime
        .work
        .llm_runner_status_snapshot_for_task(runtime.work_context().ports, &task, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, CanonicalStatus::Idle);
    assert_eq!(snapshot.run_id.as_deref(), Some("run-X"));
    assert_eq!(runner.sends.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn run_event_promotes_queued_send_without_a_resend() {
    let runner = ScriptedRunner::new([pending()], false);
    let (_scratch, runtime, _) = queued_worker(&runner).await;
    let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
    let mut state = parse_run_state(&task);
    assert!(state.observe_run("run-R", Some(HarnessRunObservation::Active)));
    state.observe_run("run-R", Some(HarnessRunObservation::Completed));
    runtime
        .store
        .set_task_substrate_run_json(
            "bg_scope_refusal",
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
    let (status, snapshot) = runtime
        .work
        .llm_runner_status_snapshot_for_task(runtime.work_context().ports, &task, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, CanonicalStatus::Idle);
    assert_eq!(snapshot.run_id.as_deref(), Some("run-R"));
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn raw_call_first_send_has_no_delivery_list_or_steer() {
    let runner = ScriptedRunner::new(
        [delivered("turn", "run-R"), delivered("turn", "run-R")],
        false,
    );
    let consumer = runner.consumer();
    let root = Path::new("/raw-call");
    consumer
        .raw_call(
            root,
            "sidekick-first",
            OP_SESSION_SEND,
            json!({"send_id":"first","prompt":"start","delivery":"steer"}),
        )
        .await
        .unwrap();
    consumer
        .raw_call(
            root,
            "sidekick-first",
            OP_SESSION_SEND,
            json!({"send_id":"second","prompt":"continue","delivery":"steer"}),
        )
        .await
        .unwrap();
    let sends = runner.sends.lock().unwrap();
    assert!(
        sends[0].get("delivery").is_none(),
        "first send must open a session as a plain queue: {}",
        sends[0]
    );
    assert_eq!(
        sends[1]["delivery"],
        json!(["steer", "idle_start"]),
        "ordered delivery is enabled after the first send"
    );
}

#[tokio::test(start_paused = true)]
async fn send_not_delivered_v1_01_02_follower_uses_send_id_without_a_run_id() {
    use crate::llm_runner_consumer::send_terminal_0853_tests::send_not_delivered_v1_tests::sample;
    let runner = ScriptedRunner::new([sample("01"), sample("02")], true);
    let consumer = runner.consumer();
    let response = consumer
        .follow_send(Path::new("/status"), "worker", "never-handed", None, None)
        .await
        .unwrap();
    assert_eq!(
        response,
        LlmRunnerSendResponse::NotDelivered {
            reason: "handover_failed".into()
        }
    );
    assert_eq!(
        &*runner.statuses.lock().unwrap(),
        &[
            json!({"send_id":"never-handed"}),
            json!({"send_id":"never-handed"})
        ]
    );
    assert!(runner.run_reads.lock().unwrap().is_empty());
    assert!(runner.sends.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn antigravity_pending_without_id_is_followed_without_retract() {
    let captured: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/thalamus-reader-checks/antigravity-app-readers-v1/session-send-with-readers.json"
    )).unwrap();
    let runner = ScriptedRunner::new(
        [
            captured["answer"].clone(),
            captured["answer"].clone(),
            delivered("turn", "run-R"),
        ],
        true,
    );
    runner
        .no_retract
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let consumer = non_broca_consumer(&runner);
    let root = Path::new("/status");
    let bytes = consumer
        .send_call(
            root,
            "worker",
            None,
            OP_SESSION_SEND,
            captured["request"].clone(),
        )
        .await
        .unwrap();
    let reply: LlmRunnerSendResponse = parse_envelope(OP_SESSION_SEND, &bytes).unwrap();
    assert!(matches!(
        reply,
        LlmRunnerSendResponse::Pending {
            submission_id: None,
            ..
        }
    ));
    assert!(crate::llm_runner_consumer::SendStopTarget::from_response(reply.clone()).is_none());
    let mut state = LlmRunnerRunState::default();
    state.record_send_reply("readers-sample", SendDelivery::Queue, reply);
    assert_eq!(state.queued_send_ids, ["readers-sample"]);
    assert!(state.queued_submission_ids.is_empty());
    assert!(state.send_submissions.is_empty());
    assert!(state.latest_run_id.is_none());
    let response = consumer
        .follow_send(root, "worker", "readers-sample", None, None)
        .await
        .unwrap();
    assert_eq!(response.run_id(), Some("run-R"));
    assert_eq!(
        &*runner.statuses.lock().unwrap(),
        &[
            json!({"send_id":"readers-sample"}),
            json!({"send_id":"readers-sample"})
        ]
    );
    assert!(runner.retracts.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn send_status_pending_then_joined_run_uses_only_send_id() {
    let runner = ScriptedRunner::new([pending(), delivered("step", "run-X")], true);
    let consumer = runner.consumer();
    let response = consumer
        .follow_send(Path::new("/status"), "worker", "send-S", None, None)
        .await
        .unwrap();
    assert_eq!(response.run_id(), Some("run-X"));
    assert_eq!(
        &*runner.statuses.lock().unwrap(),
        &[json!({"send_id":"send-S"}), json!({"send_id":"send-S"})]
    );
    assert!(runner.sends.lock().unwrap().is_empty());
}

#[tokio::test]
async fn send_status_unknown_delivery_with_run_stays_unknown() {
    let runner = ScriptedRunner::new(
        [
            json!({"state":"finished","run_id":"run-X","reason":"completed","delivered":{"as":"unknown"}}),
        ],
        true,
    );
    let response = runner
        .consumer()
        .follow_send(Path::new("/status"), "worker", "send-S", None, None)
        .await
        .unwrap();
    assert_eq!(response, LlmRunnerSendResponse::Unknown);
    assert_eq!(response.run_id(), None);
    assert!(runner.sends.lock().unwrap().is_empty());
}

#[tokio::test]
async fn send_status_unknown_without_run_does_not_rearm_or_resend() {
    let runner = ScriptedRunner::new(
        [
            pending(),
            json!({"state":"finished","delivered":{"as":"unknown"}}),
            json!({"error":"unknown_send"}),
        ],
        true,
    );
    let (scratch, runtime, consumer) = queued_worker(&runner).await;
    let executor = LlmRunnerEffectExecutor::new(
        consumer,
        runtime.store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    executor.follow_queued_sends("worker").await.unwrap();
    executor.follow_queued_sends("worker").await.unwrap();
    let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert!(state.unknown_send_ids.contains("send-S"));
    assert_eq!(state.queued_send_ids, vec!["send-S"]);
    assert!(
        state.pending_steers.is_empty(),
        "unknown delivery is not proof of non-delivery"
    );
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
    assert_eq!(runner.statuses.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn send_status_unknown_send_after_admission_stays_unknown() {
    let runner = ScriptedRunner::new([pending(), json!({"error":"unknown_send"})], true);
    let (scratch, runtime, consumer) = queued_worker(&runner).await;
    let executor = LlmRunnerEffectExecutor::new(
        consumer,
        runtime.store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    executor.follow_queued_sends("worker").await.unwrap();
    let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert_eq!(state.queued_send_ids, vec!["send-S"]);
    assert!(state.unknown_send_ids.contains("send-S"));
    assert!(state.pending_steers.is_empty());
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
}

fn mark_queued_send_unknown(runtime: &crate::manager_runtime::ManagerRuntime) {
    let mut state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    state.active_run_id = None;
    state.latest_run_id = Some("run-R".into());
    state.unknown_send_ids.insert("send-S".into());
    runtime
        .store
        .set_task_substrate_run_json(
            "bg_scope_refusal",
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
}

#[tokio::test]
async fn unknown_queued_send_delivered_step_is_resolved_read_only() {
    let runner = ScriptedRunner::new(
        [
            pending(),
            json!({"state":"active","run_id":"run-X",
        "delivered":{"as":"step","ref":"run-X"}}),
        ],
        true,
    );
    let (scratch, runtime, consumer) = queued_worker(&runner).await;
    mark_queued_send_unknown(&runtime);
    let executor = LlmRunnerEffectExecutor::new(
        consumer,
        runtime.store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    executor.follow_queued_sends("worker").await.unwrap();
    let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert!(state.unknown_send_ids.is_empty());
    assert!(state.queued_send_ids.is_empty() && state.queued_submission_ids.is_empty());
    assert!(state.completed_steers.contains(&"send-S".into()));
    assert_eq!(state.latest_run_id.as_deref(), Some("run-R"));
    assert_eq!(state.active_run_id, None);
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
    assert_eq!(
        &*runner.statuses.lock().unwrap(),
        &[json!({"send_id":"send-S"})]
    );
    assert!(runner.run_reads.lock().unwrap().is_empty());
}

#[tokio::test]
async fn restart_pause_keeps_queued_unknown_send_read_only_with_or_without_delivery_proof() {
    for (reply, _, delivered) in restart_samples::send_cases() {
        let runner = ScriptedRunner::new([pending(), reply], true);
        let (scratch, runtime, consumer) = queued_worker(&runner).await;
        mark_queued_send_unknown(&runtime);
        let executor = LlmRunnerEffectExecutor::new(
            consumer,
            runtime.store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        executor.follow_queued_sends("worker").await.unwrap();
        let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert_eq!(state.unknown_send_ids.contains("send-S"), !delivered);
        assert_eq!(
            state.queued_send_ids.iter().any(|id| id == "send-S"),
            !delivered
        );
        assert_eq!(
            state.completed_steers.iter().any(|id| id == "send-S"),
            delivered
        );
        assert!(state.pending_steers.is_empty());
        assert_eq!(runner.sends.lock().unwrap().len(), 1);
        assert_eq!(
            &*runner.statuses.lock().unwrap(),
            &[json!({"send_id":"send-S"})]
        );
    }
}

#[tokio::test]
async fn unknown_queued_send_provisional_status_resolves_without_resend() {
    let runner = ScriptedRunner::new(
        [
            pending(),
            json!({"state":"completed",
        "delivered":{"as":"step","ref":"run-X"}}),
        ],
        false,
    );
    let (scratch, runtime, consumer) = queued_worker(&runner).await;
    mark_queued_send_unknown(&runtime);
    let submission = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap())
        .send_submissions["send-S"]
        .clone();
    let executor = LlmRunnerEffectExecutor::new(
        consumer,
        runtime.store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    executor.follow_queued_sends("worker").await.unwrap();
    let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert!(state.unknown_send_ids.is_empty());
    assert!(state.queued_send_ids.is_empty() && state.send_submissions.is_empty());
    assert_eq!(state.latest_run_id.as_deref(), Some("run-R"));
    assert_eq!(state.active_run_id, None);
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
    assert_eq!(&*runner.run_reads.lock().unwrap(), &[submission]);
}

#[tokio::test]
async fn unknown_queued_pending_admission_remains_unknown_but_completed_run_is_idle() {
    let runner = ScriptedRunner::new([pending(), pending()], true);
    let (_scratch, runtime, _) = queued_worker(&runner).await;
    mark_queued_send_unknown(&runtime);
    let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
    let (status, snapshot) = runtime
        .work
        .llm_runner_status_snapshot_for_task(runtime.work_context().ports, &task, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, CanonicalStatus::Idle);
    assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Completed));
    assert_eq!(snapshot.run_id.as_deref(), Some("run-R"));
    let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert!(state.unknown_send_ids.contains("send-S"));
    assert_eq!(state.queued_send_ids, vec!["send-S"]);
    let mut observed = state.clone();
    assert!(!observed.observe_run("run-R", Some(HarnessRunObservation::Interrupted)));
    assert!(observed.observe_run("run-R", Some(HarnessRunObservation::Completed)));
    observed.unknown_send_ids.clear();
    assert!(!observed.observe_run("run-R", Some(HarnessRunObservation::Completed)));
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn unknown_queued_send_without_explicit_delivered_evidence_stays_unknown() {
    for reply in [
        json!({"state":"active", "run_id":"run-X"}),
        json!({"state":"completed", "run_id":"run-X", "delivered":{"as":"unknown", "ref":"run-X"}}),
        json!({"state":"completed", "delivered":{"as":"step"}}),
        json!({"error":"unknown_send"}),
    ] {
        let runner = ScriptedRunner::new([pending(), reply], true);
        let (scratch, runtime, consumer) = queued_worker(&runner).await;
        mark_queued_send_unknown(&runtime);
        let executor = LlmRunnerEffectExecutor::new(
            consumer,
            runtime.store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        executor.follow_queued_sends("worker").await.unwrap();
        let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert!(state.unknown_send_ids.contains("send-S"));
        assert_eq!(state.queued_send_ids, vec!["send-S"]);
        assert_eq!(state.latest_run_id.as_deref(), Some("run-R"));
        assert_eq!(runner.sends.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn recorded_continuation_send_retains_the_structured_account_refusal() {
    let detail = json!({
        "routing_code": "account_unservable",
        "routing_detail": {"reason": "candidates_disjoint"},
    });
    let runner = ScriptedRunner::new(
        [
            json!({"error": {"code": "account_selection_final", "message": "no account could serve", "detail": detail}}),
        ],
        true,
    );
    let consumer = runner.consumer();
    let root = Path::new("/refused");
    let error = consumer
        .send_recorded(root, "worker", &recorded(root))
        .await
        .unwrap_err();
    assert!(matches!(error,
        LlmRunnerConsumerError::Module { method, code, detail: Some(actual), .. }
        if method == OP_SESSION_SEND && code == "account_selection_final" && actual == detail
    ));
}

#[tokio::test]
async fn refused_send_follow_is_not_delivered_for_all_entry_points() {
    for status_advertised in [false, true] {
        for recorded_send in [false, true] {
            for frozen_follow in [false, true] {
                let runner = ScriptedRunner::new(
                    [
                        json!({"error":{"code":"account_selection_refused",
                "message":"reserve limited", "detail":{"class":"transient","retry_after_s":5090}}}),
                        json!({"error":"unknown_send"}),
                    ],
                    status_advertised,
                );
                let consumer = runner.consumer();
                let root = Path::new("/refused");
                let send = recorded(root);
                let frozen = send.request.to_string();
                let result = if recorded_send {
                    consumer.send_recorded(root, "worker", &send).await
                } else {
                    consumer.send_frozen(root, "worker", &frozen).await
                };
                assert!(result.is_err());
                let response = if frozen_follow {
                    consumer
                        .follow_frozen_send(root, "worker", &frozen)
                        .await
                        .unwrap()
                } else {
                    consumer
                        .follow_send(root, "worker", &send.send_id, Some(&send), None)
                        .await
                        .unwrap()
                };
                assert_eq!(
                    response,
                    LlmRunnerSendResponse::NotDelivered {
                        reason: "account_selection_refused".into()
                    }
                );
                assert_eq!(
                    serde_json::from_value::<LlmRunnerSendResponse>(
                        serde_json::to_value(&response).unwrap()
                    )
                    .unwrap(),
                    response
                );
                assert_eq!(runner.sends.lock().unwrap().len(), 1);
                assert!(runner.statuses.lock().unwrap().is_empty());
            }
        }
    }
}

#[tokio::test]
async fn resolved_send_evidence_is_released() {
    for recorded_send in [false, true] {
        for receipt in [
            json!({"state":"active","run_id":"run-X"}),
            json!({"state":"finished","run_id":"run-X","reason":"completed"}),
            json!({"state":"paused","run_id":"run-X","pause_reason":"auth"}),
            json!({"state":"expired"}),
        ] {
            let runner = ScriptedRunner::new([receipt], true);
            let consumer = runner.consumer();
            let root = Path::new("/resolved");
            let send = recorded(root);
            if recorded_send {
                consumer.send_recorded(root, "worker", &send).await.unwrap();
            } else {
                consumer
                    .send_frozen(root, "worker", &send.request.to_string())
                    .await
                    .unwrap();
            }
            assert!(
                consumer.send_evidence.lock().await.is_empty(),
                "resolved initial receipts must release admission evidence"
            );
        }
    }
    for receipt in [delivered("step", "run-X"), json!({"state":"expired"})] {
        let runner = ScriptedRunner::new([pending(), receipt], true);
        let consumer = runner.consumer();
        let root = Path::new("/resolved-follow");
        let send = recorded(root);
        consumer.send_recorded(root, "worker", &send).await.unwrap();
        assert_eq!(
            consumer.send_evidence.lock().await.len(),
            1,
            "pending admission still needs evidence"
        );
        consumer
            .follow_send(root, "worker", &send.send_id, Some(&send), None)
            .await
            .unwrap();
        assert!(
            consumer.send_evidence.lock().await.is_empty(),
            "resolved follow receipts must release admission evidence"
        );
    }
    let runner = ScriptedRunner::new([pending()], true);
    let consumer = runner.consumer();
    let root = Path::new("/resolved-event");
    let send = recorded(root);
    consumer.send_recorded(root, "worker", &send).await.unwrap();
    consumer
        .follow_send(root, "worker", &send.send_id, Some(&send), Some("run-X"))
        .await
        .unwrap();
    assert!(
        consumer.send_evidence.lock().await.is_empty(),
        "a delivery event also resolves the send"
    );
}

#[tokio::test]
async fn terminal_worker_releases_unresolved_send_evidence() {
    use crate::llm_runner_consumer::RawSendRequest;
    let scratch = prefrontal_test_support::ScratchDir::new("terminal-send-evidence");
    let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
        &scratch, "worker",
    );
    let runner = ScriptedRunner::new([pending()], true);
    let consumer =
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(runner)
            .with_worker_store(store);
    consumer
        .send_recorded(scratch.path(), "worker", &recorded(scratch.path()))
        .await
        .unwrap();
    for send_id in ["send-S", "poll-only-send"] {
        consumer.queued_send_polls.lock().unwrap().insert(
            (scratch.path().to_owned(), "worker".into(), send_id.into()),
            QueuedSendPoll {
                next_read: tokio::time::Instant::now() + Duration::from_secs(60),
                delay: Duration::from_secs(60),
                session_changes: 0,
            },
        );
    }
    for i in 0..64 {
        let input = json!({"send_id":format!("raw-{i}"),"prompt":"immutable"});
        consumer
            .raw_send_requests
            .lock()
            .await
            .entry((scratch.path().to_owned(), "worker".into()))
            .or_default()
            .insert(
                format!("raw-{i}"),
                RawSendRequest {
                    wire: input.clone(),
                    input,
                },
            );
    }
    consumer.prune_terminal_send_evidence().await.unwrap();
    assert_eq!(consumer.queued_send_polls.lock().unwrap().len(), 2);
    assert_eq!(
        consumer
            .raw_send_requests
            .lock()
            .await
            .values()
            .map(|sends| sends.len())
            .sum::<usize>(),
        64
    );
    assert_eq!(
        consumer.send_evidence.lock().await.len(),
        1,
        "a live owner's pending send is not evictable"
    );
    rusqlite::Connection::open(scratch.path().join("store.sqlite"))
        .unwrap()
        .execute(
            "UPDATE manager_task SET task_state='error' WHERE session_id='worker'",
            [],
        )
        .unwrap();
    consumer.prune_terminal_send_evidence().await.unwrap();
    assert!(consumer.queued_send_polls.lock().unwrap().is_empty());
    assert!(consumer.raw_send_requests.lock().await.is_empty());
    assert!(
        consumer.send_evidence.lock().await.is_empty(),
        "terminal owners no longer need admission evidence"
    );
}

#[tokio::test]
async fn begin_send_evidence_without_recorded_refusal_is_read_only() {
    let scratch = prefrontal_test_support::ScratchDir::new("send-evidence-read-only");
    let _writer = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
        &scratch, "worker",
    );
    let descriptor = prefrontal_core_store::dev_descriptor(
        "scope-refusal-latch",
        scratch.path().join("store.sqlite").to_string_lossy(),
    );
    let reader = Arc::new(AlfonsoCoreStore::open_read_only(&descriptor).unwrap());
    assert!(reader.is_read_only());
    let runner = ScriptedRunner::new([], true);
    let consumer =
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(runner)
            .with_worker_store(reader);
    for session in ["worker", "oneshot-test", "sidekick-test"] {
        assert!(!consumer
            .begin_send_evidence(scratch.path(), session, "send-new")
            .await
            .unwrap());
        assert!(
            consumer
                .begin_send_evidence(scratch.path(), session, "send-new")
                .await
                .unwrap(),
            "the in-memory retry still preserves ambiguity without a store write"
        );
    }
}

#[tokio::test]
async fn a_later_refusal_does_not_erase_an_earlier_accepted_send() {
    let runner = ScriptedRunner::new(
        [
            pending(),
            pending(),
            json!({"error":{"code":"account_selection_refused",
        "message":"reserve limited"}}),
            json!({"error":"unknown_send"}),
        ],
        true,
    );
    let consumer = runner.consumer();
    let root = Path::new("/accepted");
    let send = recorded(root);
    assert!(consumer
        .send_recorded(root, "worker", &send)
        .await
        .unwrap()
        .queued());
    consumer
        .send_evidence
        .lock()
        .await
        .extend((0..MAX_OPENED_SESSIONS).map(|i| {
            (
                (PathBuf::from("/z"), "worker".to_owned(), format!("old-{i}")),
                None,
            )
        }));
    let mut other = send.clone();
    other.send_id = "send-T".into();
    Arc::make_mut(&mut other.request)["send_id"] = json!(other.send_id);
    assert!(consumer
        .send_recorded(root, "worker", &other)
        .await
        .unwrap()
        .queued());
    assert!(consumer.send_recorded(root, "worker", &send).await.is_err());
    assert_eq!(
        consumer
            .follow_send(root, "worker", &send.send_id, Some(&send), None)
            .await
            .unwrap(),
        LlmRunnerSendResponse::Unknown
    );
    assert_eq!(runner.statuses.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn ambiguous_send_follow_stays_unknown_on_unknown_send() {
    let runner = ScriptedRunner::new(
        [
            json!({"error":"outcome_unknown"}),
            json!({"error":"unknown_send"}),
        ],
        true,
    );
    let consumer = runner.consumer();
    let root = Path::new("/ambiguous");
    let send = recorded(root);
    assert!(consumer
        .send_frozen(root, "worker", &send.request.to_string())
        .await
        .is_err());
    assert_eq!(
        consumer
            .follow_send(root, "worker", &send.send_id, Some(&send), None)
            .await
            .unwrap(),
        LlmRunnerSendResponse::Unknown
    );
    assert_eq!(runner.statuses.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn scripted_resend_turn_receipt_follows_rendering_run_not_original_joined_run() {
    // Scripted contract case, not a producer golden: the steer joined run-X,
    // but only a later run-R rendered it. The retry retains run-X's outcome.
    let receipt = json!({
        "state": "finished",
        "run_id": "run-X",
        "reason": "cancelled",
        "delivered": {"as": "turn", "ref": "run-R"}
    });
    assert_worker_settles(ScriptedRunner::new([pending(), receipt], false), "run-R").await;
}

#[test]
fn pinned_broca_provisional_and_ordered_resend_goldens_decode() {
    use sha2::{Digest, Sha256};
    let fixtures = [
        (
            include_bytes!("../../../../prefrontal-core-module/tests/fixtures/broca/run_status.provisional_pending.json")
                .as_slice(),
            "0e80bc529e21a1bf66c6062ba59928fcffd4621a670c95458e3efa5f107bc429",
            false,
        ),
        (
            include_bytes!(
                "../../../../prefrontal-core-module/tests/fixtures/broca/run_status.provisional_delivered_steer.json"
            )
            .as_slice(),
            "d9348a37201eaf86cc615f4982b634391daa0bbc1f6ed33b60ef88e7273cb1d0",
            false,
        ),
        (
            include_bytes!("../../../../prefrontal-core-module/tests/fixtures/broca/run_status.provisional_started.json")
                .as_slice(),
            "c4bab9d05e902ee16f6618a0409266496fa8df6157475304c4b6c15391aae729",
            false,
        ),
        (
            include_bytes!("../../../../prefrontal-core-module/tests/fixtures/broca/send_reply.ordered_resend_step.json")
                .as_slice(),
            "0f485d2d805dc278bf7347c049c13bd814cf0823d8225360eed84220d55ed6f9",
            true,
        ),
        (
            include_bytes!("../../../../prefrontal-core-module/tests/fixtures/broca/send_reply.ordered_resend_turn.json")
                .as_slice(),
            "94c7d0845aad4b41456e19a9019b7493801cd068ee2b2ee94478d6b39bb48e8c",
            true,
        ),
    ];
    for (bytes, hash, send) in fixtures {
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash);
        if send {
            let response: LlmRunnerSendResponse = parse_envelope(OP_SESSION_SEND, bytes).unwrap();
            assert_eq!(
                response,
                LlmRunnerSendResponse::Finished {
                    run_id: "@RUN_ID@".into(),
                    reason: "completed".into()
                }
            );
        } else {
            let value: Value = serde_json::from_slice(bytes).unwrap();
            let status = decode_run_status_reply_for_test(value["result"].clone());
            assert!(matches!(
                status.state,
                Some(LlmRunnerLineageRunState::Unrecognized | LlmRunnerLineageRunState::Completed)
            ));
            if status.state == Some(LlmRunnerLineageRunState::Unrecognized) {
                assert!(matches!(
                    map_status_snapshot(&status, false),
                    CanonicalStatus::Waiting { .. }
                ));
            }
        }
    }
    assert_eq!(
        decode_send_reply_for_test(br#"{"result":{"state":"future_state","novel":true}}"#).unwrap(),
        LlmRunnerSendResponse::Unknown
    );
}

#[tokio::test]
async fn oneshot_unknown_delivery_with_run_records_unknown_without_following() {
    let runner = ScriptedRunner::new(
        [json!({"state":"active", "run_id":"run-X", "delivered":{"as":"unknown"}})],
        false,
    );
    let runtime =
        crate::runtime_tests::runner::llm_runner_consumer::one_shot_runtime_with_transport(
            runner.clone(),
        );
    let outcome = runtime
        .llm_oneshot(
            crate::runtime_tests::runner::llm_runner_consumer::oneshot_params(),
            std::future::pending::<()>(),
        )
        .await;
    let crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Emit(value) = outcome else {
        panic!("unexpected cancellation");
    };
    assert_eq!(value["error"]["code"], "outcome_unknown");
    assert_eq!(runner.sends.lock().unwrap().len(), 1);
    assert!(runner.run_reads.lock().unwrap().is_empty());
    assert!(runner.statuses.lock().unwrap().is_empty());
}

#[tokio::test]
async fn worker_steer_unknown_delivery_is_durable_and_never_resent() {
    use crate::effect_dispatch::EffectExecutor;
    let runner = ScriptedRunner::new(
        [
            pending(),
            json!({"state":"active", "run_id":"run-X", "delivered":{"as":"unknown"}}),
        ],
        false,
    );
    let (scratch, runtime, consumer) = queued_worker(&runner).await;
    let executor = LlmRunnerEffectExecutor::new(
        consumer,
        runtime.store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    executor.follow_queued_sends("worker").await.unwrap();
    let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
    assert!(state.unknown_send_ids.contains("send-S"));
    assert!(state.pending_steers.is_empty());
    let restarted = LlmRunnerEffectExecutor::new(
        runner.consumer(),
        runtime.store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    restarted.follow_queued_sends("worker").await.unwrap();
    let (outcome, _) = restarted.execute_effect("send-S", "prompt_session", json!({"target_session_id":"worker", "prompt":"keep working", "model":{"provider":"xai","model":"grok-test"}, "substrate_send_delivery":"steer"}), None).await.unwrap();
    assert_eq!(outcome, DispatchOutcome::OutcomeUnknown);
    assert_eq!(
        runner.sends.lock().unwrap().len(),
        2,
        "only initial send and the pre-unknown follow-up"
    );
    assert_eq!(&*runner.run_reads.lock().unwrap(), &["sub-not-a-run"]);
}

#[tokio::test]
async fn resolved_raw_sends_release_every_request_body() {
    let runner = ScriptedRunner::new(
        [
            json!({"state":"active","run_id":"run-X"}),
            delivered("turn", "run-R"),
            json!({"state":"retracted"}),
            json!({"state":"superseded"}),
            json!({"state":"expired"}),
            json!({"state":"active","run_id":"run-X","delivered":{"as":"unknown"}}),
        ],
        false,
    );
    let consumer = runner.consumer();
    for send in 0..6 {
        consumer
            .raw_call(
                Path::new("/resolved"),
                "long-lived",
                OP_SESSION_SEND,
                json!({"send_id":format!("s-{send}"),"prompt":"x".repeat(128 * 1024)}),
            )
            .await
            .unwrap();
        assert!(
            consumer.raw_send_requests.lock().await.is_empty(),
            "resolved send {send} retained its prompt"
        );
    }
}

#[tokio::test]
async fn many_sessions_keep_only_unresolved_raw_requests() {
    let runner = ScriptedRunner::new(
        (0..128)
            .map(|_| pending())
            .chain((0..128).map(|_| delivered("turn", "run-R"))),
        false,
    );
    let consumer = runner.consumer();
    for session in 0..128 {
        consumer
            .raw_call(
                Path::new("/many"),
                &format!("session-{session}"),
                OP_SESSION_SEND,
                json!({"send_id":"s","prompt":"pending"}),
            )
            .await
            .unwrap();
    }
    {
        let sessions = consumer.raw_send_requests.lock().await;
        assert_eq!(sessions.len(), 128);
        assert!(sessions.values().all(|sends| sends.len() == 1));
    }
    for session in 0..128 {
        consumer
            .follow_send(
                Path::new("/many"),
                &format!("session-{session}"),
                "s",
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(consumer.raw_send_requests.lock().await.len(), 127 - session);
    }
}

#[tokio::test]
async fn raw_call_after_core_restart_uses_durable_session_baseline() {
    let runner = ScriptedRunner::new(
        [delivered("turn", "run-R"), delivered("step", "run-X")],
        false,
    );
    let root = Path::new("/restart");
    runner
        .consumer()
        .raw_call(
            root,
            "continuous",
            OP_SESSION_SEND,
            json!({"send_id":"first","prompt":"open"}),
        )
        .await
        .unwrap();
    let restarted = runner.consumer();
    assert!(restarted.raw_send_requests.lock().await.is_empty());
    assert!(restarted
        .opened_sessions
        .lock()
        .unwrap()
        .sessions
        .is_empty());
    restarted
        .raw_call(
            root,
            "continuous",
            OP_SESSION_SEND,
            json!({"send_id":"second","prompt":"continue","delivery":"steer"}),
        )
        .await
        .unwrap();
    let sends = runner.sends.lock().unwrap();
    assert!(sends[0].get("delivery").is_none());
    assert_eq!(
        sends[1]["delivery"],
        json!(["steer", "idle_start"]),
        "a process restart must not turn an existing session into an opener"
    );
    assert!(restarted.raw_send_requests.lock().await.is_empty());
    assert_eq!(
        runner
            .baseline_reads
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
}

#[tokio::test]
async fn repeated_raw_sends_query_session_baseline_at_most_once() {
    for already_open in [false, true] {
        let root = Path::new("/baseline-census");
        let session = "continuous-session";
        let runner = ScriptedRunner::new((0..16).map(|_| delivered("turn", "run-R")), false);
        if already_open {
            let identity = bind_identity(root, session);
            runner
                .admitted_sessions
                .lock()
                .unwrap()
                .insert(identity.session);
        }
        let consumer = runner.consumer();
        for send in 0..16 {
            consumer
                .raw_call(
                    root,
                    session,
                    OP_SESSION_SEND,
                    json!({"send_id":format!("send-{send}"),"prompt":"continue"}),
                )
                .await
                .unwrap();
        }
        assert_eq!(runner.sends.lock().unwrap().len(), 16);
        assert_eq!(runner.baseline_reads.load(std::sync::atomic::Ordering::SeqCst), 1,
            "a baseline or delivered send proves this session stays opened; already_open={already_open}");
    }
}

#[tokio::test]
async fn fresh_oneshot_skips_baseline_and_strips_opening_metadata() {
    let runner = ScriptedRunner::new([delivered("turn", "run-R")], false);
    let runtime =
        crate::runtime_tests::runner::llm_runner_consumer::one_shot_runtime_with_transport(
            runner.clone(),
        );
    let outcome = runtime
        .llm_oneshot(
            crate::runtime_tests::runner::llm_runner_consumer::oneshot_params(),
            std::future::pending::<()>(),
        )
        .await;
    let crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Emit(value) = outcome else {
        panic!("unexpected cancellation");
    };
    assert_eq!(value["text"], "answer");
    assert_eq!(
        runner
            .baseline_reads
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    let sends = runner.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    assert!(sends[0].get("delivery").is_none());
    assert!(sends[0].get(RAW_OPENS_SESSION_KEY).is_none());
}

#[test]
fn opened_session_lru_is_bounded_and_preserves_recently_used_sessions() {
    let mut sessions = OpenedSessions::default();
    let key = |id: usize| (PathBuf::from("/lru"), format!("session-{id}"));
    for id in 0..MAX_OPENED_SESSIONS {
        sessions.remember(key(id));
    }
    assert!(sessions.contains(&key(0)));
    sessions.remember(key(MAX_OPENED_SESSIONS));
    assert_eq!(sessions.sessions.len(), MAX_OPENED_SESSIONS);
    assert_eq!(sessions.recency.len(), MAX_OPENED_SESSIONS);
    assert!(sessions.contains(&key(0)));
    assert!(
        !sessions.contains(&key(1)),
        "the oldest untouched session must be evicted"
    );
}

#[tokio::test]
async fn closing_ephemeral_routes_forgets_the_opened_session() {
    let runner = ScriptedRunner::new([delivered("turn", "run-R")], false);
    let consumer = runner.consumer();
    let root = Path::new("/ephemeral");
    consumer
        .raw_call(
            root,
            "ephemeral-session",
            OP_SESSION_SEND,
            json!({"send_id":"s", "prompt":"run"}),
        )
        .await
        .unwrap();
    assert!(consumer
        .opened_sessions
        .lock()
        .unwrap()
        .contains(&(root.to_owned(), "ephemeral-session".into())));
    consumer
        .close_ephemeral_routes(root, bind_identity(root, "ephemeral-session"))
        .await;
    assert!(consumer.opened_sessions.lock().unwrap().sessions.is_empty());
    assert!(consumer.opened_sessions.lock().unwrap().recency.is_empty());
}

#[tokio::test]
async fn unknown_receipt_does_not_mark_a_session_opened() {
    let runner = ScriptedRunner::new(
        [json!({"state":"active","run_id":"context-only","delivered":{"as":"unknown"}})],
        false,
    );
    let consumer = runner.consumer();
    consumer
        .raw_call(
            Path::new("/unknown-opened"),
            "session",
            OP_SESSION_SEND,
            json!({"send_id":"s", "prompt":"run"}),
        )
        .await
        .unwrap();
    assert!(consumer.opened_sessions.lock().unwrap().sessions.is_empty());
}

#[tokio::test]
async fn closed_ephemeral_session_releases_unknown_send_evidence() {
    let root = Path::new("/closed-ephemeral");
    let runner = ScriptedRunner::new([json!({"state":"unknown"})], true);
    let consumer = runner.consumer();
    consumer
        .send_frozen(root, "oneshot-closed", &recorded(root).request.to_string())
        .await
        .unwrap();
    assert_eq!(
        consumer.send_evidence.lock().await.len(),
        1,
        "unknown delivery must remain protected until the owner ends"
    );
    consumer.queued_send_polls.lock().unwrap().insert(
        (root.to_owned(), "oneshot-closed".into(), "send-S".into()),
        QueuedSendPoll {
            next_read: tokio::time::Instant::now() + Duration::from_secs(60),
            delay: Duration::from_secs(60),
            session_changes: 0,
        },
    );
    consumer
        .close_ephemeral_routes(root, bind_identity(root, "oneshot-closed"))
        .await;
    assert!(consumer.send_evidence.lock().await.is_empty());
    assert!(consumer.queued_send_polls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn evicted_opened_session_is_rechecked_without_becoming_an_opener() {
    let root = Path::new("/evicted");
    let runner = ScriptedRunner::new(
        [delivered("turn", "run-R"), delivered("step", "run-X")],
        false,
    );
    let consumer = runner.consumer();
    consumer
        .raw_call(
            root,
            "existing",
            OP_SESSION_SEND,
            json!({"send_id":"first", "prompt":"open"}),
        )
        .await
        .unwrap();
    {
        let mut opened = consumer.opened_sessions.lock().unwrap();
        for id in 0..MAX_OPENED_SESSIONS {
            opened.remember((root.to_owned(), format!("other-{id}")));
        }
        assert!(!opened.contains(&(root.to_owned(), "existing".into())));
    }
    consumer
        .raw_call(
            root,
            "existing",
            OP_SESSION_SEND,
            json!({"send_id":"second", "prompt":"continue", "delivery":"steer"}),
        )
        .await
        .unwrap();
    assert_eq!(
        runner
            .baseline_reads
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    assert_eq!(
        runner.sends.lock().unwrap()[1]["delivery"],
        json!(["steer", "idle_start"])
    );
}

#[tokio::test]
async fn ready_baseline_is_remembered_even_before_a_send_is_dispatched() {
    let root = Path::new("/ready-baseline");
    let session = "existing";
    let runner = ScriptedRunner::new([], false);
    let identity = bind_identity(root, session);
    runner
        .admitted_sessions
        .lock()
        .unwrap()
        .insert(identity.session);
    let consumer = runner.consumer();
    for send in 0..2 {
        consumer
            .prepare_raw_send(
                root,
                session,
                json!({"send_id":format!("s-{send}"),"prompt":"continue"}),
            )
            .await
            .unwrap();
    }
    assert_eq!(
        runner
            .baseline_reads
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert!(runner.sends.lock().unwrap().is_empty());
}

#[tokio::test]
async fn continuity_baseline_read_avoids_an_extra_send_preparation_query() {
    let root = Path::new("/continuity-baseline");
    let session = "existing";
    let runner = ScriptedRunner::new([delivered("turn", "run-R")], false);
    let identity = bind_identity(root, session);
    runner
        .admitted_sessions
        .lock()
        .unwrap()
        .insert(identity.session);
    let consumer = runner.consumer();
    consumer
        .session_baseline(root, session, None)
        .await
        .unwrap();
    consumer
        .raw_call(
            root,
            session,
            OP_SESSION_SEND,
            json!({"send_id":"s", "prompt":"continue"}),
        )
        .await
        .unwrap();
    assert_eq!(
        runner
            .baseline_reads
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

#[tokio::test]
async fn failed_folded_admission_keeps_constituents_and_carrier_without_delivery_proof() {
    use crate::broca_queued_refusal_samples::sample;
    for unknown in [false, true] {
        let runner = ScriptedRunner::new(
            [
                sample("before.send.status.json"),
                sample("after.send.status.json"),
            ],
            true,
        );
        *runner.run_status_reply.lock().unwrap() = Some(sample("after.run.status.json"));
        let (scratch, runtime, consumer) = queued_worker(&runner).await;
        let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
        let mut state = parse_run_state(&task);
        state
            .folded_sends
            .insert("earlier-owner-steer".into(), "send-S".into());
        state.folded_sends.insert("send-S".into(), "send-S".into());
        state.pending_steers.insert("earlier-owner-steer".into(), PendingSteer {
            request:json!({"send_id":"earlier-owner-steer","prompt":"retain this instruction"}),
            run_id:Some("old-run".into()), ..Default::default()
        });
        hold_worker_send(
            &mut state,
            "send-S",
            json!({"prompt":"frozen combined instructions"}),
        );
        if unknown {
            state.unknown_send_ids.insert("send-S".into());
        }
        runtime
            .store
            .set_task_substrate_run_json(
                "bg_scope_refusal",
                Some(&serde_json::to_string(&state).unwrap()),
                now_ms(),
            )
            .unwrap();
        let executor = LlmRunnerEffectExecutor::new(
            consumer,
            runtime.store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        executor.follow_queued_sends("worker").await.unwrap();
        let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert!(
            !state
                .completed_steers
                .contains(&"earlier-owner-steer".into()),
            "failed admission is not proof that folded instructions were delivered"
        );
        assert!(state.pending_steers.contains_key("earlier-owner-steer"));
        assert!(
            state
                .held_sends
                .iter()
                .any(|held| held.effect_id == "send-S"
                    && held.payload["prompt"] == "frozen combined instructions"),
            "keep the frozen carrier until positive delivery evidence or an owner retry"
        );
    }
}

#[test]
fn confirmed_rearmed_queue_retains_order_for_resume_folding() {
    let mut state = LlmRunnerRunState::default();
    for id in ["send-z-first", "send-a-second"] {
        let send = RecordedSend {
            send_id: id.into(),
            request: json!({"send_id":id,"prompt":id}).into(),
            project_root: None,
            scope: None,
        };
        state.queued_send_ids.push(id.into());
        state.rearm_not_delivered(
            id,
            &send,
            json!({"send_id":format!("replacement-{id}"),"prompt":id}),
        );
    }
    assert_eq!(
        state.steer_order,
        ["send-z-first", "send-a-second"],
        "rearmed sends must fold in original queue order, not map order"
    );
}

#[test]
fn failed_admission_preserves_retry_lineage_without_completing_folded_instructions() {
    let send = RecordedSend {
        send_id: "failed-opening".into(),
        request: json!({"send_id":"failed-opening","prompt":"frozen combined instructions", "route_decision_id":"original-route"}).into(),
        project_root: Some(PathBuf::from("/retry-root")),
        scope: None,
    };
    let mut state = LlmRunnerRunState {
        last_send: Some(send.clone()),
        ..Default::default()
    };
    state
        .folded_sends
        .insert("earlier-instruction".into(), "failed-opening".into());
    state
        .folded_sends
        .insert("failed-opening".into(), "failed-opening".into());
    state.pending_steers.insert(
        "earlier-instruction".into(),
        PendingSteer {
            request: json!({"send_id":"earlier-instruction","prompt":"retain this instruction"}),
            ..Default::default()
        },
    );
    hold_worker_send(
        &mut state,
        "failed-opening",
        json!({"prompt":"frozen combined instructions"}),
    );
    state.record_send_reply(
        "failed-opening",
        SendDelivery::Queue,
        LlmRunnerSendResponse::Finished {
            run_id: "refused-run".into(),
            reason: "error".into(),
        },
    );
    assert_eq!(state.run_sends.get("refused-run"), Some(&send),
        "the error run must retain its immutable admitting request so liveness can retry the same worker attempt");
    assert!(
        state.completed_steers.is_empty(),
        "retry lineage is not evidence of prompt delivery"
    );
    assert!(state.pending_steers.contains_key("earlier-instruction"));
    assert!(state
        .held_sends
        .iter()
        .any(|held| held.effect_id == "failed-opening"));
}

#[tokio::test]
async fn host_refused_direct_followup_is_terminal_and_not_rearmed() {
    use crate::effect_dispatch::EffectExecutor;
    for refusal in crate::llm_runner_consumer::send_terminal_0853_tests::host_refused_samples() {
        let runner = ScriptedRunner::new([refusal], true);
        let scratch = prefrontal_test_support::ScratchDir::new("host-refused-followup");
        let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
            &scratch, "worker",
        );
        let executor = LlmRunnerEffectExecutor::new(
            runner.consumer(),
            store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        let (outcome, _) = executor.execute_effect("send-S", "prompt_session",
            json!({"target_session_id":"worker", "parts":[{"type":"text","text":"keep working"}],
                "model":{"provider":"xai","model":"grok-test"}}), None).await.unwrap();
        assert!(
            matches!(outcome, DispatchOutcome::Terminal { error_code:Some(ref code), .. } if code == "host_refused"),
            "{outcome:?}"
        );
        let state = parse_run_state(&store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert!(state.pending_steers.is_empty());
        assert!(state.queued_send_ids.is_empty());
        assert_eq!(
            state.last_send_refusal.as_ref().unwrap().reason,
            "host_refused"
        );
        assert_eq!(runner.sends.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn host_refused_unknown_confirmation_and_queued_follow_never_rearm() {
    for unknown in [true, false] {
        let runner = ScriptedRunner::new(
            [
                pending(),
                crate::llm_runner_consumer::send_terminal_0853_tests::host_refused_samples()
                    .remove(0),
            ],
            true,
        );
        let (scratch, runtime, consumer) = queued_worker(&runner).await;
        let executor = LlmRunnerEffectExecutor::new(
            consumer,
            runtime.store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        if unknown {
            mark_queued_send_unknown(&runtime);
            let task = runtime.store.get_task("bg_scope_refusal").unwrap().unwrap();
            let mut state = parse_run_state(&task);
            for send in state
                .send_requests
                .values_mut()
                .chain(state.run_sends.values_mut())
                .chain(state.last_send.iter_mut())
            {
                Arc::make_mut(&mut send.request)
                    .as_object_mut()
                    .unwrap()
                    .remove("delivery");
            }
            let outcome = executor
                .confirm_unknown_send_landed(&task, "worker", "send-S", &mut state)
                .await
                .unwrap();
            assert!(
                matches!(outcome, Some(DispatchOutcome::Terminal { error_code:Some(ref code), .. }) if code == "host_refused")
            );
        } else {
            executor.follow_queued_sends("worker").await.unwrap();
        }
        let state = parse_run_state(&runtime.store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert!(state.pending_steers.is_empty());
        assert!(state.queued_send_ids.is_empty());
        assert!(state.unknown_send_ids.is_empty());
        assert_eq!(
            state.last_send_refusal.as_ref().unwrap().reason,
            "host_refused"
        );
        executor.follow_queued_sends("worker").await.unwrap();
        assert_eq!(runner.sends.lock().unwrap().len(), 1);
        assert_eq!(runner.statuses.lock().unwrap().len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn runner_send_early_worker_send_and_follow_do_not_start_an_allocated_run() {
    use crate::runner_send_early_samples as samples;
    for pending in samples::pending() {
        let runner = ScriptedRunner::new(
            [
                pending.value(),
                pending.value(),
                samples::sample("send-not-delivered-v4", "02"),
            ],
            true,
        );
        let scratch = prefrontal_test_support::ScratchDir::new("early-worker-send");
        let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
            &scratch, "worker",
        );
        let progress_before = store
            .get_task("bg_scope_refusal")
            .unwrap()
            .unwrap()
            .progress_json;
        let consumer = Arc::new(
            crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
                runner.clone(),
            )
            .with_worker_store(store.clone()),
        );
        let mut send = recorded(scratch.path());
        Arc::make_mut(&mut send.request)
            .as_object_mut()
            .unwrap()
            .remove("delivery");
        let response = consumer
            .send_frozen(scratch.path(), "worker", &send.request.to_string())
            .await
            .unwrap();
        assert!(
            matches!(response, LlmRunnerSendResponse::Pending { .. }),
            "{}/{}",
            pending.set,
            pending.file
        );
        let mut state = LlmRunnerRunState {
            last_send: Some(send),
            ..Default::default()
        };
        state.record_send_reply("send-S", SendDelivery::Queue, response);
        assert_eq!(state.queued_send_ids, ["send-S"]);
        assert!(state.active_run_id.is_none() && state.latest_run_id.is_none());
        assert!(state.run_sends.is_empty());
        assert!(state.mason_initial_started_at.is_none());
        assert!(consumer.opened_sessions.lock().unwrap().sessions.is_empty());
        let response = consumer
            .follow_send(
                scratch.path(),
                "worker",
                "send-S",
                state.last_send.as_ref(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            response,
            LlmRunnerSendResponse::NotDelivered {
                reason: "handover_failed".into()
            }
        );
        assert!(consumer.opened_sessions.lock().unwrap().sessions.is_empty());
        assert_eq!(
            *runner.statuses.lock().unwrap(),
            vec![json!({"send_id":"send-S"}); 2]
        );
        assert_eq!(runner.sends.lock().unwrap().len(), 1);
        assert!(runner.run_reads.lock().unwrap().is_empty());
        assert_eq!(
            store
                .get_task("bg_scope_refusal")
                .unwrap()
                .unwrap()
                .progress_json,
            progress_before,
            "pending acceptance must not start a durable stall watch"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn runner_send_early_worker_status_samples_use_the_send_id_not_the_allocated_run() {
    use crate::runner_send_early_samples::{self as samples, Outcome};
    for sample in samples::sends().filter(|sample| sample.outcome != Outcome::Pending) {
        let runner = ScriptedRunner::new([sample.value()], true);
        let consumer = runner.consumer();
        let reply = consumer
            .read_send_status_once(Path::new("/status"), "worker", None, "send-S")
            .await
            .unwrap()
            .unwrap();
        let LlmRunnerSendFollow::Reply(reply) = reply else {
            panic!("expected reply for {}", sample.file)
        };
        match sample.outcome {
            Outcome::Unknown => assert_eq!(reply.response, LlmRunnerSendResponse::Unknown),
            Outcome::NotDelivered => assert!(matches!(
                reply.response,
                LlmRunnerSendResponse::NotDelivered { .. }
            )),
            Outcome::Active => assert!(matches!(
                reply.response,
                LlmRunnerSendResponse::Active { .. }
            )),
            Outcome::Delivered => assert_eq!(reply.delivered, Some(LlmRunnerDeliveredAs::Turn)),
            _ => unreachable!(),
        }
        assert_eq!(
            *runner.statuses.lock().unwrap(),
            vec![json!({"send_id":"send-S"})]
        );
        assert!(runner.run_reads.lock().unwrap().is_empty());
        assert!(runner.sends.lock().unwrap().is_empty());
    }
}
#[test]
fn send_awaits_restart_wait_replies_decode_as_pending_until_the_run_starts() {
    use cortexkit_role_llm_runner::send::SendReply as ContractSendReply;
    use sha2::{Digest, Sha256};
    // send-awaits-v1: a send stored during Model Runner's restart drain stays
    // `pending` with `send_awaits: {party: "runner", reason: "runner_restart",
    // since_ms, deadline_ms}` on both `session.send` and `session.send_status`
    // until its run starts; the started replies carry no `send_awaits`.
    // `before/` is the unfixed build, `after/` the restart-wait build.
    struct Case {
        file: &'static str,
        method: &'static str,
        bytes: &'static [u8],
        hash: &'static str,
    }
    macro_rules! fixture {
        ($file:literal, $method:expr, $hash:literal) => {
            Case {
                file: $file,
                method: $method,
                bytes: include_bytes!(concat!(
                    "../../../../prefrontal-core-module/tests/fixtures/send-awaits-v1/",
                    $file
                ))
                .as_slice(),
                hash: $hash,
            }
        };
    }
    let send = crate::llm_runner_consumer::OP_SESSION_SEND;
    let status = cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS;
    let cases = [
        fixture!(
            "before/drain-send.json",
            send,
            "c7ffa8fd98b188067401949966f8626beac280c3ac72a7fbd07bf89ebed2a700"
        ),
        fixture!(
            "before/drain-send-status.json",
            status,
            "c7ffa8fd98b188067401949966f8626beac280c3ac72a7fbd07bf89ebed2a700"
        ),
        fixture!(
            "before/recovered-send.json",
            send,
            "c7ffa8fd98b188067401949966f8626beac280c3ac72a7fbd07bf89ebed2a700"
        ),
        fixture!(
            "before/recovered-send-status.json",
            status,
            "c7ffa8fd98b188067401949966f8626beac280c3ac72a7fbd07bf89ebed2a700"
        ),
        fixture!(
            "before/started-send.json",
            send,
            "cbc14d79c0a1bed16f917a32ace751aacbe3998c08295a7f711b8535e46c0b68"
        ),
        fixture!(
            "before/started-send-status.json",
            status,
            "4e678e06b95b29f6b362c5723812fb7aa7a610a54905acd3d5807c351bb23c86"
        ),
        fixture!(
            "after/drain-send.json",
            send,
            "874000e539293c0844d46e8735d0565a08c89facad196383d2aa14058d5d4dc3"
        ),
        fixture!(
            "after/drain-send-status.json",
            status,
            "874000e539293c0844d46e8735d0565a08c89facad196383d2aa14058d5d4dc3"
        ),
        fixture!(
            "after/recovered-send.json",
            send,
            "874000e539293c0844d46e8735d0565a08c89facad196383d2aa14058d5d4dc3"
        ),
        fixture!(
            "after/recovered-send-status.json",
            status,
            "874000e539293c0844d46e8735d0565a08c89facad196383d2aa14058d5d4dc3"
        ),
        fixture!(
            "after/started-send.json",
            send,
            "bf4e2fe4c13e14c0e50df66208a52d9c0f55bea6e2afaa1dd167294f4d982dce"
        ),
        fixture!(
            "after/started-send-status.json",
            status,
            "084a99d33cbfb010de3c8256c807bd72d996517045428df6a78e0040b4d118c4"
        ),
    ];
    let mut seen: std::collections::BTreeMap<&str, Value> = std::collections::BTreeMap::new();
    for case in &cases {
        assert_eq!(
            format!("{:x}", Sha256::digest(case.bytes)),
            case.hash,
            "{}",
            case.file
        );
        let raw: Value = serde_json::from_slice(case.bytes).unwrap();
        let result = &raw["result"];
        assert!(raw.get("result").is_some(), "{}", case.file);
        let pending = case.file.contains("drain") || case.file.contains("recovered");
        if pending {
            assert_eq!(result["state"], "pending", "{}", case.file);
            let submission = result["submission_id"].as_str().unwrap();
            assert!(!submission.is_empty(), "{}", case.file);
            // The drain write and the restarted process's read name the same
            // queued submission within a build.
            let key = if case.file.starts_with("before/") {
                "before-pending"
            } else {
                "after-pending"
            };
            match seen.get(key) {
                Some(first) => assert_eq!(
                    first["result"]["submission_id"].as_str(),
                    Some(submission),
                    "{}",
                    case.file
                ),
                None => {
                    seen.insert(key, raw.clone());
                }
            }
            if case.file.starts_with("after/") {
                let waits = &result["send_awaits"];
                assert_eq!(waits["party"], "runner", "{}", case.file);
                assert_eq!(waits["reason"], "runner_restart", "{}", case.file);
                let since = waits["since_ms"].as_i64().unwrap();
                let deadline = waits["deadline_ms"].as_i64().unwrap();
                assert_eq!(since, 1797191953751, "{}", case.file);
                assert_eq!(deadline, 1797192103748, "{}", case.file);
                assert!(deadline > since, "{}", case.file);
            } else {
                assert!(result.get("send_awaits").is_none(), "{}", case.file);
            }
        } else {
            assert_eq!(result["state"], "active", "{}", case.file);
            let run = result["run_id"].as_str().unwrap();
            assert!(!run.is_empty(), "{}", case.file);
            assert!(result.get("send_awaits").is_none(), "{}", case.file);
            let key = if case.file.starts_with("before/") {
                "before-started"
            } else {
                "after-started"
            };
            match seen.get(key) {
                Some(first) => assert_eq!(
                    first["result"]["run_id"].as_str(),
                    Some(run),
                    "{}",
                    case.file
                ),
                None => {
                    seen.insert(key, raw.clone());
                }
            }
        }
        // The pinned contract reader (0.10.22, without the `send_awaits`
        // type) must still decode the new member instead of failing on it.
        let contract: ContractSendReply =
            cortexkit_role_llm_runner::wire::read_reply(case.bytes).unwrap();
        assert_eq!(
            contract.state,
            result["state"].as_str().unwrap(),
            "{}",
            case.file
        );
        // Prefrontal's shared send decoder: the llm-runner consumer path.
        let reply = crate::llm_runner_consumer::decode_send_reply_envelope(case.method, case.bytes)
            .unwrap();
        assert!(reply.delivered.is_none(), "{}", case.file);
        // The first-send probe's resend path decodes the same reply without
        // its delivery receipt.
        let response: LlmRunnerSendResponse =
            crate::llm_runner_consumer::parse_envelope(case.method, case.bytes).unwrap();
        assert_eq!(reply.response, response, "{}", case.file);
        if pending {
            let submission = result["submission_id"].as_str().unwrap();
            let awaits = &result["send_awaits"];
            assert_eq!(
                reply.response,
                LlmRunnerSendResponse::Pending {
                    submission_id: Some(submission.into()),
                    send_awaits: (!awaits.is_null()).then(|| {
                        crate::llm_runner_consumer::RunnerSendWait {
                            party: "runner".into(),
                            reason: "runner_restart".into(),
                            since_ms: awaits["since_ms"].as_i64().unwrap(),
                            deadline_ms: awaits["deadline_ms"].as_i64().unwrap(),
                        }
                    }),
                },
                "{}",
                case.file
            );
            assert_eq!(
                contract.submission_id.as_deref(),
                Some(submission),
                "{}",
                case.file
            );
        } else {
            let run = result["run_id"].as_str().unwrap();
            assert_eq!(
                reply.response,
                LlmRunnerSendResponse::Active { run_id: run.into() },
                "{}",
                case.file
            );
            assert_eq!(contract.run_id.as_deref(), Some(run), "{}", case.file);
        }
        // The inbox delivery verdicts that decide whether a worker is
        // starting (runner head) or settled (first-send probe follow-up).
        assert_eq!(
            crate::inbox::broca::reply_verdict(&reply),
            crate::inbox::broca::BrocaVerdict::InCustody,
            "{}",
            case.file
        );
        let answer: Value =
            crate::llm_runner_consumer::parse_envelope(case.method, case.bytes).unwrap();
        assert!(
            matches!(
                crate::inbox::runner_head::verdict(&Ok(answer)),
                crate::inbox::runner_head::Verdict::Landed
            ),
            "{}",
            case.file
        );
    }
}
