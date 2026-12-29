//! The Broca worker adapter against Broca's real reply shapes: the pinned
//! ordered re-send receipt goldens and envelopes decoded by the consumer's own
//! send decoder, with real store transactions underneath.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
};
use prefrontal_base::runner_restart_resume_samples as restart_samples;
use prefrontal_core_module::inbox::broca::{
    follow_verdict, reply_verdict, send_error_verdict, BrocaVerdict, BrocaWire, BrocaWorkerAdapter,
    UnsentCause, STEER_IDLE_START, UNCONFIRMED_AFTER_SILENCE_MS,
};
use prefrontal_core_module::inbox::recovery::recover_on_boot;
use prefrontal_core_module::inbox::scheduler::{
    InboxAdapter, InboxObserver, InboxScheduler, TargetActivity, TargetKind,
};
use prefrontal_core_module::llm_runner_consumer::{
    decode_send_reply_envelope, LlmRunnerConsumerError, LlmRunnerDeliveredAs, LlmRunnerSendFollow,
    LlmRunnerSendReply, LlmRunnerSendResponse, RunPausedRefusal,
};
use prefrontal_core_store::{
    dev_descriptor, inbox::*, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::Connection;
use serde_json::{json, Value};

const TASK: &str = "worker";
const SESSION: &str = "worker-session";
const SECOND_TASK: &str = "worker-2";
const SECOND_SESSION: &str = "worker-session-2";
const STEP_GOLDEN: &[u8] = include_bytes!(
    "../../../prefrontal-core-module/tests/fixtures/broca/send_reply.ordered_resend_step.json"
);
const TURN_GOLDEN: &[u8] = include_bytes!(
    "../../../prefrontal-core-module/tests/fixtures/broca/send_reply.ordered_resend_turn.json"
);

/// A pinned golden with its `@RUN_ID@` placeholder filled in, decoded by the
/// consumer's send decoder.
fn golden(bytes: &[u8], run: &str) -> LlmRunnerSendReply {
    let text = std::str::from_utf8(bytes).unwrap().replace("@RUN_ID@", run);
    decode_send_reply_envelope("session.send", text.as_bytes()).unwrap()
}

/// A Broca reply body, wrapped and decoded as Broca's RPC envelope.
fn reply(result: Value) -> LlmRunnerSendReply {
    let envelope = serde_json::to_vec(&json!({ "result": result })).unwrap();
    decode_send_reply_envelope("session.send", &envelope).unwrap()
}

fn pending() -> LlmRunnerSendReply {
    reply(json!({"state":"pending","submission_id":"sub-1"}))
}

fn module_error(code: &str) -> LlmRunnerConsumerError {
    LlmRunnerConsumerError::Module {
        method: "session.send".into(),
        code: code.into(),
        message: "refused".into(),
        detail: None,
    }
}

type SendAnswer = Result<LlmRunnerSendReply, LlmRunnerConsumerError>;
type FollowAnswer = Result<LlmRunnerSendFollow, LlmRunnerConsumerError>;

/// A scripted Broca. It records every request built, sent and followed, and
/// answers sends and follow-ups from queues; an empty follow queue times out.
#[derive(Default)]
struct Wire {
    built: Mutex<Vec<(String, String)>>,
    sends: Mutex<Vec<Value>>,
    follows: Mutex<Vec<Value>>,
    send_answers: Mutex<VecDeque<SendAnswer>>,
    follow_answers: Mutex<VecDeque<FollowAnswer>>,
    capabilities: Mutex<Value>,
    stalled_send: Option<&'static str>,
}

impl Wire {
    fn new() -> Arc<Self> {
        let wire = Self::default();
        *wire.capabilities.lock().unwrap() = json!({"steer": false, "delivery_order": true});
        Arc::new(wire)
    }
    fn answer_send(&self, answer: SendAnswer) {
        self.send_answers.lock().unwrap().push_back(answer);
    }
    fn answer_follow(&self, answer: FollowAnswer) {
        self.follow_answers.lock().unwrap().push_back(answer);
    }
    fn sends(&self) -> Vec<Value> {
        self.sends.lock().unwrap().clone()
    }
    fn follows(&self) -> Vec<Value> {
        self.follows.lock().unwrap().clone()
    }
}

#[async_trait]
impl BrocaWire for Wire {
    fn request(
        &self,
        task: &str,
        session: &str,
        send_id: &str,
        prompt: &str,
        _delivery: prefrontal_base::llm_runner_consumer::SendDelivery,
    ) -> Result<Value, String> {
        assert!(matches!(
            (task, session),
            (TASK, SESSION) | (SECOND_TASK, SECOND_SESSION)
        ));
        self.built
            .lock()
            .unwrap()
            .push((send_id.to_owned(), prompt.to_owned()));
        Ok(
            json!({"send_id": send_id, "prompt": prompt, "model": {"provider":"xai","model":"grok-test"}, "delivery": ["steer","idle_start"]}),
        )
    }
    fn capabilities(&self) -> Value {
        self.capabilities.lock().unwrap().clone()
    }
    async fn send(&self, task: &str, request: &Value) -> SendAnswer {
        assert!(matches!(task, TASK | SECOND_TASK));
        self.sends.lock().unwrap().push(request.clone());
        if self.stalled_send == Some(task) {
            return std::future::pending().await;
        }
        self.send_answers
            .lock()
            .unwrap()
            .pop_front()
            .expect("an unscripted send")
    }
    async fn follow(&self, task: &str, request: &Value) -> FollowAnswer {
        assert_eq!(task, TASK);
        self.follows.lock().unwrap().push(request.clone());
        self.follow_answers
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Ok(LlmRunnerSendFollow::TimedOut))
    }

    async fn follow_status(&self, task: &str, session: &str, request: &Value) -> FollowAnswer {
        assert_eq!(session, SESSION);
        self.follow(task, request).await
    }
}

/// The worker reads as running; the adapter adds its runner's groups.
struct Running;

impl InboxObserver for Running {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        Some(TargetActivity {
            idle: false,
            boot_id: "boot".into(),
            sequence: 3,
            capabilities: json!({}),
        })
    }
}

struct Fixture {
    store: Arc<AlfonsoCoreStore>,
    conn: Connection,
    dir: ScratchDir,
    wire: Arc<Wire>,
    adapter: Arc<BrocaWorkerAdapter>,
}

fn worker() -> InboxTarget {
    InboxTarget::Worker(TASK.into())
}

fn open(dir: &ScratchDir) -> Arc<AlfonsoCoreStore> {
    Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "inbox-broca",
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    )
}

fn admission_rows(f: &Fixture) -> (i64, i64) {
    f.conn
        .query_row(
            "SELECT (SELECT count(*) FROM owned_execution_pending_send),
        (SELECT count(*) FROM owned_execution_send_refusal)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("inbox-broca");
        let store = open(&dir);
        let conn = Connection::open(dir.join("store.sqlite")).unwrap();
        conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,task_state,status_snapshot,session_id,time_created,time_updated)
            VALUES('worker','parent','/test','test','running','running','worker-session',1,1)", []).unwrap();
        conn.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,created_at,updated_at)
            VALUES('0123456789abcdef0123456789abcdef','worker',7,'broca','worker','worker-session',1,1)", []).unwrap();
        let wire = Wire::new();
        let adapter = BrocaWorkerAdapter::new(Arc::clone(&store), wire.clone());
        Self {
            store,
            conn,
            dir,
            wire,
            adapter,
        }
    }

    /// The module restarted: a new store handle, a new adapter, the same Broca.
    fn restart(self) -> Self {
        let Self {
            store,
            conn,
            dir,
            wire,
            adapter,
        } = self;
        // The old process's handles must be gone before the store reopens.
        drop(adapter);
        drop(store);
        let store = open(&dir);
        let adapter = BrocaWorkerAdapter::new(Arc::clone(&store), wire.clone());
        Self {
            store,
            conn,
            dir,
            wire,
            adapter,
        }
    }

    fn scheduler(&self) -> InboxScheduler {
        let adapter: Arc<dyn InboxAdapter> = self.adapter.clone();
        InboxScheduler::new(
            Arc::clone(&self.store),
            self.adapter.observer(Arc::new(Running)),
            Arc::new(prefrontal_core_module::inbox::family_a::CoreTemplates::new(
                Arc::clone(&self.store),
            )),
            Arc::new(prefrontal_core_module::inbox::family_b::CoreReadiness),
        )
        .with_adapter(TargetKind::Worker, "broca", adapter)
    }

    fn post(&self, key: &str) -> String {
        self.store
            .inbox_insert(
                &InboxContext::core("test", Attention::Wake),
                &worker(),
                &Notice::new(
                    key,
                    Content::text(format!("body of {key}")),
                    Attention::Wake,
                ),
                &[],
                1,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }

    fn state(&self, id: &str) -> ItemState {
        self.store.inbox_get(id).unwrap().unwrap().state
    }

    fn attempt_of(&self, id: &str) -> InboxAttempt {
        let attempt = self
            .store
            .inbox_get(id)
            .unwrap()
            .unwrap()
            .attempt_id
            .unwrap();
        self.store.inbox_attempt(&attempt).unwrap().unwrap()
    }

    fn attempt_count(&self) -> i64 {
        self.conn
            .query_row("SELECT count(*) FROM inbox_attempt", [], |r| r.get(0))
            .unwrap()
    }

    fn block_kind(&self, id: &str) -> Option<String> {
        self.conn
            .query_row(
                "SELECT kind FROM inbox_claim_block WHERE item_id=?1",
                [id],
                |r| r.get(0),
            )
            .ok()
    }

    /// One scheduler pass followed by one adapter tick at `now`.
    async fn step(&self, now: i64) {
        self.scheduler().run_pass(now).unwrap();
        self.adapter.tick(now).await.unwrap();
    }

    /// Claim and send one item, with `answer` as Broca's reply to the send.
    async fn deliver(&self, key: &str, answer: SendAnswer, now: i64) -> String {
        let id = self.post(key);
        self.wire.answer_send(answer);
        self.step(now).await;
        id
    }
}

#[test]
fn pinned_ordered_resend_goldens_keep_their_delivered_receipt() {
    let step = golden(STEP_GOLDEN, "run-X");
    let turn = golden(TURN_GOLDEN, "run-X");
    for (reply, kind) in [
        (&step, LlmRunnerDeliveredAs::Step),
        (&turn, LlmRunnerDeliveredAs::Turn),
    ] {
        assert_eq!(
            reply.response,
            LlmRunnerSendResponse::Finished {
                run_id: "run-X".into(),
                reason: "completed".into()
            }
        );
        assert_eq!(reply.delivered, Some(kind));
        assert_eq!(reply_verdict(reply), BrocaVerdict::Landed);
    }
    // The same decoder answers both callers: the plain response is the reply
    // without its receipt.
    let plain: LlmRunnerSendResponse = serde_json::from_slice::<Value>(STEP_GOLDEN)
        .map(|value| serde_json::from_value(value["result"].clone()).unwrap())
        .unwrap();
    assert_eq!(
        plain,
        golden(STEP_GOLDEN, "@RUN_ID@").response,
        "LlmRunnerSendResponse decodes through the same decoder"
    );
}

#[tokio::test]
async fn broca_reader_check_inbox_receipts() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/broca-reader-checks/queued-turn-receipt-v1");
    for (phase, expected_run, expected_state) in [
        (
            "before",
            "run-sid-GFiOG5sqC7otIILx3vsiV4",
            ItemState::Unconfirmed,
        ),
        ("after", "run-sid-RbQl7STpvX75kbWGlbfdw6", ItemState::Landed),
        (
            "immediate",
            "run-sid-dbAQMiJCDtJOsJPdO23QI4",
            ItemState::Unconfirmed,
        ),
    ] {
        for (file, method) in [
            ("resend.json", "session.send"),
            ("send.status.json", "send.status"),
            ("session.send_status.json", "session.send_status"),
        ] {
            let path = format!("{phase}/{file}");
            let bytes = std::fs::read(root.join(&path)).unwrap();
            let response = decode_send_reply_envelope(method, &bytes)
                .unwrap_or_else(|e| panic!("{path}: {e}"));
            assert_eq!(
                response.response,
                LlmRunnerSendResponse::Finished {
                    run_id: expected_run.into(),
                    reason: "completed".into(),
                },
                "{path}"
            );
            assert_eq!(
                response.delivered,
                (phase == "after").then_some(LlmRunnerDeliveredAs::Turn),
                "{path}"
            );
            let verdict = reply_verdict(&response);
            let fixture = Fixture::new();
            let id = if file == "resend.json" {
                fixture.deliver("w", Ok(response), 10).await
            } else {
                let id = fixture.deliver("w", Ok(pending()), 10).await;
                fixture
                    .wire
                    .answer_follow(Ok(LlmRunnerSendFollow::Reply(response)));
                fixture.adapter.tick(60_010).await.unwrap();
                id
            };
            let state = fixture.state(&id);
            println!("{path} ({method}): decoded OK; verdict={verdict:?}, state={state:?}");
            assert_eq!(state, expected_state, "{path}");
            assert_eq!(
                fixture.attempt_of(&id).phase,
                AttemptPhase::Settled,
                "{path}"
            );
            assert_eq!(fixture.wire.sends().len(), 1, "{path}");
        }
    }
}

/// Shared Broca fixture: the answer producer and pinned delivered receipt use
/// the same scheduler and decoder as the adapter's own recovery contracts.
pub(super) async fn deliver_group_b_parent_answer() {
    use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
    let f = Fixture::new();
    let input:RecordAskInput=serde_json::from_value(json!({"requestID":"parent-ask","recipientKind":"parent_session",
        "askerSessionID":SESSION,"taskID":TASK,"parentSessionID":"parent","question":"Proceed?","askedAt":1})).unwrap();
    f.store.record(&input).unwrap();
    f.store
        .persist_answer_by("parent-ask", "Proceed", 2, Some("parent"))
        .unwrap();
    f.store.inbox_arm_ask_message("parent-ask", 2).unwrap();
    let id: String = f
        .conn
        .query_row(
            "SELECT item_id FROM inbox_item WHERE family='parent_answer_to_worker'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    f.wire.answer_send(Ok(golden(STEP_GOLDEN, "run-X")));
    f.step(3).await;
    assert_eq!(f.state(&id), ItemState::Landed);
    assert!(f.wire.sends()[0]["prompt"]
        .as_str()
        .unwrap()
        .contains("Proceed"));
    assert!(f
        .store
        .get("parent-ask")
        .unwrap()
        .unwrap()
        .consumed_at
        .is_some());
    f.step(4).await;
    assert_eq!(f.wire.sends().len(), 1);
}

pub(super) async fn legacy_worker_files_stay_pending_beside_a_text_delivery() {
    let f = Fixture::new();
    // Seed an already-accepted file unit from the old ingress. The new phone
    // ingress refuses it, and the text-only worker wire must not discard it.
    f.store.inbox_record_user_message("old-file",SESSION,&json!({"parts":[
        {"type":"file","attachment_id":"att_00000000000000aa","filename":"photo.jpg","mime":"image/jpeg"},
        {"type":"text","text":"Image message"}]}).to_string(),1).unwrap();
    let file = f
        .store
        .inbox_core_item_by_source("user_message", "key", "old-file")
        .unwrap()
        .unwrap();
    let text = f.post("text-beside-file");
    f.wire.answer_send(Ok(golden(STEP_GOLDEN, "run-X")));
    f.step(2).await;
    assert_eq!(f.state(&file.item_id), ItemState::Pending);
    assert_eq!(f.state(&text), ItemState::Landed);
    assert_eq!(f.wire.sends().len(), 1);
    assert_eq!(f.attempt_count(), 1);
    assert!(!f.wire.sends()[0]["prompt"]
        .as_str()
        .unwrap()
        .contains("Image message"));
}

#[test]
fn every_broca_reply_row_maps_to_its_verdict() {
    use BrocaVerdict::*;
    for state in [
        json!({"state":"pending","submission_id":"s"}),
        json!({"state":"paused","run_id":"r","pause_reason":"restart"}),
        json!({"state":"active","run_id":"r"}),
    ] {
        assert_eq!(reply_verdict(&reply(state)), InCustody);
    }
    for unconfirmed in [
        json!({"state":"finished","run_id":"r","reason":"completed"}),
        json!({"state":"finished","run_id":"r","reason":"completed","delivered":{"as":"unknown"}}),
        json!({"state":"some_future_state"}),
    ] {
        assert_eq!(reply_verdict(&reply(unconfirmed)), Unconfirmed);
    }
    for gone in ["retracted", "superseded", "expired"] {
        assert_eq!(
            reply_verdict(&reply(json!({ "state": gone }))),
            Unsent(UnsentCause::Backoff)
        );
    }
    assert_eq!(
        follow_verdict(&Ok(LlmRunnerSendFollow::UnknownSend)),
        Unsent(UnsentCause::Backoff)
    );
    assert_eq!(follow_verdict(&Ok(LlmRunnerSendFollow::TimedOut)), NoAnswer);
    assert_eq!(follow_verdict(&Err(module_error("internal"))), NoAnswer);
    assert_eq!(
        send_error_verdict(&LlmRunnerConsumerError::RunPaused(RunPausedRefusal {
            run_id: "r".into(),
            reason: "restart".into()
        })),
        Unsent(UnsentCause::Backoff)
    );
    assert_eq!(
        send_error_verdict(&module_error("scope_freeze_busy")),
        Unsent(UnsentCause::Busy)
    );
    assert_eq!(send_error_verdict(&module_error("internal")), NoAnswer);
    assert_eq!(
        send_error_verdict(&LlmRunnerConsumerError::Message("lost".into())),
        NoAnswer
    );
    let json = serde_json::from_str::<Value>("{").unwrap_err();
    assert_eq!(
        send_error_verdict(&LlmRunnerConsumerError::Json(json)),
        NoAnswer
    );
}

#[tokio::test]
async fn delivered_receipt_on_a_send_reply_lands() {
    for golden_bytes in [STEP_GOLDEN, TURN_GOLDEN] {
        let f = Fixture::new();
        let id = f.deliver("w", Ok(golden(golden_bytes, "run-X")), 10).await;
        assert_eq!(f.state(&id), ItemState::Landed);
        assert_eq!(f.wire.sends().len(), 1);
        f.adapter.tick(10_000_000).await.unwrap();
        assert!(
            f.wire.follows().is_empty(),
            "a landed attempt is not followed"
        );
    }
}

#[tokio::test]
async fn thalamus_restart_resend_lands_worker_inbox_without_following_or_resending() {
    let f = Fixture::new();
    let id = f
        .deliver("w", Ok(reply(restart_samples::send_reply())), 10)
        .await;
    assert_eq!(f.state(&id), ItemState::Landed);
    f.adapter.tick(10_000_000).await.unwrap();
    assert!(f.wire.follows().is_empty());
    assert_eq!(f.wire.sends().len(), 1);
}

#[tokio::test]
async fn delivered_receipt_on_a_send_status_reply_lands() {
    for golden_bytes in [STEP_GOLDEN, TURN_GOLDEN] {
        let f = Fixture::new();
        let id = f.deliver("w", Ok(pending()), 10).await;
        assert_eq!(f.state(&id), ItemState::InFlight);
        f.store
            .record_owned_send_refusal(
                "worker-session",
                &f.attempt_of(&id).send_id,
                &json!({"code":"old-refusal"}),
            )
            .unwrap();
        assert_eq!(admission_rows(&f), (1, 1));
        f.wire.answer_follow(Ok(LlmRunnerSendFollow::Reply(golden(
            golden_bytes,
            "run-X",
        ))));
        f.adapter.tick(60_010).await.unwrap();
        assert_eq!(f.state(&id), ItemState::Landed);
        assert_eq!(admission_rows(&f), (0, 0));
        assert_eq!(f.wire.follows().len(), 1);
    }
}

#[tokio::test]
async fn finished_without_receipt_and_unknown_are_unconfirmed_and_never_resent() {
    for answer in [
        reply(json!({"state":"finished","run_id":"r","reason":"completed"})),
        reply(
            json!({"state":"finished","run_id":"r","reason":"completed","delivered":{"as":"unknown"}}),
        ),
        reply(
            cortexkit_role_llm_runner::wire::read_reply(include_bytes!(
                "../../../../test-vectors/broca-unknown-delivery-v1/session.send.reply.json"
            ))
            .unwrap(),
        ),
        reply(json!({"state":"not_a_state_core_knows"})),
    ] {
        let f = Fixture::new();
        let id = f.deliver("w", Ok(answer), 10).await;
        assert_eq!(f.state(&id), ItemState::Unconfirmed);
        let original = f.wire.sends()[0].clone();
        for now in [70_000, 700_000, 2_000_000] {
            f.step(now).await;
            assert_eq!(f.state(&id), ItemState::Unconfirmed);
        }
        assert_eq!(
            f.wire.follows(),
            vec![original.clone(); 3],
            "read-only recovery follows the original send"
        );
        assert_eq!(f.wire.sends(), [original], "never resend without proof");
        assert_eq!(f.attempt_count(), 1);
    }
}

#[tokio::test]
async fn custody_replies_stay_in_flight_and_land_on_a_later_status() {
    for custody in [
        pending(),
        reply(restart_samples::receiptless_send_reply()),
        reply(json!({"state":"active","run_id":"run-X"})),
    ] {
        let f = Fixture::new();
        let id = f.deliver("w", Ok(custody.clone()), 10).await;
        assert_eq!(f.state(&id), ItemState::InFlight);
        f.adapter.tick(30_000).await.unwrap();
        assert!(
            f.wire.follows().is_empty(),
            "no poll before 60 s without a report"
        );
        f.wire
            .answer_follow(Ok(LlmRunnerSendFollow::Reply(custody)));
        f.adapter.tick(60_010).await.unwrap();
        assert_eq!(f.wire.follows().len(), 1);
        assert_eq!(f.state(&id), ItemState::InFlight);
        assert_eq!(f.attempt_of(&id).last_report_ms, Some(60_010));
        f.wire
            .answer_follow(Ok(LlmRunnerSendFollow::Reply(golden(STEP_GOLDEN, "run-X"))));
        f.adapter.tick(120_020).await.unwrap();
        assert_eq!(f.state(&id), ItemState::Landed);
        assert_eq!(f.wire.sends().len(), 1);
    }
}

#[tokio::test]
async fn a_poll_that_reaches_the_deadline_stays_in_flight() {
    let f = Fixture::new();
    let id = f.deliver("w", Ok(pending()), 10).await;
    f.store
        .record_owned_send_receipt("worker-session", &f.attempt_of(&id).send_id, true)
        .unwrap();
    // The scripted wire answers an unscripted follow-up with TimedOut.
    f.adapter.tick(60_010).await.unwrap();
    assert_eq!(f.wire.follows().len(), 1);
    assert_eq!(f.state(&id), ItemState::InFlight);
    assert!(f.adapter.follows(&f.attempt_of(&id).attempt_id));
    assert_eq!(admission_rows(&f), (1, 0));
}

#[tokio::test]
async fn not_delivered_returns_pending_and_the_next_delivery_has_a_new_send_id() {
    for gone in ["not_delivered", "retracted", "superseded", "expired"] {
        let f = Fixture::new();
        let id = f
            .deliver("w", Ok(reply(json!({ "state": gone }))), 10)
            .await;
        assert_eq!(f.state(&id), ItemState::Pending);
        assert_eq!(f.block_kind(&id).as_deref(), Some("backoff"));
        f.wire.answer_send(Ok(golden(STEP_GOLDEN, "run-X")));
        f.step(6_000).await;
        assert_eq!(f.state(&id), ItemState::Landed);
        let sends = f.wire.sends();
        assert_eq!(sends.len(), 2);
        assert_ne!(sends[0]["send_id"], sends[1]["send_id"]);
        assert_eq!(f.attempt_count(), 2);
    }
}

#[tokio::test]
async fn host_unavailable_is_final_for_direct_and_followed_worker_inbox_sends() {
    for reason in ["host_unavailable", "future_host_maintenance"] {
        for followed in [false, true] {
            let f = Fixture::new();
            let terminal = reply(if reason == "host_unavailable" {
                serde_json::from_slice(if followed {
                    include_bytes!("../../../../test-vectors/host-unavailable-runner-v1/05-same-send-id-replay.json").as_slice()
                } else {
                    include_bytes!("../../../../test-vectors/host-unavailable-runner-v1/01-session-send-status.json").as_slice()
                }).unwrap()
            } else {
                json!({"state":"not_delivered", "reason":reason})
            });
            let id = f
                .deliver(
                    "w",
                    Ok(if followed {
                        pending()
                    } else {
                        terminal.clone()
                    }),
                    10,
                )
                .await;
            let first = followed.then(|| f.attempt_of(&id));
            if followed {
                f.wire
                    .answer_follow(Ok(LlmRunnerSendFollow::Reply(terminal)));
                f.adapter.tick(60_010).await.unwrap();
            }
            assert_eq!(f.state(&id), ItemState::Pending);
            assert_eq!(f.block_kind(&id).as_deref(), Some("backoff"));
            if let Some(first) = first {
                assert!(!f.adapter.follows(&first.attempt_id));
            }
            assert!(f
                .store
                .inbox_get(&id)
                .unwrap()
                .unwrap()
                .attempt_id
                .is_none());
            assert_eq!(admission_rows(&f), (0, 0));
            let reads = f.wire.follows().len();
            f.adapter.tick(60_011).await.unwrap();
            assert_eq!(f.wire.follows().len(), reads);
            assert_eq!(reads, usize::from(followed));
            assert_eq!(f.wire.sends().len(), 1);
            f.wire.answer_send(Ok(golden(STEP_GOLDEN, "run-X")));
            f.step(70_000).await;
            assert_eq!(f.state(&id), ItemState::Landed);
            let sends = f.wire.sends();
            assert_eq!(sends.len(), 2);
            assert_ne!(sends[0]["send_id"], sends[1]["send_id"]);
        }
    }
}

#[tokio::test]
async fn poll_unknown_send_returns_pending_and_the_inbox_mints_one_new_send_id() {
    let f = Fixture::new();
    let id = f.deliver("w", Ok(pending()), 10).await;
    let first = f.attempt_of(&id);
    f.store
        .record_owned_send_refusal(
            "worker-session",
            &first.send_id,
            &json!({"code":"old-refusal"}),
        )
        .unwrap();
    f.wire.answer_follow(Ok(LlmRunnerSendFollow::UnknownSend));
    f.adapter.tick(60_010).await.unwrap();
    assert_eq!(f.state(&id), ItemState::Pending);
    assert!(!f.adapter.follows(&first.attempt_id));
    assert_eq!(admission_rows(&f), (0, 0));
    f.wire.answer_send(Ok(pending()));
    f.step(70_000).await;
    let second = f.attempt_of(&id);
    assert_ne!(second.send_id, first.send_id);
    let sends = f.wire.sends();
    assert_eq!(
        sends
            .iter()
            .map(|s| s["send_id"].clone())
            .collect::<Vec<_>>(),
        [json!(first.send_id), json!(second.send_id)],
        "exactly one new send_id, and no other send"
    );
}

#[tokio::test]
async fn run_paused_and_busy_refusals_return_pending() {
    let f = Fixture::new();
    let paused = f
        .deliver(
            "paused",
            Err(LlmRunnerConsumerError::RunPaused(RunPausedRefusal {
                run_id: "run-X".into(),
                reason: "restart".into(),
            })),
            10,
        )
        .await;
    assert_eq!(f.state(&paused), ItemState::Pending);
    assert_eq!(f.block_kind(&paused).as_deref(), Some("backoff"));

    let f = Fixture::new();
    let busy = f
        .deliver("busy", Err(module_error("scope_freeze_busy")), 10)
        .await;
    assert_eq!(f.state(&busy), ItemState::Pending);
    assert_eq!(f.block_kind(&busy).as_deref(), Some("busy"));
    let (boot, seq): (String, i64) = f
        .conn
        .query_row(
            "SELECT boot_id,activity_seq FROM inbox_claim_block WHERE item_id=?1",
            [&busy],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        (boot.as_str(), seq),
        ("boot", 3),
        "the block records the reading at refusal"
    );
}

#[tokio::test]
async fn other_send_errors_stay_in_flight_until_the_poll_resolves_them() {
    let json_error =
        || LlmRunnerConsumerError::Json(serde_json::from_str::<Value>("{").unwrap_err());
    for error in [
        module_error("internal"),
        LlmRunnerConsumerError::Message("lost reply".into()),
        json_error(),
    ] {
        let f = Fixture::new();
        let id = f.deliver("w", Err(error), 10).await;
        assert_eq!(f.state(&id), ItemState::InFlight);
        f.wire
            .answer_follow(Ok(LlmRunnerSendFollow::Reply(golden(TURN_GOLDEN, "run-R"))));
        f.adapter.tick(60_010).await.unwrap();
        assert_eq!(f.state(&id), ItemState::Landed);
        assert_eq!(
            f.wire.sends().len(),
            1,
            "the poll follows by send_id; nothing is resent"
        );
        assert_eq!(f.wire.follows()[0], f.wire.sends()[0]);
    }
}

/// Model Runner held an account for one second, and the worker's message waited
/// a whole minute, because only silence led to a look at the send.
#[tokio::test]
async fn a_send_refused_for_now_is_checked_at_once_and_goes_out_again_after_its_backoff() {
    for (code, checked_at_once) in [
        ("account_selection_refused", true),
        ("module_warming", false),
        ("internal", false),
    ] {
        let f = Fixture::new();
        f.wire.answer_follow(Ok(LlmRunnerSendFollow::UnknownSend));
        let id = f.deliver("w", Err(module_error(code)), 10).await;
        assert_eq!(
            f.wire.follows().len(),
            usize::from(checked_at_once),
            "{code}"
        );
        if !checked_at_once {
            assert_eq!(f.state(&id), ItemState::InFlight, "{code}");
            continue;
        }
        assert_eq!(f.state(&id), ItemState::Pending, "{code}");
        assert_eq!(f.block_kind(&id).as_deref(), Some("backoff"), "{code}");
        f.wire.answer_send(Ok(golden(TURN_GOLDEN, "run-R")));
        f.step(10_010).await;
        assert_eq!(f.state(&id), ItemState::Landed, "{code}");
        assert_eq!(f.wire.sends().len(), 2, "{code}");
    }
}

#[tokio::test]
async fn ten_minutes_without_a_report_is_unconfirmed_and_a_late_receipt_lands() {
    let f = Fixture::new();
    let id = f
        .deliver("w", Err(LlmRunnerConsumerError::Message("lost".into())), 10)
        .await;
    // Every poll times out, so nothing reports custody after the send at 10.
    for minute in 1..10 {
        let now = 10 + minute * 60_000;
        f.step(now).await;
        assert_eq!(f.state(&id), ItemState::InFlight, "at {now}");
    }
    let now = 10 + UNCONFIRMED_AFTER_SILENCE_MS;
    f.step(now).await;
    assert_eq!(f.state(&id), ItemState::Unconfirmed);
    assert_eq!(f.wire.sends().len(), 1);
    f.wire
        .answer_follow(Ok(LlmRunnerSendFollow::Reply(golden(STEP_GOLDEN, "run-X"))));
    f.step(now + 60_000).await;
    assert_eq!(f.state(&id), ItemState::Landed);
    assert_eq!(
        f.wire.sends().len(),
        1,
        "the late receipt came from a poll, not a resend"
    );
}

#[tokio::test]
async fn restarted_unconfirmed_worker_notice_uses_its_original_receipt() {
    for (status, state) in [
        (
            LlmRunnerSendFollow::Reply(golden(STEP_GOLDEN, "run-X")),
            ItemState::Landed,
        ),
        (LlmRunnerSendFollow::UnknownSend, ItemState::Pending),
    ] {
        let f = Fixture::new();
        let id = f
            .deliver("w", Err(LlmRunnerConsumerError::Message("lost".into())), 10)
            .await;
        let silent = 10 + UNCONFIRMED_AFTER_SILENCE_MS;
        f.step(silent).await;
        assert_eq!(f.state(&id), ItemState::Unconfirmed);
        let original = f.wire.sends()[0].clone();

        let f = f.restart();
        let now = silent + 1;
        f.adapter.recover(&recover_on_boot(&f.store, now).unwrap());
        assert!(f.store.inbox_has_worker_work().unwrap());
        assert_eq!(f.store.inbox_worker_placements().unwrap().len(), 1);
        f.wire.answer_follow(Ok(status));
        assert_eq!(f.adapter.tick(now).await.unwrap().polled, 1);
        assert_eq!(f.state(&id), state);
        assert_eq!(f.wire.follows().last(), Some(&original));
        assert_eq!(f.wire.sends(), [original]);
    }
}

#[tokio::test]
async fn a_send_queued_behind_a_thirty_minute_turn_lands_and_is_never_unconfirmed() {
    let f = Fixture::new();
    let id = f.deliver("w", Ok(pending()), 10).await;
    let mut now = 10;
    while now < 30 * 60_000 {
        now += 60_000;
        f.wire
            .answer_follow(Ok(LlmRunnerSendFollow::Reply(pending())));
        f.step(now).await;
        assert_eq!(f.state(&id), ItemState::InFlight, "at {now}");
    }
    f.wire
        .answer_follow(Ok(LlmRunnerSendFollow::Reply(golden(TURN_GOLDEN, "run-R"))));
    f.step(now + 60_000).await;
    assert_eq!(f.state(&id), ItemState::Landed);
    assert_eq!(f.wire.sends().len(), 1);
}

#[tokio::test]
async fn the_wire_mode_is_the_claimed_steer_and_never_a_queue() {
    let f = Fixture::new();
    let id = f.deliver("w", Ok(pending()), 10).await;
    let attempt = f.attempt_of(&id);
    assert_eq!(attempt.delivery_mode, STEER_IDLE_START);
    assert_eq!(
        f.wire.sends()[0]["delivery"],
        json!(["steer", "idle_start"])
    );
    assert_eq!(f.wire.sends()[0], attempt.wire_request.clone().unwrap());
    // An attempt with any other mode gets no request at all, so nothing can
    // go out as a queued send.
    let mut other = attempt.clone();
    other.delivery_mode = "queue".into();
    let refused = f.adapter.wire_request(&other, b"text");
    assert!(refused.get("send_id").is_none());
}

#[tokio::test(start_paused = true)]
async fn stalled_broca_send_does_not_hold_the_next_worker() {
    let mut f = Fixture::new();
    let wire = Wire {
        stalled_send: Some(TASK),
        ..Wire::default()
    };
    *wire.capabilities.lock().unwrap() = f.wire.capabilities();
    f.wire = Arc::new(wire);
    f.adapter = BrocaWorkerAdapter::new(Arc::clone(&f.store), f.wire.clone());
    f.conn.execute(
        "INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,task_state,status_snapshot,session_id,time_created,time_updated)
         VALUES(?1,'parent','/test','test','running','running',?2,1,1)",
        [SECOND_TASK, SECOND_SESSION],
    ).unwrap();
    f.conn.execute(
        "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,created_at,updated_at)
         VALUES('1234567890abcdef1234567890abcdef','worker',7,'broca',?1,?2,1,1)",
        [SECOND_TASK, SECOND_SESSION],
    ).unwrap();
    let first = f.post("stalled");
    let other = InboxTarget::Worker(SECOND_TASK.into());
    let second = f
        .store
        .inbox_insert(
            &InboxContext::core("test", Attention::Wake),
            &other,
            &Notice::new("healthy", Content::text("healthy"), Attention::Wake),
            &[],
            1,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let scheduler = f.scheduler();
    for target in [worker(), other] {
        let claim = scheduler.claim_target(&target, false, 10).unwrap().unwrap();
        scheduler.deliver(claim, 10).unwrap();
    }
    f.wire.answer_send(Ok(golden(TURN_GOLDEN, "healthy-run")));

    // The paused clock allows one 15 s send deadline, but not another, for
    // the same tick to deliver to the healthy worker.
    tokio::time::timeout(std::time::Duration::from_secs(16), f.adapter.tick(10))
        .await
        .expect("a stalled runner must not hold the next worker indefinitely")
        .unwrap();
    assert_eq!(f.state(&first), ItemState::InFlight);
    assert_eq!(f.state(&second), ItemState::Landed);
    let first_attempt = f.attempt_of(&first);
    assert!(f.adapter.follows(&first_attempt.attempt_id));
    assert_eq!(f.wire.sends().len(), 2);
}

#[tokio::test]
async fn an_attempt_whose_request_could_not_be_built_is_never_sent() {
    let f = Fixture::new();
    let id = f.post("w");
    // Forge the stored request into the build-failure marker before sending.
    let pass = f
        .scheduler()
        .claim_target(&worker(), false, 10)
        .unwrap()
        .unwrap();
    let attempt = pass.claimed.attempt.attempt_id.clone();
    f.scheduler().deliver(pass, 10).unwrap();
    f.conn
        .execute(
            "UPDATE inbox_attempt SET wire_request_json='{\"inbox_request_refused\":\"x\"}' WHERE attempt_id=?1",
            [&attempt],
        )
        .unwrap();
    f.adapter.tick(20).await.unwrap();
    assert!(f.wire.sends().is_empty());
    assert_eq!(f.state(&id), ItemState::Pending);
}

#[tokio::test]
async fn idle_mason_permanent_refusal_blocks_on_first_send_without_retry() {
    let f = Fixture::new();
    let id = f
        .deliver("permanent", Err(module_error("plan_unavailable")), 10)
        .await;
    let reason: String = f
        .conn
        .query_row(
            "SELECT reason FROM inbox_target_refusal WHERE item_id=?1",
            [&id],
            |r| r.get(0),
        )
        .unwrap();
    assert!(reason.contains("plan_unavailable"), "{reason}");
    for now in [20, 600_000, 30_000_000] {
        f.step(now).await;
    }
    assert_eq!(f.wire.sends().len(), 1);
    assert_eq!(f.state(&id), ItemState::Pending);
}

#[tokio::test]
async fn broca_session_change_inbox_model_mismatch_is_never_retried() {
    let refusal: Value =
        serde_json::from_slice(super::broca_session_change_fixtures::MISMATCH).unwrap();
    let f = Fixture::new();
    let id = f
        .deliver(
            "model-mismatch",
            Err(LlmRunnerConsumerError::Module {
                method: "session.send".into(),
                code: refusal["code"].as_str().unwrap().into(),
                message: refusal["message"].as_str().unwrap().into(),
                detail: Some(refusal["detail"].clone()),
            }),
            10,
        )
        .await;
    let reason: String = f
        .conn
        .query_row(
            "SELECT reason FROM inbox_target_refusal WHERE item_id=?1",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert!(reason.contains("plan_model_mismatch"));
    for now in [20, 600_000, 30_000_000] {
        f.step(now).await;
    }
    assert_eq!(f.wire.sends().len(), 1);
    assert_eq!(f.state(&id), ItemState::Pending);
}

#[tokio::test]
async fn broca_contract_0085_inbox_plan_senders_refusal_is_definite() {
    for bytes in [
        include_bytes!(
            "../../../../test-vectors/broca-contract-0085-v1/after/plan.senders.send.json"
        )
        .as_slice(),
        include_bytes!(
            "../../../../test-vectors/broca-contract-0085-v1/after/plan.senders.refresh.json"
        )
        .as_slice(),
    ] {
        let body: subc_protocol::ErrorBody = serde_json::from_slice(bytes).unwrap();
        let error = LlmRunnerConsumerError::Module {
            method: "session.send".into(),
            code: body.code,
            message: body.message,
            detail: body.detail,
        };
        let f = Fixture::new();
        let id = f.deliver("plan-senders", Err(error), 10).await;
        let reason: String = f
            .conn
            .query_row(
                "SELECT reason FROM inbox_target_refusal WHERE item_id=?1",
                [&id],
                |row| row.get(0),
            )
            .expect("plan.senders refusal must block the target, not follow or retry the send");
        assert!(reason.contains("plan.senders"), "{reason}");
        for now in [20, 600_000, 30_000_000] {
            f.step(now).await;
        }
        assert_eq!(f.wire.sends().len(), 1);
        assert!(f.wire.follows().is_empty());
        assert_eq!(f.state(&id), ItemState::Pending);
    }
    let f = Fixture::new();
    let id = f
        .deliver(
            "other-invalid-params",
            Err(module_error("invalid_params")),
            10,
        )
        .await;
    assert_eq!(f.state(&id), ItemState::InFlight);
}

#[tokio::test]
async fn plan_unavailable_parent_answer_delivers_when_plan_is_restored() {
    use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
    use prefrontal_core::manager::ManagerTaskStore;
    use prefrontal_core_module::fetch_plan::admission::PlanRecord;

    let f = Fixture::new();
    let input: RecordAskInput = serde_json::from_value(json!({
        "requestID":"repaired-parent-ask", "recipientKind":"parent_session",
        "askerSessionID":SESSION, "taskID":TASK, "parentSessionID":"parent",
        "question":"Proceed?", "askedAt":1
    }))
    .unwrap();
    f.store.record(&input).unwrap();
    f.store
        .persist_answer_by(
            "repaired-parent-ask",
            "Proceed after repair",
            2,
            Some("parent"),
        )
        .unwrap();
    f.store
        .inbox_arm_ask_message("repaired-parent-ask", 2)
        .unwrap();
    let id: String = f
        .conn
        .query_row(
            "SELECT item_id FROM inbox_item WHERE family='parent_answer_to_worker'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    f.wire.answer_send(Err(module_error("plan_unavailable")));
    f.step(3).await;
    assert_eq!(f.state(&id), ItemState::Pending);

    // Ordinary bookkeeping must not turn a permanent refusal into a retry loop.
    f.store
        .set_task_substrate_run_json(
            TASK,
            Some(&json!({"last_terminal_probe_at":4}).to_string()),
            4,
        )
        .unwrap();
    f.conn.execute("UPDATE manager_task SET progress_json='{}',row_version=row_version+1 WHERE background_task_id=?1", [TASK]).unwrap();
    f.step(5).await;
    assert_eq!(f.wire.sends().len(), 1);
    assert!(f
        .store
        .get("repaired-parent-ask")
        .unwrap()
        .unwrap()
        .consumed_at
        .is_none());

    let restored = PlanRecord {
        identity: "restored-plan".into(),
        composition_digest: "restored-composition".into(),
        send_id: "original-send".into(),
        baseline: Some(json!({"items":[],"tool_names":[]})),
        granted_capabilities: Vec::new(),
    };
    f.store
        .set_task_substrate_run_json(TASK, Some(&json!({"plan":restored}).to_string()), 6)
        .unwrap();
    f.wire.answer_send(Ok(golden(STEP_GOLDEN, "run-repaired")));
    f.step(7).await;
    assert_eq!(f.state(&id), ItemState::Landed);
    assert_eq!(f.wire.sends().len(), 2);
    assert!(f.wire.sends()[1]["prompt"]
        .as_str()
        .unwrap()
        .contains("Proceed after repair"));
    assert!(f
        .store
        .get("repaired-parent-ask")
        .unwrap()
        .unwrap()
        .consumed_at
        .is_some());
    assert_eq!(
        f.conn
            .query_row(
                "SELECT count(*) FROM inbox_target_refusal WHERE item_id=?1",
                [&id],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn permanent_refusal_is_rechecked_after_worker_residence_changes() {
    let f = Fixture::new();
    let id = f
        .deliver(
            "scope-repair",
            Err(module_error("session_scope_mismatch")),
            10,
        )
        .await;
    f.step(20).await;
    assert_eq!(f.wire.sends().len(), 1);
    f.conn
        .execute(
            "UPDATE session_scope SET scope_epoch=scope_epoch+1 WHERE task_id=?1",
            [TASK],
        )
        .unwrap();
    f.wire
        .answer_send(Ok(golden(STEP_GOLDEN, "run-new-residence")));
    f.step(30).await;
    assert_eq!(f.state(&id), ItemState::Landed);
    assert_eq!(f.wire.sends().len(), 2);
}

#[tokio::test]
async fn the_runner_capabilities_decide_whether_a_running_worker_is_claimed() {
    let f = Fixture::new();
    *f.wire.capabilities.lock().unwrap() = json!({"steer": false, "delivery_order": false});
    let id = f.post("w");
    f.step(10).await;
    assert_eq!(f.attempt_count(), 0);
    assert_eq!(f.state(&id), ItemState::Pending);
    *f.wire.capabilities.lock().unwrap() = json!({"steer": true, "delivery_order": false});
    f.wire.answer_send(Ok(pending()));
    f.step(20).await;
    assert_eq!(f.state(&id), ItemState::InFlight);
}

#[tokio::test]
async fn a_crash_before_the_wire_call_is_followed_by_send_id_and_never_lost() {
    let f = Fixture::new();
    let id = f.post("w");
    // The attempt reaches `sending`, then the process dies before its tick.
    f.scheduler().run_pass(10).unwrap();
    let first = f.attempt_of(&id);
    assert!(f.wire.sends().is_empty());
    let f = f.restart();
    let report = recover_on_boot(&f.store, 20).unwrap();
    assert_eq!(report.sending.len(), 1);
    f.adapter.recover(&report);
    f.wire.answer_follow(Ok(LlmRunnerSendFollow::UnknownSend));
    f.adapter.tick(30).await.unwrap();
    assert_eq!(f.wire.follows(), [first.wire_request.clone().unwrap()]);
    assert_eq!(f.state(&id), ItemState::Pending);
    f.wire.answer_send(Ok(golden(STEP_GOLDEN, "run-X")));
    f.step(10_000).await;
    assert_eq!(f.state(&id), ItemState::Landed);
    let sends = f.wire.sends();
    assert_eq!(sends.len(), 1, "delivered once, under a new send_id");
    assert_ne!(sends[0]["send_id"], json!(first.send_id));
}

#[tokio::test]
async fn a_crash_after_the_wire_call_recovers_the_receipt_under_the_same_send_id() {
    let f = Fixture::new();
    let id = f
        .deliver(
            "w",
            Err(LlmRunnerConsumerError::Message("lost reply".into())),
            10,
        )
        .await;
    let sent = f.wire.sends()[0].clone();
    let f = f.restart();
    let report = recover_on_boot(&f.store, 20).unwrap();
    f.adapter.recover(&report);
    f.wire
        .answer_follow(Ok(LlmRunnerSendFollow::Reply(golden(STEP_GOLDEN, "run-X"))));
    // Recovery follows at once, without waiting for the 60-second threshold.
    f.adapter.tick(30).await.unwrap();
    assert_eq!(
        f.wire.follows(),
        [sent.clone()],
        "the stored request, byte for byte"
    );
    assert_eq!(f.state(&id), ItemState::Landed);
    f.step(100_000).await;
    assert_eq!(
        f.wire.sends(),
        [sent],
        "at most once: nothing was sent again"
    );
}

/// The session tracker has seen nothing for the worker's session.
struct Unseen;

impl InboxObserver for Unseen {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        None
    }
}

/// Broca's run events do not feed the session tracker, so a live worker's
/// session is often unseen. The Broca adapter takes such a worker as running:
/// an item for it is claimed and steered once, through the same ordered mode,
/// instead of waiting forever for an activity report that never comes.
#[tokio::test]
async fn a_live_worker_with_no_session_activity_is_still_steered_once() {
    let f = Fixture::new();
    let id = f.post("unseen");
    let adapter: Arc<dyn InboxAdapter> = f.adapter.clone();
    let scheduler = InboxScheduler::new(
        Arc::clone(&f.store),
        f.adapter.observer(Arc::new(Unseen)),
        Arc::new(prefrontal_core_module::inbox::family_a::CoreTemplates::new(
            Arc::clone(&f.store),
        )),
        Arc::new(prefrontal_core_module::inbox::family_b::CoreReadiness),
    )
    .with_adapter(TargetKind::Worker, "broca", adapter);
    let pass = scheduler
        .claim_target(&worker(), false, 10)
        .unwrap()
        .expect("an unseen live worker is claimable");
    f.wire.answer_send(Ok(pending()));
    scheduler.deliver(pass, 10).unwrap();
    f.adapter.tick(10).await.unwrap();
    assert_eq!(f.attempt_of(&id).delivery_mode, STEER_IDLE_START);
    assert_eq!(f.wire.sends().len(), 1, "steered once");
    assert_eq!(
        f.wire.sends()[0]["delivery"],
        json!(["steer", "idle_start"])
    );
    assert!(scheduler
        .claim_target(&worker(), false, 11)
        .unwrap()
        .is_err());
}

/// Peer items use the same pinned Broca delivered receipt as worker steers.
pub(super) async fn deliver_group_c_peer_to_a_broca_worker() {
    let f = Fixture::new();
    f.conn.execute("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('test-machine','local','local')",[]).unwrap();
    f.conn.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
        VALUES('worker-agent','Peer worker','peer','hiree','project','test-machine','broca',?1,1,'live',1,1)",[json!({"version":1,"lineage":SESSION}).to_string()]).unwrap();
    let envelope = json!({"kind":"peer_message","from_agent":"SENDER","from_session_id":"sender-session","from_harness":"opencode","content":"peer worker body"});
    f.store
        .queue_agent_delivery(
            "worker-agent",
            Some("pm_worker_wire"),
            &"a".repeat(64),
            envelope.to_string().as_bytes(),
            "high",
            None,
            None,
            None,
            false,
        )
        .unwrap();
    let item = f
        .store
        .inbox_pending_items(&InboxTarget::Worker(TASK.into()))
        .unwrap()
        .pop()
        .unwrap();
    let now = item.created_at_ms + 1;
    f.wire.answer_send(Ok(golden(STEP_GOLDEN, "run-X")));
    f.step(now).await;
    assert_eq!(f.state(&item.item_id), ItemState::Landed);
    assert!(f.wire.sends()[0]["prompt"]
        .as_str()
        .unwrap()
        .contains("peer worker body"));
    f.step(now + 1).await;
    assert_eq!(f.wire.sends().len(), 1);
    assert_eq!(
        f.store
            .get_agent_delivery("worker-agent", "pm_worker_wire")
            .unwrap()
            .unwrap()
            .state,
        "accepted_delivered"
    );
}

/// The finalize request is a worker inbox item, not a legacy prompt effect.
/// A pinned runner receipt lands it once under the inbox's send identity.
pub(super) async fn deliver_group_f_finalize_to_broca() {
    let f = Fixture::new();
    f.conn.execute("UPDATE manager_task SET substrate='broca',recovery_state='active' WHERE background_task_id=?1",[TASK]).unwrap();
    let outcome=f.store.inbox_group_f_notice("worker_finalize_nudge","undeclared-idle-finalize-worker-message-1",Some(TASK),SESSION,&json!({"message_id":"message-1","max_nudges":3,"worker_run":1,"parts":[{"type":"text","text":"declare the result for this run"}]}),1_000_000).unwrap();
    let prefrontal_core_store::inbox::CoreNoticeOutcome::Inserted { item_id, .. } = outcome else {
        panic!("finalize request refused");
    };
    assert_eq!(
        f.store.inbox_get(&item_id).unwrap().unwrap().target,
        worker()
    );
    f.wire.answer_send(Ok(golden(STEP_GOLDEN, "run-X")));
    f.step(1_000_001).await;
    assert_eq!(f.state(&item_id), ItemState::Landed);
    assert!(f.wire.sends()[0]["prompt"]
        .as_str()
        .unwrap()
        .contains("declare the result for this run"));
    f.step(1_000_002).await;
    assert_eq!(f.wire.sends().len(), 1);
    assert_eq!(
        f.conn
            .query_row::<i64, _, _>("SELECT count(*) FROM effect_intent", [], |r| r.get(0))
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn host_refused_worker_inbox_direct_and_queued_retire_without_resend() {
    let samples: Value =
        serde_json::from_str(cortexkit_role_llm_runner::vectors::file("send.json").unwrap())
            .unwrap();
    let refusal = samples["replies"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["reply"]["reason"] == "host_refused")
        .unwrap()["reply"]
        .clone();
    for queued in [false, true] {
        let f = Fixture::new();
        let id = f
            .deliver(
                "w",
                Ok(if queued {
                    pending()
                } else {
                    reply(refusal.clone())
                }),
                10,
            )
            .await;
        if queued {
            f.wire
                .answer_follow(Ok(LlmRunnerSendFollow::Reply(reply(refusal.clone()))));
            f.adapter.tick(60_010).await.unwrap();
        }
        assert_eq!(f.state(&id), ItemState::Retired);
        let reason: String = f
            .conn
            .query_row(
                "SELECT reason FROM inbox_target_refusal WHERE item_id=?1",
                [&id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(reason, "host_refused");
        f.step(99_999_999).await;
        assert_eq!(f.wire.sends().len(), 1);
    }
}
