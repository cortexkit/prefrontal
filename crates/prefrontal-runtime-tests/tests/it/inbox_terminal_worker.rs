//! A notice that only reports on a worker must not bring its finished task
//! back. These tests drive the same two claimants the boot pass drives — the
//! generic scheduler for a running worker and the follow-up launcher for a
//! terminal one — against real store transactions and a scripted Broca.
//!
//! The terminal-worker case is an ask a long-finished worker left parked:
//! at boot the parked asks are cancelled with an `ask_auto_resolved` notice,
//! and that notice used to start a follow-up run for a worker that had been
//! completed for days.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
use prefrontal_core_module::inbox::broca::{BrocaWire, BrocaWorkerAdapter};
use prefrontal_core_module::inbox::family_b::CoreReadiness;
use prefrontal_core_module::inbox::follow_up::FollowUpLauncher;
use prefrontal_core_module::inbox::render::EmptyTemplateCatalog;
use prefrontal_core_module::inbox::scheduler::{
    InboxAdapter, InboxObserver, InboxScheduler, TargetActivity, TargetKind,
};
use prefrontal_core_module::llm_runner_consumer::{
    decode_send_reply_envelope, LlmRunnerConsumerError, LlmRunnerSendFollow, LlmRunnerSendReply,
};
use prefrontal_core_store::{
    dev_descriptor, inbox::*, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};

const TASK: &str = "bg_old";
const SESSION: &str = "worker-session";
const TURN_GOLDEN: &[u8] = include_bytes!(
    "../../../prefrontal-core-module/tests/fixtures/broca/send_reply.ordered_resend_turn.json"
);

/// The pinned golden for a send rendered as a new turn: a delivered receipt.
fn landed_turn() -> LlmRunnerSendReply {
    let text = std::str::from_utf8(TURN_GOLDEN)
        .unwrap()
        .replace("@RUN_ID@", "run-2");
    decode_send_reply_envelope("session.send", text.as_bytes()).unwrap()
}

fn pending() -> LlmRunnerSendReply {
    let envelope =
        serde_json::to_vec(&json!({"result": {"state":"pending","submission_id":"sub-1"}}))
            .unwrap();
    decode_send_reply_envelope("session.send", &envelope).unwrap()
}

type SendAnswer = Result<LlmRunnerSendReply, LlmRunnerConsumerError>;
type FollowAnswer = Result<LlmRunnerSendFollow, LlmRunnerConsumerError>;

/// A scripted Broca for one worker task: it records what it was asked to
/// send and answers from queues. An unscripted send fails the test.
#[derive(Default)]
struct Wire {
    sends: Mutex<Vec<Value>>,
    send_answers: Mutex<VecDeque<SendAnswer>>,
    follow_answers: Mutex<VecDeque<FollowAnswer>>,
    capabilities: Mutex<Value>,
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
    fn sends(&self) -> Vec<Value> {
        self.sends.lock().unwrap().clone()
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
        assert_eq!((task, session), (TASK, SESSION));
        Ok(json!({"send_id": send_id, "prompt": prompt,
            "model": {"provider":"xai","model":"grok-test"}, "delivery": ["steer","idle_start"]}))
    }
    fn capabilities(&self) -> Value {
        self.capabilities.lock().unwrap().clone()
    }
    async fn send(&self, task: &str, request: &Value) -> SendAnswer {
        assert_eq!(task, TASK);
        self.sends.lock().unwrap().push(request.clone());
        self.send_answers
            .lock()
            .unwrap()
            .pop_front()
            .expect("an unscripted send")
    }
    async fn follow(&self, task: &str, _: &Value) -> FollowAnswer {
        assert_eq!(task, TASK);
        self.follow_answers
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Ok(LlmRunnerSendFollow::TimedOut))
    }
}

/// The worker's session as the module last saw it.
struct Observed {
    idle: bool,
}

impl InboxObserver for Observed {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        Some(TargetActivity {
            idle: self.idle,
            boot_id: "boot".into(),
            sequence: 3,
            capabilities: json!({"steer": true}),
        })
    }
}

struct Fixture {
    store: Arc<AlfonsoCoreStore>,
    conn: Connection,
    wire: Arc<Wire>,
    adapter: Arc<BrocaWorkerAdapter>,
    _dir: ScratchDir,
}

fn worker() -> InboxTarget {
    InboxTarget::Worker(TASK.into())
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("inbox-terminal-worker");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "inbox-terminal-worker",
                dir.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        let conn = Connection::open(dir.join("store.sqlite")).unwrap();
        // The worker finished days ago and kept its session, which is exactly
        // what made the follow-up claimant revive it.
        conn.execute(
            "INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,substrate,
                task_state,status_snapshot,recovery_state,session_id,started_at,completed_at,row_version,time_created,time_updated)
             VALUES(?1,'parent','/test','test','broca','completed','completed','terminal',?2,100,500,4,1,1)",
            params![TASK, SESSION],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,created_at,updated_at)
             VALUES('0123456789abcdef0123456789abcdef','worker',7,'broca',?1,?2,1,1)",
            params![TASK, SESSION],
        )
        .unwrap();
        store.inbox_retire_target(&worker(), 1).unwrap();
        conn.execute("DELETE FROM inbox_item", []).unwrap();
        let wire = Wire::new();
        let adapter = BrocaWorkerAdapter::new(Arc::clone(&store), wire.clone());
        Self {
            store,
            conn,
            wire,
            adapter,
            _dir: dir,
        }
    }

    /// Cancel a parked ask through the same producer transaction as the boot
    /// sweep. A finished worker's status notice is refused at admission.
    fn parked_ask_cancelled_now(&self, request_id: &str, now: i64) -> Option<InboxItem> {
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID": request_id, "recipientKind": "parent_session",
            "askerSessionID": SESSION, "taskID": TASK, "parentSessionID": "parent",
            "question": "Which option should I choose?", "askedAt": 100}))
        .unwrap();
        self.store.record(&input).unwrap();
        self.store
            .mark_pending_canceled_by_request_id(request_id, now)
            .unwrap()
            .expect("the parked ask is cancelled");
        self.store
            .inbox_core_item_by_source("ask_auto_resolved", "key", request_id)
            .unwrap()
    }

    /// One boot pass: the generic scheduler and the follow-up launcher, then
    /// one adapter tick. The generic scheduler observes a running Broca worker;
    /// terminal workers can only be claimed by the follow-up launcher.
    async fn boot_pass(&self, now: i64) {
        let adapter: Arc<dyn InboxAdapter> = self.adapter.clone();
        let scheduler = InboxScheduler::new(
            Arc::clone(&self.store),
            self.adapter.observer(Arc::new(Observed { idle: false })),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(CoreReadiness),
        )
        .with_adapter(TargetKind::Worker, "broca", Arc::clone(&adapter));
        scheduler.run_pass(now).unwrap();
        self.follow_up_launcher().run_pass(now).unwrap();
        self.adapter.tick(now).await.unwrap();
    }

    fn follow_up_launcher(&self) -> FollowUpLauncher {
        FollowUpLauncher::new(
            Arc::clone(&self.store),
            self.wire.clone(),
            Arc::clone(&self.adapter),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(CoreReadiness),
        )
    }

    fn task(&self) -> (String, Option<i64>, Option<i64>, Option<i64>, i64) {
        self.conn
            .query_row(
                "SELECT task_state,started_at,completed_at,finalized_at,row_version
                 FROM manager_task WHERE background_task_id=?1",
                [TASK],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap()
    }

    fn item(&self, id: &str) -> InboxItem {
        self.store.inbox_get(id).unwrap().unwrap()
    }

    fn attempts(&self) -> i64 {
        self.conn
            .query_row("SELECT count(*) FROM inbox_attempt", [], |r| r.get(0))
            .unwrap()
    }

    fn set_running(&self) {
        self.conn
            .execute(
                "UPDATE manager_task SET task_state='running',status_snapshot='running',
                 recovery_state='live',completed_at=NULL,finalized_at=NULL,
                 terminal_reason=NULL,last_error=NULL,retain_until=NULL,memory_evicted_at=NULL,
                 started_at=1000,row_version=row_version+1 WHERE background_task_id=?1",
                [TASK],
            )
            .unwrap();
    }

    fn historical_parent_answer(&self) {
        // Bypass the answer producer to model a legacy row with no delivery item.
        self.conn.execute(
            "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,
                question,asked_at,answer,answered_at,answered_by,answered_revision)
             VALUES('historical-answer','parent_session',?1,?2,'parent','Proceed?',100,'Proceed',200,'parent',1)",
            params![SESSION, TASK],
        ).unwrap();
    }

    fn answer_parent_question(&self) -> InboxItem {
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID": "ask1", "recipientKind": "parent_session",
            "askerSessionID": SESSION, "taskID": TASK, "parentSessionID": "parent",
            "question": "Proceed?", "askedAt": 100}))
        .unwrap();
        self.store.record(&input).unwrap();
        self.store
            .persist_answer_by("ask1", "Proceed", 2, Some("parent"))
            .unwrap();
        self.store.inbox_arm_ask_message("ask1", 2).unwrap();
        self.store
            .inbox_core_item_by_source("parent_answer_to_worker", "key", "ask1")
            .unwrap()
            .unwrap()
    }

    /// The answer to a permission question of a worker that finishes right after it.
    /// A worker that has finished before gets no message for it.
    fn settled_permission_result(&self) -> InboxItem {
        self.set_running();
        let body = json!({
            "asker": {"scope_ref": "0123456789abcdef0123456789abcdef", "scope_epoch": 7},
            "fields": {"answered_by": "parent"},
        })
        .to_string();
        self.conn
            .execute(
                "INSERT INTO tool_permission_notice(elicitation_id,purpose,body_json,delivered,created_at)
                 VALUES('acc_result','settled',?1,0,3)",
                [&body],
            )
            .unwrap();
        self.store
            .inbox_record_permission_result("acc_result", "settled", &body, 3)
            .unwrap();
        let result = self
            .store
            .inbox_core_item_by_source("parent_answer_to_worker", "key", "acc_result")
            .unwrap()
            .unwrap();
        assert_eq!(result.state, ItemState::Pending);
        assert_eq!(result.source["currentness"]["kind"], "permission_result");
        self.conn
            .execute(
                "UPDATE manager_task SET task_state='completed',status_snapshot='completed',
                 recovery_state='terminal',started_at=100,completed_at=500,row_version=row_version+1
                 WHERE background_task_id=?1",
                [TASK],
            )
            .unwrap();
        result
    }
}

#[tokio::test]
async fn a_boot_with_a_parked_ask_on_a_long_finished_worker_delivers_nothing() {
    let f = Fixture::new();
    let before = f.task();
    // The boot sweep resolves the ask, but the worker finished days ago and
    // must not receive a new status notice.
    let notice = f.parked_ask_cancelled_now("acc_240", 2_000);
    assert_eq!(notice, None, "no notice is admitted for a finished worker");
    let refusal_alarms: i64 = f
        .conn
        .query_row(
            "SELECT count(*) FROM inbox_alarm WHERE kind='ask_auto_resolved_refused_target_terminal'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        refusal_alarms, 0,
        "an expected refusal during the boot sweep is not an alarm"
    );
    f.boot_pass(3_000).await;
    assert_eq!(
        f.store
            .inbox_core_item_by_source("ask_auto_resolved", "key", "acc_240")
            .unwrap(),
        None
    );
    assert!(f.wire.sends().is_empty(), "nothing is sent to the worker");
    assert_eq!(f.attempts(), 0, "no run is started");
    assert_eq!(f.task(), before, "the task stays terminal");
    assert!(
        f.store
            .get("acc_240")
            .unwrap()
            .unwrap()
            .canceled_at
            .is_some(),
        "the ask itself is still resolved"
    );
}

#[tokio::test]
async fn a_boot_with_an_answered_parked_ask_makes_no_item_at_all() {
    let f = Fixture::new();
    let input: RecordAskInput = serde_json::from_value(json!({
        "requestID": "acc_724", "recipientKind": "parent_session",
        "askerSessionID": SESSION, "taskID": TASK, "parentSessionID": "parent",
        "question": "May I run the migration?", "askedAt": 100,
        "purpose": "tool_permission", "blocking": true}))
    .unwrap();
    f.store.record(&input).unwrap();
    // The head approved it hours before the boot, and the worker was told.
    f.store
        .persist_answer_by("acc_724", "approve", 200, Some("head"))
        .unwrap();
    f.store.inbox_arm_ask_message("acc_724", 200).unwrap();
    let answered = f.store.get("acc_724").unwrap().unwrap();
    assert!(answered.answered_at.is_some(), "the ask is answered");
    // The head answered the tool call; nothing is waiting on this worker.
    f.store
        .mark_consumed_by("acc_724", 250, Some("head"))
        .unwrap();
    let canceled = || -> i64 {
        f.conn
            .query_row(
                "SELECT count(*) FROM inbox_item WHERE family='ask_auto_resolved'
                 AND json_extract(source_json,'$.resolution_kind')='canceled'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    assert_eq!(
        canceled(),
        0,
        "an answered ask was never reported cancelled"
    );
    f.boot_pass(300).await;
    // A running worker could receive a cancellation notice, so an empty sweep
    // must mean the answered ask is no longer pending, not a terminal refusal.
    f.set_running();
    // The boot pass's parked-ask sweep targets unanswered, uncancelled asks.
    let swept = f
        .store
        .mark_pending_canceled_by_request_id("acc_724", 1_000)
        .unwrap();
    assert!(swept.is_none(), "an answered ask is not pending any more");
    assert_eq!(
        f.store
            .inbox_core_item_by_source("ask_auto_resolved", "key", "acc_724")
            .unwrap()
            .filter(|item| item.source["resolution_kind"] == "canceled"),
        None,
        "no cancellation notice is made for an answered ask"
    );
    let canceled_items: i64 = f
        .conn
        .query_row(
            "SELECT count(*) FROM inbox_item WHERE family='ask_auto_resolved'
             AND json_extract(source_json,'$.resolution_kind')='canceled'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(canceled_items, 0);
    let ask = f.store.get("acc_724").unwrap().unwrap();
    assert!(ask.canceled_at.is_none(), "the answer still stands");
    assert_eq!(ask.answered_at, Some(200));
}

#[tokio::test]
async fn the_same_notice_to_a_running_worker_still_delivers_once() {
    let f = Fixture::new();
    f.set_running();
    let notice = f
        .parked_ask_cancelled_now("acc_240", 2_000)
        .expect("the cancellation posted its notice for a running worker");
    f.wire.answer_send(Ok(pending()));
    f.boot_pass(3_000).await;
    assert_eq!(f.attempts(), 1, "one delivery while the worker runs");
    assert_eq!(f.wire.sends().len(), 1);
    assert!(
        f.wire.sends()[0]["prompt"]
            .as_str()
            .unwrap()
            .contains("cancelled"),
        "the cancellation text reaches the worker"
    );
    // Broca still holds the send: the item is in its custody, not landed.
    assert_eq!(f.item(&notice.item_id).state, ItemState::InFlight);
    f.boot_pass(4_000).await;
    assert_eq!(f.attempts(), 1, "a later pass does not deliver it again");
    assert_eq!(f.wire.sends().len(), 1);
}

#[tokio::test]
async fn a_notice_admitted_while_running_cannot_revive_a_worker_that_finishes_before_claim() {
    let f = Fixture::new();
    f.set_running();
    let notice = f
        .parked_ask_cancelled_now("acc_240", 2_000)
        .expect("the notice is admitted while the worker runs");
    assert_eq!(notice.state, ItemState::Pending);
    // Raw SQL leaves the admitted item pending instead of retiring it as part
    // of terminalization. The follow-up claim must apply its own terminal check.
    f.conn
        .execute(
            "UPDATE manager_task SET task_state='completed',status_snapshot='completed',
             recovery_state='terminal',completed_at=2500 WHERE background_task_id=?1",
            [TASK],
        )
        .unwrap();
    let before = f.task();
    f.wire.answer_send(Ok(landed_turn()));
    f.boot_pass(3_000).await;
    let retired = f.item(&notice.item_id);
    assert_eq!(retired.state, ItemState::Retired);
    assert_eq!(retired.retired_reason.as_deref(), Some("target_terminal"));
    assert!(f.wire.sends().is_empty());
    assert_eq!(f.attempts(), 0);
    assert_eq!(f.task(), before);
}

/// The counterpart that must still revive: the parent's answer arrives while
/// the task is terminal but can run again, so the follow-up claim moves it
/// back to running.
#[tokio::test]
async fn a_parent_answer_to_a_completed_worker_revives_it_exactly_once() {
    let f = Fixture::new();
    let answer = f.answer_parent_question();
    assert_eq!(answer.state, ItemState::Pending);
    f.wire.answer_send(Ok(landed_turn()));
    f.boot_pass(3_000).await;
    let attempt = f.item(&answer.item_id).attempt_id.clone().unwrap();
    let sent = f.store.inbox_attempt(&attempt).unwrap().unwrap();
    assert_eq!(sent.trigger, ClaimTrigger::FollowUp);
    assert_eq!(sent.phase, AttemptPhase::Settled);
    assert!(f.wire.sends()[0]["prompt"]
        .as_str()
        .unwrap()
        .contains("Proceed"));
    // The launch receipt lands the answer and the worker's run continues.
    let (state, started_at, _, _, _) = f.task();
    assert_eq!(state, "running");
    assert_eq!(started_at, Some(3_000));
    assert_eq!(f.item(&answer.item_id).state, ItemState::Landed);
    for now in [4_000, 5_000, 60_000] {
        f.boot_pass(now).await;
    }
    assert_eq!(f.wire.sends().len(), 1, "the answer is delivered once");
    assert_eq!(f.attempts(), 1);
}

#[test]
fn permission_result_for_a_completed_worker_retires_on_the_next_pass() {
    let f = Fixture::new();
    let answer = f.answer_parent_question();
    let result = f.settled_permission_result();

    let before = f.task();
    f.store.inbox_sweep_stranded(4).unwrap();
    let result = f.item(&result.item_id);
    assert_eq!(
        (result.state, result.retired_reason.as_deref()),
        (ItemState::Retired, Some("target_terminal"))
    );
    assert_eq!(f.item(&answer.item_id).state, ItemState::Pending);
    assert_eq!(f.task(), before);
}

#[test]
fn a_late_permission_result_cannot_revive_a_completed_broca_worker() {
    let f = Fixture::new();
    let result = f.settled_permission_result();
    let before = f.task();

    // The launcher can race ahead of the scheduler's retirement sweep.
    f.follow_up_launcher().run_pass(4).unwrap();
    let result = f.item(&result.item_id);
    assert_eq!(
        (result.state, result.retired_reason.as_deref()),
        (ItemState::Retired, Some("target_terminal"))
    );
    assert_eq!(f.task(), before);
    assert_eq!(f.attempts(), 0);
}

#[tokio::test]
async fn broca_session_change_worker_revival_keeps_admission_separate_from_delivery() {
    for (name, bytes) in super::broca_session_change_fixtures::SENDS {
        let f = Fixture::new();
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID": "ask1", "recipientKind": "parent_session",
            "askerSessionID": SESSION, "taskID": TASK, "parentSessionID": "parent",
            "question": "Proceed?", "askedAt": 100
        }))
        .unwrap();
        f.store.record(&input).unwrap();
        f.store
            .persist_answer_by("ask1", "Proceed", 2, Some("parent"))
            .unwrap();
        f.store.inbox_arm_ask_message("ask1", 2).unwrap();
        let answer = f
            .store
            .inbox_core_item_by_source("parent_answer_to_worker", "key", "ask1")
            .unwrap()
            .unwrap();
        let reply = decode_send_reply_envelope(
            "session.send",
            &super::broca_session_change_fixtures::envelope(bytes),
        )
        .unwrap();
        f.wire.answer_send(Ok(reply));
        f.boot_pass(3_000).await;
        assert_eq!(f.task().0, "running", "{name}");
        assert_eq!(f.item(&answer.item_id).state, ItemState::InFlight, "{name}");
        f.wire
            .follow_answers
            .lock()
            .unwrap()
            .push_back(Ok(LlmRunnerSendFollow::Reply(landed_turn())));
        f.boot_pass(67_000).await;
        assert_eq!(f.item(&answer.item_id).state, ItemState::Landed, "{name}");
        assert_eq!(f.wire.sends().len(), 1, "{name}");
        assert_eq!(f.attempts(), 1, "{name}");
    }
}

#[tokio::test]
async fn a_historical_parent_answer_to_a_terminal_worker_is_retired_once() {
    let f = Fixture::new();
    f.historical_parent_answer();
    let before = f.task();
    let first = f.store.inbox_adopt_group_b(3_000).unwrap();
    assert_eq!(first.retired, 1);
    assert_eq!(first.adopted, 0);
    f.boot_pass(3_000).await;
    assert_eq!(
        f.store.inbox_adopt_group_b(4_000).unwrap(),
        Default::default()
    );
    f.boot_pass(4_000).await;
    let retirement: (String, i64, Option<i64>, Option<i64>) = f
        .conn
        .query_row(
            "SELECT inbox_answer_retired_reason,inbox_answer_retired_at_ms,delivered_at,consumed_at
         FROM ask_requests WHERE request_id='historical-answer'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(retirement, ("target_terminal".into(), 3_000, None, None));
    assert!(f
        .store
        .inbox_core_item_by_source("parent_answer_to_worker", "key", "historical-answer")
        .unwrap()
        .is_none());
    assert!(f.wire.sends().is_empty());
    assert_eq!(f.task(), before);
}

#[tokio::test]
async fn a_revived_worker_receives_its_retired_parent_answer() {
    let f = Fixture::new();
    f.historical_parent_answer();
    assert_eq!(f.store.inbox_adopt_group_b(2_000).unwrap().retired, 1);
    // A follow-up starts a new run without changing the ask's revision.
    f.set_running();
    assert_eq!(f.store.inbox_adopt_group_b(3_000).unwrap().adopted, 1);
    f.store
        .inbox_arm_ask_message("historical-answer", 3_000)
        .unwrap();
    f.wire.answer_send(Ok(landed_turn()));
    f.boot_pass(3_000).await;
    assert_eq!(f.wire.sends().len(), 1);
    assert!(f.wire.sends()[0]["prompt"]
        .as_str()
        .unwrap()
        .contains("Proceed"));
    let answer = f
        .store
        .inbox_core_item_by_source("parent_answer_to_worker", "key", "historical-answer")
        .unwrap()
        .unwrap();
    assert_eq!(answer.state, ItemState::Landed);
    assert_eq!(
        f.store.inbox_adopt_group_b(4_000).unwrap(),
        Default::default()
    );
    f.boot_pass(4_000).await;
    assert_eq!(f.wire.sends().len(), 1);
}

#[tokio::test]
async fn a_live_worker_receives_its_historical_parent_answer() {
    let f = Fixture::new();
    f.set_running();
    f.historical_parent_answer();
    let report = f.store.inbox_adopt_group_b(3_000).unwrap();
    assert_eq!(report.adopted, 1);
    assert_eq!(report.retired, 0);
    f.store
        .inbox_arm_ask_message("historical-answer", 3_000)
        .unwrap();
    f.wire.answer_send(Ok(landed_turn()));
    f.boot_pass(3_000).await;
    assert_eq!(f.wire.sends().len(), 1);
    assert!(f.wire.sends()[0]["prompt"]
        .as_str()
        .unwrap()
        .contains("Proceed"));
    let answer = f
        .store
        .inbox_core_item_by_source("parent_answer_to_worker", "key", "historical-answer")
        .unwrap()
        .unwrap();
    assert_eq!(answer.state, ItemState::Landed);
}

/// `ask_auto_resolved` notices can be stranded after their worker completes.
/// One may be sent but unconfirmed when its follow-up attempt settles; another
/// may stay pending behind a backoff block and a failed-launch cutoff. Neither
/// family may revive the worker, and no claim reads them, so the scheduler's own
/// pass retires both as `target_terminal`.
#[tokio::test]
async fn reports_left_on_a_finished_worker_retire_on_the_next_pass() {
    let f = Fixture::new();
    f.set_running();
    let sent = f
        .parked_ask_cancelled_now("acc_402", 2_000)
        .expect("admitted while the worker runs");
    // Broca answers that the run finished without a delivery receipt: the item
    // is `unconfirmed` and its attempt settles.
    let finished = serde_json::to_vec(
        &json!({"result": {"state":"finished","run_id":"r","reason":"completed"}}),
    )
    .unwrap();
    f.wire.answer_send(Ok(
        decode_send_reply_envelope("session.send", &finished).unwrap()
    ));
    f.boot_pass(3_000).await;
    assert_eq!(f.item(&sent.item_id).state, ItemState::Unconfirmed);
    let attempt = f.item(&sent.item_id).attempt_id.unwrap();
    assert_eq!(
        f.store.inbox_attempt(&attempt).unwrap().unwrap().phase,
        AttemptPhase::Settled
    );
    let refused = f
        .parked_ask_cancelled_now("acc_661", 4_000)
        .expect("admitted while the worker runs");
    // The worker completes. Raw SQL stands in for a terminal write that left its
    // items open, as the boot-time revival guard did.
    f.conn
        .execute(
            "UPDATE manager_task SET task_state='completed',status_snapshot='completed',
             recovery_state='terminal',completed_at=5000 WHERE background_task_id=?1",
            [TASK],
        )
        .unwrap();
    f.conn
        .execute(
            "INSERT INTO inbox_claim_block(item_id,kind,retry_at_ms,refusal_count,created_at_ms)
             VALUES(?1,'backoff',?2,52,5000)",
            params![refused.item_id, 10_000_000],
        )
        .unwrap();
    f.conn
        .execute(
            "INSERT INTO inbox_follow_up_cutoff(task_id,insert_seq,failed_at_ms)
             SELECT ?1,MAX(insert_seq),5000 FROM inbox_item",
            [TASK],
        )
        .unwrap();
    let before = f.task();
    f.boot_pass(6_000).await;
    for id in [&sent.item_id, &refused.item_id] {
        let item = f.item(id);
        assert_eq!(
            (item.state, item.retired_reason.as_deref()),
            (ItemState::Retired, Some("target_terminal")),
            "{id} reports on a finished worker and must retire"
        );
    }
    assert_eq!(f.task(), before, "retiring them does not revive the worker");
    assert_eq!(f.wire.sends().len(), 1, "nothing more is sent");
}

/// A finished worker whose checkout was reclaimed cannot be revived by the
/// inbox: its follow-up launch would send to a project root that no longer
/// exists, and the task would read `running` with no run behind it. The
/// parent's answer, admitted while the worker could still resume, retires as
/// `target_terminal` instead, and the task stays as it ended.
#[tokio::test]
async fn a_parent_answer_to_a_worker_whose_checkout_was_reclaimed_retires_instead_of_reviving_it() {
    let f = Fixture::new();
    let input: RecordAskInput = serde_json::from_value(json!({
        "requestID": "ask_reclaimed", "recipientKind": "parent_session",
        "askerSessionID": SESSION, "taskID": TASK, "parentSessionID": "parent",
        "question": "Proceed?", "askedAt": 100}))
    .unwrap();
    f.store.record(&input).unwrap();
    f.store
        .persist_answer_by("ask_reclaimed", "Proceed", 2, Some("parent"))
        .unwrap();
    f.store.inbox_arm_ask_message("ask_reclaimed", 2).unwrap();
    let answer = f
        .store
        .inbox_core_item_by_source("parent_answer_to_worker", "key", "ask_reclaimed")
        .unwrap()
        .unwrap();
    assert_eq!(answer.state, ItemState::Pending);
    // Record the finished worker's checkout as reclaimed, as the worktree
    // reclaimer does after deleting the directory.
    f.conn
        .execute(
            "UPDATE manager_task SET worktree_reclaimed_at=600 WHERE background_task_id=?1",
            [TASK],
        )
        .unwrap();
    let before = f.task();
    // Scripted so that a revival, if one happened, would deliver and land.
    f.wire.answer_send(Ok(landed_turn()));
    f.boot_pass(3_000).await;
    let retired = f.item(&answer.item_id);
    assert_eq!(
        (retired.state, retired.retired_reason.as_deref()),
        (ItemState::Retired, Some("target_terminal"))
    );
    assert!(
        f.wire.sends().is_empty(),
        "nothing is sent to the missing checkout"
    );
    assert_eq!(f.attempts(), 0, "no follow-up run is started");
    assert_eq!(f.task(), before, "the task stays as it ended");
}

/// A running worker whose checkout is gone: Broca refuses the send with
/// `invalid_project_root`, and every retry names the same checkout. The item
/// ends as `undeliverable` (with one alarm) instead of backing off forever.
#[tokio::test]
async fn a_send_refused_for_a_missing_project_root_retires_the_item_instead_of_backing_off() {
    let f = Fixture::new();
    f.set_running();
    let notice = f
        .parked_ask_cancelled_now("acc_485", 2_000)
        .expect("the notice is admitted while the worker runs");
    f.wire.answer_send(Err(LlmRunnerConsumerError::Module {
        method: "session.send".into(),
        code: "invalid_project_root".into(),
        message: "project root does not exist: /gone/bg_old".into(),
        detail: None,
    }));
    f.boot_pass(3_000).await;
    let item = f.item(&notice.item_id);
    assert_eq!(
        (item.state, item.retired_reason.as_deref()),
        (ItemState::Retired, Some("undeliverable"))
    );
    let (alarms, blocks, refusal): (i64, i64, String) = f
        .conn
        .query_row(
            "SELECT (SELECT count(*) FROM inbox_alarm WHERE kind='undeliverable' AND item_id=?1),
                    (SELECT count(*) FROM inbox_claim_block WHERE item_id=?1),
                    (SELECT code FROM inbox_target_refusal WHERE item_id=?1)",
            [&notice.item_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!((alarms, blocks), (1, 0), "one alarm and no backoff");
    assert_eq!(refusal, "invalid_project_root");
    let attempt = f
        .store
        .inbox_attempt(item.attempt_id.as_deref().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(attempt.phase, AttemptPhase::Settled);
    for now in [400_000, 800_000, 1_200_000] {
        f.boot_pass(now).await;
    }
    assert_eq!(f.wire.sends().len(), 1, "the refused send is not retried");
    assert_eq!(f.attempts(), 1);
}

/// A parent's pause cancels the worker's parked question. The notice the worker
/// reads on resume points it at the resume instruction, which carries the
/// ruling, instead of telling it to proceed on its own judgment.
#[tokio::test]
async fn a_question_cancelled_by_a_pause_points_the_worker_at_its_resume() {
    let f = Fixture::new();
    f.set_running();
    f.conn
        .execute(
            "INSERT INTO manager_task_pause(background_task_id,paused_by,paused_at,reason)
             VALUES(?1,'parent',200,'waiting on the user')",
            params![TASK],
        )
        .unwrap();
    let item = f
        .parked_ask_cancelled_now("ask_paused", 300)
        .expect("a running worker gets the cancellation notice");
    let text = format!("{:?}", item.notice.content);
    assert!(
        text.contains("Your question was withdrawn because your parent paused you."),
        "{text}"
    );
    assert!(!text.contains("best judgment"), "{text}");
}
