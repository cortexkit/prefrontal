use crate::inbox::runner_head::project_send;
use crate::inbox::runner_head::RunnerHeadAdapter;
use crate::inbox::runner_head::RunnerHeadSender;
use crate::inbox::scheduler::InboxAdapter;
use crate::inbox::scheduler::{
    DeliveryOutcome, InboxObserver, InboxScheduler, NoFamilyRules, TargetActivity, TargetKind,
};
use async_trait::async_trait;
use cortexkit_role_agent_inbox::post::Attention;
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
use prefrontal_core::manager::{store::ManagerTaskStore, RecordTaskInput};
use prefrontal_core::rooms::store::RoomStore;
use prefrontal_core_store::inbox::InboxAttempt;
use prefrontal_core_store::inbox::InboxItem;
use prefrontal_core_store::inbox::InboxTarget;
use prefrontal_core_store::inbox::ReceiptOutcome;
use prefrontal_core_store::inbox::ReturnCause;
use prefrontal_core_store::inbox::RUNNER_HEAD_ADAPTER;
use prefrontal_core_store::inbox::RUNNER_HEAD_QUEUE;
use prefrontal_core_store::inbox::*;
use prefrontal_core_store::AlfonsoCoreStore;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use std::sync::Mutex;
use subc_protocol::ErrorBody;

#[path = "inbox_runner_head_queue/runner_head_marks_tests.rs"]
mod marks_tests;

#[path = "inbox_runner_head_queue/runner_head_peer_wake_tests.rs"]
mod peer_wake_tests;

#[path = "inbox_runner_head_queue/runner_head_final_refusal_tests.rs"]
mod final_refusal_tests;

#[path = "inbox_runner_head_queue/runner_head_step2_tests.rs"]
mod not_delivered_step2_tests;

#[path = "inbox_runner_head_queue/runner_head_send_promote_v2_tests.rs"]
mod send_promote_v2_tests;

#[path = "inbox_runner_head_queue/runner_head_bundle_tests.rs"]
mod bundle_tests;

#[path = "inbox_runner_head_queue/runner_head_hold_tests.rs"]
mod hold_tests;

#[path = "inbox_runner_head_queue/runner_head_catalog_input_tests.rs"]
mod catalog_input_tests;

#[path = "inbox_runner_head_queue/runner_head_llm_runner_0_10_40_tests.rs"]
mod llm_runner_0_10_40_tests;

#[tokio::test]
async fn queued_runner_send_keeps_its_probe_deadline_across_inbox_passes() {
    let f = Fixture::new(true);
    let attempt = f.freeze(&[f.sibling()]);
    let state = Arc::new(crate::inbox::runner_head::RunnerHeadQueueState::default());
    let adapter = || {
        RunnerHeadAdapter::new(f.store.clone(), f.sender.clone()).with_queue_state(state.clone())
    };
    let start = 10_000;
    assert_eq!(adapter().next_action_at(start).unwrap(), Some(start));
    for pass in 0..30 {
        let now = start + pass * 2_000;
        adapter().reconcile_queued(now).await.unwrap();
        let probes = if pass < 15 { 1 } else { 2 };
        assert_eq!(
            *f.sender.status_ids.lock().unwrap(),
            vec![attempt.send_id.clone(); probes]
        );
        assert_eq!(
            adapter().next_action_at(now).unwrap(),
            Some(start + probes as i64 * 30_000)
        );
    }

    let now = start + 58_001;
    assert!(!state.mark_due("other-head"));
    assert!(state.mark_due("head"));
    assert!(!state.mark_due("head"));
    assert_eq!(adapter().next_action_at(now).unwrap(), Some(now));
    adapter().reconcile_queued(now).await.unwrap();
    assert_eq!(f.sender.status_ids.lock().unwrap().len(), 3);

    adapter()
        .reconcile_queued_where(now + 1, |head| head == "head")
        .await
        .unwrap();
    assert_eq!(f.sender.status_ids.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn queued_runner_status_active_without_receipt_keeps_following() {
    for (harness, runner) in [("broca", "broca"), ("opencode2", "thalamus-harness")] {
        let f = Fixture::on_runner(true, harness, runner);
        let item = f.sibling();
        let attempt = f.freeze(&[item.clone()]);
        assert_eq!(attempt.delivery_mode, RUNNER_HEAD_QUEUE);
        *f.sender.status.lock().unwrap() = json!({"state":"active", "run_id":"run"});

        f.adapter.reconcile_queued(10_000).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::InFlight, "{harness}");
        assert_eq!(
            f.store
                .inbox_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap()
                .phase,
            AttemptPhase::Sending,
            "{harness}"
        );
        assert_eq!(f.adapter.next_action_at(10_000).unwrap(), Some(40_000));

        for (at, status) in [
            (40_000, json!({"state":"paused", "run_id":"run"})),
            (
                70_000,
                json!({"state":"finished", "run_id":"run", "delivered":{"as":"pending"}}),
            ),
        ] {
            *f.sender.status.lock().unwrap() = status.clone();
            f.adapter.reconcile_queued(at).await.unwrap();
            assert_eq!(
                f.item(&item).state,
                ItemState::InFlight,
                "{harness} {status}"
            );
            let latest = f.store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap();
            assert_eq!(latest.last_report_ms, Some(at), "{harness} {status}");
        }

        *f.sender.status.lock().unwrap() =
            json!({"state":"finished", "run_id":"run", "delivered":{"as":"turn", "ref":"run"}});
        f.adapter.reconcile_queued(99_999).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::InFlight, "{harness}");
        f.adapter.reconcile_queued(100_000).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Landed, "{harness}");
        assert_eq!(f.adapter.next_action_at(100_000).unwrap(), None);
        assert_eq!(
            *f.sender.status_ids.lock().unwrap(),
            vec![attempt.send_id; 4]
        );
        assert!(f.sender.sends.lock().unwrap().is_empty());
        assert!(f.sender.retracted.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn finished_plain_queue_send_without_receipt_releases_ordinary_inbox_wake() {
    let f = Fixture::on_runner(true, "broca", "broca");
    let item = f.sibling();
    let attempt = f.freeze(std::slice::from_ref(&item));
    let scheduler = f.scheduler();
    let waiting = f.notice("waiting behind returned send");
    assert_eq!(attempt.delivery_mode, RUNNER_HEAD_QUEUE);
    assert_eq!(attempt.phase, AttemptPhase::Sending);
    assert!(attempt.send_returned_at_ms.is_some());
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    assert!(f.send_due(&scheduler, 10_000).await.is_none());
    assert_eq!(f.item(&waiting).state, ItemState::Pending);

    *f.sender.status.lock().unwrap() = json!({"state":"finished"});
    f.adapter.reconcile_queued(10_000).await.unwrap();

    assert_eq!(f.item(&item).state, ItemState::Landed);
    let settled = f.store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap();
    assert_eq!(settled.phase, AttemptPhase::Settled);
    assert_eq!(f.adapter.next_action_at(10_000).unwrap(), None);
    assert_eq!(*f.sender.status_ids.lock().unwrap(), [attempt.send_id]);
    assert!(f.sender.sends.lock().unwrap().is_empty());

    *f.sender.status.lock().unwrap() = json!({"state":"pending", "submission_id":"submission"});
    let next = f.send_due(&scheduler, 10_001).await.unwrap();
    assert_eq!(f.item(&waiting).attempt_id, Some(next.attempt_id));
    assert_eq!(f.item(&item).attempt_id, Some(attempt.attempt_id));
    assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn queued_runner_direct_active_without_receipt_keeps_following() {
    let f = Fixture::on_runner(true, "opencode2", "thalamus-harness");
    let item = f.sibling();
    let attempt = f.freeze_unreturned(&[item.clone()]);
    assert_eq!(attempt.delivery_mode, RUNNER_HEAD_QUEUE);
    let active = json!({"state":"active", "run_id":"run"});
    *f.sender.send_reply.lock().unwrap() = active.clone();
    *f.sender.status.lock().unwrap() = active;

    f.adapter.deliver(attempt.clone()).await;
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    let latest = f.store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap();
    assert_eq!(latest.phase, AttemptPhase::Sending);
    assert!(latest.send_returned_at_ms.is_some());

    *f.sender.status.lock().unwrap() =
        json!({"state":"active", "run_id":"run", "delivered":{"as":"unknown"}});
    f.adapter.reconcile_queued(10_000).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Unconfirmed);
    assert_eq!(
        f.store
            .inbox_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Settled
    );
    assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
}

struct Sender {
    store: Arc<AlfonsoCoreStore>,
    supported: bool,
    describe: Mutex<Value>,
    send_reply: Mutex<Value>,
    status: Mutex<Value>,
    status_error: Mutex<Option<ErrorBody>>,
    send_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    status_barrier: Mutex<Option<Arc<tokio::sync::Barrier>>>,
    retracted: Mutex<Vec<String>>,
    retract_error: Mutex<Option<ErrorBody>>,
    retract_reply: Mutex<Value>,
    status_ids: Mutex<Vec<String>>,
    sends: Mutex<Vec<Value>>,
    wake_writes: Mutex<Vec<Vec<u8>>>,
    display_mode: Mutex<&'static str>,
}

struct Display(&'static str);
#[async_trait]
impl crate::inbox::wake::DisplayPort for Display {
    async fn server(&self) -> Result<Option<String>, String> {
        Ok((self.0 != "missing").then(|| "display".into()))
    }
    async fn write(&self, _: &str, _: Value) -> Result<Value, subc_client_rs::CallError> {
        if self.0 == "timeout" {
            std::future::pending::<()>().await;
        }
        if self.0 == "stored" {
            Ok(json!({"status":"stored"}))
        } else {
            Err(subc_client_rs::CallError::Module(ErrorBody::new(
                self.0, "refused",
            )))
        }
    }
}

#[async_trait]
impl RunnerHeadSender for Sender {
    async fn write_wake(&self, bytes: &[u8]) {
        self.wake_writes.lock().unwrap().push(bytes.to_vec());
        let mode = *self.display_mode.lock().unwrap();
        crate::inbox::wake::write_before_send(&Display(mode), bytes).await;
    }
    async fn send(&self, agent_id: &str, request: Value) -> Result<Value, ErrorBody> {
        let request = project_send(
            &self.store,
            agent_id,
            request,
            &self.describe.lock().unwrap(),
        )?;
        self.sends.lock().unwrap().push(request.clone());
        let gate = self.send_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.notified().await;
        }
        if request.get("content").is_some() {
            return Err(ErrorBody::new(
                cortexkit_role_llm_runner::errors::MEDIA_UNSUPPORTED,
                "Sample photos unavailable",
            ));
        }
        Ok(self.send_reply.lock().unwrap().clone())
    }
    async fn queued_status(&self, _: &str, send: &str) -> Result<Option<Value>, ErrorBody> {
        self.status_ids.lock().unwrap().push(send.into());
        let barrier = self.status_barrier.lock().unwrap().clone();
        if let Some(barrier) = barrier {
            barrier.wait().await;
        }
        if let Some(error) = self.status_error.lock().unwrap().clone() {
            return Err(error);
        }
        Ok(self.supported.then(|| self.status.lock().unwrap().clone()))
    }
    async fn retract(&self, _: &str, submission: &str, send: &str) -> Result<Value, ErrorBody> {
        if !crate::runner_head_runtime::queue_control_advertised(
            &self.describe.lock().unwrap(),
            cortexkit_role_llm_runner::ops::SESSION_RETRACT,
        ) {
            return Err(ErrorBody::new(
                crate::inbox::runner_head::RETRACT_UNAVAILABLE,
                "the test runner does not declare retract",
            ));
        }
        assert_eq!(submission, "submission");
        self.retracted.lock().unwrap().push(send.into());
        if let Some(error) = self.retract_error.lock().unwrap().clone() {
            return Err(error);
        }
        Ok(self.retract_reply.lock().unwrap().clone())
    }
}

/// The plan a fixture runner head adopts: the coordination tools the built-in SWE
/// head's frozen plan gives the core provider. Inbox texts that point the head at one
/// of those tools, such as `work` or `room_wait`, check the adopted plan for it and
/// fall back to tool-free wording when it's missing, as for a persona that leaves the
/// tool out. Any built-in head, or a catalog head over persona-base before 1.4.0,
/// has these tools.
pub(crate) fn builtin_head_plan() -> Value {
    let frozen: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/agent_configuration/plan/tests/fixtures/protected-head-plans/builtin-swe-head.json"
    )))
    .unwrap();
    let core = frozen["plan"]["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|provider| provider["provider"] == crate::fetch_plan::plan::CORE_PROVIDER)
        .expect("the built-in head plan composes core tools")
        .clone();
    json!({"items": [], "composition": {"providers": [core]}})
}

struct Fixture {
    _scratch: ScratchDir,
    conn: rusqlite::Connection,
    store: Arc<AlfonsoCoreStore>,
    sender: Arc<Sender>,
    adapter: RunnerHeadAdapter,
}

impl Fixture {
    fn new(supported: bool) -> Self {
        Self::on_runner(supported, "opencode", "thalamus-harness")
    }

    fn on_runner(supported: bool, harness: &str, runner_module: &str) -> Self {
        // The inbox can claim delivery to OpenCode 2 or Claude Code only with a `ses_` session ID.
        let session = match harness {
            "opencode2" | "claude-code" => "ses_queue_fixture",
            _ => "session",
        };
        let scratch = ScratchDir::new("runner-head-stale-queue");
        let path = scratch.join("store.db");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor("queue-test", path.to_string_lossy())).unwrap(),
        );
        store
            .register_inbox_test_head("head", harness, session)
            .unwrap();
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute("UPDATE agent SET name='Head' WHERE agent_id='head'", [])
            .unwrap();
        store
            .record_runner_head_plan(
                &prefrontal_core_store::runner_head::RunnerHeadBinding {
                    agent_id: "head".into(),
                    runner_module: runner_module.into(),
                    harness: harness.into(),
                    native_session: session.into(),
                    project_root: "/project".into(),
                    model: json!({"provider":"test","model":"test"}),
                    plan: builtin_head_plan(),
                    plan_identity: "test-plan".into(),
                    host_started_at_ms: Some(1),
                    adopted_at_ms: Some(1),
                },
                1,
            )
            .unwrap();
        assert!(store
            .mark_runner_head_host_started("head", "test-plan", 1)
            .unwrap());
        assert!(store
            .mark_runner_head_adopted("head", "test-plan", 1)
            .unwrap());
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "worker".into(),
                    parent_session_id: Some(session.into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        let conn = rusqlite::Connection::open(path).unwrap();
        let sender = Arc::new(Sender {
            store: store.clone(),
            supported,
            describe: Mutex::new(crate::inbox::runner_head::delivery_tests::describes().remove(0)),
            send_reply: Mutex::new(json!({"state":"pending", "submission_id":"submission"})),
            status: Mutex::new(json!({"state":"pending", "submission_id":"submission"})),
            status_error: Mutex::new(None),
            send_gate: Mutex::new(None),
            status_barrier: Mutex::new(None),
            retracted: Mutex::new(vec![]),
            retract_error: Mutex::new(None),
            retract_reply: Mutex::new(json!({"state":"retracted"})),
            status_ids: Mutex::new(vec![]),
            sends: Mutex::new(vec![]),
            wake_writes: Mutex::default(),
            display_mode: Mutex::new("stored"),
        });
        let adapter = RunnerHeadAdapter::new(store.clone(), sender.clone());
        let fixture = Self {
            _scratch: scratch,
            conn,
            store,
            sender,
            adapter,
        };
        fixture.activity(true, 2);
        fixture
    }

    fn reminder(&self) -> String {
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID":"ask", "recipientKind":"parent_session", "askerSessionID":"worker-session",
            "taskID":"worker", "parentSessionID":"session", "question":"Sample question", "askedAt":1
        })).unwrap();
        AskStore::record(self.store.as_ref(), &input).unwrap();
        self.conn
            .execute(
                "UPDATE inbox_item SET state='landed' WHERE family='ask_wake'",
                [],
            )
            .unwrap();
        self.store.inbox_record_ask_wake("ask", 2, true).unwrap();
        self.store
            .inbox_pending_items(&InboxTarget::Head("head".into()))
            .unwrap()
            .into_iter()
            .find(|item| item.family == "parent_question_reminder")
            .unwrap()
            .item_id
    }

    fn permission_wake(&self, id: &str) -> String {
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID":id, "recipientKind":"parent_session", "askerSessionID":"worker-session",
            "taskID":"worker", "parentSessionID":"session", "question":"Allow the worker to read result.json?",
            "blocking":true, "askedAt":1
        }))
        .unwrap();
        let body = json!({"elicitation_id":id,"purpose":"head_ask"});
        self.store
            .record_tool_permission_notice(
                id,
                "head_ask",
                &body.to_string(),
                Some(&input),
                None,
                &[],
                1,
            )
            .unwrap();
        self.store.inbox_record_ask_wake(id, 2, false).unwrap();
        self.store
            .inbox_pending_items(&InboxTarget::Head("head".into()))
            .unwrap()
            .into_iter()
            .find(|item| item.family == "ask_wake" && item.source["key"] == id)
            .unwrap()
            .item_id
    }

    fn sibling(&self) -> String {
        self.notice("sibling")
    }

    fn worker_notice(&self, key: &str, severity: &str) -> String {
        use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
        self.store
            .inbox_send_worker_notice(
                "worker",
                "head",
                Some(key),
                || Ok(severity.into()),
                |_| {
                    (
                        Notice::new(key, Content::text("Sample text"), Attention::Wake),
                        "Sample text".into(),
                    )
                },
                || 2,
            )
            .unwrap()
            .unwrap();
        self.store
            .inbox_pending_items(&InboxTarget::Head("head".into()))
            .unwrap()
            .into_iter()
            .find(|item| {
                item.family == "worker_notice"
                    && item.notice.idempotency_key == format!("client:{key}")
            })
            .unwrap()
            .item_id
    }

    fn notice(&self, key: &str) -> String {
        self.notice_at(key, 2)
    }

    fn notice_at(&self, key: &str, now: i64) -> String {
        self.store
            .inbox_insert(
                &InboxContext::core("test", cortexkit_role_agent_inbox::post::Attention::Wake),
                &InboxTarget::Head("head".into()),
                &cortexkit_role_agent_inbox::post::Notice::new(
                    key,
                    cortexkit_role_agent_inbox::post::Content::text(format!("Sample {key}")),
                    cortexkit_role_agent_inbox::post::Attention::Wake,
                ),
                &[],
                now,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }

    fn stall(&self) -> String {
        self.stall_since(1)
    }

    fn stall_since(&self, since: i64) -> String {
        self.conn.execute("UPDATE manager_task SET started_at=1,progress_json=?1 WHERE background_task_id='worker'", [json!({"stallWatch":{"verdict":{"toolKey":"tool","since":since,"kinds":["tool_call"],"status":"stalled"}}}).to_string()]).unwrap();
        let result = self.store.inbox_group_f_notice("worker_stall_notice", &format!("worker-stall-worker-tool:tool_call.{since}"), Some("worker"), "session",
            &json!({"worker_run":1,"worker_stall":["tool_call"],"parts":[{"type":"text","text":"Sample stalled worker"}]}), since + 1).unwrap();
        let CoreNoticeOutcome::Inserted { item_id, .. } = result else {
            panic!("{result:?}")
        };
        item_id
    }

    fn claim(&self, ids: &[String]) -> ClaimedInbox {
        let ClaimReply::Claimed(claimed) = self
            .store
            .inbox_claim(&InboxClaim {
                target: InboxTarget::Head("head".into()),
                candidate_ids: ids.to_vec(),
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: self
                    .store
                    .inbox_target_residence(&InboxTarget::Head("head".into()))
                    .unwrap()
                    .unwrap()
                    .epoch,
                observation: ActivityObservation {
                    boot_id: "busy-head".into(),
                    sequence: 1,
                    idle: false,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: 3,
            })
            .unwrap()
        else {
            panic!("claim queued notices")
        };
        claimed
    }

    fn freeze(&self, ids: &[String]) -> InboxAttempt {
        // Most queue tests start with a simulated send that has already returned.
        let attempt = self.freeze_unreturned(ids);
        self.store
            .inbox_mark_send_returned(&attempt.attempt_id, 6)
            .unwrap();
        self.store
            .inbox_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
    }

    fn freeze_unreturned(&self, ids: &[String]) -> InboxAttempt {
        let claimed = self.claim(ids);
        let id = claimed.attempt.attempt_id.clone();
        let templates = crate::inbox::family_a::CoreTemplates::new(self.store.clone());
        let rendered = crate::inbox::render::prepare_items(
            &self.store,
            &claimed.items,
            &claimed.folds,
            crate::inbox::render::RenderMode::Idle,
            &templates,
        )
        .unwrap();
        let parts = claimed
            .items
            .iter()
            .map(|item| rendered[&item.item_id].as_ref().unwrap())
            .collect::<Vec<_>>();
        let request = BytesCommit {
            attempt_id: id.clone(),
            members: ids
                .iter()
                .map(|id| RenderedMember {
                    item_id: id.clone(),
                    kept: true,
                    render_failed: false,
                    counted_only: false,
                })
                .collect(),
            bytes_hash: "hash".into(),
            bytes: crate::inbox::render::assemble_delivery(
                &parts,
                crate::inbox::render::RenderMode::Idle,
                &templates,
                None,
                None,
            ),
            wire_request: json!({"send_id":claimed.attempt.send_id}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: 4,
        };
        let wake = crate::inbox::wake::freeze(
            &self.store,
            &claimed.attempt,
            &request,
            &claimed.items,
            &rendered,
            &claimed.folds,
        );
        assert!(wake.is_some());
        assert_eq!(
            self.store
                .inbox_commit_bytes_with_wake(&request, wake.as_deref())
                .unwrap(),
            BytesReply::Ready
        );
        assert!(self.store.inbox_mark_sending(&id, 5).unwrap());
        self.store.inbox_attempt(&id).unwrap().unwrap()
    }

    fn answer(&self) {
        self.conn
            .execute(
                "UPDATE ask_requests SET answered_at=6 WHERE request_id='ask'",
                [],
            )
            .unwrap();
    }

    fn item(&self, id: &str) -> InboxItem {
        self.store.inbox_get(id).unwrap().unwrap()
    }

    fn activity(&self, busy: bool, at: i64) {
        let binding = self.store.runner_head_binding("head").unwrap().unwrap();
        assert!(self
            .store
            .record_runner_head_observation(
                &binding,
                &prefrontal_core_store::runner_head::RunnerHeadObservation {
                    busy: Some(busy),
                    current_run: busy.then(|| "running-turn".into()),
                    last_finished_run: (!busy).then(|| "running-turn".into()),
                    last_turn_end_ms: (!busy).then_some(at),
                    observed_at_ms: Some(at),
                    ..Default::default()
                }
            )
            .unwrap());
    }

    fn scheduler(&self) -> InboxScheduler {
        InboxScheduler::new(
            self.store.clone(),
            Arc::new(Observer { idle: false }),
            Arc::new(crate::inbox::family_a::CoreTemplates::new(
                self.store.clone(),
            )),
            Arc::new(NoFamilyRules),
        )
        .with_adapter(
            TargetKind::Head,
            RUNNER_HEAD_ADAPTER,
            Arc::new(ManualAdapter(Some(self.adapter.clone()))),
        )
    }

    fn channel(&self) {
        use prefrontal_core::rooms::types::{RoomIdentity, RoomKind};
        use prefrontal_core::rooms::{CreateRoomInput, RoomInviteeInput};
        let harness = self
            .store
            .runner_head_binding("head")
            .unwrap()
            .unwrap()
            .harness;
        let mut member = RoomInviteeInput::member(&harness, "session");
        member.agent_id = Some("head".into());
        member.display_name = Some("Head".into());
        let mut input = CreateRoomInput::meeting("Sample runner room", vec![member]);
        input.room_id = Some("runner-room".into());
        input.mode = RoomKind::Channel;
        input.now = Some(1);
        let chair = RoomIdentity::new("opencode", "chair");
        prefrontal_core_store::bus_outbox::with_room_announce_context(
            &prefrontal_core_store::bus_outbox::RoomAnnounceContext {
                caller: chair.clone(),
                caller_directory: self._scratch.join("").to_string_lossy().into_owned(),
            },
            || self.store.create_room(&chair, &input),
        )
        .unwrap();
        let head = RoomIdentity::new(&harness, "session");
        self.store
            .enter(
                "runner-room",
                &head,
                &prefrontal_core::rooms::EnterRoomInput {
                    last_route: None,
                    send_id: None,
                    now: Some(3),
                },
            )
            .unwrap();
        self.conn
            .execute(
                "UPDATE inbox_item SET state='retired',retired_reason='obsolete'
            WHERE target_id='head' AND family='room_lifecycle' AND state='pending'",
                [],
            )
            .unwrap();
    }

    fn channel_post(&self, key: &str, text: &str, urgent: bool, now: i64) {
        self.store
            .post_with_operator(
                "runner-room",
                &prefrontal_core::rooms::types::RoomIdentity::new("opencode", "chair"),
                &prefrontal_core::rooms::RoomPostInput {
                    text: text.into(),
                    send_id: Some(key.into()),
                    reply_to_seq: None,
                    lease_generation: None,
                    now: Some(now),
                },
                urgent,
                None,
            )
            .unwrap();
    }

    async fn send_due(&self, scheduler: &InboxScheduler, at: i64) -> Option<InboxAttempt> {
        let Ok(pending) = scheduler
            .claim_target(&InboxTarget::Head("head".into()), false, at)
            .unwrap()
        else {
            return None;
        };
        let DeliveryOutcome::Sent { attempt_id } = scheduler.deliver(pending, at).unwrap() else {
            panic!("expected a send")
        };
        let attempt = self.store.inbox_attempt(&attempt_id).unwrap().unwrap();
        self.adapter.deliver(attempt.clone()).await;
        Some(attempt)
    }
}

struct Observer {
    idle: bool,
}

impl InboxObserver for Observer {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        Some(TargetActivity {
            idle: self.idle,
            boot_id: "test".into(),
            sequence: 1,
            capabilities: json!({}),
        })
    }
}

/// Captures real runner adapter requests with a scripted pending or landed outcome.
/// Shared-behavior tests can also land pending sends through the inbox receipt API.
pub(crate) struct CapturedSender {
    store: Arc<AlfonsoCoreStore>,
    landing: Mutex<std::collections::HashSet<String>>,
    status_calls: Mutex<Vec<(String, String)>>,
    streams:
        Mutex<std::collections::HashMap<String, tokio::sync::mpsc::UnboundedSender<CapturedSend>>>,
}

#[derive(Clone, Debug)]
pub(crate) struct CapturedSend {
    pub attempt_id: String,
    pub session_id: String,
    pub text: String,
    pub request: Value,
}

impl CapturedSender {
    pub(crate) fn register(
        rt: &crate::manager_runtime::ManagerRuntime,
        session: &str,
        project_root: &std::path::Path,
    ) -> tokio::sync::mpsc::UnboundedReceiver<CapturedSend> {
        rt.prepare_pi_runner_head_for_tests(session, project_root);
        Self::capture_adopted(rt, session)
    }

    pub(crate) fn capture_adopted(
        rt: &crate::manager_runtime::ManagerRuntime,
        session: &str,
    ) -> tokio::sync::mpsc::UnboundedReceiver<CapturedSend> {
        let mut sender = rt.test_head_sender.lock().unwrap();
        let sender = sender.get_or_insert_with(|| {
            Arc::new(Self {
                store: rt.store.clone(),
                landing: Mutex::default(),
                status_calls: Mutex::default(),
                streams: Mutex::default(),
            })
        });
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        sender.streams.lock().unwrap().insert(session.into(), tx);
        Self::observe(rt, session, true);
        rx
    }

    pub(crate) fn observe(rt: &crate::manager_runtime::ManagerRuntime, session: &str, idle: bool) {
        rt.observe_inbox_activity_for_tests(session, idle);
        let binding = rt
            .store
            .live_runner_head_bindings()
            .unwrap()
            .into_iter()
            .find(|binding| binding.native_session == session)
            .unwrap();
        let previous = rt
            .store
            .runner_head_observation(&binding.agent_id)
            .unwrap_or_default();
        let at = crate::clock::now_ms().max(previous.observed_at_ms.unwrap_or(0) + 1);
        let finished = if idle {
            previous.current_run.clone().or(previous.last_finished_run)
        } else {
            previous.last_finished_run
        };
        assert!(rt
            .store
            .record_runner_head_observation(
                &binding,
                &prefrontal_core_store::runner_head::RunnerHeadObservation {
                    busy: Some(!idle),
                    current_run: (!idle).then(|| format!("fixture-turn-{at}")),
                    last_finished_run: finished,
                    last_turn_end_ms: idle.then_some(at),
                    observed_at_ms: Some(at),
                    ..Default::default()
                }
            )
            .unwrap());
    }

    pub(crate) fn elapse_quiet_window(rt: &crate::manager_runtime::ManagerRuntime) {
        let sessions = rt
            .test_head_sender
            .lock()
            .unwrap()
            .as_ref()
            .map(|sender| {
                sender
                    .streams
                    .lock()
                    .unwrap()
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        for session in sessions {
            rt.elapse_runner_quiet_window_for_tests(&session);
        }
    }

    pub(crate) fn register_landing(
        rt: &crate::manager_runtime::ManagerRuntime,
        session: &str,
        root: &std::path::Path,
    ) -> tokio::sync::mpsc::UnboundedReceiver<CapturedSend> {
        let stream = Self::register(rt, session, root);
        rt.test_head_sender
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .landing
            .lock()
            .unwrap()
            .insert(session.into());
        stream
    }

    pub(crate) fn queued_checks(
        rt: &crate::manager_runtime::ManagerRuntime,
    ) -> Vec<(String, String)> {
        rt.test_head_sender
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .status_calls
            .lock()
            .unwrap()
            .clone()
    }
}

#[async_trait]
impl RunnerHeadSender for CapturedSender {
    async fn send(&self, agent: &str, request: Value) -> Result<Value, ErrorBody> {
        let binding = self.store.runner_head_binding(agent).unwrap().unwrap();
        let attempt = self
            .store
            .inbox_attempt_by_send_id(request["send_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let sent = CapturedSend {
            attempt_id: attempt.attempt_id,
            session_id: binding.native_session.clone(),
            text: request["prompt"].as_str().unwrap().into(),
            request,
        };
        self.streams
            .lock()
            .unwrap()
            .get(&binding.native_session)
            .unwrap()
            .send(sent)
            .unwrap();
        if self
            .landing
            .lock()
            .unwrap()
            .contains(&binding.native_session)
        {
            Ok(json!({"state":"active", "delivered":{"as":"turn", "ref":"run"}}))
        } else {
            Ok(json!({"state":"pending","submission_id":"captured"}))
        }
    }
    async fn queued_status(&self, agent: &str, send: &str) -> Result<Option<Value>, ErrorBody> {
        self.status_calls
            .lock()
            .unwrap()
            .push((agent.into(), send.into()));
        Ok(Some(json!({"state":"pending","submission_id":"captured"})))
    }
}

// Exercise inbox item selection and rendering into one runner prompt, but let
// tests await the receipt instead of racing a spawned task. The mock send
// returns synchronously; tests can then follow its queued status.
struct ManualAdapter(Option<RunnerHeadAdapter>);

#[path = "inbox_runner_head_queue/runner_head_send_terminal_0853_tests.rs"]
mod send_terminal_0853_tests;

impl InboxAdapter for ManualAdapter {
    fn wire_request_for_items(
        &self,
        attempt: &InboxAttempt,
        bytes: &[u8],
        items: &[InboxItem],
    ) -> Value {
        self.0.as_ref().map_or_else(
            || json!({}),
            |adapter| adapter.wire_request_for_items(attempt, bytes, items),
        )
    }
    fn wire_request(&self, attempt: &InboxAttempt, bytes: &[u8]) -> Value {
        self.0
            .as_ref()
            .map_or_else(|| json!({}), |adapter| adapter.wire_request(attempt, bytes))
    }
    fn send(&self, attempt: &InboxAttempt) {
        if let Some(adapter) = &self.0 {
            adapter
                .store
                .inbox_mark_send_returned(&attempt.attempt_id, attempt.sending_at_ms.unwrap())
                .unwrap();
        }
    }
}

#[tokio::test]
async fn person_words_are_individual_sends_and_only_opted_in_runners_keep_them() {
    use cortexkit_role_llm_runner_conformance::wire::send::SendRequest;

    let samples: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("send-notice-keep.json").unwrap(),
    )
    .unwrap();
    let kept_sample = &samples[0]["request"];
    for describe in crate::inbox::runner_head::delivery_tests::describes() {
        for declared in [false, true] {
            let f = Fixture::new(true);
            let mut describe = describe.clone();
            if declared {
                if !crate::runner_head::declares_group(&describe, "message_marks") {
                    describe["capabilities"]
                        .as_array_mut()
                        .unwrap()
                        .push(json!("message_marks"));
                }
                describe["capabilities"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!("notice_keep"));
            }
            // Yield for a person's words does not depend on support for keeping them.
            describe["capabilities"]
                .as_array_mut()
                .unwrap()
                .extend([json!("call_yield"), json!("notice_yield")]);
            let message_marks = crate::runner_head::declares_group(&describe, "message_marks");
            *f.sender.describe.lock().unwrap() = describe;
            *f.sender.send_reply.lock().unwrap() =
                json!({"state":"active", "delivered":{"as":"turn", "ref":"run"}});
            let scheduler = f.scheduler();
            f.activity(true, 2);
            let mut personal = vec![];
            for family in [
                "user_answer",
                "user_clarification",
                "review",
                "user_message",
            ] {
                let id = f.notice(family);
                f.conn.execute(
                    "UPDATE inbox_item SET family=?1, principal=CASE WHEN ?1='user_message' THEN 'user' ELSE principal END WHERE item_id=?2",
                    [family, &id],
                ).unwrap();
                personal.push((family, id));
            }
            let ordinary = [f.notice("ordinary-first"), f.notice("ordinary-second")];
            for id in &ordinary {
                f.conn
                    .execute(
                        "UPDATE inbox_item SET family='worker_notice' WHERE item_id=?1",
                        [id],
                    )
                    .unwrap();
            }
            for now in 10..15 {
                let attempt = f.send_due(&scheduler, now).await.unwrap();
                let wire = f.sender.sends.lock().unwrap().last().unwrap().clone();
                assert!(wire.get("_core_inbox_keep").is_none());
                assert!(wire.get("_core_inbox_delivery").is_none());
                let carried = personal
                    .iter()
                    .filter(|(_, id)| {
                        f.item(id).attempt_id.as_deref() == Some(attempt.attempt_id.as_str())
                    })
                    .collect::<Vec<_>>();
                if carried.is_empty() {
                    for id in &ordinary {
                        assert_eq!(
                            f.item(id).attempt_id.as_deref(),
                            Some(attempt.attempt_id.as_str())
                        );
                    }
                    let body = wire["prompt"].as_str().unwrap();
                    assert!(body.contains("Sample ordinary-first"));
                    assert!(body.contains("Sample ordinary-second"));
                    assert_eq!(wire["delivery"], json!(["tool_result", "idle_start"]));
                    assert!(wire.get("yield").is_none());
                    assert!(wire.get("keep").is_none());
                } else {
                    assert_eq!(carried.len(), 1);
                    let (family, id) = carried[0];
                    assert_eq!(wire["delivery"], json!(["steer", "idle_start"]), "{family}");
                    assert_eq!(wire["yield"], true, "{family}");
                    let body = wire["prompt"].as_str().unwrap();
                    assert!(body.contains(&format!("Sample {family}")));
                    assert!(!body.contains("Sample ordinary-"));
                    for (other_family, other_id) in &personal {
                        if other_id != id {
                            assert!(!body.contains(&format!("Sample {other_family}")));
                        }
                    }
                    if declared {
                        assert_eq!(wire["notice"], kept_sample["notice"]);
                        assert_eq!(wire["keep"], kept_sample["keep"]);
                        assert!(wire.get("speaks_for").is_none());
                        let typed: SendRequest = serde_json::from_value(wire).unwrap();
                        assert_eq!(
                            typed.check_notice_keep(true, Some("core"), "core"),
                            Ok(true)
                        );
                    } else {
                        assert!(wire.get("keep").is_none());
                        if *family == "user_message" {
                            assert!(wire.get("notice").is_none());
                            assert_eq!(body, "Sample user_message");
                        } else if message_marks {
                            assert_eq!(wire["notice"], true);
                        } else {
                            assert!(wire.get("notice").is_none());
                        }
                    }
                }
            }
            assert_eq!(f.sender.sends.lock().unwrap().len(), 5);
            assert!(f.send_due(&scheduler, 20).await.is_none());
            for (_, id) in personal {
                assert_eq!(
                    f.item(&id).state,
                    cortexkit_role_agent_inbox::read::ItemState::Landed
                );
            }
        }
    }
}

#[tokio::test]
async fn h_arriving_behind_r_reaches_the_next_step_without_waiting_for_landing() {
    for describe in crate::inbox::runner_head::delivery_tests::describes() {
        let f = Fixture::new(true);
        *f.sender.describe.lock().unwrap() = describe;
        let scheduler = f.scheduler();
        f.activity(true, 2);
        let stall = f.stall();
        let riding = f.send_due(&scheduler, 10).await.unwrap();
        assert_eq!(
            f.sender.sends.lock().unwrap()[0]["delivery"],
            json!(["tool_result", "idle_start"])
        );
        let reminder = f.reminder();
        let next_step = f.send_due(&scheduler, 20).await.unwrap();
        assert_eq!(f.sender.sends.lock().unwrap().len(), 2);
        *f.sender.status.lock().unwrap() = json!({"state":"pending", "delivered":{"at":25}});
        f.adapter.reconcile_queued(30).await.unwrap();
        assert_eq!(
            f.item(&stall).state,
            cortexkit_role_agent_inbox::read::ItemState::Landed
        );
        *f.sender.status.lock().unwrap() = json!({"state":"pending", "submission_id":"submission"});
        assert_ne!(next_step.attempt_id, riding.attempt_id);
        assert_eq!(
            f.item(&reminder).attempt_id.as_deref(),
            Some(next_step.attempt_id.as_str())
        );
        assert_eq!(
            f.sender.sends.lock().unwrap()[1]["delivery"],
            json!(["steer", "idle_start"])
        );
        // No idle observation or turn-end receipt occurred: the head is still
        // working, and the next bundle can already reach its next step.
        assert!(f.send_due(&scheduler, 50).await.is_none());
    }
}

#[test]
fn runner_head_bundle_precedence_is_h_over_r_over_q_in_either_member_order() {
    let f = Fixture::new(true);
    let item = f.notice("bundle-priority");
    let claimed = f.claim(&[item.clone()]);
    let mut peer = f.item(&item);
    peer.family = "peer_message".into();
    let mut with_urgency = |urgency: &str| {
        peer.source["urgency"] = json!(urgency);
        peer.clone()
    };
    let quiet = with_urgency("low");
    let riding = with_urgency("medium");
    let next_step = with_urgency("high");
    for describe in crate::inbox::runner_head::delivery_tests::describes() {
        for (mut members, expected) in [
            (vec![quiet.clone()], Value::Null),
            (
                vec![quiet.clone(), riding.clone()],
                json!(["tool_result", "idle_start"]),
            ),
            (
                vec![quiet.clone(), riding.clone(), next_step.clone()],
                json!(["steer", "idle_start"]),
            ),
        ] {
            for _ in 0..2 {
                let request = f.adapter.wire_request_for_items(
                    &claimed.attempt,
                    b"unchanged bundle",
                    &members,
                );
                let wire = crate::runner_head::core_send_request(request, &describe);
                assert_eq!(wire["delivery"], expected);
                assert_eq!(wire["prompt"], "unchanged bundle");
                members.reverse();
            }
        }
    }
}

#[tokio::test]
async fn runner_head_bundle_uses_most_urgent_member_and_open_h_or_r_does_not_hold_r() {
    for describe in crate::inbox::runner_head::delivery_tests::describes() {
        for with_question in [false, true] {
            let f = Fixture::new(true);
            *f.sender.describe.lock().unwrap() = describe.clone();
            let scheduler = f.scheduler();
            f.activity(true, 2);
            f.stall();
            f.notice("quiet-family");
            if with_question {
                f.reminder();
            }
            f.send_due(&scheduler, 10).await.unwrap();
            assert_eq!(
                f.sender.sends.lock().unwrap()[0]["delivery"],
                if with_question {
                    json!(["steer", "idle_start"])
                } else {
                    json!(["tool_result", "idle_start"])
                }
            );
            let later = f.stall_since(11);
            f.send_due(&scheduler, 20).await.unwrap();
            assert_eq!(
                f.sender.sends.lock().unwrap()[1]["delivery"],
                json!(["tool_result", "idle_start"])
            );
            assert_eq!(
                f.item(&later).state,
                cortexkit_role_agent_inbox::read::ItemState::InFlight
            );
        }
    }
}

#[tokio::test]
async fn busy_opencode2_head_admits_tool_results_behind_an_open_plain_queue_wake() {
    let f = Fixture::on_runner(true, "opencode2", "thalamus-harness");
    *f.sender.describe.lock().unwrap() = serde_json::from_str(include_str!(
        "../../../../../test-vectors/thalamus-on-next-view-v1/opencode2-role.describe.json"
    ))
    .unwrap();
    let scheduler = f.scheduler();
    f.activity(true, 2);
    f.notice("plain-queue");
    let queued = f.send_due(&scheduler, 10).await.unwrap();
    assert!(f.sender.sends.lock().unwrap()[0]["delivery"].is_null());

    let notice = f.stall_since(11);
    let riding = f
        .send_due(&scheduler, 20)
        .await
        .expect("a tool-result wake can be admitted before the plain queue lands");
    assert_ne!(queued.attempt_id, riding.attempt_id);
    assert_eq!(f.item(&notice).attempt_id, Some(riding.attempt_id));
    assert_eq!(
        f.sender.sends.lock().unwrap()[1]["delivery"],
        json!(["tool_result", "idle_start"])
    );
    assert_eq!(
        f.store
            .inbox_attempt(&queued.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Sending
    );

    let quiet = f.notice_at("later-plain-queue", 21);
    assert!(f.send_due(&scheduler, 22).await.is_none());
    let awaited = f.notice_at("awaited-review", 23);
    f.conn.execute(
        "UPDATE inbox_item SET family='awaited_work_result',
           source_json=json_object('module','test','work_key','review','progress_seq',NULL),
           notice_json=json_set(notice_json,'$.data.notice_record',json_object('writer','test','id','result'))
         WHERE item_id=?1", [&awaited],
    ).unwrap();
    f.conn
        .execute(
            "INSERT INTO awaited_work (module_id, work_key, owner_kind, owner_id, label, state,
          instance, opened_at_ms, ended_at_ms, notice_inbox_id)
         VALUES ('test','review','head','head','Review','done','test',1,23,?1)",
            [&awaited],
        )
        .unwrap();
    let result = f.send_due(&scheduler, 24).await.unwrap();
    assert_eq!(f.item(&awaited).attempt_id, Some(result.attempt_id));
    assert_eq!(f.item(&quiet).state, ItemState::Pending);
    assert_eq!(
        f.sender.sends.lock().unwrap()[2]["delivery"],
        json!(["tool_result", "idle_start"])
    );
}

#[tokio::test]
async fn tool_result_worker_notice_still_waits_behind_a_plain_queue_send_without_a_busy_reading() {
    let f = Fixture::new(true);
    let scheduler = f.scheduler();
    f.activity(false, 2);
    f.notice("plain-queue");
    f.send_due(&scheduler, 70_000).await.unwrap();
    let notice = f.notice("ordinary-worker-notice");
    f.conn.execute("UPDATE inbox_item SET family='worker_notice', source_json=json_set(source_json,'$.delivered_severity','attention') WHERE item_id=?1", [&notice]).unwrap();
    assert!(f.send_due(&scheduler, 140_000).await.is_none());
    *f.sender.status.lock().unwrap() = json!({"state":"pending", "delivered":{"at":140_005}});
    f.adapter.reconcile_queued(140_010).await.unwrap();
    f.send_due(&scheduler, 140_020).await.unwrap();
    assert_eq!(
        f.sender.sends.lock().unwrap()[1]["delivery"],
        json!(["tool_result", "idle_start"])
    );
}

#[tokio::test]
async fn urgent_worker_notice_bypasses_plain_queue_and_takes_ordinary_members() {
    let f = Fixture::new(true);
    let scheduler = f.scheduler();
    f.notice("plain-queue");
    f.send_due(&scheduler, 10).await.unwrap();
    let ordinary = f.notice("ordinary-pending");
    let urgent = f.notice("urgent-worker-notice");
    f.conn.execute("UPDATE inbox_item SET family='worker_notice', source_json=json_set(source_json,'$.delivered_severity','urgent') WHERE item_id=?1", [&urgent]).unwrap();
    let sent = f.send_due(&scheduler, 20).await.unwrap();
    assert_eq!(
        f.item(&ordinary).attempt_id.as_deref(),
        Some(sent.attempt_id.as_str())
    );
    assert_eq!(
        f.item(&urgent).attempt_id.as_deref(),
        Some(sent.attempt_id.as_str())
    );
    assert_eq!(
        f.sender.sends.lock().unwrap()[1]["delivery"],
        json!(["tool_result", "idle_start"])
    );
}

#[tokio::test]
async fn urgent_question_bypasses_open_plain_queue_and_open_urgent_send_while_busy() {
    for mut describe in crate::inbox::runner_head::delivery_tests::describes() {
        describe["capabilities"]
            .as_array_mut()
            .unwrap()
            .extend([json!("call_yield"), json!("notice_yield")]);
        let f = Fixture::new(true);
        *f.sender.describe.lock().unwrap() = describe;
        let scheduler = f.scheduler();
        f.activity(true, 2);
        let plain_member = f.notice("plain-queue");
        let plain = f.send_due(&scheduler, 10).await.unwrap();
        let ordinary = f.notice("ordinary-waits");
        let listener = crate::inbox::runner_wake::RunnerInboxListener::new(
            f.store.clone(),
            Default::default(),
        );
        let (targets, read) =
            read_metrics::measure_inbox_body_reads(|| listener.resolve_for_test("head"));
        let target = InboxTarget::Head("head".into());
        assert_eq!(targets.unwrap(), [target.clone()]);
        let reader_bytes = read.values().sum::<usize>();
        let (claim, read) =
            read_metrics::measure_inbox_body_reads(|| scheduler.claim_target(&target, false, 11));
        assert!(claim.unwrap().is_err());
        // Claim may load pending candidates, but needs no bodies from the open attempt.
        let writer_bytes = read.get(&plain.attempt_id).copied().unwrap_or(0)
            + read.get(&plain_member).copied().unwrap_or(0);
        assert_eq!(
            (reader_bytes, writer_bytes),
            (0, 0),
            "body bytes from the open hold, in the listener and claimant"
        );

        let question = f.reminder();
        let urgent = f.send_due(&scheduler, 20).await.unwrap();
        assert_eq!(
            urgent.wire_request.as_ref().unwrap()["_core_inbox_delivery"],
            "h"
        );
        assert_eq!(
            f.item(&question).attempt_id.as_deref(),
            Some(urgent.attempt_id.as_str())
        );
        assert_eq!(
            f.item(&ordinary).attempt_id.as_deref(),
            Some(urgent.attempt_id.as_str()),
            "a next-step question takes the pending ordinary bundle with it"
        );

        let peer = f.notice("high-peer");
        f.conn.execute("UPDATE inbox_item SET family='peer_message',source_json=json_set(source_json,'$.urgency','high') WHERE item_id=?1", [&peer]).unwrap();
        let next = f.send_due(&scheduler, 21).await.unwrap();
        assert_eq!(
            f.item(&peer).attempt_id.as_deref(),
            Some(next.attempt_id.as_str())
        );
        assert_eq!(
            f.store
                .inbox_attempt(&plain.attempt_id)
                .unwrap()
                .unwrap()
                .phase,
            prefrontal_core_store::inbox::AttemptPhase::Sending
        );
        let sends = f.sender.sends.lock().unwrap();
        assert_eq!(sends.len(), 3);
        for send in &sends[1..] {
            assert_eq!(send["delivery"], json!(["steer", "idle_start"]));
            assert_eq!(send["yield"], true);
        }
    }
}

#[tokio::test]
async fn person_words_bypass_an_open_plain_queue_while_busy() {
    for family in [
        "user_answer",
        "user_clarification",
        "review",
        "user_message",
    ] {
        let f = Fixture::new(true);
        let scheduler = f.scheduler();
        f.activity(true, 2);
        f.notice("plain-queue");
        f.send_due(&scheduler, 10).await.unwrap();
        let personal = f.notice(family);
        f.conn
            .execute(
                "UPDATE inbox_item SET family=?1 WHERE item_id=?2",
                [family, &personal],
            )
            .unwrap();
        let attempt = f.send_due(&scheduler, 20).await.unwrap();
        assert_eq!(
            attempt.wire_request.as_ref().unwrap()["_core_inbox_keep"],
            true
        );
        assert_eq!(
            f.item(&personal).attempt_id.as_deref(),
            Some(attempt.attempt_id.as_str())
        );
    }
}

#[tokio::test]
async fn runner_holds_ride_information_until_a_wake_in_either_activity_state() {
    for busy in [false, true] {
        let f = Fixture::new(true);
        let scheduler = f.scheduler();
        f.activity(busy, 2);
        let item = f.notice("information");
        f.conn.execute("UPDATE inbox_item SET family='worker_notice',attention='ride',notice_json=json_set(notice_json,'$.attention','ride') WHERE item_id=?1", [&item]).unwrap();
        let attempt = f.send_due(&scheduler, 10).await;
        assert!(attempt.is_none());
        assert!(f.sender.sends.lock().unwrap().is_empty());
        assert_eq!(f.item(&item).state, ItemState::Pending);
        let wake = f.reminder();
        let bundle = f.send_due(&scheduler, 11).await.unwrap();
        assert_eq!(f.item(&item).attempt_id, Some(bundle.attempt_id.clone()));
        assert_eq!(f.item(&wake).attempt_id, Some(bundle.attempt_id));
        assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn unaddressed_room_posts_wait_through_turn_end_then_fold_into_one_wake_send() {
    for (harness, runner) in [("opencode", "thalamus-harness"), ("broca", "broca")] {
        let f = Fixture::on_runner(true, harness, runner);
        f.channel();
        let scheduler = f.scheduler();
        let target = InboxTarget::Head("head".into());
        for (n, at) in [1_000, 33_000, 77_000].into_iter().enumerate() {
            f.channel_post(
                &format!("ride-{n}"),
                &format!("Sample unaddressed post {n}"),
                false,
                at,
            );
            assert!(f.send_due(&scheduler, at + 1).await.is_none());
        }
        f.activity(false, 80_000);
        for at in [80_001, 140_001, 200_000] {
            assert!(f.send_due(&scheduler, at).await.is_none());
        }
        assert!(f.sender.sends.lock().unwrap().is_empty());
        assert!(f
            .store
            .inbox_runner_head_queued_attempts()
            .unwrap()
            .is_empty());
        let held = f.store.inbox_pending_items(&target).unwrap();
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].notice.attention, Attention::Ride);
        assert!(held[0].attempt_id.is_none());

        f.channel_post("wake", "@Head Sample addressed post", false, 200_001);
        let bundle = f.send_due(&scheduler, 200_002).await.unwrap();
        let sends = f.sender.sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        let body = sends[0]["prompt"].as_str().unwrap();
        for text in [
            "unaddressed post 0",
            "unaddressed post 1",
            "unaddressed post 2",
            "addressed post",
        ] {
            assert!(body.contains(text), "{body}");
        }
        drop(sends);
        let covered: i64 = f
            .conn
            .query_row(
                "SELECT max(seq) FROM room_events WHERE room_id='runner-room' AND kind='post'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let delivered: i64 = f.conn.query_row(
            "SELECT inbox_delivered_seq FROM room_members WHERE room_id='runner-room' AND agent_id='head'",
            [], |row| row.get(0),
        ).unwrap();
        assert!(delivered < covered);
        f.store
            .inbox_receipt(&bundle.attempt_id, &ReceiptOutcome::Landed, 200_003)
            .unwrap();
        let (ack, delivered): (i64, i64) = f.conn.query_row(
            "SELECT ack_cursor,inbox_delivered_seq FROM room_members WHERE room_id='runner-room' AND agent_id='head'",
            [], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(delivered, covered);
        assert!(ack < delivered);
        assert!(f.store.inbox_pending_items(&target).unwrap().is_empty());
        assert!(f.send_due(&scheduler, 260_003).await.is_none());
    }
}

#[tokio::test]
async fn idle_runner_never_sends_ride_only_room_posts_past_the_quiet_window() {
    let f = Fixture::new(true);
    f.activity(false, 2);
    f.channel();
    let scheduler = f.scheduler();
    for (key, text, at) in [
        ("ordinary", "Sample unaddressed post", 1_000),
        ("broadcast", "@all Sample nonurgent broadcast", 66_000),
    ] {
        f.channel_post(key, text, false, at);
        assert!(f.send_due(&scheduler, at + 1).await.is_none());
    }
    assert!(f.send_due(&scheduler, 180_000).await.is_none());
    assert!(f.sender.sends.lock().unwrap().is_empty());
    let held = f
        .store
        .inbox_pending_items(&InboxTarget::Head("head".into()))
        .unwrap();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].notice.attention, Attention::Ride);
    assert!(held[0].attempt_id.is_none());
}

#[test]
fn runner_claim_rechecks_wake_anchor_after_filtering_and_policy_downgrades() {
    for downgraded in [false, true] {
        let f = Fixture::new(true);
        let ride = f.notice("ride");
        f.conn.execute("UPDATE inbox_item SET attention='ride',notice_json=json_set(notice_json,'$.attention','ride') WHERE item_id=?1", [&ride]).unwrap();
        let wake = f.notice("wake");
        if !downgraded {
            f.conn.execute("UPDATE inbox_item SET expires_at_ms=5,notice_json=json_set(notice_json,'$.expires_at_ms',5) WHERE item_id=?1", [&wake]).unwrap();
        }
        let reply = f
            .store
            .inbox_claim(&InboxClaim {
                target: InboxTarget::Head("head".into()),
                candidate_ids: vec![ride.clone(), wake.clone()],
                trigger: ClaimTrigger::Ride,
                expected_residence_epoch: f
                    .store
                    .inbox_target_residence(&InboxTarget::Head("head".into()))
                    .unwrap()
                    .unwrap()
                    .epoch,
                observation: ActivityObservation {
                    boot_id: "busy-head".into(),
                    sequence: 1,
                    idle: false,
                    capabilities: json!({}),
                },
                ride_only_ids: if downgraded { vec![wake] } else { vec![] },
                now_ms: 10,
            })
            .unwrap();
        assert!(matches!(reply, ClaimReply::NothingClaimable));
        assert_eq!(f.item(&ride).state, ItemState::Pending);
        assert!(f.item(&ride).attempt_id.is_none());
        assert!(f
            .store
            .inbox_runner_head_queued_attempts()
            .unwrap()
            .is_empty());
    }
}

#[test]
fn release_does_not_claim_a_preexisting_message_arrived_during_dnd() {
    for during in [false, true] {
        let f = Fixture::new(true);
        let mut members = vec![f.notice("already waiting before DND")];
        assert_eq!(f.item(&members[0]).created_at_ms, 2);
        let layer = DndLayerKey::UserAgent("head".into());
        f.store.inbox_dnd_set(&layer, 90_000, 10).unwrap().unwrap();
        if during {
            members.push(f.notice_at("arrived after DND began", 10));
        }
        f.store.inbox_dnd_clear(&layer, 20).unwrap();
        let record = f.store.inbox_open_releases().unwrap().pop().unwrap();
        assert_eq!(record.members, members);

        let driver = crate::inbox::release::ReleaseDriver::new(
            f.store.clone(),
            Arc::new(Observer { idle: false }),
            Arc::new(crate::inbox::family_a::CoreTemplates::new(f.store.clone())),
            Arc::new(crate::inbox::release::NoQuietHours),
        )
        .with_adapter(
            RUNNER_HEAD_ADAPTER,
            Arc::new(ManualAdapter(Some(f.adapter.clone()))),
        );
        let claimed = driver.claim(&record, 61_000).unwrap().unwrap();
        let attempt = driver.commit(claimed, 61_000).unwrap().unwrap();
        let bytes = attempt
            .bytes
            .as_deref()
            .expect("release bytes are committed");
        let text = std::str::from_utf8(bytes).unwrap();
        assert!(
            text.contains("1 message was already waiting when it began"),
            "{text}"
        );
        assert_eq!(
            text.contains("; 1 message arrived while it was on."),
            during,
            "{text}"
        );
    }
}

#[tokio::test]
async fn runner_release_retries_at_the_idle_coalescing_deadline() {
    let f = Fixture::new(true);
    let hold = DndLayerKey::MoveHold("head".into());
    f.store.inbox_dnd_set(&hold, 90_000, 1).unwrap().unwrap();
    let wake = f.notice("held-ordinary-wake");
    f.activity(false, 1_000);
    f.store.inbox_dnd_clear(&hold, 1_010).unwrap();
    assert_eq!(f.store.inbox_open_releases().unwrap()[0].members, [wake]);

    let release = crate::inbox::release::ReleaseDriver::new(
        f.store.clone(),
        Arc::new(Observer { idle: false }),
        Arc::new(crate::inbox::family_a::CoreTemplates::new(f.store.clone())),
        Arc::new(crate::inbox::release::NoQuietHours),
    )
    .with_adapter(
        RUNNER_HEAD_ADAPTER,
        Arc::new(ManualAdapter(Some(f.adapter.clone()))),
    );
    let deferred = release.run_pass(1_010).unwrap();
    assert_eq!(deferred.sent, 0);
    assert_eq!(deferred.next_due_ms, Some(61_000));
    assert_eq!(release.run_pass(61_000).unwrap().sent, 1);
}

#[tokio::test]
async fn runner_release_with_expired_wake_keeps_ride_members_for_the_next_wake() {
    let f = Fixture::new(true);
    let hold = DndLayerKey::MoveHold("head".into());
    f.store.inbox_dnd_set(&hold, 1_000_000, 1).unwrap().unwrap();
    let ride = f.notice("held-ride");
    f.conn.execute("UPDATE inbox_item SET attention='ride',notice_json=json_set(notice_json,'$.attention','ride') WHERE item_id=?1", [&ride]).unwrap();
    let wake = f.notice("expiring-wake");
    f.conn.execute("UPDATE inbox_item SET expires_at_ms=20,notice_json=json_set(notice_json,'$.expires_at_ms',20) WHERE item_id=?1", [&wake]).unwrap();
    f.store.inbox_dnd_clear(&hold, 10).unwrap();
    let release = crate::inbox::release::ReleaseDriver::new(
        f.store.clone(),
        Arc::new(Observer { idle: false }),
        Arc::new(crate::inbox::family_a::CoreTemplates::new(f.store.clone())),
        Arc::new(crate::inbox::release::NoQuietHours),
    )
    .with_adapter(
        RUNNER_HEAD_ADAPTER,
        Arc::new(ManualAdapter(Some(f.adapter.clone()))),
    );
    assert_eq!(release.run_pass(30).unwrap().sent, 0);
    assert_eq!(f.item(&wake).state, ItemState::Retired);
    assert_eq!(f.item(&ride).state, ItemState::Pending);
    assert!(f.item(&ride).attempt_id.is_none());
    assert!(f.sender.sends.lock().unwrap().is_empty());
    let next_wake = f.reminder();
    let bundle = f.send_due(&f.scheduler(), 31).await.unwrap();
    assert_eq!(f.item(&ride).attempt_id, Some(bundle.attempt_id.clone()));
    assert_eq!(f.item(&next_wake).attempt_id, Some(bundle.attempt_id));
    assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn runner_release_preserves_wake_delivery_markers_without_holding_the_queue() {
    use crate::inbox::release::{NoQuietHours, ReleaseDriver};
    use cortexkit_role_agent_inbox::post::{Content, Notice};

    let cases: &[(&[(&str, Attention)], &str, bool)] = &[
        (
            &[
                ("room_lifecycle", Attention::Wake),
                ("external_event", Attention::Wake),
            ],
            "r",
            false,
        ),
        (
            &[
                ("test", Attention::Wake),
                ("external_event", Attention::Ride),
            ],
            "r",
            false,
        ),
        (&[("user_answer", Attention::Wake)], "h", true),
    ];
    for &(members, delivery, keep) in cases {
        let post = |f: &Fixture, family, attention, key, now| {
            f.store
                .inbox_insert(
                    &InboxContext::core(family, attention),
                    &InboxTarget::Head("head".into()),
                    &Notice::new(key, Content::text(format!("Body for {key}")), attention),
                    &[],
                    now,
                )
                .unwrap()
                .unwrap()
                .item_id
                .unwrap()
        };
        let wake = Fixture::new(true);
        let held = Fixture::new(true);
        let hold = DndLayerKey::MoveHold("head".into());
        held.store
            .inbox_dnd_set(&hold, 1_000_000, 2)
            .unwrap()
            .unwrap();
        let mut held_ids = Vec::new();
        let mut wake_ids = Vec::new();
        for &(family, attention) in members {
            held_ids.push(post(&held, family, attention, family, 3));
            wake_ids.push(post(&wake, family, attention, family, 3));
        }

        let wake_attempt = wake.send_due(&wake.scheduler(), 10).await.unwrap();
        assert_eq!(wake_attempt.trigger, ClaimTrigger::Wake);
        for (id, (family, _)) in wake_ids.into_iter().zip(members) {
            assert_eq!(
                wake.item(&id).attempt_id,
                Some(wake_attempt.attempt_id.clone()),
                "wake bundle should include {family} from {members:?}"
            );
        }
        held.store.inbox_dnd_clear(&hold, 9).unwrap();
        let releases = held.store.inbox_open_releases().unwrap();
        assert_eq!(releases.len(), 1, "one release for {members:?}");
        for id in &held_ids {
            assert!(
                releases[0].members.contains(id),
                "held bundle should include {id} from {members:?}"
            );
        }
        let release = ReleaseDriver::new(
            held.store.clone(),
            Arc::new(Observer { idle: false }),
            Arc::new(crate::inbox::family_a::CoreTemplates::new(
                held.store.clone(),
            )),
            Arc::new(NoQuietHours),
        )
        .with_adapter(
            RUNNER_HEAD_ADAPTER,
            Arc::new(ManualAdapter(Some(held.adapter.clone()))),
        );
        assert_eq!(release.run_pass(10).unwrap().sent, 1, "send {members:?}");
        let release_id = held.item(&held_ids[0]).attempt_id.unwrap();
        let released = held.store.inbox_attempt(&release_id).unwrap().unwrap();
        assert_eq!(released.trigger, ClaimTrigger::Release);
        for id in &held_ids {
            assert_eq!(
                held.item(id).attempt_id.as_deref(),
                Some(release_id.as_str())
            );
        }
        held.adapter.deliver(released.clone()).await;

        if !keep {
            let later = post(&held, "worker_notice", Attention::Wake, "later", 11);
            let next = held
                .send_due(&held.scheduler(), 12)
                .await
                .expect("an open tool-result release must not hold the ordinary queue position");
            assert_eq!(held.item(&later).attempt_id, Some(next.attempt_id));
            assert_eq!(held.item(&held_ids[0]).state, ItemState::InFlight);
        }

        let wake_request = wake_attempt.wire_request.unwrap();
        let release_request = released.wire_request.unwrap();
        assert_eq!(
            wake_request["_core_inbox_delivery"], delivery,
            "{members:?}"
        );
        assert_eq!(
            release_request.get("_core_inbox_delivery"),
            wake_request.get("_core_inbox_delivery")
        );
        assert_eq!(
            wake_request.get("_core_inbox_keep"),
            keep.then_some(&Value::Bool(true))
        );
        assert_eq!(
            release_request.get("_core_inbox_keep"),
            wake_request.get("_core_inbox_keep")
        );
        if members
            .iter()
            .any(|(_, attention)| *attention == Attention::Ride)
        {
            let prompt = release_request["prompt"].as_str().unwrap();
            assert!(prompt.contains("Not shown in full:"));
            assert!(!prompt.contains("Body for external_event"));
        }
    }
}

#[tokio::test]
async fn urgent_all_and_named_room_posts_still_send_to_idle_runners() {
    for (text, urgent, due) in [
        ("@all Sample urgent broadcast", true, 1_001),
        ("@Head Sample named post", false, 61_000),
    ] {
        let f = Fixture::new(true);
        f.activity(false, 2);
        f.channel();
        f.channel_post("wake", text, urgent, 1_000);
        let items = f
            .store
            .inbox_pending_items(&InboxTarget::Head("head".into()))
            .unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].notice.attention, Attention::Wake);
        let scheduler = f.scheduler();
        assert!(f.send_due(&scheduler, due).await.is_some());
        assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn busy_runner_holds_successive_items_and_bundles_them_after_turn_end() {
    let f = Fixture::new(true);
    let scheduler = f.scheduler();
    f.activity(true, 2);
    let first = f.notice("first");
    let first_attempt = f.send_due(&scheduler, 10).await.unwrap();
    assert_eq!(first_attempt.delivery_mode, RUNNER_HEAD_QUEUE);
    assert_eq!(
        f.item(&first).state,
        cortexkit_role_agent_inbox::read::ItemState::InFlight
    );
    let second = f.notice("second");
    assert!(f.send_due(&scheduler, 20).await.is_none());
    let third = f.notice("third");
    assert!(f.send_due(&scheduler, 30).await.is_none());
    assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
    for id in [&second, &third] {
        assert_eq!(
            f.item(id).state,
            cortexkit_role_agent_inbox::read::ItemState::Pending
        );
        assert!(f.item(id).attempt_id.is_none());
    }
    f.activity(false, 40);
    assert!(f.send_due(&scheduler, 50).await.is_none());
    assert!(f.send_due(&scheduler, 60_039).await.is_none());
    let bundle = f.send_due(&scheduler, 60_040).await.unwrap();
    assert_eq!(bundle.delivery_mode, RUNNER_HEAD_QUEUE);
    assert_eq!(
        f.item(&second).attempt_id.as_deref(),
        Some(bundle.attempt_id.as_str())
    );
    assert_eq!(
        f.item(&third).attempt_id.as_deref(),
        Some(bundle.attempt_id.as_str())
    );
    let sends = f.sender.sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    let body = sends[1]["prompt"].as_str().unwrap();
    assert!(body.contains("Sample second"));
    assert!(body.contains("Sample third"));
    assert!(!body.contains("Sample first"));
    drop(sends);
    f.notice("fourth");
    assert!(
        f.send_due(&scheduler, 60_050).await.is_none(),
        "stale idle cannot admit another send"
    );
}

#[tokio::test(start_paused = true)]
async fn six_room_posts_five_seconds_apart_start_one_idle_runner_delivery() {
    let f = Fixture::new(true);
    f.activity(false, -120_000);
    f.channel();
    let scheduler = f.scheduler();
    let clock = tokio::time::Instant::now();
    let target = InboxTarget::Head("head".into());
    for n in 0..6 {
        let now = 1_000 + clock.elapsed().as_millis() as i64;
        f.channel_post(
            &format!("post-{n}"),
            &format!("@Head Sample post {n}"),
            false,
            now,
        );
        assert_eq!(
            crate::inbox::runner_wake::drive_targets(&scheduler, &[target.clone()], now).sent,
            0
        );
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
    }
    assert_eq!(scheduler.run_pass(60_999).unwrap().sent, 0);
    assert_eq!(scheduler.run_pass(61_000).unwrap().sent, 1);
    let item = f.store.inbox_pending_items(&target).unwrap();
    assert!(item.is_empty());
    let attempts = f.store.inbox_runner_head_queued_attempts().unwrap();
    assert_eq!(attempts.len(), 1);
    let body = String::from_utf8(attempts[0].bytes.clone().unwrap()).unwrap();
    for n in 0..6 {
        assert!(body.contains(&format!("post {n}")), "{body}");
    }
    f.store
        .inbox_receipt(&attempts[0].attempt_id, &ReceiptOutcome::Landed, 61_001)
        .unwrap();
    assert_eq!(scheduler.run_pass(121_001).unwrap().sent, 0);
}

#[tokio::test(start_paused = true)]
async fn idle_runner_question_takes_pending_room_posts_within_one_pass() {
    let f = Fixture::new(true);
    f.activity(false, 2);
    f.channel();
    f.channel_post("first", "@Head Sample ordinary post", false, 1_000);
    let scheduler = f.scheduler();
    assert_eq!(scheduler.run_pass(1_001).unwrap().sent, 0);
    let question = f.reminder();
    let report = crate::inbox::runner_wake::drive_targets(
        &scheduler,
        &[InboxTarget::Head("head".into())],
        1_002,
    );
    assert_eq!(report.sent, 1);
    let attempt = f
        .store
        .inbox_attempt(&f.item(&question).attempt_id.unwrap())
        .unwrap()
        .unwrap();
    let body = String::from_utf8(attempt.bytes.unwrap()).unwrap();
    assert!(body.contains("ordinary post"), "{body}");
    assert!(f
        .store
        .inbox_pending_items(&InboxTarget::Head("head".into()))
        .unwrap()
        .is_empty());
}

#[tokio::test(start_paused = true)]
async fn urgent_room_post_survives_replacement_and_takes_the_idle_bundle_immediately() {
    use crate::inbox::runner_wake::{drive_targets, RunnerInboxListener};

    let f = Fixture::new(true);
    f.activity(false, 2);
    f.channel();
    let listener = RunnerInboxListener::new(f.store.clone(), Arc::default());
    f.channel_post(
        "ordinary-before",
        "@Head Sample before urgent",
        false,
        1_000,
    );
    assert!(f.store.inbox_pending_next_step_heads().unwrap().is_empty());
    f.channel_post("urgent", "Sample urgent words", true, 6_000);
    f.channel_post(
        "ordinary-after",
        "Sample ordinary after urgent",
        false,
        11_000,
    );
    let before = tokio::time::Instant::now();
    let targets = tokio::time::timeout(std::time::Duration::from_secs(1), listener.next_targets())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(targets, [InboxTarget::Head("head".into())]);
    assert_eq!(drive_targets(&f.scheduler(), &targets, 11_001).sent, 1);
    assert_eq!(tokio::time::Instant::now(), before);
    let attempt = f
        .store
        .inbox_runner_head_queued_attempts()
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        attempt.wire_request.as_ref().unwrap()["_core_inbox_delivery"],
        "h"
    );
    let body = String::from_utf8(attempt.bytes.unwrap()).unwrap();
    for text in ["before urgent", "urgent words", "ordinary after urgent"] {
        assert!(body.contains(text), "{body}");
    }
}

#[tokio::test(start_paused = true)]
async fn room_fact_backfill_is_bounded_and_does_not_hold_worker_questions() {
    let f = Fixture::new(true);
    f.activity(false, 2);
    f.channel();
    f.channel_post("address", "@Head Sample old addressed post", false, 1_000);
    let start: i64 = f
        .conn
        .query_row(
            "SELECT max(seq)+1 FROM room_events WHERE room_id='runner-room'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let through = start + 599;
    f.conn.execute("WITH RECURSIVE n(seq) AS (SELECT ?1 UNION ALL SELECT seq+1 FROM n WHERE seq<?2)
        INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at)
        SELECT 'runner-room',seq,'post','agent','{\"text\":\"Sample ordinary history\"}',1000 FROM n", rusqlite::params![start,through]).unwrap();
    f.conn
        .execute("DELETE FROM inbox_room_mandatory_post", [])
        .unwrap();
    f.conn
        .execute(
            "UPDATE room_members SET inbox_backfill_seq=ack_cursor,inbox_backfill_through_seq=?1
         WHERE room_id='runner-room' AND agent_id='head'",
            [through],
        )
        .unwrap();
    let question = f.reminder();
    let scheduler = f.scheduler();
    assert_eq!(scheduler.run_pass(1_002).unwrap().sent, 1);
    assert_eq!(f.item(&question).state, ItemState::InFlight);
    let (progress, cutoff): (i64, i64) = f
        .conn
        .query_row(
            "SELECT inbox_backfill_seq,inbox_backfill_through_seq
        FROM room_members WHERE room_id='runner-room' AND agent_id='head'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let ack: i64 = f
        .conn
        .query_row(
            "SELECT ack_cursor FROM room_members WHERE room_id='runner-room' AND agent_id='head'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    // A pass runs backfill steps within its time budget, so 600 events finish
    // in this one pass instead of one 512-event step per pass, and the room
    // post item waiting on that cursor need not wait for later passes.
    assert_eq!(progress, cutoff, "ack {ack}");
    for now in [1_003, 61_002] {
        scheduler.run_pass(now).unwrap();
    }
    let progress: i64 = f.conn.query_row("SELECT inbox_backfill_seq FROM room_members WHERE room_id='runner-room' AND agent_id='head'", [], |row| row.get(0)).unwrap();
    assert_eq!(progress, cutoff);
    let attempts = f.store.inbox_runner_head_queued_attempts().unwrap();
    assert!(
        attempts.iter().any(|attempt| {
            String::from_utf8_lossy(attempt.bytes.as_ref().unwrap()).contains("old addressed post")
        }),
        "the backfilled addressed post is delivered"
    );
}

#[tokio::test(start_paused = true)]
async fn idle_runner_window_restarts_on_turn_end_and_core_send_not_each_arrival() {
    let f = Fixture::new(true);
    let scheduler = f.scheduler();
    f.notice("first");
    let first = f.send_due(&scheduler, 100).await.unwrap();
    f.store
        .inbox_receipt(&first.attempt_id, &ReceiptOutcome::Landed, 101)
        .unwrap();
    f.notice("second");
    f.activity(false, 1_000);
    assert!(f.send_due(&scheduler, 60_999).await.is_none());
    let second = f.send_due(&scheduler, 61_000).await.unwrap();
    f.store
        .inbox_receipt(&second.attempt_id, &ReceiptOutcome::Landed, 61_001)
        .unwrap();
    f.notice("third");
    assert!(f.send_due(&scheduler, 120_999).await.is_none());
    assert!(f.send_due(&scheduler, 121_000).await.is_some());
}

#[tokio::test(start_paused = true)]
async fn runner_room_backlog_after_move_hold_lands_once_without_reminting() {
    let f = Fixture::new(true);
    f.activity(false, 2);
    f.channel();
    let hold = DndLayerKey::MoveHold("head".into());
    f.store.inbox_dnd_set(&hold, 2_000_000, 3).unwrap().unwrap();
    for n in 0..100 {
        let text = match n {
            0 => "@Head Sample old addressed post".to_owned(),
            1 => "Sample old urgent post".to_owned(),
            _ => format!("Sample ordinary post {n} {}", "x".repeat(1_024)),
        };
        f.channel_post(&format!("backlog-{n}"), &text, n == 1, 1_000 + n * 5_000);
    }
    let mentions: i64 = f.conn.query_row("SELECT json_array_length(body_json,'$.mentions') FROM room_events WHERE room_id='runner-room' AND kind='post' ORDER BY seq LIMIT 1", [], |row| row.get(0)).unwrap();
    assert_eq!(
        mentions, 1,
        "the oldest addressed body must carry a real recipient fact"
    );
    f.conn
        .execute("DELETE FROM inbox_room_mandatory_post", [])
        .unwrap();
    f.conn
        .execute(
            "UPDATE room_members SET inbox_backfill_seq=ack_cursor,
        inbox_backfill_through_seq=(SELECT max(seq) FROM room_events WHERE room_id='runner-room')
        WHERE room_id='runner-room' AND agent_id='head'",
            [],
        )
        .unwrap();
    let scheduler = f.scheduler();
    assert_eq!(scheduler.run_pass(60_000).unwrap().sent, 0);
    f.store.inbox_dnd_clear(&hold, 561_000).unwrap();
    let release = crate::inbox::release::ReleaseDriver::new(
        f.store.clone(),
        Arc::new(Observer { idle: false }),
        Arc::new(crate::inbox::family_a::CoreTemplates::new(f.store.clone())),
        Arc::new(crate::inbox::release::NoQuietHours),
    )
    .with_adapter(
        RUNNER_HEAD_ADAPTER,
        Arc::new(ManualAdapter(Some(f.adapter.clone()))),
    );
    assert_eq!(release.run_pass(561_001).unwrap().sent, 1);
    let attempt = f
        .store
        .inbox_runner_head_queued_attempts()
        .unwrap()
        .pop()
        .unwrap();
    let body = String::from_utf8(attempt.bytes.clone().unwrap()).unwrap();
    let covered: i64 = f
        .conn
        .query_row(
            "SELECT max(seq) FROM room_events WHERE room_id='runner-room' AND kind='post'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    f.store
        .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, 561_002)
        .unwrap();
    let (ack, delivered): (i64,i64) = f.conn.query_row("SELECT ack_cursor,inbox_delivered_seq FROM room_members WHERE room_id='runner-room' AND agent_id='head'", [], |row| Ok((row.get(0)?,row.get(1)?))).unwrap();
    assert_eq!(delivered, covered);
    assert!(
        ack < delivered,
        "inbox delivery must not acknowledge room history"
    );
    assert!(
        f.store
            .inbox_pending_items(&InboxTarget::Head("head".into()))
            .unwrap()
            .is_empty(),
        "landing must not mint an old-generation remainder"
    );
    assert!(body.contains("old addressed post"), "{body}");
    assert!(body.contains("old urgent post"), "{body}");
    assert!(body.contains("ordinary post 99"), "{body}");
    assert!(body.contains("Older unread posts (seq "), "{body}");
    assert!(body.contains(") pages them."), "{body}");
    assert!(f.send_due(&scheduler, 621_002).await.is_none());
    assert_eq!(release.run_pass(621_002).unwrap().sent, 0);
    f.channel_post("new", "@Head Sample new post", false, 621_003);
    let next = f.send_due(&scheduler, 681_003).await.unwrap();
    let next_body = String::from_utf8(next.bytes.unwrap()).unwrap();
    assert!(next_body.contains("new post"));
    assert!(!next_body.contains("old addressed post"));
    assert!(!next_body.contains("ordinary post 99"));
}

fn spawn_inbox_events(
    f: &Fixture,
    wakes: Arc<crate::inbox::runner_wake::RunnerInboxWakes>,
) -> (
    tokio::task::JoinHandle<()>,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    let (task, claims, _, _) = spawn_counted_inbox_events(f, wakes);
    (task, claims)
}

fn spawn_counted_inbox_events(
    f: &Fixture,
    wakes: Arc<crate::inbox::runner_wake::RunnerInboxWakes>,
) -> (
    tokio::task::JoinHandle<()>,
    Arc<std::sync::atomic::AtomicUsize>,
    Arc<std::sync::atomic::AtomicUsize>,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    let listener = crate::inbox::runner_wake::RunnerInboxListener::new(f.store.clone(), wakes);
    let scheduler = f.scheduler();
    let claim_path = scheduler.claim_target_calls.clone();
    let claims = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let batches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let batch_count = batches.clone();
    let count = claims.clone();
    let task = tokio::spawn(async move {
        loop {
            let targets = listener.next_targets().await.unwrap();
            batch_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let report = crate::inbox::runner_wake::drive_targets(&scheduler, &targets, 20);
            count.fetch_add(report.claimed, std::sync::atomic::Ordering::SeqCst);
        }
    });
    (task, claims, claim_path, batches)
}

async fn drain_inbox_events_without_advancing_clock() {
    let started = tokio::time::Instant::now();
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert_eq!(tokio::time::Instant::now(), started);
}

#[tokio::test(start_paused = true)]
async fn worker_write_does_not_read_residence_for_ordinary_head_backlog() {
    use crate::inbox::runner_wake::{RunnerInboxListener, RunnerInboxWakes};
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
    use prefrontal_core_store::inbox::read_metrics::measure_inbox_reads;
    use std::{future::Future, pin::pin, task::Context, time::Duration};

    let f = Fixture::new(true);
    f.store.prepare_deferred_migration_indexes().unwrap();
    let wakes = Arc::new(RunnerInboxWakes::default());
    let listener = RunnerInboxListener::new(f.store.clone(), wakes.clone());
    let feed = f.store.change_feed().subscribe(Some(&["inbox_item"]));
    let post = |family, target, key: &str| {
        f.store
            .inbox_insert(
                &InboxContext::core(family, Attention::Wake),
                &target,
                &Notice::new(key, Content::text("new work"), Attention::Wake),
                &[],
                10,
            )
            .unwrap()
            .expect("inbox admission");
    };
    let head = InboxTarget::Head("head".into());
    let worker = InboxTarget::Worker("worker".into());
    let poll_ordinary_wake = || {
        let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
        let mut targets = pin!(listener.next_targets());
        assert!(targets.as_mut().poll(&mut cx).is_pending(), "batch yield");
        assert!(
            targets.as_mut().poll(&mut cx).is_pending(),
            "ordinary items wait for a boundary"
        );
    };
    for (from, to) in [(0, 8), (8, 48)] {
        for n in from..to {
            post("worker_notice", head.clone(), &format!("ordinary-{n}"));
        }
        assert!(feed.take().is_some());
        poll_ordinary_wake();
        post("test", worker.clone(), &format!("worker-write-{to}"));
        assert!(
            feed.take().is_some(),
            "worker insert must publish an inbox change"
        );

        let (_, reads) = measure_inbox_reads(poll_ordinary_wake);
        assert!(reads.is_empty(), "backlog of {to} ordinary rows: {reads:?}");
    }

    let before = tokio::time::Instant::now();
    post("test", worker, "worker-write-with-kick");
    wakes.kick("head");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), listener.next_targets())
            .await
            .unwrap()
            .unwrap(),
        [head.clone()],
    );
    f.reminder();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), listener.next_targets())
            .await
            .unwrap()
            .unwrap(),
        [head],
    );
    assert_eq!(tokio::time::Instant::now(), before);
}

#[tokio::test(start_paused = true)]
async fn inbox_write_wakes_each_next_step_family_without_a_boundary() {
    use crate::inbox::runner_wake::RunnerInboxListener;
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};

    let f = Fixture::new(true);
    let listener = RunnerInboxListener::new(f.store.clone(), Arc::default());
    let target = InboxTarget::Head("head".into());
    let before = tokio::time::Instant::now();
    for (i, (family, source)) in [
        ("ask_wake", json!({})),
        ("parent_question_reminder", json!({})),
        ("user_answer", json!({})),
        ("user_clarification", json!({})),
        ("review", json!({})),
        ("user_message", json!({})),
        ("peer_message", json!({"urgency":"high"})),
        ("worker_notice", json!({"delivered_severity":"urgent"})),
        ("room_post", json!({"room_fold":{"urgent":true}})),
        (
            "room_post",
            json!({"room_fold":{"urgent_user_mention_seq":3}}),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let item = f
            .store
            .inbox_insert(
                &InboxContext::core(family, Attention::Ride).with_source(source, false),
                &target,
                &Notice::new(
                    format!("urgent-{i}"),
                    Content::text("priority"),
                    Attention::Ride,
                ),
                &[],
                2,
            )
            .unwrap()
            .expect("next-step inbox admission")
            .item_id
            .unwrap();
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(1), listener.next_targets())
                .await
                .unwrap_or_else(|_| panic!("no feed wake for {family}"))
                .unwrap(),
            [target.clone()],
        );
        f.conn
            .execute(
                "UPDATE inbox_item SET state='retired' WHERE item_id=?1",
                [&item],
            )
            .unwrap();
        assert!(f.store.inbox_pending_next_step_heads().unwrap().is_empty());
    }
    assert_eq!(tokio::time::Instant::now(), before);
}

#[tokio::test(start_paused = true)]
async fn inbox_write_wake_does_not_claim_a_withdrawn_next_step_item() {
    use crate::inbox::runner_wake::{drive_targets, RunnerInboxListener};
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
    use cortexkit_role_agent_inbox::withdraw::WithdrawRequest;

    let f = Fixture::new(true);
    let listener = RunnerInboxListener::new(f.store.clone(), Arc::default());
    let target = InboxTarget::Head("head".into());
    let context = InboxContext::core("peer_message", Attention::Wake)
        .with_source(json!({"urgency":"high"}), false);
    let item = f
        .store
        .inbox_insert(
            &context,
            &target,
            &Notice::new("withdrawn", Content::text("priority"), Attention::Wake),
            &[],
            2,
        )
        .unwrap()
        .expect("next-step inbox admission")
        .item_id
        .unwrap();
    let targets = tokio::time::timeout(std::time::Duration::from_secs(1), listener.next_targets())
        .await
        .unwrap()
        .unwrap();
    f.store
        .inbox_withdraw(
            &context,
            &target,
            &WithdrawRequest::idempotency("withdrawn"),
            3,
        )
        .unwrap();
    assert_eq!(f.item(&item).state, ItemState::Retired);
    assert!(f.store.inbox_pending_next_step_heads().unwrap().is_empty());
    let report = drive_targets(&f.scheduler(), &targets, 20);
    assert_eq!((report.claimed, report.sent), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn inbox_write_claims_busy_runner_question_without_waiting_for_cadence() {
    let f = Fixture::new(true);
    *f.sender.describe.lock().unwrap() = crate::inbox::runner_head::delivery_tests::describes()
        .into_iter()
        .next()
        .unwrap();
    f.sender.describe.lock().unwrap()["capabilities"]
        .as_array_mut()
        .unwrap()
        .extend([json!("call_yield"), json!("notice_yield")]);
    f.activity(true, 2);
    f.notice("plain-queue");
    f.send_due(&f.scheduler(), 10).await.unwrap();
    let (task, claims) = spawn_inbox_events(&f, Arc::default());
    let question = f.reminder();
    drain_inbox_events_without_advancing_clock().await;
    assert_eq!(claims.load(std::sync::atomic::Ordering::SeqCst), 1);
    let item = f.item(&question);
    assert_eq!(item.state, ItemState::InFlight);
    let attempt = f
        .store
        .inbox_attempt(item.attempt_id.as_deref().unwrap())
        .unwrap()
        .unwrap();
    let projected = crate::runner_head::core_send_request(
        attempt.wire_request.unwrap(),
        &f.sender.describe.lock().unwrap(),
    );
    assert_eq!(projected["delivery"], json!(["steer", "idle_start"]));
    assert_eq!(projected["yield"], true);
    task.abort();
    let _ = task.await;
}

#[tokio::test(start_paused = true)]
async fn burst_of_runner_inbox_writes_makes_one_claim_without_a_timer() {
    let f = Fixture::new(true);
    f.activity(true, 2);
    let (task, claims) = spawn_inbox_events(&f, Arc::default());
    let mut items = vec![];
    for n in 0..8 {
        let reply = f
            .store
            .inbox_insert(
                &InboxContext::core(
                    "peer_message",
                    cortexkit_role_agent_inbox::post::Attention::Wake,
                )
                .with_source(json!({"urgency":"high"}), false),
                &InboxTarget::Head("head".into()),
                &cortexkit_role_agent_inbox::post::Notice::new(
                    format!("burst-{n}"),
                    cortexkit_role_agent_inbox::post::Content::text(format!("Sample burst {n}")),
                    cortexkit_role_agent_inbox::post::Attention::Wake,
                ),
                &[],
                2,
            )
            .unwrap()
            .unwrap();
        items.push(reply.item_id.unwrap());
    }
    drain_inbox_events_without_advancing_clock().await;
    assert_eq!(claims.load(std::sync::atomic::Ordering::SeqCst), 1);
    let attempt = f.item(&items[0]).attempt_id.unwrap();
    for item in items {
        assert_eq!(f.item(&item).attempt_id.as_deref(), Some(attempt.as_str()));
    }
    task.abort();
    let _ = task.await;
}

/// Ordinary items written in a burst to an idle head must leave in one send.
/// A send that starts a run settles at once, and core learns of the run only
/// when its start event arrives, so items driven by their own writes would each
/// start a separate turn in that gap.
#[tokio::test(start_paused = true)]
async fn ordinary_burst_to_an_idle_runner_head_waits_for_a_quiet_window_and_leaves_as_one_send() {
    use std::sync::atomic::Ordering::SeqCst;

    let f = Fixture::new(true);
    f.activity(false, 2);
    let wakes = Arc::new(crate::inbox::runner_wake::RunnerInboxWakes::default());
    let (task, claims) = spawn_inbox_events(&f, wakes.clone());
    let items: Vec<String> = (0..6)
        .map(|n| {
            let item = f.notice(&format!("room-post-{n}"));
            f.conn
                .execute(
                    "UPDATE inbox_item SET family='worker_notice' WHERE item_id=?1",
                    [&item],
                )
                .unwrap();
            item
        })
        .collect();
    drain_inbox_events_without_advancing_clock().await;
    assert_eq!(
        claims.load(SeqCst),
        0,
        "ordinary writes alone must not each start a turn"
    );
    wakes.kick("head");
    drain_inbox_events_without_advancing_clock().await;
    assert_eq!(claims.load(SeqCst), 0, "a boundary is not a quiet window");
    assert_eq!(f.scheduler().run_pass(60_002).unwrap().sent, 1);
    let attempt = f.item(&items[0]).attempt_id.unwrap();
    for item in &items {
        assert_eq!(f.item(item).attempt_id.as_deref(), Some(attempt.as_str()));
    }
    task.abort();
    let _ = task.await;
}

#[tokio::test(start_paused = true)]
async fn coalesced_runner_events_hold_ride_work_until_a_wake_arrives() {
    let f = Fixture::new(true);
    f.activity(false, 2);
    let wakes = Arc::new(crate::inbox::runner_wake::RunnerInboxWakes::default());
    let (task, claims) = spawn_inbox_events(&f, wakes.clone());
    let item = f.notice("ride-on-tool");
    f.conn.execute("UPDATE inbox_item SET family='worker_notice',attention='ride',notice_json=json_set(notice_json,'$.attention','ride') WHERE item_id=?1", [&item]).unwrap();
    drain_inbox_events_without_advancing_clock().await;
    assert_eq!(claims.load(std::sync::atomic::Ordering::SeqCst), 0);
    f.activity(true, 3);
    for _ in 0..8 {
        wakes.kick("head");
    }
    drain_inbox_events_without_advancing_clock().await;
    assert_eq!(claims.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(f.item(&item).state, ItemState::Pending);
    assert!(f
        .store
        .inbox_runner_head_queued_attempts()
        .unwrap()
        .is_empty());
    f.reminder();
    drain_inbox_events_without_advancing_clock().await;
    assert_eq!(claims.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    task.abort();
    let _ = task.await;
}

#[tokio::test(start_paused = true)]
async fn unrelated_inbox_writes_do_not_reenter_a_held_runner_claim_path() {
    use std::sync::atomic::Ordering::SeqCst;

    let f = Fixture::new(true);
    f.activity(true, 2);
    f.store
        .register_inbox_test_head("plugin-head", "opencode", "plugin-session")
        .unwrap();
    f.store
        .inbox_dnd_set(&DndLayerKey::MoveHold("head".into()), 1_000, 3)
        .unwrap()
        .unwrap();
    let wakes = Arc::new(crate::inbox::runner_wake::RunnerInboxWakes::default());
    let (task, claims, claim_path, batches) = spawn_counted_inbox_events(&f, wakes.clone());
    // A next-step item, so the write alone would drive the head if no hold applied.
    f.reminder();
    drain_inbox_events_without_advancing_clock().await;
    for n in 0..8 {
        f.store
            .inbox_insert(
                &InboxContext::core("test", cortexkit_role_agent_inbox::post::Attention::Wake),
                &InboxTarget::Head("plugin-head".into()),
                &cortexkit_role_agent_inbox::post::Notice::new(
                    format!("unrelated-{n}"),
                    cortexkit_role_agent_inbox::post::Content::text("Sample unrelated"),
                    cortexkit_role_agent_inbox::post::Attention::Wake,
                ),
                &[],
                4,
            )
            .unwrap()
            .unwrap();
        drain_inbox_events_without_advancing_clock().await;
    }
    assert_eq!(
        claim_path.load(SeqCst),
        0,
        "read-only move preflight must not enter claim_target"
    );
    assert_eq!(
        batches.load(SeqCst),
        1,
        "unchanged held head must not be driven by unrelated commits"
    );
    assert_eq!(claims.load(SeqCst), 0);

    for _ in 0..8 {
        wakes.kick("head");
    }
    drain_inbox_events_without_advancing_clock().await;
    assert_eq!(
        batches.load(SeqCst),
        2,
        "explicit boundaries bypass the unchanged snapshot"
    );
    assert_eq!(claim_path.load(SeqCst), 0);
    task.abort();
    let _ = task.await;
}

#[tokio::test(start_paused = true)]
async fn plain_queue_receipt_retries_unchanged_pending_runner_items() {
    use std::sync::atomic::Ordering::SeqCst;

    let f = Fixture::new(true);
    f.activity(true, 2);
    f.notice("plain-queue");
    f.send_due(&f.scheduler(), 10).await.unwrap();
    let wakes = Arc::new(crate::inbox::runner_wake::RunnerInboxWakes::default());
    let (task, claims, claim_path, _) = spawn_counted_inbox_events(&f, wakes.clone());
    let later = f.notice("later-ordinary");
    drain_inbox_events_without_advancing_clock().await;
    assert_eq!(claim_path.load(SeqCst), 0);
    assert_eq!(claims.load(SeqCst), 0);
    *f.sender.status.lock().unwrap() = json!({"state":"pending", "delivered":{"at":25}});
    f.adapter.reconcile_queued(30).await.unwrap();
    drain_inbox_events_without_advancing_clock().await;
    // The receipt's write alone doesn't send an ordinary item; the next run or
    // tool boundary does, after the read-only preflight sees the hold released.
    assert_eq!(claims.load(SeqCst), 0);
    wakes.kick("head");
    drain_inbox_events_without_advancing_clock().await;
    assert_eq!(claim_path.load(SeqCst), 1);
    assert_eq!(claims.load(SeqCst), 1);
    assert_eq!(f.item(&later).state, ItemState::InFlight);
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn not_yet_due_reminder_answered_before_bundle_is_never_sent() {
    let f = Fixture::new(true);
    let scheduler = f.scheduler();
    f.activity(true, 2);
    f.notice("first");
    f.send_due(&scheduler, 10).await.unwrap();
    let reminder = f.reminder();
    let mut notice = f.item(&reminder).notice;
    notice.deliver_after_ms = Some(25);
    f.conn
        .execute(
            "UPDATE inbox_item SET deliver_after_ms=25,notice_json=?2 WHERE item_id=?1",
            rusqlite::params![reminder, serde_json::to_string(&notice).unwrap()],
        )
        .unwrap();
    assert!(f.send_due(&scheduler, 20).await.is_none());
    assert_eq!(
        f.item(&reminder).state,
        cortexkit_role_agent_inbox::read::ItemState::Pending
    );
    f.answer();
    let sibling = f.notice("next-bundle");
    f.activity(false, 30);
    assert!(f.send_due(&scheduler, 40).await.is_none());
    let bundle = f.send_due(&scheduler, 60_030).await.unwrap();
    assert_eq!(
        f.item(&reminder).retired_reason.as_deref(),
        Some("obsolete")
    );
    assert_eq!(
        f.item(&sibling).attempt_id.as_deref(),
        Some(bundle.attempt_id.as_str())
    );
    let sends = f.sender.sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    assert!(!sends
        .iter()
        .any(|send| send["prompt"].as_str().unwrap().contains("Sample question")));
    assert!(f.sender.retracted.lock().unwrap().is_empty());
}

#[tokio::test]
async fn delivered_send_releases_hold_with_busy_or_unknown_runner_activity() {
    for busy in [true, false] {
        let f = Fixture::new(true);
        let scheduler = f.scheduler();
        if busy {
            f.activity(true, 2);
        }
        f.notice("first");
        f.send_due(&scheduler, 10).await.unwrap();
        f.notice("second");
        assert!(f.send_due(&scheduler, 20).await.is_none());
        *f.sender.status.lock().unwrap() = json!({
            "state":"pending", "delivered":{"message_id":"host-message"}
        });
        f.adapter.reconcile_queued(30).await.unwrap();
        f.send_due(&scheduler, 40).await.unwrap();
        assert_eq!(f.sender.sends.lock().unwrap().len(), 2);
    }
}

#[test]
fn plugin_delivery_does_not_gain_a_runner_queue_hold() {
    for (harness, idle, expected_mode) in [("opencode", true, "prompt"), ("pi", false, "steer")] {
        let f = Fixture::new(true);
        f.store
            .register_inbox_test_head("plugin", harness, "plugin-session")
            .unwrap();
        let target = InboxTarget::Head("plugin".into());
        let scheduler = InboxScheduler::new(
            f.store.clone(),
            Arc::new(Observer { idle }),
            Arc::new(crate::inbox::render::EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        )
        .with_adapter(TargetKind::Head, harness, Arc::new(ManualAdapter(None)));
        let mut attempts = Vec::new();
        for (index, key) in ["first", "second", "third"].into_iter().enumerate() {
            let id = f
                .store
                .inbox_insert(
                    &InboxContext::core("test", cortexkit_role_agent_inbox::post::Attention::Wake),
                    &target,
                    &cortexkit_role_agent_inbox::post::Notice::new(
                        key,
                        cortexkit_role_agent_inbox::post::Content::text("Sample plugin notice"),
                        cortexkit_role_agent_inbox::post::Attention::Wake,
                    ),
                    &[],
                    2,
                )
                .unwrap()
                .unwrap()
                .item_id
                .unwrap();
            let at = 10 + index as i64;
            let pending = scheduler.claim_target(&target, false, at).unwrap().unwrap();
            let DeliveryOutcome::Sent { attempt_id } = scheduler.deliver(pending, at).unwrap()
            else {
                panic!("expected plugin delivery")
            };
            let attempt = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
            assert_eq!(attempt.delivery_mode, expected_mode);
            assert_eq!(f.item(&id).attempt_id.as_deref(), Some(attempt_id.as_str()));
            attempts.push(attempt_id);
        }
        assert_eq!(attempts.len(), 3);
    }
}

#[tokio::test(start_paused = true)]
async fn wake_display_missing_refused_or_timed_out_still_sends_the_frozen_inbox_delivery() {
    for mode in [
        "missing",
        "display_write_conflict",
        "display_too_large",
        "invalid_params",
        "display_writer_unverified",
        "timeout",
    ] {
        let f = Fixture::new(false);
        *f.sender.display_mode.lock().unwrap() = mode;
        let attempt = f.freeze(&[f.sibling()]);
        let start = tokio::time::Instant::now();
        f.adapter.deliver(attempt.clone()).await;
        assert_eq!(f.sender.sends.lock().unwrap().len(), 1, "{mode}");
        assert_eq!(f.sender.wake_writes.lock().unwrap().len(), 1, "{mode}");
        assert!(
            start.elapsed() <= std::time::Duration::from_secs(2),
            "{mode}"
        );
        assert_eq!(
            f.store
                .inbox_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap()
                .phase,
            AttemptPhase::Settled,
            "{mode}"
        );
    }
}

#[tokio::test]
async fn frozen_claim_rewrites_identical_wake_bytes_after_store_restart() {
    let f = Fixture::new(false);
    let item = f.sibling();
    let attempt = f.freeze(&[item.clone()]);
    let bytes = f
        .store
        .inbox_wake_record(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    let write: cortexkit_role_tool_display::WakeWrite = serde_json::from_slice(&bytes).unwrap();
    assert!(String::from_utf8(attempt.bytes.clone().unwrap())
        .unwrap()
        .contains(&write.body.items[0].excerpt));
    f.sender.write_wake(&bytes).await;
    f.conn.execute("UPDATE inbox_item SET notice_json=json_set(notice_json,'$.content.text','changed after claim') WHERE item_id=?1",[item]).unwrap();
    let Fixture {
        _scratch,
        conn,
        store,
        sender,
        adapter,
    } = f;
    drop(conn);
    drop(adapter);
    let mut sender = Arc::try_unwrap(sender).ok().expect("sole test sender");
    drop(sender.store);
    drop(store);
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "queue-test",
            _scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    sender.store = store.clone();
    let sender = Arc::new(sender);
    let adapter = RunnerHeadAdapter::new(store.clone(), sender.clone());
    adapter
        .deliver(store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap())
        .await;
    let writes = sender.wake_writes.lock().unwrap();
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0], writes[1]);
    assert_eq!(writes[1], bytes);
    assert_eq!(sender.sends.lock().unwrap().len(), 1);
}

#[test]
fn membership_change_freezes_only_the_rerendered_members_and_their_wake_bytes() {
    let f = Fixture::new(false);
    let reminder = f.reminder();
    let sibling = f.sibling();
    let claimed = f.claim(&[reminder.clone(), sibling.clone()]);
    let templates = crate::inbox::family_a::CoreTemplates::new(f.store.clone());
    let prepared = crate::inbox::render::prepare_items(
        &f.store,
        &claimed.items,
        &claimed.folds,
        crate::inbox::render::RenderMode::Idle,
        &templates,
    )
    .unwrap();
    let mut members = claimed.items.clone();
    let compose = |members: &[InboxItem]| {
        let parts = members
            .iter()
            .map(|item| prepared[&item.item_id].as_ref().unwrap())
            .collect::<Vec<_>>();
        BytesCommit {
            attempt_id: claimed.attempt.attempt_id.clone(),
            members: members
                .iter()
                .map(|item| RenderedMember {
                    item_id: item.item_id.clone(),
                    kept: true,
                    render_failed: false,
                    counted_only: false,
                })
                .collect(),
            bytes: crate::inbox::render::assemble_delivery(
                &parts,
                crate::inbox::render::RenderMode::Idle,
                &templates,
                None,
                None,
            ),
            bytes_hash: "hash".into(),
            wire_request: json!({"send_id":claimed.attempt.send_id}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: 4,
        }
    };
    let request = compose(&members);
    let first = crate::inbox::wake::freeze(
        &f.store,
        &claimed.attempt,
        &request,
        &members,
        &prepared,
        &claimed.folds,
    )
    .unwrap();
    f.answer();
    let reply = f
        .store
        .inbox_commit_bytes_with_wake(&request, Some(&first))
        .unwrap();
    assert_eq!(reply, BytesReply::MembershipChanged(vec![sibling.clone()]));
    assert!(f
        .store
        .inbox_wake_record(&claimed.attempt.attempt_id)
        .unwrap()
        .is_none());
    members.retain(|item| item.item_id == sibling);
    let request = compose(&members);
    let second = crate::inbox::wake::freeze(
        &f.store,
        &claimed.attempt,
        &request,
        &members,
        &prepared,
        &claimed.folds,
    )
    .unwrap();
    assert_ne!(first, second);
    assert_eq!(
        f.store
            .inbox_commit_bytes_with_wake(&request, Some(&second))
            .unwrap(),
        BytesReply::Ready
    );
    assert_eq!(
        f.store
            .inbox_wake_record(&claimed.attempt.attempt_id)
            .unwrap(),
        Some(second.clone())
    );
    let write: cortexkit_role_tool_display::WakeWrite = serde_json::from_slice(&second).unwrap();
    assert_eq!(write.body.items.len(), 1);
    assert_eq!(write.body.items[0].refs["family"], "test");
    assert!(String::from_utf8(request.bytes)
        .unwrap()
        .contains(&write.body.items[0].excerpt));
}

#[tokio::test]
async fn stale_worker_queue_retracts_a_completed_workers_notice_and_keeps_live_sibling() {
    let f = Fixture::new(true);
    let notice = f.worker_notice("progress", "attention");
    let pending = f.worker_notice("pending", "info");
    let sibling = f.sibling();
    let attempt = f.freeze(&[notice.clone(), sibling.clone()]);
    f.adapter.deliver(attempt.clone()).await;
    assert_eq!(f.item(&notice).state, ItemState::InFlight);
    assert!(f.sender.retracted.lock().unwrap().is_empty());

    f.conn
        .execute(
            "UPDATE manager_task SET task_state='completed' WHERE background_task_id='worker'",
            [],
        )
        .unwrap();
    f.adapter.reconcile_queued(7).await.unwrap();
    assert_eq!(*f.sender.retracted.lock().unwrap(), vec![attempt.send_id]);
    assert_eq!(f.item(&notice).state, ItemState::Retired);
    assert_eq!(f.item(&sibling).state, ItemState::Pending);
    f.store.inbox_sweep_stranded(8).unwrap();
    assert_eq!(f.item(&pending).state, ItemState::Retired);
}

#[tokio::test]
async fn stale_unshipped_work_notice_leaves_the_runner_queue_and_keeps_its_sibling() {
    use prefrontal_core_store::unshipped_work_notices::{
        UnshippedCase, UnshippedSweep, INBOX_FAMILY,
    };
    let f = Fixture::new(true);
    f.conn
        .execute_batch(
            "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                VALUES('wi_done','task','TODO(ALF)','done',1,1);
             INSERT INTO work_settlement_saga(operation_id,idempotency_key,item_id,
                expected_state_version,state_version,phase,outcome,resolved_merged_ref,
                provenance_ref,affected_items_json,created_at,updated_at,integrated)
                VALUES('op','op','wi_done',1,1,'store_completed','settled','c1','c1','[]',1,1,1);
             INSERT INTO work_owner(kind,id,agent_id,created_at) VALUES('item','wi_done','head',1);",
        )
        .unwrap();
    let cases = [UnshippedCase {
        item: "wi_done".into(),
        commit: "c1".into(),
        title: "TODO(ALF)".into(),
        repo_path: "/work/core".into(),
        settled_at_ms: 1,
    }];
    let sweep = UnshippedSweep {
        cases: &cases,
        left: &|_, _| false,
        complete: true,
    };
    let told = f.store.tell_unshipped_work(&sweep, 4).unwrap();
    assert!(told.failed.is_empty(), "{:?}", told.failed);
    let notice = f
        .store
        .inbox_pending_items(&InboxTarget::Head("head".into()))
        .unwrap()
        .into_iter()
        .find(|item| item.family == INBOX_FAMILY)
        .unwrap()
        .item_id;
    let sibling = f.sibling();
    let attempt = f.freeze(&[notice.clone(), sibling.clone()]);
    f.adapter.deliver(attempt.clone()).await;
    assert_eq!(f.item(&notice).state, ItemState::InFlight);
    assert!(f.sender.retracted.lock().unwrap().is_empty());

    f.conn
        .execute_batch(
            "INSERT INTO work_stamp_correction(item_id,old_ref,new_ref,reason,restamped_at)
                VALUES('wi_done','c1',NULL,'dropped',5)",
        )
        .unwrap();
    f.adapter.reconcile_queued(7).await.unwrap();
    assert_eq!(*f.sender.retracted.lock().unwrap(), vec![attempt.send_id]);
    assert_eq!(f.item(&notice).state, ItemState::Retired);
    assert_eq!(f.item(&sibling).state, ItemState::Pending);
}

#[tokio::test]
async fn worker_notice_with_pending_receipt_stays_queued_until_delivery() {
    let f = Fixture::new(true);
    let notice = f.worker_notice("progress", "attention");
    let reply =
        json!({"state":"pending", "submission_id":"submission", "delivered":{"as":"pending"}});
    *f.sender.send_reply.lock().unwrap() = reply.clone();
    *f.sender.status.lock().unwrap() = reply;
    f.adapter.deliver(f.freeze(&[notice.clone()])).await;
    assert_eq!(f.item(&notice).state, ItemState::InFlight);

    *f.sender.status.lock().unwrap() = json!({"state":"active", "delivered":{"as":"turn"}});
    f.adapter.reconcile_queued(7).await.unwrap();
    assert_eq!(f.item(&notice).state, ItemState::Landed);
    assert!(f.sender.retracted.lock().unwrap().is_empty());
}

#[tokio::test]
async fn stale_worker_queue_retracts_answered_or_settled_ordinary_question() {
    for answered in [true, false] {
        let f = Fixture::new(true);
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID":"ask", "recipientKind":"parent_session", "askerSessionID":"worker-session",
            "taskID":"worker", "parentSessionID":"session", "question":"Sample text", "askedAt":1
        }))
        .unwrap();
        AskStore::record(f.store.as_ref(), &input).unwrap();
        let wake = f
            .store
            .inbox_pending_items(&InboxTarget::Head("head".into()))
            .unwrap()
            .into_iter()
            .find(|item| item.family == "ask_wake")
            .unwrap()
            .item_id;

        let attempt = f.freeze(&[wake.clone()]);
        f.adapter.deliver(attempt.clone()).await;
        assert_eq!(f.item(&wake).state, ItemState::InFlight);
        assert!(f.sender.retracted.lock().unwrap().is_empty());
        if answered {
            f.answer();
        } else {
            f.conn.execute_batch("INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                 VALUES('wi_test','task','Sample text','in_progress',1,1);
                 INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
                 VALUES('exec_test','wi_test','worker',1);
                 UPDATE work_items SET status='done',delivery_execution_id='worker',completed_at=6 WHERE id='wi_test';").unwrap();
        }
        f.adapter.reconcile_queued(7).await.unwrap();
        assert_eq!(*f.sender.retracted.lock().unwrap(), vec![attempt.send_id]);
        assert_eq!(f.item(&wake).state, ItemState::Retired);
    }
}

#[tokio::test]
async fn stale_room_queue_skips_posts_at_or_below_served_cursor() {
    let f = Fixture::new(true);
    f.channel();
    f.channel_post("seen", "@Head Sample old post", true, 10);
    f.conn.execute("UPDATE room_members SET served_seq=(SELECT max(seq) FROM room_events WHERE room_id='runner-room')
        WHERE room_id='runner-room' AND agent_id='head'", []).unwrap();
    f.channel_post("unseen", "@Head Sample new post", true, 2011);
    f.send_due(&f.scheduler(), 2012).await.unwrap();
    let sends = f.sender.sends.lock().unwrap();
    let prompt = sends[0]["prompt"].as_str().unwrap();
    assert!(prompt.contains("new post"), "{prompt}");
    assert!(!prompt.contains("old post"), "{prompt}");
}

#[tokio::test]
async fn stale_room_queue_retracts_a_frozen_digest_after_the_ack_cursor_passes_it() {
    let f = Fixture::new(true);
    f.channel();
    f.channel_post("seen", "@Head Sample already read", true, 10);
    let scheduler = f.scheduler();
    let attempt = f.send_due(&scheduler, 11).await.unwrap();
    f.conn.execute("UPDATE room_members SET ack_cursor=(SELECT max(seq) FROM room_events WHERE room_id='runner-room')
        WHERE room_id='runner-room' AND agent_id='head'", []).unwrap();

    f.adapter.reconcile_queued(30_011).await.unwrap();
    assert_eq!(*f.sender.retracted.lock().unwrap(), vec![attempt.send_id]);
    f.channel_post("unseen", "@Head Sample not yet read", true, 30_012);
    f.send_due(&scheduler, 30_013).await.unwrap();
    let sends = f.sender.sends.lock().unwrap();
    let rebuilt = sends[1]["prompt"].as_str().unwrap();
    assert!(rebuilt.contains("not yet read"), "{rebuilt}");
    assert!(!rebuilt.contains("already read"), "{rebuilt}");
}

#[tokio::test]
async fn answered_reminder_retracts_pending_runner_send() {
    for resolution in ["answered_at=6", "canceled_at=6", "resolution='dismissed'"] {
        let f = Fixture::new(true);
        let reminder = f.reminder();
        let attempt = f.freeze(&[reminder.clone()]);
        f.adapter.deliver(attempt.clone()).await;
        f.conn
            .execute(
                &format!("UPDATE ask_requests SET {resolution} WHERE request_id='ask'"),
                [],
            )
            .unwrap();
        f.adapter.reconcile_queued(7).await.unwrap();
        assert_eq!(*f.sender.retracted.lock().unwrap(), vec![attempt.send_id]);
        assert_eq!(
            f.item(&reminder).state,
            cortexkit_role_agent_inbox::read::ItemState::Retired
        );
        assert_eq!(
            f.item(&reminder).retired_reason.as_deref(),
            Some("obsolete")
        );
        f.adapter.reconcile_queued(8).await.unwrap();
        assert_eq!(f.sender.retracted.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn closed_permission_ask_retracts_pending_runner_wake() {
    for purpose in ["withdrawn", "settled"] {
        let f = Fixture::new(true);
        let id = "acc_read";
        let wake = f.permission_wake(id);
        let attempt = f.freeze(&[wake.clone()]);
        f.adapter.deliver(attempt.clone()).await;
        assert_eq!(f.item(&wake).state, ItemState::InFlight);

        // A scope grant can cause the worker to withdraw other asks it covers.
        let body = json!({"elicitation_id":id,"purpose":purpose,
            "fields":{"outcome":"allow_scope","answered_by":"head"}});
        f.store
            .record_tool_permission_notice(id, purpose, &body.to_string(), None, None, &[], 7)
            .unwrap();
        f.adapter.reconcile_queued(8).await.unwrap();
        assert_eq!(*f.sender.retracted.lock().unwrap(), vec![attempt.send_id]);
        let item = f.item(&wake);
        assert_eq!(item.state, ItemState::Retired);
        assert_eq!(item.retired_reason.as_deref(), Some("obsolete"));
    }
}

#[tokio::test]
async fn pending_permission_ask_runner_wake_can_land() {
    let f = Fixture::new(true);
    let wake = f.permission_wake("acc_read");
    let attempt = f.freeze(&[wake.clone()]);
    f.adapter.deliver(attempt).await;
    f.adapter.reconcile_queued(7).await.unwrap();
    assert_eq!(f.item(&wake).state, ItemState::InFlight);
    assert!(f.sender.retracted.lock().unwrap().is_empty());

    *f.sender.status.lock().unwrap() =
        json!({"state":"active", "run_id":"head-run", "delivered":{"as":"turn", "ref":"head-run"}});
    f.adapter.reconcile_queued(30_007).await.unwrap();
    assert_eq!(f.item(&wake).state, ItemState::Landed);
    assert!(f.sender.retracted.lock().unwrap().is_empty());
}

#[tokio::test]
async fn retracted_bundle_redelivers_only_current_sibling() {
    let f = Fixture::new(true);
    let reminder = f.reminder();
    let sibling = f.sibling();
    let attempt = f.freeze(&[reminder.clone(), sibling.clone()]);
    f.adapter.deliver(attempt.clone()).await;
    f.answer();
    f.adapter.reconcile_queued(7).await.unwrap();
    assert_eq!(
        f.item(&reminder).state,
        cortexkit_role_agent_inbox::read::ItemState::Retired
    );
    assert_eq!(
        f.item(&sibling).state,
        cortexkit_role_agent_inbox::read::ItemState::Pending
    );
    let next = f.freeze(&[sibling.clone()]);
    assert_ne!(next.send_id, attempt.send_id);
    f.adapter.deliver(next).await;
    assert_eq!(
        f.item(&sibling).state,
        cortexkit_role_agent_inbox::read::ItemState::InFlight
    );
    *f.sender.status.lock().unwrap() = json!({"state":"active", "run_id":"sibling-run", "delivered":{"as":"turn", "ref":"sibling-run"}});
    f.adapter.reconcile_queued(9).await.unwrap();
    assert_eq!(
        f.item(&sibling).state,
        cortexkit_role_agent_inbox::read::ItemState::Landed
    );
}

#[tokio::test]
async fn queued_text_fallback_uses_its_durable_send_identity() {
    let f = Fixture::new(true);
    let reminder = f.reminder();
    let attempt = f.freeze(&[reminder.clone()]);
    let mut request = attempt.wire_request.clone().unwrap();
    request["prompt"] = json!("Sample queued bundle");
    request["_core_media"] = json!({"parts":[],"lines":[],"uploads":{}});
    f.adapter.save_media(&attempt, &request).unwrap();
    let attempt = f.store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap();
    f.adapter.deliver(attempt.clone()).await;
    let send = format!("{}-text", attempt.send_id);
    assert_eq!(*f.sender.status_ids.lock().unwrap(), vec![send.clone()]);
    f.answer();
    f.adapter.reconcile_queued(7).await.unwrap();
    assert_eq!(*f.sender.retracted.lock().unwrap(), vec![send]);
    assert_eq!(
        f.item(&reminder).state,
        cortexkit_role_agent_inbox::read::ItemState::Retired
    );
}

#[test]
fn receipt_replay_settles_without_decoding_attempt_bodies() {
    use prefrontal_core_store::inbox::ReceiptOutcome;

    for column in ["bytes", "wire_request_json"] {
        let f = Fixture::new(true);
        let reminder = f.reminder();
        let attempt = f.freeze(&[reminder.clone()]);
        // A text value cannot hydrate a BLOB, and this one isn't valid JSON either.
        f.conn
            .execute(
                &format!("UPDATE inbox_attempt SET {column}=?2 WHERE attempt_id=?1"),
                rusqlite::params![attempt.attempt_id, "x".repeat(96 * 1024)],
            )
            .unwrap();
        assert!(f.store.inbox_attempt(&attempt.attempt_id).is_err());

        let first = f
            .store
            .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, 7)
            .unwrap();
        assert_eq!(
            (first.changed_items, first.stale_alarms),
            (1, 0),
            "{column}"
        );
        assert_eq!(
            f.item(&reminder).state,
            cortexkit_role_agent_inbox::read::ItemState::Landed
        );
        let repeated = f
            .store
            .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, 8)
            .unwrap();
        assert_eq!(
            (repeated.changed_items, repeated.stale_alarms),
            (0, 0),
            "{column}"
        );
        let missing = f
            .store
            .inbox_receipt("inbox-missing", &ReceiptOutcome::Landed, 9)
            .unwrap();
        assert_eq!((missing.changed_items, missing.stale_alarms), (0, 1));
    }
}

#[tokio::test]
async fn delivered_runner_send_is_not_retracted_after_answer() {
    let f = Fixture::new(true);
    let reminder = f.reminder();
    f.adapter.deliver(f.freeze(&[reminder.clone()])).await;
    f.answer();
    *f.sender.status.lock().unwrap() =
        json!({"state":"pending", "run_id":"run", "delivered":{"at":6}});
    f.adapter.reconcile_queued(7).await.unwrap();
    assert!(f.sender.retracted.lock().unwrap().is_empty());
    assert_eq!(
        f.item(&reminder).state,
        cortexkit_role_agent_inbox::read::ItemState::Landed
    );
}

#[tokio::test]
async fn retraction_losing_to_delivery_never_returns_members() {
    let f = Fixture::new(true);
    let reminder = f.reminder();
    let sibling = f.sibling();
    f.adapter
        .deliver(f.freeze(&[reminder.clone(), sibling.clone()]))
        .await;
    f.answer();
    *f.sender.retract_reply.lock().unwrap() = json!("already_started");
    f.adapter.reconcile_queued(7).await.unwrap();
    assert_eq!(
        f.item(&reminder).state,
        cortexkit_role_agent_inbox::read::ItemState::InFlight
    );
    assert_eq!(
        f.item(&sibling).state,
        cortexkit_role_agent_inbox::read::ItemState::InFlight
    );
    *f.sender.status.lock().unwrap() = json!({"state":"active", "run_id":"run"});
    f.adapter.reconcile_queued(30_007).await.unwrap();
    assert_eq!(f.item(&reminder).state, ItemState::InFlight);
    assert_eq!(f.item(&sibling).state, ItemState::InFlight);
    assert_eq!(f.sender.retracted.lock().unwrap().len(), 1);

    *f.sender.status.lock().unwrap() =
        json!({"state":"active", "run_id":"run", "delivered":{"as":"turn", "ref":"run"}});
    f.adapter.reconcile_queued(60_007).await.unwrap();
    assert_eq!(
        f.item(&reminder).state,
        cortexkit_role_agent_inbox::read::ItemState::Landed
    );
    assert_eq!(
        f.item(&sibling).state,
        cortexkit_role_agent_inbox::read::ItemState::Landed
    );
    assert_eq!(f.sender.retracted.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn runner_without_queue_controls_keeps_admission_as_landing() {
    let f = Fixture::new(false);
    let reminder = f.reminder();
    f.adapter.deliver(f.freeze(&[reminder.clone()])).await;
    f.answer();
    f.adapter.reconcile_queued(7).await.unwrap();
    assert!(f.sender.retracted.lock().unwrap().is_empty());
    assert_eq!(
        f.item(&reminder).state,
        cortexkit_role_agent_inbox::read::ItemState::Landed
    );
}

#[tokio::test]
async fn thalamus_delivered_reply_lands_once_without_resending() {
    let f = Fixture::new(true);
    let item = f.notice("thalamus-delivered");
    let attempt = f.freeze(&[item.clone()]);
    *f.sender.send_reply.lock().unwrap() = json!({
        "state":"pending", "submission_id":"submission",
        "delivered":{"message_id":"host-message"}
    });
    f.adapter.deliver(attempt.clone()).await;
    assert_eq!(f.item(&item).state, ItemState::Landed);
    assert_eq!(
        f.store
            .inbox_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Settled
    );
    let scheduler = f.scheduler();
    for at in [30_000, 60_000, 90_000] {
        assert!(prefrontal_core::effects::store::EffectStore::get_intent(
            f.store.as_ref(),
            &attempt.attempt_id
        )
        .unwrap()
        .is_none());
        f.adapter.reconcile_queued(at).await.unwrap();
        assert!(f.send_due(&scheduler, at).await.is_none());
    }
    assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn restart_resend_requires_a_receipt_on_a_runner_with_send_status() {
    use prefrontal_base::runner_restart_resume_samples as samples;

    for (reply, has_receipt) in [
        (samples::send_reply(), true),
        (samples::receiptless_send_reply(), false),
    ] {
        let f = Fixture::new(true);
        let item = f.notice("thalamus-restart");
        let attempt = f.freeze(&[item.clone()]);
        *f.sender.send_reply.lock().unwrap() = reply.clone();
        *f.sender.status.lock().unwrap() = reply;
        f.adapter.deliver(attempt.clone()).await;
        assert_eq!(
            f.item(&item).state,
            if has_receipt {
                ItemState::Landed
            } else {
                ItemState::InFlight
            }
        );
        *f.sender.status.lock().unwrap() = samples::send_reply();
        f.adapter.reconcile_queued(90_000).await.unwrap();
        assert_eq!(f.item(&item).state, ItemState::Landed);
        assert_eq!(
            f.store
                .inbox_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap()
                .phase,
            AttemptPhase::Settled
        );
        assert!(f.send_due(&f.scheduler(), 90_000).await.is_none());
        assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn pi_status_only_runner_recovers_lost_receipt_after_boot_scope_failure() {
    struct PiSender {
        inner: Arc<Sender>,
        describe: Value,
    }
    #[async_trait]
    impl RunnerHeadSender for PiSender {
        async fn send(&self, agent: &str, request: Value) -> Result<Value, ErrorBody> {
            self.inner.send(agent, request).await
        }

        async fn queued_status(&self, agent: &str, send: &str) -> Result<Option<Value>, ErrorBody> {
            if !crate::runner_head_runtime::queue_control_advertised(
                &self.describe,
                cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
            ) {
                return Ok(None);
            }
            self.inner.queued_status(agent, send).await
        }
    }

    // Pi's per-harness capability projection: receipts are supported, but
    // handed-over messages cannot be retracted.
    let describe: Value = serde_json::from_str(include_str!(
        "../../inbox/fixtures/thalamus-pi-capabilities.json"
    ))
    .unwrap();
    assert!(!crate::runner_head_runtime::queue_control_advertised(
        &describe,
        cortexkit_role_llm_runner::ops::SESSION_RETRACT,
    ));
    let f = Fixture::on_runner(true, "pi", "thalamus-harness");
    let item = f.sibling();
    // A returned send still owns its members when recording its receipt failed.
    let attempt = f.freeze(&[item.clone()]);
    let adapter = RunnerHeadAdapter::new(
        f.store.clone(),
        Arc::new(PiSender {
            inner: f.sender.clone(),
            describe,
        }),
    );
    *f.sender.status_error.lock().unwrap() = Some(ErrorBody::new(
        crate::scope_owner::SEND_SCOPE_NOT_SYNCED,
        crate::scope_owner::ScopeWaitError::NoOwner.to_string(),
    ));
    adapter.reconcile_queued(10).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    assert_eq!(adapter.next_action_at(10).unwrap(), Some(30_010));

    *f.sender.status_error.lock().unwrap() = None;
    *f.sender.status.lock().unwrap() = json!({
        "state":"finished", "run_id":"landed-run", "reason":"error",
        "delivered":{"as":"turn", "ref":"landed-run"}
    });
    adapter.reconcile_queued(30_010).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Landed);
    assert_eq!(
        f.store
            .inbox_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Settled
    );
    assert_eq!(adapter.next_action_at(30_010).unwrap(), None);
    assert_eq!(
        *f.sender.status_ids.lock().unwrap(),
        vec![attempt.send_id.clone(), attempt.send_id]
    );
    assert!(f.sender.sends.lock().unwrap().is_empty());
    assert!(f.sender.retracted.lock().unwrap().is_empty());
}

/// Agent Runner reported `{"as":"not_sent"}` (a value outside the contract)
/// and `{"as":"unknown"}` on finished runs. Neither classification proves
/// delivery, so the item stays unconfirmed instead of landing or being resent.
#[tokio::test]
async fn queued_unknown_receipt_is_not_landed() {
    assert_receipt_leaves_item_unconfirmed("unknown").await;
}

#[tokio::test]
async fn queued_not_sent_receipt_is_not_landed() {
    assert_receipt_leaves_item_unconfirmed("not_sent").await;
}

async fn assert_receipt_leaves_item_unconfirmed(as_value: &str) {
    let f = Fixture::on_runner(true, "pi", "thalamus-harness");
    let item = f.sibling();
    f.freeze(&[item.clone()]);
    let adapter = RunnerHeadAdapter::new(f.store.clone(), f.sender.clone());
    *f.sender.status.lock().unwrap() = json!({
        "state":"finished", "run_id":"ended-run", "reason":"error",
        "delivered":{"as":as_value}
    });
    adapter.reconcile_queued(30_010).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Unconfirmed, "{as_value}");
    assert!(f.sender.sends.lock().unwrap().is_empty(), "{as_value}");
}

#[tokio::test]
async fn broca_accepted_send_survives_host_reconciliation_and_lands_once() {
    let captured = |bytes: &[u8]| {
        let frame: Value = serde_json::from_slice(bytes).unwrap();
        frame
            .get("result")
            .expect("captured response has a result")
            .clone()
    };
    let f = Fixture::on_runner(true, "broca", "broca");
    *f.sender.send_reply.lock().unwrap() = captured(include_bytes!(
        "../../../../../test-vectors/broca-head-send-v1/serve-path/03-send-b.reply.json"
    ));
    let pending = captured(include_bytes!(
        "../../../../../test-vectors/broca-head-send-v1/serve-path/04-status-b-pending.reply.json"
    ));
    let active = captured(include_bytes!(
        "../../../../../test-vectors/broca-head-send-v1/serve-path/06-status-b-active.reply.json"
    ));
    let finished = captured(include_bytes!(
        "../../../../../test-vectors/broca-head-send-v1/serve-path/07-status-b-finished.reply.json"
    ));
    *f.sender.status.lock().unwrap() = pending.clone();
    let items = [f.notice("broca-first"), f.notice("broca-second")];
    let attempt = f.freeze(&items);
    f.adapter.deliver(attempt.clone()).await;
    let scheduler = f.scheduler();
    for (at, status) in [
        (30_000, pending.clone()),
        (60_000, pending.clone()),
        (90_000, pending),
        (120_000, active),
    ] {
        assert!(prefrontal_core::effects::store::EffectStore::get_intent(
            f.store.as_ref(),
            &attempt.attempt_id
        )
        .unwrap()
        .is_none());
        assert!(f
            .store
            .inbox_head_attempts_to_reconcile(at)
            .unwrap()
            .is_empty());
        *f.sender.status.lock().unwrap() = status;
        f.adapter.reconcile_queued(at).await.unwrap();
        assert!(f.send_due(&scheduler, at).await.is_none());
        for item in &items {
            assert_eq!(f.item(item).state, ItemState::InFlight);
            assert_eq!(
                f.item(item).attempt_id.as_deref(),
                Some(attempt.attempt_id.as_str())
            );
        }
        assert_eq!(
            f.store
                .inbox_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap()
                .phase,
            AttemptPhase::Sending
        );
    }
    *f.sender.status.lock().unwrap() = finished;
    f.adapter.reconcile_queued(150_000).await.unwrap();
    for item in &items {
        assert_eq!(f.item(item).state, ItemState::Landed);
    }
    assert_eq!(
        f.store
            .inbox_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Settled
    );
    let landed = items.iter().map(|id| f.item(id)).collect::<Vec<_>>();
    let status_reads = f.sender.status_ids.lock().unwrap().len();
    f.adapter.reconcile_queued(210_000).await.unwrap();
    assert!(prefrontal_core::effects::store::EffectStore::get_intent(
        f.store.as_ref(),
        &attempt.attempt_id
    )
    .unwrap()
    .is_none());
    assert!(f.send_due(&scheduler, 210_000).await.is_none());
    assert_eq!(
        items.iter().map(|id| f.item(id)).collect::<Vec<_>>(),
        landed
    );
    assert_eq!(f.sender.status_ids.lock().unwrap().len(), status_reads);
    assert!(f
        .sender
        .status_ids
        .lock()
        .unwrap()
        .iter()
        .all(|id| id == &attempt.send_id));
    let sends = f.sender.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0]["send_id"], attempt.send_id);
}

#[tokio::test]
async fn unknown_runner_admission_stays_open_and_is_followed_without_resending() {
    for supported in [true, false] {
        let f = Fixture::new(supported);
        let item = f.notice("unknown-admission");
        let attempt = f.freeze(&[item.clone()]);
        *f.sender.send_reply.lock().unwrap() = json!({"state":"unknown"});
        f.adapter.deliver(attempt.clone()).await;
        let scheduler = f.scheduler();
        for at in [30_000, 60_000, 90_000] {
            f.adapter.reconcile_queued(at).await.unwrap();
            assert!(f.send_due(&scheduler, at).await.is_none());
            assert_eq!(f.item(&item).state, ItemState::InFlight);
            assert_eq!(
                f.store
                    .inbox_attempt(&attempt.attempt_id)
                    .unwrap()
                    .unwrap()
                    .phase,
                AttemptPhase::Sending
            );
        }
        assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
        assert_eq!(
            *f.sender.status_ids.lock().unwrap(),
            vec![attempt.send_id.clone(); 3]
        );
        if supported {
            *f.sender.status.lock().unwrap() =
                json!({"state":"active", "run_id":"run", "delivered":{"as":"turn", "ref":"run"}});
            f.adapter.reconcile_queued(120_000).await.unwrap();
            assert_eq!(f.item(&item).state, ItemState::Landed);
        }
    }
}

#[tokio::test]
async fn queued_status_waits_until_the_send_call_returns() {
    let f = Fixture::new(true);
    let item = f.notice("send-in-progress");
    let attempt = f.freeze_unreturned(&[item.clone()]);
    let gate = Arc::new(tokio::sync::Notify::new());
    *f.sender.send_gate.lock().unwrap() = Some(gate.clone());
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(f.adapter.deliver(attempt.clone()), async {
            while f.sender.sends.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
            assert!(f
                .store
                .inbox_runner_head_queued_attempts()
                .unwrap()
                .is_empty());
            f.adapter.reconcile_queued(6).await.unwrap();
            f.adapter.follow_queued(&attempt, 6, false).await.unwrap();
            assert!(f.sender.status_ids.lock().unwrap().is_empty());
            assert_eq!(f.item(&item).state, ItemState::InFlight);
            gate.notify_one();
        });
    })
    .await
    .expect("send and probe ordering completes");
    assert_eq!(
        f.sender.status_ids.lock().unwrap().as_slice(),
        [attempt.send_id.clone()]
    );
    assert!(f
        .store
        .inbox_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap()
        .send_returned_at_ms
        .is_some());
    assert_eq!(f.item(&item).state, ItemState::InFlight);
}

/// A runner that doesn't answer a status check (one restarting, say) must not
/// hold the reply of the mutation that triggered the recheck. Only the head
/// whose own tool made the mutation waits, briefly, and only for its own sends.
#[tokio::test]
async fn a_stuck_queued_status_check_does_not_hold_the_mutation_reply() {
    use crate::runner_head_runtime::reconcile_queued_after_mutation;
    let wait = std::time::Duration::from_millis(300);
    for (caller, waits) in [
        (None, false),
        (Some("other-head"), false),
        (Some("head"), true),
    ] {
        let f = Fixture::new(true);
        let attempt = f.freeze(&[f.notice("stuck-status")]);
        // A barrier of two that only the status call reaches never opens.
        *f.sender.status_barrier.lock().unwrap() = Some(Arc::new(tokio::sync::Barrier::new(2)));
        let adapter = || RunnerHeadAdapter::new(f.store.clone(), f.sender.clone());
        let started = std::time::Instant::now();
        let finished = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            reconcile_queued_after_mutation(
                adapter(),
                adapter(),
                "ask.persist_answer",
                caller,
                wait,
            ),
        )
        .await
        .expect("the reply is not held past its wait");
        let elapsed = started.elapsed();
        if waits {
            assert!(
                !finished,
                "{caller:?}: the caller's own stuck send was awaited"
            );
            assert!(elapsed >= wait, "{caller:?}: {elapsed:?}");
        } else {
            assert!(finished, "{caller:?}");
            assert!(
                elapsed < wait,
                "{caller:?}: another head's send held the reply for {elapsed:?}"
            );
        }
        // Either way the stuck send was followed, in the reply's wait or in
        // the background.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while f.sender.status_ids.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the queued send was followed");
        assert_eq!(
            f.sender.status_ids.lock().unwrap().as_slice(),
            [attempt.send_id.clone()],
            "{caller:?}"
        );
    }
}

#[tokio::test]
async fn overlapping_admission_followup_and_queue_poll_land_without_stale_alarms() {
    let f = Fixture::new(true);
    let items = [f.notice("overlap-one"), f.notice("overlap-two")];
    let attempt = f.freeze(&items);
    *f.sender.status.lock().unwrap() =
        json!({"state":"active", "run_id":"run", "delivered":{"as":"turn", "ref":"run"}});
    *f.sender.status_barrier.lock().unwrap() = Some(Arc::new(tokio::sync::Barrier::new(2)));
    let (admission, poll) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(
            f.adapter.follow_queued(&attempt, 7, true),
            f.adapter.reconcile_queued(7)
        )
    })
    .await
    .expect("both receipt paths observed the same sending attempt");
    admission.unwrap();
    poll.unwrap();
    assert_eq!(f.sender.status_ids.lock().unwrap().len(), 2);
    for item in items {
        let item = f.item(&item);
        assert_eq!(item.state, ItemState::Landed);
        assert_eq!(item.terminal_at_ms, Some(7));
    }
    assert_eq!(
        f.conn
            .query_row("SELECT count(*) FROM inbox_alarm", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn broca_unknown_send_status_returns_the_live_attempt_to_pending() {
    let f = Fixture::on_runner(true, "broca", "broca");
    let item = f.notice("broca-unknown-send");
    let attempt = f.freeze(&[item.clone()]);
    let error = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/broca-head-send-v1/unknown-send.reply.json"
    ))
    .unwrap();
    *f.sender.status_error.lock().unwrap() = Some(error);
    f.adapter.deliver(attempt.clone()).await;
    f.adapter.reconcile_queued(30_000).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Pending);
    assert!(f.item(&item).attempt_id.is_none());
    assert_eq!(
        f.store
            .inbox_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Settled
    );
    assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
    assert!(f
        .sender
        .status_ids
        .lock()
        .unwrap()
        .iter()
        .all(|id| id == &attempt.send_id));
}

#[tokio::test]
async fn lost_retract_reply_then_send_retracted_returns_members() {
    let f = Fixture::on_runner(true, "broca", "broca");
    let reminder = f.reminder();
    let sibling = f.sibling();
    let attempt = f.freeze(&[reminder.clone(), sibling.clone()]);
    f.adapter.deliver(attempt.clone()).await;
    f.answer();
    *f.sender.retract_error.lock().unwrap() = Some(ErrorBody::new(
        "runner_head_receipt_timeout",
        "retract reply did not arrive",
    ));
    f.adapter.reconcile_queued(7).await.unwrap();
    assert_eq!(
        *f.sender.retracted.lock().unwrap(),
        [attempt.send_id.clone()]
    );
    assert_eq!(f.item(&sibling).state, ItemState::InFlight);

    f.sender.status_ids.lock().unwrap().clear();
    *f.sender.status_error.lock().unwrap() = Some(ErrorBody::new(
        cortexkit_role_llm_runner::errors::SEND_RETRACTED,
        "submission was retracted",
    ));
    for now in [30_007, 60_007, 90_007] {
        f.adapter.reconcile_queued(now).await.unwrap();
    }
    let settled = f.store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap();
    assert_eq!(
        (
            settled.phase,
            f.item(&sibling).state,
            f.sender.status_ids.lock().unwrap().len()
        ),
        (AttemptPhase::Settled, ItemState::Pending, 1)
    );
    assert_eq!(
        *f.sender.status_ids.lock().unwrap(),
        [attempt.send_id.clone()]
    );
    assert_eq!(f.item(&reminder).state, ItemState::Retired);

    *f.sender.status_error.lock().unwrap() = None;
    *f.sender.status.lock().unwrap() = json!({"state":"active","delivered":{"as":"step"}});
    let scheduler = f.scheduler();
    let next = f.send_due(&scheduler, 90_008).await.unwrap();
    assert_ne!(next.send_id, attempt.send_id);
    assert_eq!(f.item(&sibling).state, ItemState::Landed);
    assert_eq!(
        f.item(&sibling).attempt_id.as_deref(),
        Some(next.attempt_id.as_str())
    );
    assert!(f.send_due(&scheduler, 150_008).await.is_none());
    let sent = f.sender.sends.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0]["send_id"], attempt.send_id);
    assert_eq!(sent[1]["send_id"], next.send_id);
}

#[tokio::test]
async fn expired_unconfirmed_send_retracted_returns_to_pending() {
    let f = Fixture::on_runner(true, "broca", "broca");
    let item = f.sibling();
    let attempt = f.freeze(std::slice::from_ref(&item));
    f.adapter.deliver(attempt.clone()).await;
    f.store
        .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Unknown, 10)
        .unwrap();
    *f.sender.status_error.lock().unwrap() = Some(ErrorBody::new(
        cortexkit_role_llm_runner::errors::SEND_RETRACTED,
        "submission was retracted",
    ));
    let at = UNCONFIRMED_BOUND_MS + 10;
    f.adapter.reconcile_queued(at - 1).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Unconfirmed);
    f.adapter.reconcile_queued(at).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Pending);
    assert_eq!(
        *f.sender.status_ids.lock().unwrap(),
        [attempt.send_id.clone(), attempt.send_id.clone()]
    );

    *f.sender.status_error.lock().unwrap() = None;
    *f.sender.status.lock().unwrap() = json!({"state":"finished","delivered":{"as":"turn"}});
    let scheduler = f.scheduler();
    let retry = at + REFUSAL_RETRY_MS;
    assert!(f.send_due(&scheduler, retry - 1).await.is_none());
    let next = f.send_due(&scheduler, retry).await.unwrap();
    assert_ne!(next.send_id, attempt.send_id);
    assert_eq!(f.item(&item).state, ItemState::Landed);
    assert!(f.send_due(&scheduler, retry + 60_000).await.is_none());
    assert_eq!(f.sender.sends.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn runner_head_inbox_probes_before_retiring_an_expired_unconfirmed_send() {
    use prefrontal_core_store::inbox::{ReceiptOutcome, UNCONFIRMED_BOUND_MS};
    for (status, expected) in [
        (
            Ok(json!({"state":"finished","delivered":{"as":"turn"}})),
            ItemState::Landed,
        ),
        (Err("unknown_send"), ItemState::Pending),
        (
            Ok(json!({"state":"finished","delivered":{"as":"unknown"}})),
            ItemState::Retired,
        ),
        (
            Ok(json!({"state":"pending","submission_id":"submission"})),
            ItemState::Unconfirmed,
        ),
        (
            Ok(json!({"state":"active","run_id":"run"})),
            ItemState::Unconfirmed,
        ),
    ] {
        let f = Fixture::on_runner(true, "broca", "broca");
        let item = f.notice("expired-send");
        let attempt = f.freeze(std::slice::from_ref(&item));
        f.store
            .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Unknown, 10)
            .unwrap();
        match status {
            Ok(reply) => *f.sender.status.lock().unwrap() = reply,
            Err(code) => {
                *f.sender.status_error.lock().unwrap() = Some(ErrorBody::new(code, "not recorded"))
            }
        }
        f.adapter
            .reconcile_queued(UNCONFIRMED_BOUND_MS + 9)
            .await
            .unwrap();
        assert!(f.sender.status_ids.lock().unwrap().is_empty());
        let at = UNCONFIRMED_BOUND_MS + 10;
        assert_eq!(f.store.inbox_reconcile_unconfirmed(at).unwrap().total(), 0);
        assert_eq!(f.item(&item).state, ItemState::Unconfirmed);
        f.adapter.reconcile_queued(at).await.unwrap();
        assert_eq!(*f.sender.status_ids.lock().unwrap(), [attempt.send_id]);
        assert_eq!(f.item(&item).state, expected);
    }
}

struct WarnLog(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for WarnLog {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write;
                write!(self.0, " {}={value:?}", field.name()).unwrap();
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

#[tokio::test]
async fn runner_return_to_pending_warns_once_with_attempt_send_state_and_source() {
    let f = Fixture::new(true);
    let items = [f.notice("returned-one"), f.notice("returned-two")];
    let attempt = f.freeze(&items);
    f.adapter.deliver(attempt.clone()).await;
    let log = Arc::new(Mutex::new(Vec::new()));
    let _capture = tracing::subscriber::set_default(WarnLog(log.clone()));
    for expected in [2, 0] {
        assert_eq!(
            f.store
                .inbox_receipt(
                    &attempt.attempt_id,
                    &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
                    10,
                )
                .unwrap()
                .changed_items,
            expected
        );
    }
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1, "{log:?}");
    for field in [
        &attempt.attempt_id,
        &attempt.send_id,
        "unsent",
        "runner_adapter",
        "returned_items=2",
    ] {
        assert!(log[0].contains(field), "{log:?}");
    }
    for item in items {
        assert_eq!(f.item(&item).state, ItemState::Pending);
    }
}

#[tokio::test]
async fn resolved_stall_retracts_pending_runner_send() {
    for resolution in ["progress_json='{}'", "task_state='done'", "finalized_at=6"] {
        let f = Fixture::new(true);
        let stall = f.stall();
        f.adapter.deliver(f.freeze(&[stall.clone()])).await;
        f.conn
            .execute(
                &format!("UPDATE manager_task SET {resolution} WHERE background_task_id='worker'"),
                [],
            )
            .unwrap();
        f.adapter.reconcile_queued(7).await.unwrap();
        assert_eq!(f.sender.retracted.lock().unwrap().len(), 1);
        assert_eq!(
            f.item(&stall).state,
            cortexkit_role_agent_inbox::read::ItemState::Retired
        );
        assert_eq!(f.item(&stall).retired_reason.as_deref(), Some("obsolete"));
    }
}

#[tokio::test]
async fn answered_ask_retracts_stall_before_worker_progress() {
    let f = Fixture::new(true);
    f.reminder();
    let stall = f.stall();
    f.adapter.deliver(f.freeze(&[stall.clone()])).await;
    // Only the ask changes: the worker is still running with the same open
    // stall verdict until its next activity update reaches core.
    f.answer();
    f.adapter.reconcile_queued(7).await.unwrap();
    assert_eq!(f.sender.retracted.lock().unwrap().len(), 1);
    assert_eq!(
        f.item(&stall).state,
        cortexkit_role_agent_inbox::read::ItemState::Retired
    );
    assert_eq!(f.item(&stall).retired_reason.as_deref(), Some("obsolete"));
}

#[tokio::test]
async fn old_answers_and_other_workers_do_not_clear_queued_stalls() {
    for other_worker in [false, true] {
        let f = Fixture::new(true);
        f.reminder();
        if other_worker {
            f.conn
                .execute(
                    "UPDATE ask_requests SET task_id='other-worker' WHERE request_id='ask'",
                    [],
                )
                .unwrap();
            f.answer();
        } else {
            f.conn
                .execute(
                    "UPDATE ask_requests SET answered_at=1 WHERE request_id='ask'",
                    [],
                )
                .unwrap();
        }
        let stall = f.stall();
        f.adapter.deliver(f.freeze(&[stall.clone()])).await;
        f.adapter.reconcile_queued(7).await.unwrap();
        assert!(f.sender.retracted.lock().unwrap().is_empty());
        assert_eq!(
            f.item(&stall).state,
            cortexkit_role_agent_inbox::read::ItemState::InFlight
        );
    }
}

#[tokio::test]
async fn open_reminder_and_stall_remain_queued_until_delivery() {
    let f = Fixture::new(true);
    let reminder = f.reminder();
    let stall = f.stall();
    let attempt = f.freeze(&[reminder.clone(), stall.clone()]);
    f.adapter.deliver(attempt).await;
    f.adapter.reconcile_queued(7).await.unwrap();
    assert!(f.sender.retracted.lock().unwrap().is_empty());
    assert_eq!(
        f.item(&reminder).state,
        cortexkit_role_agent_inbox::read::ItemState::InFlight
    );
    assert_eq!(
        f.item(&stall).state,
        cortexkit_role_agent_inbox::read::ItemState::InFlight
    );
    *f.sender.status.lock().unwrap() =
        json!({"state":"finished", "run_id":"run", "delivered":{"at":8}});
    f.adapter.reconcile_queued(30_007).await.unwrap();
    assert_eq!(
        f.item(&reminder).state,
        cortexkit_role_agent_inbox::read::ItemState::Landed
    );
    assert_eq!(
        f.item(&stall).state,
        cortexkit_role_agent_inbox::read::ItemState::Landed
    );
}

#[tokio::test]
async fn scenario_probe_reset_retires_old_queued_delivery_and_never_retargets_it() {
    let f = Fixture::new(true);
    let mut binding = f.store.runner_head_binding("head").unwrap().unwrap();
    f.store
        .record_runner_head_plan_mode(&binding, true, 2)
        .unwrap();
    let id = f.notice("probe-old");
    let old = f.freeze(&[id.clone()]);
    let source = f
        .store
        .get_agent_row("head")
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let mut destination = source.clone();
    destination.epoch += 1;
    let mut address: Value = serde_json::from_str(&source.address_json).unwrap();
    address["session"] = json!("ses_probe_new");
    destination.address_json = address.to_string();
    f.store
        .set_runner_head_residence("head", Some(&source), &destination, 100)
        .unwrap();
    assert_eq!(
        f.item(&id).state,
        cortexkit_role_agent_inbox::read::ItemState::Retired
    );
    assert_eq!(
        f.store
            .inbox_attempt(&old.attempt_id)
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
    binding.native_session = "ses_probe_new".into();
    binding.plan_identity = "probe-new-plan".into();
    f.store.record_runner_head_plan(&binding, 101).unwrap();
    f.store
        .mark_runner_head_adopted("head", "probe-new-plan", 102)
        .unwrap();
    let request = json!({"send_id":old.send_id,"prompt":"old queued text"});
    let error = project_send(&f.store, "head", request, &json!({})).unwrap_err();
    assert_eq!(error.code, "scenario_old_session");
    f.adapter.reconcile_queued(103).await.unwrap();
    assert!(f.sender.status_ids.lock().unwrap().is_empty());
    assert!(f.sender.sends.lock().unwrap().is_empty());
}

#[tokio::test]
async fn scenario_probe_peer_and_room_inputs_use_real_scratch_inbox_and_refuse_outsiders() {
    use prefrontal_core::rooms::{
        framed_room_effect_id, EnterRoomInput, InviteRoomInput, RoomIdentity, RoomInviteeInput,
        RoomStoreErrorCode,
    };
    let f = Fixture::new(true);
    let binding = f.store.runner_head_binding("head").unwrap().unwrap();
    f.store
        .record_runner_head_plan_mode(&binding, true, 2)
        .unwrap();
    for (id, harness, session, name, workspace) in [
        (
            "scratch-peer",
            "opencode2",
            "ses_peer",
            "Scratch Peer",
            "workspace-probe",
        ),
        ("chair", "opencode", "chair", "Chair", "workspace-probe"),
        (
            "outside-peer",
            "opencode2",
            "ses_outside",
            "Outside Peer",
            "workspace-outside",
        ),
    ] {
        f.store
            .register_inbox_test_head(id, harness, session)
            .unwrap();
        f.conn
            .execute(
                "UPDATE agent SET name=?2 WHERE agent_id=?1",
                rusqlite::params![id, name],
            )
            .unwrap();
        // Each fixture head has its own project; placing that project puts the
        // head in the workspace, as the project registry's placement does in production.
        f.conn
            .execute(
                "INSERT INTO agent_placement(project_id,workspace_id,roots_json) SELECT project_id,?2,'[]' FROM agent WHERE agent_id=?1 ON CONFLICT(project_id) DO UPDATE SET workspace_id=excluded.workspace_id",
                rusqlite::params![id, workspace],
            )
            .unwrap();
    }
    f.conn
        .execute(
            "INSERT INTO agent_placement(project_id,workspace_id,roots_json) SELECT project_id,'workspace-probe','[]' FROM agent WHERE agent_id='head' ON CONFLICT(project_id) DO UPDATE SET workspace_id=excluded.workspace_id",
            [],
        )
        .unwrap();
    let runtime = crate::manager_runtime::ManagerRuntime::new_for_tests(
        f.store.clone(),
        f._scratch.join("subc.json"),
        f._scratch.join("store.db"),
        f._scratch.join(""),
    );
    let receipt = runtime.scenario_deliver(json!({"agent_id":"head","kind":"peer","fields":{"from":"Scratch Peer","urgency":"high","text":"Actual peer message"}}),true).await.unwrap();
    assert_eq!(receipt["queued"], true);
    assert!(receipt["pmid"].is_string());
    // peer_send's default urgency is `medium`; the delivery store calls it `normal`.
    let medium = runtime.scenario_deliver(json!({"agent_id":"head","kind":"peer","fields":{"from":"Scratch Peer","urgency":"medium","text":"Medium peer message"}}),true).await.unwrap();
    assert_eq!(medium["queued"], true);
    let items = f
        .store
        .inbox_pending_items(&InboxTarget::Head("head".into()))
        .unwrap();
    assert!(items
        .iter()
        .any(|item| item.family == "peer_message" && item.principal == "scratch-peer"));
    let scheduler = f.scheduler();
    let now = crate::clock::now_ms();
    f.activity(true, now);
    let peer_delivery = f
        .send_due(&scheduler, now + 1)
        .await
        .expect("live peer delivery");
    assert!(String::from_utf8(peer_delivery.bytes.unwrap())
        .unwrap()
        .contains("Actual peer message"));
    let before = f
        .store
        .inbox_pending_items(&InboxTarget::Head("head".into()))
        .unwrap()
        .len();
    let error = runtime.scenario_deliver(json!({"agent_id":"head","kind":"peer","fields":{"from":"Outside Peer","urgency":"high","text":"Must not send"}}),true).await.unwrap_err();
    assert_eq!(error.code, "scenario_peer_outside_workspace");
    assert_eq!(
        f.store
            .inbox_pending_items(&InboxTarget::Head("head".into()))
            .unwrap()
            .len(),
        before
    );
    f.channel();
    let chair = RoomIdentity::new("opencode", "chair");
    let mut member = RoomInviteeInput::member("opencode2", "ses_peer");
    member.agent_id = Some("scratch-peer".into());
    member.display_name = Some("Scratch Peer".into());
    let invite = |invitee, now| {
        prefrontal_core_store::bus_outbox::with_room_announce_context(
            &prefrontal_core_store::bus_outbox::RoomAnnounceContext {
                caller: chair.clone(),
                caller_directory: f._scratch.join("").to_string_lossy().into_owned(),
            },
            || {
                f.store.invite(
                    "runner-room",
                    &chair,
                    &InviteRoomInput {
                        invitee,
                        request_id: None,
                        now: Some(now),
                    },
                )
            },
        )
    };
    invite(member, 4).unwrap();
    f.store
        .enter(
            "runner-room",
            &RoomIdentity::new("opencode2", "ses_peer"),
            &EnterRoomInput {
                last_route: None,
                send_id: None,
                now: Some(5),
            },
        )
        .unwrap();
    crate::scenario::check_room(&f.store, "head", "runner-room").unwrap();
    let receipt = runtime
        .scenario_deliver(
            json!({"agent_id":"head","kind":"room","fields":{"room":"runner-room","posts":[
                {"author":"Scratch Peer","text":"Addressed input","to_you":true},
                {"author":"Scratch Peer","text":"Ordinary input","to_you":false}
            ]}}),
            true,
        )
        .await
        .unwrap();
    assert_eq!(receipt["queued"], true);
    assert_eq!(receipt["seqs"].as_array().unwrap().len(), 2);
    let events = f.store.list_room_events("runner-room").unwrap();
    let posts = events
        .iter()
        .filter(|event| event.kind == prefrontal_core::rooms::RoomEventKind::Post)
        .collect::<Vec<_>>();
    assert_eq!(posts.len(), 2);
    assert!(posts[0].body.to_string().contains("Addressed input"));
    assert!(f
        .store
        .inbox_pending_items(&InboxTarget::Head("head".into()))
        .unwrap()
        .iter()
        .any(|item| item.family == "room_post"));
    let room_now = crate::clock::now_ms();
    f.activity(false, room_now);
    let room_delivery = f
        .send_due(&scheduler, room_now + 60_000)
        .await
        .expect("live folded room delivery");
    let room_text = String::from_utf8(room_delivery.bytes.unwrap()).unwrap();
    assert!(
        room_text.contains("Addressed input")
            && room_text.contains("Ordinary input")
            && room_text.contains(", to you"),
        "{room_text}"
    );
    let head_name = f.store.get_agent_row("head").unwrap().unwrap().name;
    let limited = crate::scenario::Deliver::decode(
        json!({"agent_id":"head","kind":"room","fields":{"room":"runner-room","posts":[
            {"author":head_name,"text":"First budgeted input","to_you":false},
            {"author":head_name,"text":"Must not append past budget","to_you":false}
        ]}}),
    )
    .unwrap();
    let limited = runtime
        .scenario_live_delivery_with_budget(&limited, std::time::Duration::ZERO)
        .await
        .unwrap_err();
    assert_eq!(limited.code, "scenario_room_wait_limit");
    assert_eq!(
        limited.detail.as_ref().unwrap()["seqs"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        f.store
            .list_room_events("runner-room")
            .unwrap()
            .iter()
            .filter(|event| event.kind == prefrontal_core::rooms::RoomEventKind::Post)
            .count(),
        3
    );
    let mut outsider = RoomInviteeInput::member("opencode2", "ses_outside");
    outsider.agent_id = Some("outside-peer".into());
    let denied = invite(outsider, 8).unwrap_err();
    assert_eq!(denied.code, RoomStoreErrorCode::Forbidden);
    assert_eq!(denied.detail.unwrap()["reason"], "probe_room_mix");

    // Simulate a room that already had an outsider before invite admission checked scope.
    f.conn
        .execute(
            "INSERT INTO room_members(room_id,harness,session_id,agent_id,member_key,role,rsvp,created_at,updated_at)
             VALUES ('runner-room','opencode2','ses_outside','outside-peer',?1,'member','invited',8,8)",
            [framed_room_effect_id("agent", &["outside-peer"])],
        )
        .unwrap();
    assert_eq!(
        crate::scenario::check_room(&f.store, "head", "runner-room")
            .unwrap_err()
            .code,
        "scenario_room_outside_workspace"
    );
    let error = runtime.scenario_deliver(json!({"agent_id":"head","kind":"room","fields":{"room":"runner-room","posts":[{"author":"Scratch Peer","text":"Must not post","to_you":true}]}}),true).await.unwrap_err();
    assert_eq!(error.code, "scenario_room_outside_workspace");
    let denied = f
        .store
        .post_with_events(
            "runner-room",
            &RoomIdentity::new("opencode2", "ses_peer"),
            &prefrontal_core::rooms::RoomPostInput {
                text: "Must not bypass admission".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: None,
                now: Some(crate::clock::now_ms()),
            },
        )
        .unwrap_err();
    assert_eq!(denied.error.code, RoomStoreErrorCode::Forbidden);
    assert_eq!(denied.error.detail.unwrap()["reason"], "probe_room_mix");
    assert_eq!(
        f.store
            .list_room_events("runner-room")
            .unwrap()
            .iter()
            .filter(|event| event.kind == prefrontal_core::rooms::RoomEventKind::Post)
            .count(),
        3
    );
}

/// A wire request that could not be built never leaves core. Its members must
/// go back to pending, not wait in flight for a receipt that cannot come.
#[tokio::test]
async fn a_refused_runner_request_returns_its_members_unsent() {
    let f = Fixture::new(true);
    let item = f.notice("unbuilt-request");
    let attempt = f.freeze_unreturned(&[item.clone()]);
    f.conn
        .execute(
            "UPDATE inbox_attempt SET wire_request_json=?2 WHERE attempt_id=?1",
            rusqlite::params![
                attempt.attempt_id,
                json!({"inbox_request_refused":"Sample no binding"}).to_string()
            ],
        )
        .unwrap();
    let attempt = f.store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap();
    f.adapter.deliver(attempt.clone()).await;
    assert!(f.sender.sends.lock().unwrap().is_empty());
    assert_eq!(f.item(&item).state, ItemState::Pending);
    assert_ne!(
        f.store
            .inbox_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Sending
    );
}

/// The runner's reply is the evidence. A failed send-return stamp must not
/// drop it and leave the attempt sending with nothing that follows it.
#[tokio::test]
async fn a_failed_send_return_stamp_still_applies_the_reply() {
    let f = Fixture::new(true);
    let item = f.notice("stamp-fails");
    let attempt = f.freeze_unreturned(&[item.clone()]);
    *f.sender.send_reply.lock().unwrap() =
        json!({"state":"active", "delivered":{"as":"turn", "ref":"run"}});
    f.conn
        .execute_batch(
            "CREATE TRIGGER refuse_send_returned BEFORE UPDATE OF send_returned_at_ms ON inbox_attempt
             BEGIN SELECT RAISE(ABORT,'stamp refused'); END;",
        )
        .unwrap();
    f.adapter.deliver(attempt).await;
    assert_eq!(f.item(&item).state, ItemState::Landed);
}

#[tokio::test]
async fn runner_head_deadline_sees_an_orphan_that_appears_after_recovery() {
    let f = Fixture::new(true);
    let adapter = f.adapter.clone().with_recovery_cutoff(Some(6));
    let recovered = adapter.recover_unreturned(10).await.unwrap();
    f.freeze_unreturned(&[f.notice("late-visible")]);
    adapter.reconcile_queued(10).await.unwrap();
    assert_eq!(
        adapter.next_action_after_recovery(10, recovered).unwrap(),
        Some(30_010)
    );
}

/// A send whose call a previous process never saw return is followed by its
/// send id after a restart. A runner that knows it takes the queue follow-up.
/// A typed `unknown_send` or `send_retracted` refusal proves no delivery,
/// so the items return for redelivery. No status or a failed read proves
/// nothing, so the unconfirmed bound applies.
#[tokio::test]
async fn orphaned_sends_from_a_previous_process_are_followed_or_bounded() {
    enum Answer {
        Known,
        NoStatusGroup,
        NoRecord,
        Retracted,
        ReadFailed,
    }
    for answer in [
        Answer::Known,
        Answer::NoStatusGroup,
        Answer::NoRecord,
        Answer::Retracted,
        Answer::ReadFailed,
    ] {
        let f = Fixture::new(!matches!(answer, Answer::NoStatusGroup));
        let item = f.notice("orphaned");
        let reminder = matches!(answer, Answer::Retracted).then(|| f.reminder());
        let mut members = vec![item.clone()];
        members.extend(reminder.iter().cloned());
        let attempt = f.freeze_unreturned(&members);
        if reminder.is_some() {
            f.answer();
        }
        *f.sender.status_error.lock().unwrap() = match answer {
            Answer::NoRecord => Some(ErrorBody::new(
                cortexkit_role_llm_runner::errors::UNKNOWN_SEND,
                "Sample no record",
            )),
            Answer::Retracted => Some(ErrorBody::new(
                cortexkit_role_llm_runner::errors::SEND_RETRACTED,
                "submission was retracted",
            )),
            Answer::ReadFailed => Some(ErrorBody::new(
                "transport_closed",
                "Sample runner restarting",
            )),
            Answer::Known | Answer::NoStatusGroup => None,
        };
        // A send this process started (sending at 5, recovery at 5) is not an orphan.
        let current =
            RunnerHeadAdapter::new(f.store.clone(), f.sender.clone()).with_recovery_cutoff(Some(5));
        current.recover_unreturned(10).await.unwrap();
        assert!(f.sender.status_ids.lock().unwrap().is_empty());
        assert_eq!(current.next_action_at(10).unwrap(), None);
        let restarted =
            RunnerHeadAdapter::new(f.store.clone(), f.sender.clone()).with_recovery_cutoff(Some(6));
        assert_eq!(restarted.next_action_at(10).unwrap(), Some(30_010));
        let recovered = restarted.recover_unreturned(10).await.unwrap();
        let probed = f.sender.status_ids.lock().unwrap().clone();
        assert!(!probed.is_empty() && probed.iter().all(|id| id == &attempt.send_id));
        match answer {
            Answer::Known => {
                assert_eq!(f.item(&item).state, ItemState::InFlight);
                assert_eq!(
                    f.store.inbox_runner_head_queued_attempts().unwrap().len(),
                    1,
                    "a known send joins the queue follow-up"
                );
                *f.sender.status.lock().unwrap() = json!({"state":"active", "run_id":"run", "delivered":{"as":"turn", "ref":"run"}});
                restarted.reconcile_queued(20).await.unwrap();
                assert_eq!(f.item(&item).state, ItemState::Landed);
            }
            Answer::NoRecord => {
                assert_eq!(
                    f.item(&item).state,
                    ItemState::Pending,
                    "a send the runner never recorded is redelivered"
                );
                restarted.reconcile_queued(10).await.unwrap();
                assert_eq!(
                    restarted.next_action_after_recovery(10, recovered).unwrap(),
                    None
                );
            }
            Answer::Retracted => {
                assert_eq!(f.item(&item).state, ItemState::Pending);
                assert_eq!(f.item(&reminder.unwrap()).state, ItemState::Retired);
            }
            Answer::NoStatusGroup | Answer::ReadFailed => {
                assert_eq!(f.item(&item).state, ItemState::Unconfirmed)
            }
        }
        assert!(f
            .store
            .inbox_runner_head_unreturned_attempts(6)
            .unwrap()
            .is_empty());
    }
}

/// A queued reply whose return stamp cannot be written stays followed by the
/// normal queue follow-up once the stamp lands, not only after a restart.
#[tokio::test]
async fn a_queued_reply_without_its_stamp_stays_followed() {
    let f = Fixture::new(true);
    let item = f.notice("queued-unstamped");
    let attempt = f.freeze_unreturned(&[item.clone()]);
    f.conn
        .execute_batch(
            "CREATE TRIGGER refuse_send_returned BEFORE UPDATE OF send_returned_at_ms ON inbox_attempt
             BEGIN SELECT RAISE(ABORT,'stamp refused'); END;",
        )
        .unwrap();
    // The default reply and status are a queued `pending` send.
    f.adapter.deliver(attempt).await;
    assert_eq!(f.item(&item).state, ItemState::InFlight);
    assert!(f
        .store
        .inbox_runner_head_queued_attempts()
        .unwrap()
        .is_empty());
    assert_eq!(f.adapter.next_action_at(40_000).unwrap(), Some(70_000));
    f.conn
        .execute_batch("DROP TRIGGER refuse_send_returned")
        .unwrap();
    *f.sender.status.lock().unwrap() =
        json!({"state":"active", "run_id":"run", "delivered":{"as":"turn", "ref":"run"}});
    f.adapter.reconcile_queued(40_000).await.unwrap();
    assert_eq!(f.item(&item).state, ItemState::Landed);
}

/// A failed store read while resolving runner wakes must retain the head's
/// pending wake request for the next attempt.
#[tokio::test]
async fn a_failed_runner_wake_read_keeps_the_kick() {
    let f = Fixture::new(true);
    f.notice("kicked");
    let wakes = Arc::new(crate::inbox::runner_wake::RunnerInboxWakes::default());
    let listener =
        crate::inbox::runner_wake::RunnerInboxListener::new(f.store.clone(), wakes.clone());
    f.conn
        .execute_batch("ALTER TABLE inbox_dnd_layer RENAME TO inbox_dnd_layer_unreadable")
        .unwrap();
    wakes.kick("head");
    assert!(listener.next_targets().await.is_err());
    assert!(wakes.kicked().contains("head"));
}
