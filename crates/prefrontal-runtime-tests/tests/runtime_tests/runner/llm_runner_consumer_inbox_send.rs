//! The inbox's Broca worker sends on the real consumer path, against a
//! scripted Broca: request building, run-state accounting, and following.

use crate::inbox::broca::BrocaWorkerAdapter;
use crate::inbox::render::EmptyTemplateCatalog;
use crate::inbox::scheduler::{
    FamilyReadiness, InboxAdapter, InboxObserver, InboxScheduler, Readiness, TargetActivity,
    TargetKind,
};
use crate::llm_runner_consumer::{
    now_ms, parse_run_state, LlmRunnerConsumer, LlmRunnerDeliveredAs, LlmRunnerEffectExecutor,
    LlmRunnerRunState, LlmRunnerSendFollow, LlmRunnerSendReply, RawCallTransport, OP_RUN_STATUS,
    OP_SESSION_READ, OP_SESSION_SEND,
};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core::manager::session_status::{CanonicalStatus, TerminalKind};
use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::inbox::{InboxContext, InboxItem, InboxResidence, InboxTarget};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

const TASK: &str = "bg_scope_refusal";
const SESSION: &str = "worker";
const STOP: i64 = 10_000;
const ANSWER: i64 = STOP + 1_000;

fn contract_reply(file: &str, name: &str) -> Value {
    let vectors: Value =
        serde_json::from_str(cortexkit_role_llm_runner::vectors::file(file).unwrap()).unwrap();
    vectors["replies"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["name"] == name)
        .unwrap()["reply"]
        .clone()
}

/// Answers `session.send` and `session.send_status` from one queue, in call
/// order, and records every method it is called with.
struct Broca {
    structured_output: bool,
    cache_policy: bool,
    replies: Mutex<VecDeque<Result<Value, CallError>>>,
    calls: Mutex<Vec<(String, Value)>>,
    status_hangs: bool,
    run_error_override: Option<Value>,
}

impl Broca {
    fn new(replies: impl IntoIterator<Item = Value>) -> Arc<Self> {
        Arc::new(Self {
            structured_output: false,
            cache_policy: false,
            replies: Mutex::new(replies.into_iter().map(Ok).collect()),
            calls: Mutex::default(),
            status_hangs: false,
            run_error_override: None,
        })
    }

    /// The sends and follow-ups made, without role descriptions.
    fn wire_calls(&self) -> Vec<(String, Value)> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method != "role.describe" && method != OP_RUN_STATUS)
            .cloned()
            .collect()
    }
}

impl RawCallTransport for Broca {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let method = request["method"].as_str().unwrap().to_owned();
            self.calls
                .lock()
                .unwrap()
                .push((method.clone(), request["params"].clone()));
            let result = match method.as_str() {
                "role.describe" => {
                    let mut capabilities = vec!["delivery_order", "send_status"];
                    if self.structured_output {
                        capabilities.push("structured_output");
                    }
                    if self.cache_policy {
                        capabilities.push("cache_policy");
                    }
                    json!({"majors":[{"version":"llm-runner/v1","ops":["session.send"]}],
                    "capabilities":capabilities})
                }
                "session.send_status" if self.status_hangs => std::future::pending::<Value>().await,
                OP_SESSION_SEND | "session.send_status" => {
                    let reply = self
                        .replies
                        .lock()
                        .unwrap()
                        .pop_front()
                        .expect("an unscripted call")?;
                    if reply["error"].is_object() {
                        return Err(CallError::Module(
                            serde_json::from_value(reply["error"].clone()).unwrap(),
                        ));
                    }
                    reply
                }
                OP_RUN_STATUS => match request["params"]["run_id"].as_str() {
                    Some("run-sid-Example0000000000003e8") => {
                        let mut status =
                            crate::broca_queued_refusal_samples::sample("after.run.status.json");
                        if let Some(error) = &self.run_error_override {
                            status["error"] = error.clone();
                        }
                        status
                    }
                    Some(run @ ("run-X" | "run-R")) => json!({"run_id":run,"state":"completed",
                        "final_step_finish_reason":"stop","undelivered_steers":[]}),
                    Some(_) => json!({"state":"unknown"}),
                    None => json!({"state":"idle"}),
                },
                OP_SESSION_READ => {
                    json!({"history_version":1,"incarnation":"record-test","messages":[{"ordinal":1,"mid":"m1","message":{"role":"assistant",
                    "content":[{"type":"text","text":"answer"}]}}],
                    "lineage_state":{"state":"completed","last_run_id":"run-R"}})
                }
                other => panic!("unexpected call {other}"),
            };
            Ok(serde_json::to_vec(&json!({ "result": result })).unwrap())
        })
    }
}

struct Running;

impl InboxObserver for Running {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        Some(TargetActivity {
            idle: false,
            boot_id: "boot".into(),
            sequence: 1,
            capabilities: json!({}),
        })
    }
}

struct AllReady;

impl FamilyReadiness for AllReady {
    fn readiness(&self, _: &InboxItem, _: i64) -> Readiness {
        Readiness::Ready
    }
}

struct Fixture {
    scratch: prefrontal_core_store::ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    broca: Arc<Broca>,
    consumer: Arc<LlmRunnerConsumer>,
    executor: Arc<LlmRunnerEffectExecutor>,
    adapter: Arc<BrocaWorkerAdapter>,
}

impl Fixture {
    /// A running Broca worker with a model pin and a bound worker scope,
    /// whose run state names `run-X` as its current run.
    async fn new(broca: Arc<Broca>) -> Self {
        Self::new_placed(broca, None).await
    }

    async fn new_placed(broca: Arc<Broca>, third_party_harness: Option<&str>) -> Self {
        let scratch = prefrontal_core_store::ScratchDir::new("inbox-broca-send");
        let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
            &scratch, SESSION,
        );
        let conn = rusqlite::Connection::open(scratch.path().join("store.sqlite")).unwrap();
        conn.execute(
            "UPDATE manager_task SET model_json=?1 WHERE background_task_id=?2",
            rusqlite::params![
                json!({"providerID":"xai","modelID":"grok-test"}).to_string(),
                TASK
            ],
        )
        .unwrap();
        // Binding the session creates a worker scope with the runner's placement.
        conn.execute(
            "UPDATE session_scope SET kind='worker',harness='broca',bound_session=?2,removed_at=NULL WHERE task_id=?1",
            rusqlite::params![TASK, SESSION],
        )
        .unwrap();
        if let Some(harness) = third_party_harness {
            conn.execute(
                "UPDATE session_scope SET harness=?2,worker_runner='thalamus-harness' WHERE task_id=?1",
                rusqlite::params![TASK, harness],
            )
            .unwrap();
            conn.execute(
                "UPDATE manager_task SET substrate='thalamus-opencode',model_json=json_set(model_json,'$.runner',json(?2)) WHERE background_task_id=?1",
                rusqlite::params![TASK, json!({
                    "module":"thalamus-harness","harness":harness,"provider":"xai","model":"grok-test"
                }).to_string()],
            )
            .unwrap();
        }
        let state = LlmRunnerRunState {
            active_run_id: Some("run-X".into()),
            latest_run_id: Some("run-X".into()),
            ..Default::default()
        };
        store
            .set_task_substrate_run_json(
                TASK,
                Some(&serde_json::to_string(&state).unwrap()),
                now_ms(),
            )
            .unwrap();
        let mut consumer =
            crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
                broca.clone(),
            )
            .with_worker_store(store.clone());
        if let Some(harness) = third_party_harness {
            consumer = consumer.with_worker_placement_for_test(WorkerPlacement::new(
                "thalamus-harness",
                Some(harness),
            ));
        }
        let consumer = Arc::new(consumer);
        // Read the role description once, as any earlier send would have.
        consumer.role_description(consumer.connection_epoch()).await;
        let executor = Arc::new(LlmRunnerEffectExecutor::new(
            consumer.clone(),
            store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        ));
        let adapter = BrocaWorkerAdapter::new(store.clone(), executor.clone());
        Self {
            scratch,
            store,
            broca,
            consumer,
            executor,
            adapter,
        }
    }

    fn scheduler(&self) -> InboxScheduler {
        let adapter: Arc<dyn InboxAdapter> = self.adapter.clone();
        InboxScheduler::new(
            self.store.clone(),
            self.adapter.observer(Arc::new(Running)),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(AllReady),
        )
        .with_adapter(TargetKind::Worker, "broca", adapter)
    }

    fn post(&self, key: &str) -> String {
        self.store
            .inbox_insert(
                &InboxContext::core("test", Attention::Wake),
                &InboxTarget::Worker(TASK.into()),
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

    async fn step(&self, now: i64) {
        self.scheduler().run_pass(now).unwrap();
        self.adapter.tick(now).await.unwrap();
    }

    fn run_state(&self) -> LlmRunnerRunState {
        parse_run_state(&self.store.get_task(TASK).unwrap().unwrap())
    }

    fn item_state(&self, id: &str) -> ItemState {
        self.store.inbox_get(id).unwrap().unwrap().state
    }
}

/// No inbox send id may enter the run state's queued-send bookkeeping.
fn assert_untouched_by(state: &LlmRunnerRunState, send_ids: &[String]) {
    for id in send_ids {
        assert!(!state.queued_send_ids.contains(id), "{id} queued");
        assert!(!state.unknown_send_ids.contains(id), "{id} unknown");
        assert!(
            !state.pending_steers.contains_key(id)
                && !state
                    .pending_steers
                    .values()
                    .any(|pending| pending.request["send_id"] == json!(id)),
            "{id} pending steer"
        );
    }
}

#[tokio::test]
async fn inbox_late_result_receipt_does_not_replace_newer_worker_run() {
    let f = Fixture::new(Broca::new([
        json!({"state":"finished", "run_id":"run-X", "reason":"completed"}),
        json!({"state":"finished", "run_id":"run-X", "reason":"completed",
            "delivered":{"as":"turn", "ref":"result-turn"}}),
    ]))
    .await;
    let item_id = f.post("old-result");
    f.step(10).await;
    let item = f.store.inbox_get(&item_id).unwrap().unwrap();
    assert_eq!(item.state, ItemState::Unconfirmed);
    let attempt = f
        .store
        .inbox_attempt(item.attempt_id.as_deref().unwrap())
        .unwrap()
        .unwrap();

    let mut newer = f.run_state();
    newer.active_run_id = Some("nudge-turn".into());
    newer.latest_run_id = Some("nudge-turn".into());
    f.store
        .set_task_run_value(TASK, serde_json::to_value(newer).unwrap(), now_ms())
        .unwrap();
    let counts = || {
        (
            prefrontal_core_store::task_run_heartbeat::run_parses_on_this_thread(),
            prefrontal_base::task_lifecycle::RUN_STATE_PARSES.with(std::cell::Cell::get),
            prefrontal_core_store::task_run_heartbeat::run_write_parses_on_this_thread(),
        )
    };
    let before = counts();
    let follow = f
        .executor
        .inbox_follow_status(TASK, SESSION, attempt.wire_request.as_ref().unwrap())
        .await
        .unwrap();
    let after = counts();
    assert_eq!(
        (after.0 - before.0, after.1 - before.1, after.2 - before.2),
        (1, 1, 1),
        "a delivered follow reads and decodes once, then parses once on its combined save"
    );
    assert!(matches!(
        follow,
        LlmRunnerSendFollow::Reply(LlmRunnerSendReply {
            delivered: Some(LlmRunnerDeliveredAs::Turn),
            ..
        })
    ));
    let after = f.run_state();
    assert_eq!(after.active_run_id.as_deref(), Some("nudge-turn"));
    assert_eq!(after.latest_run_id.as_deref(), Some("nudge-turn"));
    assert_eq!(
        after
            .send_for_run(f.scratch.path(), SESSION, "result-turn")
            .unwrap()
            .send_id,
        attempt.send_id
    );
    assert_eq!(
        f.broca
            .wire_calls()
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["session.send", "session.send_status"]
    );
}

#[tokio::test]
async fn inbox_idle_steer_is_a_full_admission_with_the_task_settings() {
    let f = Fixture::new(Broca::new([])).await;
    let mut idle = f.run_state();
    idle.active_run_id = None;
    f.store
        .set_task_run_value(TASK, serde_json::to_value(idle).unwrap(), now_ms())
        .unwrap();
    let before = f.store.get_task(TASK).unwrap().unwrap().substrate_run_json;
    let request = f
        .executor
        .inbox_worker_request(TASK, SESSION, "inbox-send-1", "a notice")
        .unwrap();
    assert_eq!(request["send_id"], "inbox-send-1");
    assert_eq!(request["prompt"], "a notice");
    // A join would carry no model; an idle_start turn needs the task's.
    assert_eq!(request["model"]["provider"], "xai");
    assert_eq!(request["model"]["model"], "grok-test");
    assert_eq!(request["delivery"], json!(["steer", "idle_start"]));
    assert!(request.get("conversation_key").is_some());
    assert_eq!(
        f.store.get_task(TASK).unwrap().unwrap().substrate_run_json,
        before,
        "building the request writes nothing to the run state"
    );
    assert_eq!(
        f.executor.inbox_runner_capabilities(),
        json!({"steer": false, "delivery_order": true})
    );
    let _ = (&f.scratch, &f.consumer);
}

#[tokio::test]
async fn inbox_worker_continuation_projects_cache_like_an_ordinary_send() {
    let mut broca = Broca::new([json!({
        "state":"active","run_id":"run-X","delivered":{"as":"step","ref":"run-X"}
    })]);
    Arc::get_mut(&mut broca).unwrap().cache_policy = true;
    let f = Fixture::new(broca).await;
    let mut run = f.run_state();
    let legacy = json!({"cache":{"role":"primary","ttl":"1h"},"keep_warm":"auto"});
    run.session_send_frame = Some(crate::llm_runner_consumer::SessionSendFrame::capture(
        &legacy,
    ));
    f.store
        .set_task_substrate_run_json(TASK, Some(&serde_json::to_string(&run).unwrap()), 3)
        .unwrap();
    let mut ordinary = legacy;
    ordinary["prompt"] = json!("continue the work");
    f.consumer
        .apply_session_send_capabilities(Path::new("/root"), SESSION, &mut ordinary, false)
        .await
        .unwrap();

    let id = f.post("background result");
    f.step(10).await;
    assert_eq!(f.item_state(&id), ItemState::Landed);
    let calls = f.broca.wire_calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, OP_SESSION_SEND);
    for field in ["cache", "keep_warm"] {
        assert!(
            ordinary.get(field).is_none(),
            "continuations inherit the session policy"
        );
        assert_eq!(calls[0].1.get(field), ordinary.get(field), "{field}");
    }
}

#[tokio::test]
async fn inbox_delivers_to_a_worker_on_the_uncapped_broca_route() {
    let f = Fixture::new(Broca::new([json!({
        "state":"active","run_id":"run-X","delivered":{"as":"step","ref":"run-X"}
    })]))
    .await;
    let selection = crate::routing_cooldown::declared_select_tests::selection(
        "broca-uncapped",
        prefrontal_core::module_name!(".sidekick"),
    )
    .await;
    let model = selection.selected.prompt_params;
    rusqlite::Connection::open(f.scratch.path().join("store.sqlite"))
        .unwrap()
        .execute(
            "UPDATE manager_task SET model_json=?1 WHERE background_task_id=?2",
            rusqlite::params![model.to_string(), TASK],
        )
        .unwrap();
    let task = f.store.get_task(TASK).unwrap().unwrap();
    f.store
        .set_task_session(TASK, SESSION, task.row_version, 2)
        .unwrap();
    let id = f.post("uncapped-worker-notice");
    f.step(10).await;
    assert_eq!(f.item_state(&id), ItemState::Landed);
    let calls = f.broca.wire_calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, OP_SESSION_SEND);
    assert_eq!(calls[0].1["delivery"], json!(["steer", "idle_start"]));
    assert!(
        calls[0].1.get("model").is_none(),
        "a joining steer inherits the model"
    );
}

fn queue_late_result(f: &Fixture) -> String {
    let mut run = f.run_state();
    run.active_run_id = None;
    run.observe_ended_run(
        &crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"run_id":"run-X","state":"completed"}),
        ),
        STOP,
    );
    f.store
        .set_task_substrate_run_json(TASK, Some(&serde_json::to_string(&run).unwrap()), STOP)
        .unwrap();
    queue_awaited_result(f)
}

fn queue_awaited_result(f: &Fixture) -> String {
    use prefrontal_core_store::inbox::{CoreNotice, CoreNoticeOutcome};

    let conn = rusqlite::Connection::open(f.scratch.path().join("store.sqlite")).unwrap();
    let scope: String = conn
        .query_row(
            "SELECT scope_ref FROM session_scope WHERE task_id=?1 AND kind='worker'",
            [TASK],
            |row| row.get(0),
        )
        .unwrap();
    let sync = serde_json::from_value(json!({"instance":"one","open":[]})).unwrap();
    f.store
        .sync_awaited_work("aft", &sync, STOP - 2)
        .unwrap()
        .unwrap();
    let open =
        serde_json::from_value(json!({"instance":"one","key":"research","label":"Research"}))
            .unwrap();
    f.store
        .open_awaited_work("aft", Some(&scope), &open, STOP - 1)
        .unwrap()
        .unwrap();
    let finish = serde_json::from_value(
        json!({"instance":"one","key":"research","outcome":"done","summary":"answer"}),
    )
    .unwrap();
    f.store
        .finish_awaited_work("aft", &finish, ANSWER)
        .unwrap()
        .unwrap();
    let pending = f
        .store
        .awaited_work_pending_admissions()
        .unwrap()
        .pop()
        .unwrap();
    let handed = f
        .store
        .hand_off_awaited_work_notice(&pending, Some(SESSION), ANSWER)
        .unwrap()
        .unwrap();
    let notice = CoreNotice {
        family: "awaited_work_result",
        idempotency_key: handed.idempotency_key(),
        text: handed.text.clone().unwrap(),
        read_more: String::new(),
        source: json!({"module":"aft","work_key":"research","progress_seq":null}),
        template: None,
        slots: Default::default(),
        replace_key: None,
        attention: Attention::Wake,
    };
    let Some(CoreNoticeOutcome::Inserted { item_id, .. }) = f
        .store
        .admit_awaited_work_notice(&pending, &handed, Some(SESSION), &notice, ANSWER)
        .unwrap()
    else {
        panic!("awaited-work result not queued");
    };
    item_id
}

#[tokio::test]
async fn inbox_awaited_work_idle_turn_uses_each_worker_placement() {
    for harness in [None, Some("opencode"), Some("claude-code"), Some("pi")] {
        let reply = if harness.is_none() {
            contract_reply("send.json", "steer joined the running turn")
        } else {
            contract_reply(
                "send-status.json",
                "delivered by starting a run on an idle session",
            )
        };
        let run = reply["run_id"].as_str().unwrap().to_owned();
        let f = Fixture::new_placed(Broca::new([reply]), harness).await;
        let item_id = queue_late_result(&f);
        assert_eq!(
            f.store.inbox_worker_placements().unwrap(),
            [f.executor.placement()]
        );
        f.step(ANSWER).await;
        assert_eq!(
            f.item_state(&item_id),
            ItemState::Landed,
            "{harness:?}: held={:?}, calls={:?}",
            f.store.inbox_worker_held(TASK).unwrap(),
            f.broca.wire_calls(),
        );
        f.step(ANSWER + 1).await;
        let sends = f.broca.wire_calls();
        assert_eq!(sends.len(), 1, "{harness:?}");
        assert!(
            sends[0].1.get("delivery").is_none(),
            "{harness:?}: {sends:?}"
        );
        assert!(sends[0].1["prompt"].as_str().unwrap().contains("answer"));
        assert_eq!(
            f.run_state().current_run_id(),
            Some(run.as_str()),
            "{harness:?}"
        );
        let attempt = f
            .store
            .inbox_get(&item_id)
            .unwrap()
            .unwrap()
            .attempt_id
            .unwrap();
        let attempt = f.store.inbox_attempt(&attempt).unwrap().unwrap();
        assert!(attempt.send_returned_at_ms.is_some(), "{harness:?}");
        if harness.is_none() {
            assert_eq!(attempt.runner_run_id.as_deref(), Some(run.as_str()));
        }
    }
}

#[tokio::test]
async fn inbox_unconfirmed_awaited_work_lands_on_status_without_a_live_scope() {
    use crate::inbox::broca::{FOLLOW_AFTER_SILENCE_MS, UNCONFIRMED_AFTER_SILENCE_MS};

    let f = Fixture::new(Broca::new([contract_reply(
        "send.json",
        "queued behind the running turn",
    )]))
    .await;
    let item_id = queue_late_result(&f);
    f.step(ANSWER).await;
    f.broca.replies.lock().unwrap().extend([
        Err(CallError::OutcomeUnknown("lost status reply".into())),
        Ok(contract_reply(
            "send.json",
            "retry after the carrying run ended",
        )),
    ]);
    let settled = ANSWER + UNCONFIRMED_AFTER_SILENCE_MS;
    f.step(settled).await;
    assert_eq!(f.item_state(&item_id), ItemState::Unconfirmed);
    let attempt_id = f
        .store
        .inbox_get(&item_id)
        .unwrap()
        .unwrap()
        .attempt_id
        .unwrap();
    let attempt = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
    assert!(attempt.send_returned_at_ms.is_some());

    let conn = rusqlite::Connection::open(f.scratch.path().join("store.sqlite")).unwrap();
    conn.execute(
        "UPDATE manager_task SET parent_session_id='parent' WHERE background_task_id=?1",
        [TASK],
    )
    .unwrap();
    assert!(f
        .store
        .record_task_pause(TASK, "parent", "hold", None, settled + 1)
        .unwrap());
    let mut state = f.run_state();
    state.scoped_sends = true;
    f.store
        .set_task_run_value(TASK, serde_json::to_value(state).unwrap(), settled + 1)
        .unwrap();
    conn.execute(
        "UPDATE session_scope SET removed_at=?2 WHERE task_id=?1",
        rusqlite::params![TASK, settled + 1],
    )
    .unwrap();

    let poll = settled + FOLLOW_AFTER_SILENCE_MS;
    assert_eq!(f.adapter.next_action_at(settled).unwrap(), Some(poll));
    f.step(poll).await;
    assert_eq!(f.item_state(&item_id), ItemState::Landed);
    assert_eq!(f.run_state().current_run_id(), Some("run-X"));
    assert_eq!(f.run_state().run_sends["run-7"].send_id, attempt.send_id);
    assert_eq!(
        f.broca.wire_calls()[2],
        (
            "session.send_status".into(),
            json!({"send_id":attempt.send_id})
        )
    );
    assert_eq!(f.broca.wire_calls().len(), 3);
}

#[tokio::test]
async fn broca_inbox_follow_uses_attempt_metadata_for_result_turns_and_ordinary_delivery() {
    use prefrontal_core_store::awaited_work::delivery::IDLE_RESULT_TURN_MODE;

    let f = Fixture::new(Broca::new([contract_reply(
        "send.json",
        "retry after the carrying run ended",
    )]))
    .await;
    let conn = rusqlite::Connection::open(f.scratch.path().join("store.sqlite")).unwrap();
    conn.execute(
        "UPDATE manager_task SET parent_session_id='parent' WHERE background_task_id=?1",
        [TASK],
    )
    .unwrap();
    assert!(f
        .store
        .record_task_pause(TASK, "parent", "hold", None, ANSWER)
        .unwrap());
    for (send, mode) in [("result", IDLE_RESULT_TURN_MODE), ("ordinary", "steer")] {
        conn.execute(
            "INSERT INTO inbox_attempt (attempt_id,send_id,target_kind,target_id,trigger,
                adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms,wire_request_json)
             VALUES (?1,?2,'worker',?3,'wake','broca',?4,1,?5,'sending',1,?6)",
            rusqlite::params![format!("inbox-{send}"), send, TASK, json!({"session":SESSION}).to_string(), mode, "x".repeat(96 * 1024)],
        ).unwrap();
        assert!(f.store.inbox_attempt_by_send_id(send).is_err());
    }
    // Pausing prevents ordinary delivery from following or replaying a send.
    for send in ["ordinary", "missing"] {
        let request = json!({"send_id":send});
        assert!(matches!(
            f.executor.inbox_follow(TASK, &request).await.unwrap(),
            LlmRunnerSendFollow::TimedOut
        ));
    }
    let request = json!({"send_id":"result"});
    let follow = f.executor.inbox_follow(TASK, &request).await.unwrap();
    assert!(matches!(
        follow,
        LlmRunnerSendFollow::Reply(LlmRunnerSendReply {
            delivered: Some(LlmRunnerDeliveredAs::Turn),
            ..
        })
    ));
    assert_eq!(
        f.store
            .inbox_send_metadata("result")
            .unwrap()
            .unwrap()
            .runner_run_id
            .as_deref(),
        Some("run-7")
    );
    assert_eq!(
        f.broca.wire_calls(),
        [("session.send_status".into(), request)]
    );
}

#[tokio::test]
async fn inbox_retracted_steer_is_resent_instead_of_dropped_at_the_unconfirmed_bound() {
    use crate::inbox::broca::{STEER_IDLE_START, UNCONFIRMED_AFTER_SILENCE_MS};
    use prefrontal_core_store::inbox::{REFUSAL_RETRY_MS, UNCONFIRMED_BOUND_MS};

    let f = Fixture::new(Broca::new([contract_reply(
        "send.json",
        "queued behind the running turn",
    )]))
    .await;
    let item_id = queue_awaited_result(&f);
    f.step(ANSWER).await;
    assert_eq!(f.item_state(&item_id), ItemState::InFlight);
    let attempt_id = f
        .store
        .inbox_get(&item_id)
        .unwrap()
        .unwrap()
        .attempt_id
        .unwrap();
    let attempt = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
    assert_eq!(attempt.delivery_mode, STEER_IDLE_START);
    f.broca.replies.lock().unwrap().extend([
        Err(CallError::OutcomeUnknown("lost status reply".into())),
        Ok(
            json!({"error":{"code":"internal","message":"status read failed",
            "detail":{"message_written":false}}}),
        ),
        Ok(json!({"error":{"code":"send_retracted","message":"submission 'sub-1' was retracted"}})),
        Ok(json!({"state":"active","run_id":"run-X","delivered":{"as":"step","ref":"run-X"}})),
    ]);

    let settled = ANSWER + UNCONFIRMED_AFTER_SILENCE_MS;
    f.step(settled).await;
    assert_eq!(f.item_state(&item_id), ItemState::Unconfirmed);
    let bound = settled + UNCONFIRMED_BOUND_MS;
    f.step(bound - 1).await;
    assert_eq!(f.item_state(&item_id), ItemState::Unconfirmed);
    assert_eq!(
        f.store.inbox_expired_worker_result_attempts(bound).unwrap(),
        [attempt_id]
    );

    f.step(bound).await;
    assert_eq!(f.item_state(&item_id), ItemState::Pending);
    let retry = bound + REFUSAL_RETRY_MS;
    f.step(retry - 1).await;
    assert_eq!(f.item_state(&item_id), ItemState::Pending);
    let pass = f.scheduler().run_pass(retry).unwrap();
    assert_eq!(pass.sent, 1, "{pass:?}");
    assert_eq!(f.adapter.tick(retry).await.unwrap().sent, 1);
    f.step(retry + 1).await;
    assert_eq!(f.item_state(&item_id), ItemState::Landed);

    let calls = f.broca.wire_calls();
    assert_eq!(calls.len(), 5);
    assert_eq!(calls[0].0, OP_SESSION_SEND);
    for call in &calls[1..4] {
        assert_eq!(
            call,
            &(
                "session.send_status".into(),
                json!({"send_id":attempt.send_id})
            )
        );
    }
    assert_eq!(calls[4].0, OP_SESSION_SEND);
    assert_ne!(calls[4].1["send_id"], calls[0].1["send_id"]);
    let conn = rusqlite::Connection::open(f.scratch.path().join("store.sqlite")).unwrap();
    let delivery: (Option<i64>, Option<i64>) = conn.query_row(
        "SELECT delivered_at_ms,result_dropped_at_ms FROM awaited_work WHERE work_key='research'",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).unwrap();
    assert_eq!(delivery, (Some(retry), None));
}

#[tokio::test]
async fn inbox_awaited_work_pending_allocation_requires_a_matching_delivery() {
    use crate::inbox::broca::FOLLOW_AFTER_SILENCE_MS;

    let f = Fixture::new(Broca::new([
        contract_reply(
            "send.json",
            "idle-session send is durable before host hand-over",
        ),
        contract_reply("send.json", "retry after the carrying run ended"),
        contract_reply(
            "send-status.json",
            "delivered by starting a run on an idle session",
        ),
    ]))
    .await;
    let item_id = queue_late_result(&f);
    f.step(ANSWER).await;
    let attempt_id = f
        .store
        .inbox_get(&item_id)
        .unwrap()
        .unwrap()
        .attempt_id
        .unwrap();
    let attempt = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
    assert_eq!(attempt.runner_run_id.as_deref(), Some("run-8"));
    assert!(attempt.send_returned_at_ms.is_some());
    assert_eq!(f.item_state(&item_id), ItemState::InFlight);
    assert_eq!(f.run_state().current_run_id(), Some("run-X"));

    // The restarted adapter must still follow the allocated run, not the worker's current run.
    let now = ANSWER + FOLLOW_AFTER_SILENCE_MS;
    let adapter = BrocaWorkerAdapter::new(f.store.clone(), f.executor.clone());
    adapter.recover(&crate::inbox::recovery::recover_on_boot(&f.store, now).unwrap());
    adapter.tick(now).await.unwrap();
    assert_eq!(f.item_state(&item_id), ItemState::InFlight);
    assert_eq!(
        f.store
            .inbox_attempt(&attempt_id)
            .unwrap()
            .unwrap()
            .runner_run_id
            .as_deref(),
        Some("run-8")
    );
    adapter.tick(now + FOLLOW_AFTER_SILENCE_MS).await.unwrap();
    assert_eq!(f.item_state(&item_id), ItemState::Landed);
    let calls = f.broca.wire_calls();
    assert_eq!(
        &calls[1..],
        [
            (
                "session.send_status".into(),
                json!({"send_id":attempt.send_id})
            ),
            (
                "session.send_status".into(),
                json!({"send_id":attempt.send_id})
            )
        ]
    );
}

#[tokio::test]
async fn inbox_awaited_work_pending_allocation_can_still_fail_handover() {
    let f = Fixture::new(Broca::new([
        contract_reply("send.json", "idle-session send is durable before host hand-over"),
        contract_reply("send.json", "own run ended before hand-over with durable proof the prompt was never handed to a host"),
    ]))
    .await;
    let item_id = queue_late_result(&f);
    f.step(ANSWER).await;
    assert_eq!(f.item_state(&item_id), ItemState::InFlight);
    f.step(ANSWER + crate::inbox::broca::FOLLOW_AFTER_SILENCE_MS)
        .await;
    assert_eq!(f.item_state(&item_id), ItemState::Pending);
    assert_eq!(f.broca.wire_calls()[1].0, "session.send_status");
}

#[tokio::test(start_paused = true)]
async fn vault_wait_worker_inbox_keeps_the_receipt_then_retries_on_backoff() {
    use crate::inbox::broca::FOLLOW_AFTER_SILENCE_MS;
    use crate::llm_runner_consumer::send_terminal_0853_tests::vault_wait_v1_tests as vault;
    use prefrontal_core_store::inbox::REFUSAL_RETRY_MS;

    let [pending, held] = vault::pending().map(|mut reply| {
        reply["send_awaits"]["since_ms"] = json!(ANSWER);
        reply["send_awaits"]["deadline_ms"] = json!(ANSWER + 300_000);
        reply
    });
    let [_, terminal] = vault::not_delivered();
    let f = Fixture::new(Broca::new([pending])).await;
    let item = queue_late_result(&f);
    f.step(ANSWER).await;
    assert_eq!(f.item_state(&item), ItemState::InFlight);
    // One inbox poll follows repeatedly for five seconds while the receipt is pending.
    f.broca
        .replies
        .lock()
        .unwrap()
        .extend((0..9).map(|_| Ok(held.clone())));
    f.step(ANSWER + FOLLOW_AFTER_SILENCE_MS).await;
    assert_eq!(f.item_state(&item), ItemState::InFlight);
    *f.broca.replies.lock().unwrap() = [
        Ok(terminal),
        Ok(json!({"state":"active","run_id":"run-X","delivered":{"as":"step","ref":"run-X"}})),
    ]
    .into();
    let refused = ANSWER + 300_000;
    f.step(refused).await;
    assert_eq!(f.item_state(&item), ItemState::Pending);
    let retry = refused + REFUSAL_RETRY_MS;
    f.step(retry - 1).await;
    assert_eq!(f.item_state(&item), ItemState::Pending);
    f.step(retry).await;
    assert_eq!(f.item_state(&item), ItemState::Landed);
    f.step(retry + REFUSAL_RETRY_MS).await;
    let calls = f.broca.wire_calls();
    let (fresh, status_reads) = calls[1..].split_last().unwrap();
    assert!(status_reads.len() >= 2);
    for (op, request) in status_reads {
        assert_eq!(op, "session.send_status");
        assert_eq!(request["send_id"], calls[0].1["send_id"]);
    }
    assert_eq!(fresh.0, OP_SESSION_SEND);
    assert_ne!(fresh.1["send_id"], calls[0].1["send_id"]);
    assert_eq!(fresh.1["prompt"], calls[0].1["prompt"]);
    assert_eq!(f.run_state().current_run_id(), Some("run-X"));
}

#[tokio::test]
async fn pending_inbox_receipt_clears_admission_wait_while_worker_moves() {
    for delivered in ["step", "turn"] {
        let f = Fixture::new(Broca::new([
            json!({"state":"pending","submission_id":"sub-inbox"}),
            json!({"state":"active","run_id":"run-X","delivered":{"as":delivered,"ref":"run-X"}}),
        ]))
        .await;
        let at = now_ms();
        let conn = rusqlite::Connection::open(f.scratch.path().join("store.sqlite")).unwrap();
        conn.execute_batch("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('stall-local','local','local');
            INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
            SELECT 'stall-owner','stall-owner','fixture','assistant',machine_id,'opencode','{\"server\":\"server\",\"session\":\"head\",\"version\":1}',0,'live',100,100
            FROM machine_binding WHERE binding_kind='local' LIMIT 1;").unwrap();
        conn.execute(
            "INSERT INTO work_owner(kind,id,agent_id,created_at) VALUES('task',?1,'stall-owner',1000)",
            [TASK],
        )
        .unwrap();
        let id = f.post("waiting-notice");
        f.step(10).await;
        let attempt_id = f.store.inbox_get(&id).unwrap().unwrap().attempt_id.unwrap();
        let attempt = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
        assert_eq!(attempt.delivery_mode, "steer_idle_start");
        assert_eq!(
            attempt.phase,
            prefrontal_core_store::inbox::AttemptPhase::Sending
        );
        f.store
            .record_owned_send_refusal(SESSION, &attempt.send_id, &json!({"code":"old-refusal"}))
            .unwrap();
        conn.execute(
            "UPDATE owned_execution_pending_send SET queued_at_ms=?1 WHERE send_id=?2",
            rusqlite::params![at - 10 * 60_000, attempt.send_id],
        )
        .unwrap();
        f.store
            .observe_owned_runner(SESSION, "run-X", "active", Some(at - 1_000), at - 1_000)
            .unwrap();
        f.store
            .observe_owned_runner(SESSION, "run-X", "completed", None, at)
            .unwrap();
        assert_eq!(
            f.store.owned_task_stall(TASK, at).unwrap().unwrap().reason,
            "queued_send_not_admitted"
        );

        f.adapter.tick(60_010).await.unwrap();

        assert_eq!(f.item_state(&id), ItemState::Landed);
        assert_eq!(
            f.store.inbox_attempt(&attempt_id).unwrap().unwrap().phase,
            prefrontal_core_store::inbox::AttemptPhase::Settled
        );
        for table in [
            "owned_execution_pending_send",
            "owned_execution_send_refusal",
        ] {
            let count: i64 = conn
                .query_row(
                    &format!("SELECT count(*) FROM {table} WHERE session_id=?1 AND send_id=?2"),
                    rusqlite::params![SESSION, attempt.send_id],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(count, 0, "{delivered} receipt left {table}");
        }
        assert!(f
            .store
            .owned_task_stall(TASK, at + 1_000)
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn pending_then_unknown_send_is_never_followed_or_rearmed_by_the_run_state() {
    let f = Fixture::new(Broca::new([
        json!({"state":"pending","submission_id":"sub-1"}),
        json!({"error":{"code":"unknown_send","message":"unrecorded send"}}),
        json!({"state":"pending","submission_id":"sub-2"}),
    ]))
    .await;
    let id = f.post("w");
    f.step(10).await;
    let first = f.store.inbox_get(&id).unwrap().unwrap().attempt_id.unwrap();
    let first = f.store.inbox_attempt(&first).unwrap().unwrap().send_id;
    assert_untouched_by(&f.run_state(), std::slice::from_ref(&first));
    // The worker's own queued-send follow-up finds nothing of the inbox's.
    f.executor.follow_queued_sends(SESSION).await.unwrap();
    assert_eq!(f.broca.wire_calls().len(), 1);
    f.adapter.tick(60_010).await.unwrap();
    assert_eq!(f.item_state(&id), ItemState::Pending);
    f.executor.follow_queued_sends(SESSION).await.unwrap();
    f.step(70_000).await;
    let second = f.store.inbox_get(&id).unwrap().unwrap().attempt_id.unwrap();
    let second = f.store.inbox_attempt(&second).unwrap().unwrap().send_id;
    assert_ne!(first, second);
    let calls = f.broca.wire_calls();
    let summary = calls
        .iter()
        .map(|(method, params)| (method.as_str(), params["send_id"].as_str().unwrap()))
        .collect::<Vec<_>>();
    assert_eq!(
        summary,
        [
            (OP_SESSION_SEND, first.as_str()),
            ("session.send_status", first.as_str()),
            (OP_SESSION_SEND, second.as_str()),
        ],
        "no re-arm, no transcript read, exactly one new send_id"
    );
    assert_eq!(calls[0].1["delivery"], calls[2].1["delivery"]);
    assert_untouched_by(&f.run_state(), &[first, second]);
}

#[tokio::test]
async fn a_run_admitted_through_idle_start_is_accounted_to_the_task() {
    let f = Fixture::new(Broca::new([json!({
        "state":"active","run_id":"run-R","delivered":{"as":"turn","ref":"run-R"}
    })]))
    .await;
    let id = f.post("w");
    f.step(10).await;
    assert_eq!(f.item_state(&id), ItemState::Landed);
    let attempt = f.store.inbox_get(&id).unwrap().unwrap().attempt_id.unwrap();
    let send_id = f.store.inbox_attempt(&attempt).unwrap().unwrap().send_id;
    let state = f.run_state();
    assert_eq!(state.latest_run_id.as_deref(), Some("run-R"));
    assert_eq!(
        state
            .send_for_run(f.scratch.path(), SESSION, "run-R")
            .map(|send| send.send_id.as_str()),
        Some(send_id.as_str()),
        "the inbox send is the new run's admitting send"
    );
    assert_untouched_by(&state, std::slice::from_ref(&send_id));
    let runtime = Arc::new(crate::manager_runtime::ManagerRuntime::new_for_tests(
        f.store.clone(),
        f.scratch.path().join("conn.json"),
        f.scratch.path().join("store.sqlite"),
        f.scratch.path().to_owned(),
    ));
    runtime
        .work
        .set_llm_runner_consumer_for_test(f.consumer.clone());
    let task = f.store.get_task(TASK).unwrap().unwrap();
    let (status, snapshot) = runtime
        .work
        .llm_runner_status_snapshot_for_task(runtime.work_context().ports, &task, SESSION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.run_id.as_deref(), Some("run-R"));
    assert_eq!(
        status,
        CanonicalStatus::Idle,
        "run-R's completion ends the task's turn"
    );
}

#[tokio::test]
async fn broca_immediate_turn_worker_inbox_lands_and_records_the_admitting_send() {
    use crate::inbox::broca::FOLLOW_AFTER_SILENCE_MS;
    use prefrontal_core_store::inbox::AttemptPhase;

    for sample in prefrontal_base::broca_immediate_turn_samples::samples() {
        let file = &sample.file;
        let body = sample.body();
        let direct = sample.method == OP_SESSION_SEND;
        let replies = if direct {
            vec![body]
        } else {
            vec![json!({"state":"pending", "submission_id":"wake"}), body]
        };
        let f = Fixture::new(Broca::new(replies)).await;
        let id = f.post("wake");
        f.step(10).await;
        if !direct {
            assert_eq!(f.item_state(&id), ItemState::InFlight, "{file}");
            f.step(10 + FOLLOW_AFTER_SILENCE_MS).await;
        }
        assert_eq!(f.item_state(&id), ItemState::Landed, "{file}");
        let attempt_id = f.store.inbox_get(&id).unwrap().unwrap().attempt_id.unwrap();
        let attempt = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
        assert_eq!(attempt.phase, AttemptPhase::Settled, "{file}");
        let state = f.run_state();
        assert_eq!(
            state.latest_run_id.as_deref(),
            Some(sample.run_id),
            "{file}"
        );
        assert_eq!(
            state
                .send_for_run(f.scratch.path(), SESSION, sample.run_id)
                .map(|send| send.send_id.as_str()),
            Some(attempt.send_id.as_str()),
            "{file}: the receipt must identify the new run's admitting send"
        );
        assert_untouched_by(&state, &[attempt.send_id]);
        let methods: Vec<_> = f
            .broca
            .wire_calls()
            .into_iter()
            .map(|(method, _)| method)
            .collect();
        let expected = if direct {
            vec![OP_SESSION_SEND]
        } else {
            vec![OP_SESSION_SEND, "session.send_status"]
        };
        assert_eq!(methods, expected, "{file}");
        println!("{file}: PASS (worker inbox landed and accounted the new run without resend)");
    }
}

/// A store failure on one queued send must not drop the sends behind it:
/// they are already `sending`, and nothing else would send them.
#[tokio::test]
async fn a_failed_outbox_send_keeps_the_sends_behind_it() {
    let landed = json!({
        "state":"active","run_id":"run-R","delivered":{"as":"turn","ref":"run-R"}
    });
    let f = Fixture::new(Broca::new([landed.clone(), landed])).await;
    let first = f.post("first");
    f.step(10).await;
    assert_eq!(f.item_state(&first), ItemState::Landed);
    let attempt_id = f
        .store
        .inbox_get(&first)
        .unwrap()
        .unwrap()
        .attempt_id
        .unwrap();
    let mut unreadable = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
    unreadable.attempt_id = "inbox-unreadable".into();
    InboxAdapter::send(f.adapter.as_ref(), &unreadable);
    let second = f.post("second");
    f.scheduler().run_pass(20).unwrap();
    // Reading this attempt fails, as a store read error would.
    rusqlite::Connection::open(f.scratch.path().join("store.sqlite"))
        .unwrap()
        .execute(
            "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,
                address_json,residence_epoch,delivery_mode,phase,created_at_ms)
             VALUES('inbox-unreadable','inbox-send_unreadable','worker',?1,'wake','broca','not json',1,
                'steer_idle_start','sending',20)",
            [TASK],
        )
        .unwrap();
    f.adapter.tick(20).await.unwrap();
    assert_eq!(f.item_state(&second), ItemState::Landed);
}

/// A send that keeps failing in core backs off per attempt, 30 s doubling
/// to 10 min, and is logged once per cause instead of on every pass.
#[tokio::test(start_paused = true)]
async fn a_failing_outbox_send_backs_off_and_logs_once_per_cause() {
    let landed = json!({
        "state":"active","run_id":"run-R","delivered":{"as":"turn","ref":"run-R"}
    });
    let f = Fixture::new(Broca::new([landed])).await;
    let first = f.post("first");
    f.step(10).await;
    let attempt_id = f
        .store
        .inbox_get(&first)
        .unwrap()
        .unwrap()
        .attempt_id
        .unwrap();
    let mut unreadable = f.store.inbox_attempt(&attempt_id).unwrap().unwrap();
    unreadable.attempt_id = "inbox-unreadable".into();
    InboxAdapter::send(f.adapter.as_ref(), &unreadable);
    let conn = rusqlite::Connection::open(f.scratch.path().join("store.sqlite")).unwrap();
    conn.execute(
        "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,
            address_json,residence_epoch,delivery_mode,phase,created_at_ms)
         VALUES('inbox-unreadable','inbox-send_unreadable','worker',?1,'wake','broca','not json',1,
            'steer_idle_start','sending',20)",
        [TASK],
    )
    .unwrap();
    let start = tokio::time::Instant::now();
    let clock = || 20 + start.elapsed().as_millis() as i64;
    f.adapter.tick(clock()).await.unwrap();
    assert_eq!(
        f.adapter.outbox_retry("inbox-unreadable"),
        Some((1, 30_020, 1))
    );
    assert_eq!(f.adapter.next_action_at(clock()).unwrap(), Some(30_020));
    tokio::time::advance(std::time::Duration::from_millis(29_999)).await;
    f.adapter.tick(clock()).await.unwrap();
    assert_eq!(
        f.adapter
            .outbox_retry("inbox-unreadable")
            .map(|retry| retry.0),
        Some(1),
        "no retry inside the backoff"
    );
    let mut expected_next = 30_020;
    for (failures, delay) in [
        (2, 60_000),
        (3, 120_000),
        (4, 240_000),
        (5, 480_000),
        (6, 600_000),
        (7, 600_000),
    ] {
        tokio::time::advance(std::time::Duration::from_millis(
            (expected_next - clock()) as u64,
        ))
        .await;
        f.adapter.tick(clock()).await.unwrap();
        expected_next += delay;
        assert_eq!(
            f.adapter.outbox_retry("inbox-unreadable"),
            Some((failures, expected_next, 1)),
            "an unchanged cause is not logged again"
        );
    }
    // A different failure is logged once more.
    conn.execute(
        "UPDATE inbox_attempt SET address_json='[' WHERE attempt_id='inbox-unreadable'",
        [],
    )
    .unwrap();
    tokio::time::advance(std::time::Duration::from_millis(
        (expected_next - clock()) as u64,
    ))
    .await;
    f.adapter.tick(clock()).await.unwrap();
    assert_eq!(
        f.adapter
            .outbox_retry("inbox-unreadable")
            .map(|retry| retry.2),
        Some(2)
    );
}

#[tokio::test]
async fn queued_inbox_failure_without_prewrite_proof_stays_unconfirmed_and_exposes_run_error() {
    use crate::broca_queued_refusal_samples::sample;
    let mut broca = Broca::new([
        sample("before.send.status.json"),
        sample("after.send.status.json"),
        sample("after.send.status.json"),
    ]);
    Arc::get_mut(&mut broca).unwrap().run_error_override = Some(json!({
        "class":"transient", "provider_code":"connection_lost", "message":"connection lost"
    }));
    let f = Fixture::new(broca).await;
    let id = f.post("queued-refusal");
    f.step(10).await;
    f.adapter.tick(60_010).await.unwrap();
    assert_eq!(f.item_state(&id), ItemState::Unconfirmed);
    assert_eq!(
        f.run_state().latest_run_id.as_deref(),
        sample("after.send.status.json")["run_id"].as_str(),
        "failed admission must still expose its run error"
    );
    let runtime = Arc::new(crate::manager_runtime::ManagerRuntime::new_for_tests(
        f.store.clone(),
        f.scratch.path().join("conn.json"),
        f.scratch.path().join("store.sqlite"),
        f.scratch.path().to_owned(),
    ));
    runtime
        .work
        .set_llm_runner_consumer_for_test(f.consumer.clone());
    let task = f.store.get_task(TASK).unwrap().unwrap();
    let (status, snapshot) = runtime
        .work
        .llm_runner_status_snapshot_for_task(runtime.work_context().ports, &task, SESSION)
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
        "connection_lost"
    );
    f.adapter.tick(120_010).await.unwrap();
    assert_eq!(f.item_state(&id), ItemState::Unconfirmed);
    let calls = f.broca.wire_calls();
    let send_id = calls[0].1["send_id"].as_str().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|(method, params)| (method.as_str(), params["send_id"].as_str().unwrap()))
            .collect::<Vec<_>>(),
        [
            (OP_SESSION_SEND, send_id),
            ("session.send_status", send_id),
            ("session.send_status", send_id),
        ],
        "unconfirmed delivery only retries the receipt read under the original send ID"
    );
}

#[tokio::test]
async fn inbox_worker_send_retries_proven_prewrite_refusal_after_backoff() {
    use crate::broca_queued_refusal_samples::sample;
    let refusal: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/broca-routing-unavailable-v1/routing_unavailable.unreachable.json"
    )).unwrap();

    for queued in [false, true] {
        let mut replies = if queued {
            vec![
                sample("before.send.status.json"),
                sample("after.send.status.json"),
            ]
        } else {
            vec![json!({"error":refusal})]
        };
        replies.push(
            json!({"state":"active", "run_id":"run-R", "delivered":{"as":"turn", "ref":"run-R"}}),
        );
        let f = Fixture::new(Broca::new(replies)).await;
        let id = f.post("routing-refusal");
        f.step(10).await;
        let refused_at = if queued {
            assert_eq!(f.item_state(&id), ItemState::InFlight);
            f.adapter.tick(60_010).await.unwrap();
            60_010
        } else {
            10
        };
        assert_eq!(f.item_state(&id), ItemState::Pending, "queued={queued}");
        assert_eq!(f.run_state().latest_run_id.as_deref(), Some("run-X"));
        let first = f.broca.wire_calls();
        f.step(refused_at + 4_999).await;
        assert_eq!(f.broca.wire_calls(), first);
        f.step(refused_at + 5_000).await;
        assert_eq!(f.item_state(&id), ItemState::Landed);
        let calls = f.broca.wire_calls();
        assert_eq!(calls.len(), first.len() + 1);
        assert_ne!(calls.last().unwrap().1["send_id"], first[0].1["send_id"]);
        if !queued {
            let first_id = first[0].1["send_id"].as_str().unwrap();
            let state = f.run_state();
            assert!(!state.inbox_queued_sends.contains_key(first_id));
            assert!(!state.inbox_queued_submissions.contains_key(first_id));
        }
    }
}

#[tokio::test]
async fn inbox_retracted_send_reply_allows_a_fresh_attempt() {
    use prefrontal_core_store::inbox::REFUSAL_RETRY_MS;

    let f = Fixture::new(Broca::new([
        json!({"error":{"code":"send_retracted","message":"submission 'sub-1' was retracted"}}),
        json!({"state":"active","run_id":"run-X","delivered":{"as":"step","ref":"run-X"}}),
    ]))
    .await;
    let id = f.post("retracted-send");
    f.step(10).await;
    assert_eq!(f.item_state(&id), ItemState::Pending);
    f.step(10 + REFUSAL_RETRY_MS).await;
    assert_eq!(f.item_state(&id), ItemState::Landed);
    let calls = f.broca.wire_calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].0, OP_SESSION_SEND);
    assert_ne!(calls[1].1["send_id"], calls[0].1["send_id"]);
    let first_id = calls[0].1["send_id"].as_str().unwrap();
    let state = f.run_state();
    assert!(!state.inbox_queued_sends.contains_key(first_id));
    assert!(!state.inbox_queued_submissions.contains_key(first_id));
}

#[tokio::test]
async fn inbox_worker_retries_queue_cleanup_after_a_failed_write() {
    let retracted = json!({"error":{"code":"send_retracted","message":"submission was retracted"}});
    let f = Fixture::new(Broca::new([retracted.clone(), retracted])).await;
    let conn = rusqlite::Connection::open(f.scratch.path().join("store.sqlite")).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER reject_queue_cleanup BEFORE UPDATE OF substrate_run_json ON manager_task
        WHEN EXISTS(SELECT 1 FROM json_each(OLD.substrate_run_json, '$.inbox_queued_sends'))
         AND NOT EXISTS(SELECT 1 FROM json_each(NEW.substrate_run_json, '$.inbox_queued_sends'))
        BEGIN SELECT RAISE(ABORT, 'queue cleanup unavailable'); END;",
    )
    .unwrap();
    let id = f.post("retracted-with-store-error");
    f.step(10).await;
    assert_ne!(
        f.item_state(&id),
        ItemState::Pending,
        "do not replace the attempt before cleanup commits"
    );
    let calls = f.broca.wire_calls();
    let first = calls[0].1["send_id"].as_str().unwrap();
    assert!(f.run_state().inbox_queued_sends.contains_key(first));

    conn.execute_batch("DROP TRIGGER reject_queue_cleanup")
        .unwrap();
    f.adapter.tick(60_010).await.unwrap();
    assert!(!f.run_state().inbox_queued_sends.contains_key(first));
    assert_eq!(f.item_state(&id), ItemState::Pending);
    assert_eq!(f.broca.wire_calls()[1].1["send_id"], first);
}

#[tokio::test]
async fn inbox_worker_rebuilds_an_idle_steer_refused_by_a_run_that_started() {
    let f = Fixture::new(Broca::new([
        json!({"error":{"code":"invalid_params","detail":{"field":"route_decision_id"},
            "message":"route_decision_id is fixed for the active run"}}),
        json!({"state":"active","run_id":"run-X","delivered":{"as":"step","ref":"run-X"}}),
    ]))
    .await;
    let mut idle = f.run_state();
    idle.active_run_id = None;
    f.store
        .set_task_run_value(TASK, serde_json::to_value(idle).unwrap(), now_ms())
        .unwrap();
    let task = f.store.get_task(TASK).unwrap().unwrap();
    assert!(matches!(
        f.store
            .set_live_task_model_and_routing(
                TASK,
                task.model_json.as_deref().unwrap(),
                r#"{"decisionID":"idle-decision"}"#,
                task.row_version,
                now_ms(),
            )
            .unwrap(),
        prefrontal_core::manager::store::TaskCasOutcome::Applied { .. }
    ));

    let id = f.post("racing-steer");
    f.scheduler().run_pass(10).unwrap();
    assert_eq!(f.item_state(&id), ItemState::InFlight);

    // A different send starts a run after the claim froze its idle request.
    let mut active = f.run_state();
    active.active_run_id = Some("run-X".into());
    f.store
        .set_task_run_value(TASK, serde_json::to_value(active).unwrap(), now_ms())
        .unwrap();
    f.adapter.tick(10).await.unwrap();
    assert_eq!(f.item_state(&id), ItemState::Pending);
    let first = f.broca.wire_calls();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].0, OP_SESSION_SEND);
    assert_eq!(first[0].1["route_decision_id"], "idle-decision");

    // Backoff allows a fresh claim while the worker is still running. No
    // send.status is needed for the request the runner did not write.
    f.step(5_009).await;
    assert_eq!(f.broca.wire_calls(), first);
    f.step(5_010).await;
    assert_eq!(f.item_state(&id), ItemState::Landed);
    let calls = f.broca.wire_calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].0, OP_SESSION_SEND);
    assert_ne!(calls[1].1["send_id"], first[0].1["send_id"]);
    assert!(calls[1].1.get("route_decision_id").is_none());
    assert!(calls[1].1.get("model").is_none());
}

#[tokio::test]
async fn a_steer_that_joined_the_current_run_changes_no_run_state() {
    let f = Fixture::new(Broca::new([json!({
        "state":"finished","run_id":"run-X","reason":"completed","delivered":{"as":"step","ref":"run-X"}
    })]))
    .await;
    let before = f.store.get_task(TASK).unwrap().unwrap().substrate_run_json;
    let id = f.post("w");
    f.step(10).await;
    assert_eq!(f.item_state(&id), ItemState::Landed);
    assert_eq!(
        f.store.get_task(TASK).unwrap().unwrap().substrate_run_json,
        before
    );
}

#[tokio::test]
async fn joined_inbox_steers_release_provisional_state_without_accumulating_requests() {
    for mason in [false, true] {
        for followed in [false, true] {
            for terminal in [false, true] {
                let reply = json!({
                    "state": if terminal { "finished" } else { "active" },
                    "run_id":"run-X", "reason":"completed", "delivered":{"as":"step","ref":"run-X"}
                });
                let replies = (0..3).flat_map(|_| {
                    if followed {
                        vec![
                            json!({"state":"pending","submission_id":"sub-inbox"}),
                            reply.clone(),
                        ]
                    } else {
                        vec![reply.clone()]
                    }
                });
                let mut broca = Broca::new(replies);
                Arc::get_mut(&mut broca).unwrap().structured_output = mason;
                let f = Fixture::new(broca).await;
                if mason {
                    let conn =
                        rusqlite::Connection::open(f.scratch.path().join("store.sqlite")).unwrap();
                    conn.execute("UPDATE manager_task SET agent='mason',time_created=1,started_at=1 WHERE background_task_id=?1", [TASK]).unwrap();
                    let mut state = f.run_state();
                    state.mason_submit_tool = Some(true);
                    state.mason_run_anchors.insert("run-X".into(), 1);
                    state.plan = Some(crate::fetch_plan::admission::PlanRecord {
                        identity: "loaded-plan".into(),
                        composition_digest: "loaded-composition".into(),
                        send_id: "initial-prompt".into(),
                        baseline: Some(json!({})),
                        granted_capabilities: Vec::new(),
                    });
                    f.store
                        .set_task_substrate_run_json(
                            TASK,
                            Some(&serde_json::to_string(&state).unwrap()),
                            now_ms(),
                        )
                        .unwrap();
                }
                let before = f.store.get_task(TASK).unwrap().unwrap().substrate_run_json;
                for index in 0..3 {
                    let id = f.post(&format!("w-{index}"));
                    let now = 10 + index * 70_000;
                    f.step(now).await;
                    if followed {
                        let state = f.run_state();
                        assert!(
                            state.send_requests.is_empty(),
                            "the inbox already owns pending request bytes"
                        );
                        assert_eq!(state.mason_send_anchors.len(), usize::from(mason));
                        f.adapter.tick(now + 60_000).await.unwrap();
                    }
                    assert_eq!(
                        f.item_state(&id),
                        ItemState::Landed,
                        "mason={mason}, followed={followed}, terminal={terminal}, index={index}"
                    );
                    assert_eq!(
                        f.store.get_task(TASK).unwrap().unwrap().substrate_run_json,
                        before,
                        "mason={mason}, followed={followed}, terminal={terminal}, index={index}"
                    );
                }
            }
        }
    }
}

/// A Mason that Broca refuses send after send must not collect one provisional
/// run window per refusal: a send proven unadmitted (a `not_delivered` reply, or
/// the missing-checkout error) releases its window, while the sends that started
/// runs keep theirs and anchor those runs. The repair pass then has nothing to
/// re-read for the refused attempts.
#[tokio::test]
async fn refused_inbox_sends_release_their_mason_windows_and_admitted_runs_keep_theirs() {
    let refused = || json!({"state":"not_delivered","reason":"session_not_found"});
    let missing_root = || json!({"error":{"code":"invalid_project_root","message":"project root does not exist: /gone"}});
    let mut broca = Broca::new([
        refused(),
        missing_root(),
        json!({"state":"active","run_id":"run-A","delivered":{"as":"turn","ref":"run-A"}}),
        missing_root(),
        refused(),
        json!({"state":"finished","run_id":"run-B","reason":"completed","delivered":{"as":"turn","ref":"run-B"}}),
    ]);
    Arc::get_mut(&mut broca).unwrap().structured_output = true;
    let f = Fixture::new(broca).await;
    let conn = rusqlite::Connection::open(f.scratch.path().join("store.sqlite")).unwrap();
    conn.execute("UPDATE manager_task SET agent='mason',time_created=1,started_at=1 WHERE background_task_id=?1", [TASK]).unwrap();
    let mut state = f.run_state();
    state.mason_submit_tool = Some(true);
    state.mason_run_anchors.insert("run-X".into(), 1);
    state.plan = Some(crate::fetch_plan::admission::PlanRecord {
        identity: "loaded-plan".into(),
        composition_digest: "loaded-composition".into(),
        send_id: "initial-prompt".into(),
        baseline: Some(json!({})),
        granted_capabilities: Vec::new(),
    });
    f.store
        .set_task_substrate_run_json(
            TASK,
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    let mut sent = Vec::new();
    for index in 0..6 {
        let id = f.post(&format!("w-{index}"));
        f.step(10 + index * 70_000).await;
        // A refused item goes back to pending and forgets its attempt; the
        // attempt still names the item as its member.
        let send_id: String = conn
            .query_row(
                "SELECT a.send_id FROM inbox_attempt a JOIN inbox_attempt_member m USING(attempt_id)
                 WHERE m.item_id=?1",
                [&id],
                |r| r.get(0),
            )
            .unwrap();
        sent.push((id, send_id));
    }
    let landed = |index: usize| {
        assert_eq!(
            f.item_state(&sent[index].0),
            ItemState::Landed,
            "send {index}"
        );
        sent[index].1.clone()
    };
    let (send_a, send_b) = (landed(2), landed(5));
    let state = f.run_state();
    assert_eq!(
        state.mason_send_anchors.keys().cloned().collect::<Vec<_>>(),
        {
            let mut kept = vec![send_a, send_b];
            kept.sort();
            kept
        },
        "only the sends that started runs keep a window"
    );
    for run in ["run-X", "run-A", "run-B"] {
        assert_eq!(
            state.mason_run_anchors.get(run),
            Some(&1),
            "{run} stays anchored"
        );
    }
    let repairable = f
        .store
        .inbox_worker_sent_attempts_since(TASK, 1)
        .unwrap()
        .into_iter()
        .map(|attempt| attempt.send_id)
        .collect::<Vec<_>>();
    assert_eq!(
        repairable,
        [sent[2].1.clone(), sent[5].1.clone()],
        "refused attempts are not re-read"
    );
    assert_eq!(f.broca.wire_calls().len(), 6, "no refused send is retried");
}

#[tokio::test(start_paused = true)]
async fn a_follow_up_with_no_answer_by_the_deadline_is_timed_out_not_unknown() {
    let broca = Arc::new(Broca {
        structured_output: false,
        cache_policy: false,
        replies: Mutex::default(),
        calls: Mutex::default(),
        status_hangs: true,
        run_error_override: None,
    });
    let consumer =
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(broca);
    let started = tokio::time::Instant::now();
    let follow = consumer
        .follow_send_receipt(Path::new("/root"), SESSION, None, &json!({"send_id":"s"}))
        .await
        .unwrap();
    assert_eq!(follow, LlmRunnerSendFollow::TimedOut);
    assert!(started.elapsed() >= Duration::from_secs(5));
}

#[tokio::test]
async fn a_follow_up_keeps_the_delivered_receipt_and_names_unknown_send() {
    let golden = include_str!("../../../../prefrontal-core-module/tests/fixtures/broca/send_reply.ordered_resend_step.json")
        .replace("@RUN_ID@", "run-X");
    let golden: Value = serde_json::from_str(&golden).unwrap();
    let broca = Broca::new([
        golden["result"].clone(),
        json!({"error":{"code":"unknown_send","message":"unrecorded send"}}),
    ]);
    let consumer =
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(broca);
    let request = json!({"send_id":"s"});
    let root = Path::new("/root");
    let follow = consumer
        .follow_send_receipt(root, SESSION, None, &request)
        .await
        .unwrap();
    let LlmRunnerSendFollow::Reply(reply) = follow else {
        panic!("expected a reply, got {follow:?}");
    };
    assert_eq!(reply.delivered, Some(LlmRunnerDeliveredAs::Step));
    assert_eq!(
        consumer
            .follow_send_receipt(root, SESSION, None, &request)
            .await
            .unwrap(),
        LlmRunnerSendFollow::UnknownSend
    );
}

mod catalog_withdrawn {
    //! One refusal that the inbox attempt and the worker's run both report,
    //! over the real consumer, store and run handler.

    use super::*;
    use crate::llm_runner_consumer::catalog_policy::{
        CatalogContinuationTexts, CatalogPolicy, CatalogTrust, CatalogTrustReader,
    };
    use crate::manager_runtime::tests::runtime;
    use crate::manager_runtime::ManagerRuntime;
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
    use crate::task_lifecycle::broca_provider_retry::broca_provider_retry;
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::RecordTaskInput;
    use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
    use prefrontal_core_store::inbox::InboxAttempt;
    use std::sync::atomic::{AtomicI64, Ordering};

    const RUN: &str = "run-31";

    struct Verified;

    impl CatalogTrustReader for Verified {
        fn read(
            &self,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CatalogTrust> + Send + '_>>
        {
            Box::pin(async { CatalogTrust::Verified { id: "new".into() } })
        }
    }

    struct Rig {
        rt: Arc<ManagerRuntime>,
        runner: Arc<ScriptedBroca>,
        /// What `session.send_status` answers.
        status: Arc<Mutex<Value>>,
        executor: Arc<LlmRunnerEffectExecutor>,
        adapter: Arc<BrocaWorkerAdapter>,
        policy: Arc<CatalogPolicy>,
        clock: Arc<AtomicI64>,
        item: String,
        /// A run that an earlier worker prompt started.
        earlier: Arc<Mutex<Option<String>>>,
    }

    fn wire_examples() -> Value {
        serde_json::from_str(include_str!(
            "../../../../prefrontal-runners/test-vectors/runner-catalog-withdrawn.json"
        ))
        .unwrap()
    }

    impl Rig {
        /// The worker's inbox started a turn that the runner still holds.
        async fn new() -> Self {
            let rt = runtime();
            let start = now_ms();
            let task = rt
                .store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: TASK.into(),
                        substrate: Some("broca".into()),
                        owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                        task_state: Some("running".into()),
                        status_snapshot: "running".into(),
                        model_json: Some(
                            json!({"providerID":"xai","modelID":"grok-test"}).to_string(),
                        ),
                        ..Default::default()
                    },
                    start,
                )
                .unwrap();
            rt.store
                .set_task_session(TASK, SESSION, task.row_version, start)
                .unwrap();
            rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                .unwrap()
                .execute(
                    "UPDATE session_scope SET kind='worker',harness='broca',bound_session=?2,removed_at=NULL WHERE task_id=?1",
                    rusqlite::params![TASK, SESSION],
                )
                .unwrap();
            let status = Arc::new(Mutex::new(Value::Null));
            let sends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let answers = status.clone();
            let earlier: Arc<Mutex<Option<String>>> = Arc::default();
            let before = earlier.clone();
            let runner = ScriptedBroca::new(Arc::new(move |_, request| {
                let mut status = answers.lock().unwrap().clone();
                let before = before.lock().unwrap().clone();
                if let (Some(run), "earlier") = (
                    &before,
                    request["params"]["send_id"].as_str().unwrap_or_default(),
                ) {
                    status = json!({"state":"finished","run_id":run,"reason":"error",
                        "delivered":{"as":"turn","ref":run}});
                }
                let first = request["method"] == OP_SESSION_SEND
                    && sends.fetch_add(1, Ordering::Relaxed) == 0;
                Box::pin(async move {
                    Ok(match request["method"].as_str().unwrap() {
                        OP_SESSION_SEND if first => {
                            json!({"state":"pending","submission_id":"sub-31","run_id":RUN})
                        }
                        OP_SESSION_SEND => {
                            json!({"state":"active","run_id":"run-32","delivered":{"as":"turn","ref":"run-32"}})
                        }
                        "session.send_status" => status,
                        OP_RUN_STATUS => {
                            let asked = request["params"]["run_id"].as_str().map(str::to_owned);
                            let stopped = usize::from(asked.is_some() && asked == before);
                            let mut run = wire_examples()["runs"][stopped]["status"].clone();
                            run["run_id"] = json!(asked.as_deref().unwrap_or(RUN));
                            run
                        }
                        "run.result" => wire_examples()["runs"][0]["result"].clone(),
                        OP_SESSION_READ => {
                            json!({"history_version":1,"incarnation":"catalog","messages":[],
                                "lineage_state":{"state":"error","last_run_id":RUN}})
                        }
                        method => panic!("unexpected call {method}: {request}"),
                    })
                })
            }));
            *runner.description.lock().unwrap() = json!({
                "majors":[{"version":"llm-runner/v1","ops":["session.send"]}],
                "capabilities":["delivery_order","send_status"]
            });
            let consumer = runner.consumer_with_store(rt.store.clone());
            consumer.role_description(consumer.connection_epoch()).await;
            rt.work.set_llm_runner_consumer_for_test(consumer.clone());
            let executor = Arc::new(LlmRunnerEffectExecutor::new(
                consumer,
                rt.store.clone(),
                rt.core_ctx.project_root.clone(),
                Default::default(),
            ));
            let clock = Arc::new(AtomicI64::new(start));
            let policy = Arc::new(CatalogPolicy::with_clock(
                Arc::new(Verified),
                CatalogContinuationTexts::standard(),
                {
                    let clock = clock.clone();
                    move || clock.load(Ordering::Relaxed)
                },
            ));
            rt.work.set_catalog_policy(policy.clone());
            let adapter = BrocaWorkerAdapter::new(rt.store.clone(), executor.clone());
            adapter.set_catalog_policy(policy.clone());
            let item = rt
                .store
                .inbox_insert(
                    &InboxContext::core("test", Attention::Wake),
                    &InboxTarget::Worker(TASK.into()),
                    &Notice::new("notice", Content::text("body"), Attention::Wake),
                    &[],
                    start,
                )
                .unwrap()
                .unwrap()
                .item_id
                .unwrap();
            let rig = Self {
                rt,
                runner,
                status,
                executor,
                adapter,
                policy,
                clock,
                item,
                earlier,
            };
            rig.pass(0).await;
            rig
        }

        async fn pass(&self, after: i64) {
            let now = self.clock.fetch_add(after, Ordering::Relaxed) + after;
            let adapter: Arc<dyn InboxAdapter> = self.adapter.clone();
            InboxScheduler::new(
                self.rt.store.clone(),
                self.adapter.observer(Arc::new(Running)),
                Arc::new(EmptyTemplateCatalog),
                Arc::new(AllReady),
            )
            .with_adapter(TargetKind::Worker, "broca", adapter)
            .with_head_catalog(Some(self.policy.clone()))
            .run_pass(now)
            .unwrap();
            self.adapter.tick(now).await.unwrap();
        }

        /// Only the store outlives the process.
        fn restart_adapter(&mut self) {
            self.adapter = BrocaWorkerAdapter::new(self.rt.store.clone(), self.executor.clone());
            self.adapter.set_catalog_policy(self.policy.clone());
            let report = crate::inbox::recovery::recover_on_boot(
                &self.rt.store,
                self.clock.load(Ordering::Relaxed),
            )
            .unwrap();
            self.adapter.recover(&report);
        }

        fn answer(&self, status: Value) {
            *self.status.lock().unwrap() = status;
        }

        fn attempt(&self) -> InboxAttempt {
            let send = &self.sends()[0]["send_id"];
            self.rt
                .store
                .inbox_attempt_by_send_id(send.as_str().unwrap())
                .unwrap()
                .unwrap()
        }

        /// The run's own report, as a status poll and a stream event see it.
        async fn run_ends(&self, start_event_seen: bool) -> bool {
            let mut state = parse_run_state(&self.task());
            state.active_run_id = Some(RUN.into());
            state.latest_run_id = Some(RUN.into());
            if start_event_seen {
                state.run_causes.insert(
                    RUN.into(),
                    crate::llm_runner_consumer::LlmRunnerRunCause::OtherSender {
                        send_id: self.attempt().send_id,
                    },
                );
            }
            self.rt
                .store
                .set_task_substrate_run_json(
                    TASK,
                    Some(&serde_json::to_string(&state).unwrap()),
                    now_ms(),
                )
                .unwrap();
            let mut snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(
                wire_examples()["runs"][0]["status"].clone(),
            );
            snapshot.run_id = Some(RUN.into());
            self.handle(&snapshot).await
        }

        /// A turn of an earlier prompt stops after one step.
        async fn run_stops(&self, run: &str) -> bool {
            let mut snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(
                wire_examples()["runs"][1]["status"].clone(),
            );
            snapshot.run_id = Some(run.into());
            self.handle(&snapshot).await
        }

        async fn handle(
            &self,
            snapshot: &crate::llm_runner_consumer::LlmRunnerStatusSnapshot,
        ) -> bool {
            self.rt
                .work
                .handle_broca_terminal_status(
                    self.rt.work_context().ports,
                    &self.task(),
                    SESSION,
                    BROCA_SUBSTRATE_OWNER,
                    snapshot,
                    now_ms(),
                )
                .await
        }

        fn task(&self) -> prefrontal_core::manager::task_record::ManagerTaskRecord {
            self.rt.store.get_task(TASK).unwrap().unwrap()
        }

        fn sends(&self) -> Vec<Value> {
            let calls = self.runner.calls.lock().unwrap();
            calls
                .iter()
                .filter(|(_, _, call)| call["method"] == OP_SESSION_SEND)
                .map(|(_, _, call)| call["params"].clone())
                .collect()
        }

        fn item_state(&self) -> ItemState {
            self.rt.store.inbox_get(&self.item).unwrap().unwrap().state
        }
    }

    #[tokio::test]
    async fn a_refused_inbox_turn_is_sent_once_whichever_report_arrives_first() {
        for run_first in [true, false] {
            for start_event_seen in [false, true] {
                let mut rig = Rig::new().await;
                assert_eq!(rig.item_state(), ItemState::InFlight);
                rig.answer(wire_examples()["runs"][0]["send_status"].clone());
                if run_first {
                    assert!(rig.run_ends(start_event_seen).await);
                    assert_eq!(
                        rig.item_state(),
                        ItemState::InFlight,
                        "the inbox settles it"
                    );
                    rig.restart_adapter();
                    rig.pass(60_000).await;
                } else {
                    rig.pass(60_000).await;
                    rig.restart_adapter();
                    assert!(rig.run_ends(start_event_seen).await);
                }
                // A later poll reports the same ended run again.
                assert!(rig.run_ends(start_event_seen).await);
                let task = rig.task();
                assert_eq!(task.task_state.as_deref(), Some("running"));
                assert_eq!(broca_provider_retry(&task).attempts, 0);
                assert_eq!(rig.item_state(), ItemState::Pending);
                assert_eq!(rig.sends().len(), 1);
                assert!(
                    rig.rt
                        .work
                        .worker_runner_wait(rig.rt.work_context().ports, &task, SESSION, now_ms())
                        .await,
                    "held input is not a stalled worker"
                );

                rig.pass(30_000).await;
                rig.pass(1).await;
                rig.pass(1).await;
                let sends = rig.sends();
                assert_eq!(sends.len(), 2);
                assert_ne!(sends[0]["send_id"], sends[1]["send_id"]);
                assert_eq!(rig.item_state(), ItemState::Landed);
            }
        }
    }

    #[tokio::test]
    async fn the_run_handler_acts_only_on_the_receipt_of_its_own_turn() {
        // Not readable yet: nobody acts.
        let rig = Rig::new().await;
        rig.answer(json!({"state":"pending","submission_id":"sub-31"}));
        assert!(rig.run_ends(true).await);
        assert_eq!(rig.task().task_state.as_deref(), Some("running"));
        assert_eq!(broca_provider_retry(&rig.task()).attempts, 0);

        // The message started this turn, so the run's own continuation has it.
        rig.answer(
            json!({"state":"finished","run_id":RUN,"reason":"error","submission_id":"sub-31",
            "delivered":{"as":"turn","ref":RUN}}),
        );
        assert!(rig.run_ends(true).await);
        let delivered = rig.task();
        assert_eq!(delivered.task_state.as_deref(), Some("running"));
        assert_eq!(broca_provider_retry(&delivered).attempts, 0);
        assert!(
            crate::llm_runner_consumer::worker_catalog::turn_blocks(&delivered),
            "the stopped turn is held: {delivered:?}"
        );
        assert_eq!(rig.sends().len(), 1);

        // The runner lost the receipt. Sending anything could repeat the work.
        let rig = Rig::new().await;
        rig.answer(json!({"state":"unknown"}));
        assert!(rig.run_ends(true).await);
        let task = rig.task();
        assert_eq!(task.task_state.as_deref(), Some("error"));
        assert_eq!(task.terminal_reason.as_deref(), Some("session_error"));
        let detail = task.last_error.unwrap();
        assert!(detail.contains("catalog_withdrawn"), "{detail}");
        assert!(!detail.contains("not recorded"), "{detail}");
        assert_eq!(rig.sends().len(), 1);
    }

    /// A worker prompt's turn stopped, and the inbox message queued behind it was refused.
    /// The refused run is the newest one core knows, whichever of the two it reads first.
    #[tokio::test]
    async fn a_stopped_turn_continues_before_the_refused_inbox_message() {
        const STOPPED: &str = "run-30";
        for stop_seen_first in [true, false] {
            let mut rig = Rig::new().await;
            let request: Value = rig.sends()[0].clone();
            let mut state = parse_run_state(&rig.task());
            state.run_sends.insert(
                STOPPED.into(),
                crate::llm_runner_consumer::RecordedSend {
                    send_id: "earlier".into(),
                    request: request.into(),
                    project_root: None,
                    scope: None,
                },
            );
            state.control_started_runs.push(STOPPED.into());
            state.latest_run_id = Some(STOPPED.into());
            rig.rt
                .store
                .set_task_substrate_run_json(
                    TASK,
                    Some(&serde_json::to_string(&state).unwrap()),
                    now_ms(),
                )
                .unwrap();
            rig.earlier.lock().unwrap().replace(STOPPED.into());
            rig.answer(wire_examples()["runs"][0]["send_status"].clone());
            if stop_seen_first {
                assert!(rig.run_stops(STOPPED).await);
                assert!(rig.run_ends(true).await);
            } else {
                assert!(rig.run_ends(true).await);
                assert_eq!(
                    parse_run_state(&rig.task()).latest_run_id.as_deref(),
                    Some(STOPPED),
                    "the turn before the refused run is read next"
                );
                assert!(rig.run_stops(STOPPED).await);
            }
            rig.pass(60_000).await;
            assert_eq!(rig.item_state(), ItemState::Pending);
            rig.pass(30_000).await;
            rig.restart_adapter();
            rig.pass(1).await;
            assert_eq!(rig.sends().len(), 1, "the released message waits its turn");

            for _ in 0..2 {
                rig.rt
                    .work
                    .drive_worker_catalog(rig.rt.work_context().ports)
                    .await;
            }
            assert_eq!(rig.sends().len(), 2);
            let continuation = rig.sends()[1]["prompt"].to_string();
            assert!(continuation.contains("model list was withdrawn while you worked"));
            assert!(!continuation.contains("body"), "{continuation}");
            for _ in 0..3 {
                rig.pass(1).await;
            }
            assert_eq!(rig.sends().len(), 3);
            assert_eq!(rig.item_state(), ItemState::Landed);
        }
    }
}
