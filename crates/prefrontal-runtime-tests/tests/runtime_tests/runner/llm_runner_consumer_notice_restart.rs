use crate::llm_runner_consumer::{
    now_ms, parse_run_state, prepare_steer_next_turn_request, prepare_task_worker_send,
    prepare_task_worker_send_or_replay, LlmRunnerConsumer, LlmRunnerEffectExecutor,
    LlmRunnerRunState, RawCallTransport, RecordedSend, SendDelivery, SessionSendFrame,
    OP_RUN_STATUS, OP_SESSION_READ, OP_SESSION_SEND, SESSION_SEND_FRAME_KEY,
};
use crate::runtime_tests::runner::llm_runner_consumer::{
    consumer_with_raw_call_transport, BROCA_ROLE_DESCRIBE_0_3_214,
};
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

const SESSION: &str = "ses_restart_notice";
const TASK: &str = "bg_restart_notice";

struct RestartingBroca {
    store: Arc<AlfonsoCoreStore>,
    sends: Mutex<Vec<Value>>,
    admitted_tools: Mutex<Vec<Vec<Value>>>,
    /// Adds Broca's `delivery_order` group, so sends carry ordered delivery lists.
    delivery_order: AtomicBool,
    /// `run.status` reply for the session (no run id).
    session_status: Mutex<Value>,
    /// `run.status` reply for one run; `None` answers as a reloading module.
    run_status: Mutex<Option<Value>>,
}

impl RawCallTransport for RestartingBroca {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let call: Value = serde_json::from_slice(&body).unwrap();
            let result = match call["method"].as_str().unwrap() {
                "role.describe" => {
                    let mut description: Value =
                        serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214).unwrap();
                    if self.delivery_order.load(Ordering::SeqCst) {
                        description["capabilities"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("delivery_order"));
                    }
                    description
                }
                OP_RUN_STATUS if call["params"].get("run_id").is_some() => {
                    match self.run_status.lock().unwrap().clone() {
                        Some(status) => status,
                        None => {
                            return Err(CallError::Module(
                                serde_json::from_value(json!({
                                    "code":"module_reloading", "message":"Broca is reloading"
                                }))
                                .unwrap(),
                            ))
                        }
                    }
                }
                OP_RUN_STATUS => self.session_status.lock().unwrap().clone(),
                OP_SESSION_READ => json!({"messages":[], "lineage_state":{"state":"idle"}}),
                OP_SESSION_SEND => {
                    self.sends.lock().unwrap().push(call["params"].clone());
                    if self.session_status.lock().unwrap()["state"] == "idle" {
                        // Model Broca's run-start rule: only this send's contract can
                        // add the reserved submission tool; no previous run is consulted.
                        let contract = &call["params"]["structured_output"];
                        let tools = if contract["mode"] == "submit_tool" {
                            vec![json!({"name":"submit_result", "parameters":contract["schema"]})]
                        } else {
                            Vec::new()
                        };
                        self.admitted_tools.lock().unwrap().push(tools);
                    }
                    json!({"state":"active","run_id":"existing-worker-run"})
                }
                method => panic!("unexpected Broca call {method}"),
            };
            Ok(serde_json::to_vec(&json!({"result": result})).unwrap())
        })
    }
}

fn fixture() -> (
    Arc<crate::manager_runtime::ManagerRuntime>,
    Arc<RestartingBroca>,
    Arc<LlmRunnerConsumer>,
) {
    let scratch = prefrontal_test_support::ScratchDir::new("sidekick-notice-restart");
    let directory = scratch.path().to_path_buf();
    let descriptor = prefrontal_core_store::dev_descriptor(
        "sidekick-notice-restart",
        directory.join("store.db").to_string_lossy(),
    );
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&descriptor)
            .unwrap()
            .with_test_scratch(scratch),
    );
    let model = json!({"providerID":"openai","modelID":"gpt-5","variant":"high"});
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: TASK.into(),
                parent_session_id: Some("ses_head".into()),
                parent_directory: Some(directory.to_string_lossy().into_owned()),
                agent: Some("mason".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                substrate: Some("broca".into()),
                owner_provider_id: Some(
                    prefrontal_core::manager::substrate::BROCA_SUBSTRATE_OWNER.into(),
                ),
                model_json: Some(model.to_string()),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    let state = LlmRunnerRunState {
        active_run_id: Some("existing-worker-run".into()),
        latest_run_id: Some("existing-worker-run".into()),
        session_send_frame: Some(SessionSendFrame::capture(&json!({
            "model":model,"work_class":"mason","stop_when":[{"type":"loop_finished"}]
        }))),
        plan: Some(crate::fetch_plan::admission::PlanRecord {
            identity: "loaded-plan".into(),
            composition_digest: "composition".into(),
            send_id: "initial-send".into(),
            baseline: Some(json!({})),
            granted_capabilities: vec![],
        }),
        ..Default::default()
    };
    store
        .set_task_substrate_run_json(
            TASK,
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    let task = store.get_task(TASK).unwrap().unwrap();
    store
        .set_task_session(TASK, SESSION, task.row_version, now_ms())
        .unwrap();
    let runtime = Arc::new(crate::manager_runtime::ManagerRuntime::new_for_tests(
        store.clone(),
        directory.join("conn.json"),
        directory.join("store.db"),
        directory,
    ));
    let wire = Arc::new(RestartingBroca {
        store,
        sends: Mutex::new(Vec::new()),
        admitted_tools: Mutex::new(Vec::new()),
        delivery_order: AtomicBool::new(false),
        session_status: Mutex::new(json!({"state":"active","run_id":"existing-worker-run"})),
        run_status: Mutex::new(Some(
            json!({"state":"active","run_id":"existing-worker-run"}),
        )),
    });
    let consumer = Arc::new(
        consumer_with_raw_call_transport(wire.clone()).with_worker_store(wire.store.clone()),
    );
    runtime
        .work
        .set_llm_runner_consumer_for_test(consumer.clone());
    (runtime, wire, consumer)
}

/// Broca's `run.status` replies while it restarts: the session reads idle, but the worker's
/// run is only paused until Broca resumes it.
fn restart_window(wire: &RestartingBroca) {
    *wire.session_status.lock().unwrap() = json!({"state":"idle"});
    *wire.run_status.lock().unwrap() = Some(json!({
        "state":"paused", "run_id":"existing-worker-run", "reason":"restart", "pause_reason":"restart"
    }));
}

/// The final result contract section of a served mason prompt: the part that says how a
/// worker delivers.
fn final_result_contract(material: &Value) -> &str {
    let served = material["bytes_utf8"].as_str().expect("served material");
    let start = served
        .find("## Final result contract")
        .unwrap_or_else(|| panic!("no contract section: {served}"));
    &served[start..]
}

/// The mason prompt core serves for `session`. It must be fetched after the revival's
/// send, because that is when the mesh asks for it in a real launch.
fn fetch_mason_material(
    runtime: &Arc<crate::manager_runtime::ManagerRuntime>,
    wire: &Arc<RestartingBroca>,
    session: &str,
) -> Value {
    use crate::persona::wire::{AuthenticatedActor, OP_MATERIAL};
    let payload = json!({
        "context_version": "persona-context/v2",
        "kind": "role",
        "target": { "kind": "role", "role": "mason" },
        // The mason inventory context: the smallest context a mason render accepts. The
        // environment is the live one a fetch carries; core serves the fields it fills.
        "context": {
            "agent": {"name": null, "agent_id": null, "project": null, "workspace": null, "role": "mason"},
            "model": {"provider": "openai", "id": "gpt-5.6-sol", "family": "gpt-5", "variant": "default"},
            "harness": {"id": "broca", "capabilities": {"steer_native": false, "enqueue_native": false}},
            "tools": {"ask": true, "knowhow": true, "sidekick": true},
            "mcp": {},
            "demand": {"iq": 0, "eq": 0},
            "config": {"tools": {"mode": "work"}, "board": {"enabled": false}, "athena": {"enabled": false},
                "status_line": {"gh": true},
                "substrates": {"default": "opencode", "workloads": {}}},
            "env": {"os": "darwin", "timezone": "Europe/Lisbon", "locale": "en-US"},
        },
        "correlation": { "session_id": session, "turn_id": "turn_1" },
    });
    let reply = crate::persona::ops::dispatch(
        OP_MATERIAL,
        payload,
        Some(AuthenticatedActor {
            session_id: session.into(),
            person: false,
        }),
        runtime.store.as_ref(),
    );
    assert!(
        reply.get("error").is_none(),
        "the mason render failed: {reply}"
    );
    assert_eq!(
        wire.sends.lock().unwrap().len(),
        1,
        "the fetch describes the send Broca just took"
    );
    reply
}

fn contract_fixture(
    submit_tool: bool,
) -> (
    Arc<crate::manager_runtime::ManagerRuntime>,
    Arc<RestartingBroca>,
) {
    let (runtime, wire, _) = fixture();
    let task = runtime.store.get_task(TASK).unwrap().unwrap();
    let mut state = parse_run_state(&task);
    state.mason_submit_tool = Some(submit_tool);
    runtime
        .store
        .set_task_substrate_run_json(
            TASK,
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    wire.delivery_order.store(true, Ordering::SeqCst);
    restart_window(&wire);
    (runtime, wire)
}

async fn send_answer_or_owner_prompt(
    runtime: &Arc<crate::manager_runtime::ManagerRuntime>,
    kind: &str,
) {
    match kind {
        "ask-answer" => {
            runtime
                .store
                .register_inbox_test_worker_scope(
                    TASK,
                    "42424242424242424242424242424242",
                    "broca",
                    1,
                )
                .unwrap();
            runtime.observe_inbox_activity_for_tests(SESSION, false);
            use prefrontal_core::ask::store::AskStore;
            use prefrontal_core::ask::types::{AskRecipientKind, RecordAskInput};
            AskStore::record(
                runtime.store.as_ref(),
                &RecordAskInput {
                    request_id: Some("ask_contract".into()),
                    recipient_kind: AskRecipientKind::ParentSession,
                    asker_session_id: SESSION.into(),
                    task_id: Some(TASK.into()),
                    parent_session_id: Some("ses_head".into()),
                    owner_instance_id: None,
                    question: "Proceed?".into(),
                    context: None,
                    why_it_matters: None,
                    reversibility: None,
                    scope: None,
                    material_damage: None,
                    refs: None,
                    default_decision: None,
                    silence_policy: None,
                    options: None,
                    answer_kind: None,
                    urgency: None,
                    blocking: Some(true),
                    asked_at: Some(now_ms()),
                },
            )
            .unwrap();
            AskStore::persist_answer(runtime.store.as_ref(), "ask_contract", "yes", now_ms())
                .unwrap();
            runtime
                .work
                .deliver_answered_llm_runner_parent_asks(&runtime.work_context(), now_ms())
                .await;
            let answer = runtime
                .store
                .inbox_core_item_by_source("parent_answer_to_worker", "key", "ask_contract")
                .unwrap()
                .expect("the answer must be in the worker inbox before scheduling");
            assert_eq!(
                answer.state,
                cortexkit_role_agent_inbox::read::ItemState::Pending
            );
            runtime.recover_inbox_on_boot();
            let rows = runtime.run_inbox_scheduler_pass().await;
            let after = runtime.store.inbox_get(&answer.item_id).unwrap().unwrap();
            assert!(
                after.attempt_id.is_some(),
                "inbox pass rows={rows}, capabilities={}, state={:?}, reason={:?}, source={}",
                runtime.inbox.inbox_worker_capabilities_for_tests(),
                after.state,
                after.retired_reason,
                after.source
            );
        }
        "owner-prompt" => {
            let reply = runtime.dispatch("manager.prompt", json!({
                "backgroundTaskId": TASK, "prompt": "continue the work", "idempotencyKey": "owner-contract"
            })).await.unwrap();
            assert!(reply.get("error").is_none(), "{reply}");
        }
        other => panic!("unknown send kind {other}"),
    }
}

fn assert_submit_contract(wire: &RestartingBroca) {
    let sends = wire.sends.lock().unwrap();
    assert_eq!(sends.len(), 1, "{sends:?}");
    assert_eq!(sends[0]["delivery"], json!(["steer", "idle_start"]));
    assert_eq!(
        sends[0]["structured_output"],
        crate::finalization_contract::MASON_RESULT_CONTRACT.send_member()
    );
}

#[tokio::test(start_paused = true)]
async fn mason_idle_ask_answer_carries_submit_contract() {
    let (runtime, wire) = contract_fixture(true);
    send_answer_or_owner_prompt(&runtime, "ask-answer").await;
    assert_submit_contract(&wire);
}

#[tokio::test(start_paused = true)]
async fn mason_idle_owner_prompt_carries_submit_contract() {
    let (runtime, wire) = contract_fixture(true);
    send_answer_or_owner_prompt(&runtime, "owner-prompt").await;
    assert_submit_contract(&wire);
}

#[tokio::test(start_paused = true)]
async fn mason_legacy_answer_and_owner_sends_are_byte_identical() {
    for kind in ["ask-answer", "owner-prompt"] {
        let (runtime, wire) = contract_fixture(false);
        send_answer_or_owner_prompt(&runtime, kind).await;
        let (submit_runtime, submit_wire) = contract_fixture(true);
        send_answer_or_owner_prompt(&submit_runtime, kind).await;
        let legacy = wire.sends.lock().unwrap();
        let mut submit = submit_wire.sends.lock().unwrap().clone();
        assert_eq!(legacy.len(), 1, "{kind}: {legacy:?}");
        assert_eq!(submit.len(), 1, "{kind}: {submit:?}");
        assert!(legacy[0].get("structured_output").is_none());
        submit[0]
            .as_object_mut()
            .unwrap()
            .remove("structured_output");
        if kind == "ask-answer" {
            // Independent inbox stores mint independent wire identities. The
            // contract toggle must change no admission bytes besides its schema.
            assert!(legacy[0]["send_id"]
                .as_str()
                .unwrap()
                .starts_with("inbox-send_"));
            assert!(submit[0]["send_id"]
                .as_str()
                .unwrap()
                .starts_with("inbox-send_"));
            submit[0]["send_id"] = legacy[0]["send_id"].clone();
        }
        assert_eq!(
            serde_json::to_vec(&*legacy).unwrap(),
            serde_json::to_vec(&submit).unwrap(),
            "{kind}"
        );
    }
}

/// The census behind the one helper: a nudge core sends a mason starts a run of its own, so
/// it must carry the launch's `submit_tool` contract. Every other send kind core builds for
/// a worker (owner prompts, answers, inbox deliveries, re-probes) goes through the same
/// `apply_mason_contract_for_task`; the contract nudge is the one this fixture can drive to
/// the wire, so it stands for them here.
#[tokio::test(start_paused = true)]
async fn contract_nudge_carries_the_launch_contract_on_the_wire() {
    let (runtime, wire) = contract_fixture(true);
    let task = runtime.store.get_task(TASK).unwrap().unwrap();
    // The row a revival leaves: the launch's negotiated flag, no run its own send started
    // (this fixture records none), and the revival's owner prompt as the newest send.
    // A row written before core kept sends reads the same way, flag and record or not.
    let mut row = task.clone();
    let mut revived = parse_run_state(&row);
    revived.last_send = Some(crate::llm_runner_consumer::RecordedSend {
        send_id: "work-prompt-revived".into(),
        request: json!({
            "prompt": "one more thing",
            "structured_output": crate::finalization_contract::MASON_RESULT_CONTRACT.send_member(),
        })
        .into(),
        project_root: None,
        scope: None,
    });
    revived.mason_submit_tool = None;
    revived.queued_send_ids = vec!["mason-report-fallback".into()];
    row.substrate_run_json = Some(serde_json::to_string(&revived).unwrap());
    let text = crate::finalization_contract::mason_nudge_text_for_task(
        &row,
        &crate::finalization_contract::MasonContractFailure::MissingContract { refusal: None },
        None,
        None,
    );
    assert!(
        text.contains("Call submit_result with your final declaration"),
        "the nudge asks for the tool: {text}"
    );
    let mut payload = nudge_payload_without_contract(&row, &text);
    assert!(
        payload.get(crate::structured_output::SEND_FIELD).is_none(),
        "the builder under test is the only step that adds the contract: {payload}"
    );
    crate::llm_runner_consumer::apply_mason_contract_for_task(&row, &mut payload);
    let mut request = prepare_task_worker_send(
        &row,
        SESSION,
        "contract-nudge-census",
        payload,
        SendDelivery::Queue,
        &mut parse_run_state(&row),
    )
    .unwrap();
    request["delivery"] = json!(["idle_start"]);
    let consumer =
        consumer_with_raw_call_transport(wire.clone()).with_worker_store(runtime.store.clone());
    consumer
        .send_recorded(
            Path::new(task.parent_directory.as_deref().unwrap()),
            SESSION,
            &RecordedSend {
                send_id: "contract-nudge-census".into(),
                request: request.into(),
                project_root: None,
                scope: None,
            },
        )
        .await
        .unwrap();
    // The nudge must carry the launch's member itself. A current member put on by the
    // transport's repair would also reach the wire, so the member is compared after it.
    let sends = wire.sends.lock().unwrap();
    assert_eq!(
        sends[0][crate::structured_output::SEND_FIELD],
        crate::finalization_contract::MASON_RESULT_CONTRACT.send_member(),
        "the nudge's send must ask Broca for the tool it asks the worker to call: {sends:?}"
    );
    assert_eq!(
        wire.admitted_tools.lock().unwrap()[0][0]["name"],
        "submit_result",
        "and Broca's run must then get it"
    );
}

/// A nudge-shaped payload with no contract on it, the state `worker_nudge_payload` is in
/// before its last step. It differs from the real builder in ways the caller above does not
/// test: the text is not wrapped in a system reminder and the task's model is not applied.
/// The builder does run in the crate, its tests in `worker_liveness` cover the rest.
fn nudge_payload_without_contract(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    text: &str,
) -> Value {
    let mut payload = json!({
        "target_session_id": SESSION,
        "no_reply": false,
        "transport": "in_process",
        "parts": [{ "type": "text", "text": text }],
    });
    crate::worker_prompt::apply_task(&mut payload, task).unwrap();
    payload
}

#[tokio::test(start_paused = true)]
async fn mason_each_idle_send_kind_offers_submit_result_in_the_new_run() {
    for kind in [
        "ask-answer",
        "owner-prompt",
        "initial",
        "contract-nudge",
        "resume",
        "interrupt",
        "steer-replay",
        "frozen-revival",
        "next-turn-replay",
        "inbox",
    ] {
        let (runtime, wire) = contract_fixture(true);
        // The launch negotiated the tool, and its run ended; a revival's owner prompt is
        // the newest send Broca took. Every later send starts from this state. The
        // launch's answer is read before the revival replaces it.
        let launch_contract = crate::finalization_contract::mason_submit_tool_sent(
            &runtime.store.get_task(TASK).unwrap().unwrap(),
        );
        let recorded = runtime.store.get_task(TASK).unwrap().unwrap();
        let mut revived = parse_run_state(&recorded);
        revived.last_send = Some(RecordedSend {
            send_id: "work-prompt-revived".into(),
            request: json!({
                "prompt": "one more thing",
                "model": {"provider": "openai", "model": "gpt-5"},
                "structured_output": crate::finalization_contract::MASON_RESULT_CONTRACT.send_member(),
            }).into(),
            project_root: None,
            scope: None,
        });
        runtime
            .store
            .set_task_substrate_run_json(
                TASK,
                Some(&serde_json::to_string(&revived).unwrap()),
                now_ms(),
            )
            .unwrap();
        if matches!(kind, "ask-answer" | "owner-prompt") {
            send_answer_or_owner_prompt(&runtime, kind).await;
        } else {
            let task = runtime.store.get_task(TASK).unwrap().unwrap();
            let mut state = parse_run_state(&task);
            let payload = json!({"prompt":kind,"model":{"provider":"openai","model":"gpt-5"}, "work_class":"mason", SESSION_SEND_FRAME_KEY:true});
            let old_steer =
                json!({"prompt":kind,"send_id":kind,"delivery":"steer","conversation_key":SESSION});
            let mut request = match kind {
                "steer-replay" => prepare_task_worker_send_or_replay(
                    &task,
                    None,
                    SESSION,
                    kind,
                    payload,
                    SendDelivery::Steer,
                    Some(&old_steer),
                    &mut state,
                )
                .unwrap(),
                "frozen-revival" => prepare_task_worker_send_or_replay(
                    &task,
                    None,
                    SESSION,
                    kind,
                    json!({"broca_frozen_request":{"prompt":kind,"send_id":"old-steer","delivery":"steer","conversation_key":SESSION}}),
                    SendDelivery::Steer,
                    None,
                    &mut state,
                )
                .unwrap(),
                "next-turn-replay" => prepare_steer_next_turn_request(
                    &task, None, SESSION, kind, payload, &old_steer, &state,
                )
                .unwrap(),
                "inbox" => LlmRunnerEffectExecutor::new(
                    Arc::new(consumer_with_raw_call_transport(wire.clone())),
                    runtime.store.clone(),
                    PathBuf::from(task.parent_directory.as_deref().unwrap()),
                    Arc::default(),
                )
                .inbox_worker_request(TASK, SESSION, kind, kind)
                .unwrap(),
                _ => {
                    if kind == "initial" {
                        state = LlmRunnerRunState::default();
                    }
                    prepare_task_worker_send(
                        &task,
                        SESSION,
                        kind,
                        payload,
                        if kind == "interrupt" {
                            SendDelivery::Interrupt
                        } else {
                            SendDelivery::Queue
                        },
                        &mut state,
                    )
                    .unwrap()
                }
            };
            let mut description: Value =
                serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214).unwrap();
            description["capabilities"]
                .as_array_mut()
                .unwrap()
                .push(json!("delivery_order"));
            LlmRunnerConsumer::project_send_capabilities(
                SESSION,
                &mut request,
                Some(description),
                kind == "initial",
            )
            .unwrap();
            let consumer = consumer_with_raw_call_transport(wire.clone())
                .with_worker_store(runtime.store.clone());
            consumer
                .send_recorded(
                    Path::new(task.parent_directory.as_deref().unwrap()),
                    SESSION,
                    &RecordedSend {
                        send_id: kind.into(),
                        request: request.into(),
                        project_root: None,
                        scope: None,
                    },
                )
                .await
                .unwrap();
        }
        // A kind that starts a new run also leaves the worker's negotiated contract alone,
        // so the sends after it keep asking for the tool.
        assert_eq!(
            crate::finalization_contract::mason_submit_tool_sent(
                &runtime.store.get_task(TASK).unwrap().unwrap()
            ),
            launch_contract,
            "{kind} re-negotiated the contract"
        );
        let sends = wire.sends.lock().unwrap();
        assert_eq!(sends.len(), 1, "{kind}");
        if kind == "steer-replay" {
            assert!(sends[0].get("on_restart").is_none(), "{kind}: {}", sends[0]);
        } else {
            assert_eq!(sends[0]["on_restart"], "resume", "{kind}: {}", sends[0]);
        }
        let tools = wire.admitted_tools.lock().unwrap();
        assert_eq!(tools.len(), 1, "{kind}: a run must start");
        assert_eq!(tools[0].len(), 1, "{kind}: {tools:?}");
        assert_eq!(tools[0][0]["name"], "submit_result", "{kind}");
        assert_eq!(
            tools[0][0]["parameters"],
            crate::finalization_contract::MASON_RESULT_CONTRACT.send_member()["schema"],
            "{kind}"
        );
    }
}

/// A mason that already delivered is revived by an owner prompt. The revival's first send
/// carries the submit contract, so Broca starts a submit-tool run and serves the mason's
/// prompt for it. A prompt rendered from the task's last ended run instead told the worker
/// it had no `submit_result` tool, while the run it was starting did offer one.
#[tokio::test(start_paused = true)]
async fn mason_revived_by_an_owner_prompt_is_told_about_submit_result() {
    let (runtime, wire) = contract_fixture(true);
    let reply = runtime
        .dispatch(
            "manager.prompt",
            json!({
                "backgroundTaskId": TASK,
                "prompt": "one more thing",
                "idempotencyKey": "owner-revival"
            }),
        )
        .await
        .unwrap();
    assert!(reply.get("error").is_none(), "{reply}");
    let material = fetch_mason_material(&runtime, &wire, SESSION);
    let contract = final_result_contract(&material);
    assert!(
        contract.contains("Finish by calling `submit_result` once"),
        "the revived run offers the tool, so its prompt must ask for it: {contract}"
    );
    assert!(
        !contract.contains("<alfonso_background_result>"),
        "the revived run has the tool, so the tag block must not be asked for: {contract}"
    );
}

/// The same revival for a legacy mason, whose sends carry no submit contract: its new run
/// has no `submit_result` tool, so the prompt must keep asking for the tag block.
#[tokio::test(start_paused = true)]
async fn mason_revived_without_the_submit_contract_is_told_to_write_the_tag_block() {
    let (runtime, wire) = contract_fixture(false);
    let reply = runtime
        .dispatch(
            "manager.prompt",
            json!({
                "backgroundTaskId": TASK,
                "prompt": "one more thing",
                "idempotencyKey": "owner-revival-legacy"
            }),
        )
        .await
        .unwrap();
    assert!(reply.get("error").is_none(), "{reply}");
    let material = fetch_mason_material(&runtime, &wire, SESSION);
    let contract = final_result_contract(&material);
    assert!(
        contract.contains(
            "Finish by writing exactly one JSON object wrapped in <alfonso_background_result> tags"
        ),
        "a run without the tool must be asked for the tag block: {contract}"
    );
    assert!(
        !contract.contains("`submit_result`"),
        "a run without the tool must not be promised one: {contract}"
    );
}
