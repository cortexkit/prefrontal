use super::*;
use subc_protocol::ErrorBody;

struct Wire {
    group: bool,
    refuse: bool,
    fresh_session: bool,
    sends: std::sync::Mutex<Vec<Value>>,
}

impl RawCallTransport for Wire {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let body: Value = serde_json::from_slice(&body).unwrap();
            let result = match body["method"].as_str().unwrap() {
                "role.describe" => {
                    let mut description: Value = cortexkit_role_llm_runner::wire::read_reply(
                        include_bytes!("../../../../test-vectors/broca-service-tiers-v1/role-describe-live.json"),
                    ).unwrap();
                    if self.group {
                        description["capabilities"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("message_marks"));
                    }
                    description
                }
                "session.baseline"
                    if self.fresh_session && self.sends.lock().unwrap().is_empty() =>
                {
                    json!({"state":"not_yet"})
                }
                "session.baseline" => json!({"state":"ready", "baseline":{}}),
                OP_RUN_STATUS => json!({"state":"active", "run_id":"marks-run"}),
                OP_SESSION_SEND => {
                    let params = body["params"].clone();
                    assert!(
                        params.get(crate::message_marks::ALTERNATE).is_none(),
                        "retry metadata escaped: {params}"
                    );
                    self.sends.lock().unwrap().push(params.clone());
                    if self.refuse && params.get("speaks_for").is_some() {
                        return Err(CallError::Module(ErrorBody {
                            code: "invalid_params".into(),
                            message: "not scope owner".into(),
                            detail: Some(json!({"field":"speaks_for"})),
                        }));
                    }
                    json!({"state":"active", "run_id":"marks-run"})
                }
                method => panic!("unexpected method {method}"),
            };
            Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
        })
    }
}

fn wire(group: bool, refuse: bool) -> Arc<Wire> {
    Arc::new(Wire {
        group,
        refuse,
        fresh_session: false,
        sends: Default::default(),
    })
}

#[cfg(test)]
#[tokio::test]
async fn message_marks_frozen_first_send_is_unmarked_on_both_routes() {
    for scoped in [false, true] {
        let wire = Arc::new(Wire {
            group: true,
            refuse: false,
            fresh_session: true,
            sends: Default::default(),
        });
        let consumer = consumer(wire.clone());
        let root = Path::new("/project");
        let scope = subc_client_rs::ScopeSelector::new(
            subc_protocol::Principal::Reserved {
                module_id: CORE_MODULE_ID.into(),
            },
            "marks-scope",
            Some(1),
        );
        for send_id in ["first", "next"] {
            consumer
                .send_frozen_in(
                    root,
                    "consult-seat",
                    &json!({
                        "send_id":send_id, "prompt":"Review this", "notice":true, "keep":true,
                        "core_message_marks_alternate":{"notice":true},
                    })
                    .to_string(),
                    scoped.then_some(&scope),
                )
                .await
                .unwrap();
        }
        let sends = wire.sends.lock().unwrap();
        assert_eq!(sends.len(), 2);
        assert_mark(&sends[0], false, None);
        assert!(sends[0].get("keep").is_none());
        assert_mark(&sends[1], true, None);
        assert_eq!(sends[1]["keep"], true);
    }
}

fn consumer(wire: Arc<Wire>) -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(wire)
}

#[tokio::test]
async fn resolved_scoped_sends_release_request_bodies_on_a_live_session() {
    let consumer = consumer(wire(false, false));
    let root = Path::new("/project");
    let scope = subc_client_rs::ScopeSelector::new(
        subc_protocol::Principal::Reserved {
            module_id: CORE_MODULE_ID.into(),
        },
        "consult-scope",
        Some(1),
    );
    let baseline = consumer.raw_send_requests.lock().await.len();
    for send in 0..64 {
        let payload = json!({"send_id":format!("send-{send}"), "prompt":"Review this"});
        let reply = consumer
            .send_frozen_in(root, "consult-seat", &payload.to_string(), Some(&scope))
            .await
            .unwrap();
        assert!(matches!(reply, LlmRunnerSendResponse::Active { .. }));
        assert_eq!(consumer.raw_send_requests.lock().await.len(), baseline);
    }
}

#[tokio::test]
async fn session_send_model_projects_routed_worker_and_short_calls() {
    let wire = wire(false, false);
    let consumer = consumer(wire.clone());
    let root = Path::new("/project");
    let scope = subc_client_rs::ScopeSelector::new(
        subc_protocol::Principal::Reserved {
            module_id: CORE_MODULE_ID.into(),
        },
        "short-call-scope",
        Some(1),
    );
    let payload = json!({
        "prompt":"work", "model":{
            "providerID":"catalog-provider", "modelID":"catalog-model",
            "runner":{"module":"broca", "harness":"broca",
                "provider":"native-provider", "model":"native-model", "variant":"high"},
        },
    });
    let worker = worker_send_request(
        "worker",
        "first",
        payload.clone(),
        &mut LlmRunnerRunState::default(),
    )
    .unwrap();
    consumer
        .send_call(root, "worker", Some(&scope), OP_SESSION_SEND, worker)
        .await
        .unwrap();
    consumer
        .send_short_without_tools(
            root,
            "oneshot",
            "first",
            payload.clone(),
            crate::short_model_calls::ATHENA_CLASSIFY,
        )
        .await
        .unwrap();
    let policy = crate::short_model_calls::SIDEKICK_READER;
    consumer
        .send_short_with_tool_declarations_in(
            root,
            "scoped-short",
            "first",
            payload.clone(),
            json!([]),
            policy,
            Some(&scope),
        )
        .await
        .unwrap();
    let admission = consumer
        .prepare_short_admission_send_in(
            root,
            "sidekick",
            "first",
            payload,
            Some(json!([])),
            policy,
            Some(&scope),
            None,
        )
        .await
        .unwrap();
    consumer
        .send_short_admission(root, "sidekick", &admission, policy)
        .await
        .unwrap();

    let sends = wire.sends.lock().unwrap();
    assert_eq!(sends.len(), 4);
    for (send, (path, variant)) in sends.iter().zip([
        ("worker", "high"),
        ("one-shot", "low"),
        ("scoped short call", "high"),
        ("scoped short admission", "high"),
    ]) {
        assert_eq!(
            send["model"],
            json!({"provider":"native-provider", "model":"native-model", "variant":variant}),
            "{path}"
        );
    }
}

#[cfg(test)]
fn assert_mark(send: &Value, group: bool, agent: Option<&str>) {
    let typed: cortexkit_role_llm_runner_conformance::wire::send::SendRequest =
        serde_json::from_value(send.clone()).unwrap();
    typed
        .message_marks(group, Some(CORE_MODULE_ID), CORE_MODULE_ID)
        .unwrap();
    assert!(
        send.get(crate::message_marks::AUTHOR).is_none(),
        "internal metadata escaped: {send}"
    );
    assert_eq!(
        send.get("speaks_for"),
        group
            .then_some(agent)
            .flatten()
            .map(|agent| json!({"agent_id":agent}))
            .as_ref(),
        "{send}"
    );
    assert_eq!(
        send.get("notice"),
        (group && agent.is_none()).then_some(&Value::Bool(true)),
        "{send}"
    );
}

#[cfg(test)]
#[tokio::test]
async fn message_marks_serializers_guard_wire_even_without_send_fallback() {
    let wire = wire(false, false);
    let consumer = consumer(wire.clone());
    let request = json!({"send_id":"serializer", "prompt":"unchanged", "notice":true,
        "core_message_marks_alternate":{"speaks_for":{"agent_id":"head"}}});
    for body in [
        session_call_body(OP_SESSION_SEND, request.clone()).unwrap(),
        crate::message_marks::wire_body(OP_SESSION_SEND, request.clone()).unwrap(),
    ] {
        wire.call(
            consumer.target.clone(),
            consumer.describe_identity.clone(),
            body,
            CallOptions::default(),
        )
        .await
        .unwrap();
    }
    assert_eq!(
        *wire.sends.lock().unwrap(),
        vec![json!({"send_id":"serializer", "prompt":"unchanged", "notice":true}); 2]
    );
    assert!(request.get(crate::message_marks::ALTERNATE).is_some());
}

#[cfg(test)]
#[tokio::test]
async fn message_marks_raw_scoped_frozen_and_recorded_sends_keep_metadata_off_wire() {
    for group in [false, true] {
        for scoped in [false, true] {
            let wire = wire(group, false);
            let consumer = consumer(wire.clone());
            let root = Path::new("/project");
            let scope = subc_client_rs::ScopeSelector::new(
                subc_protocol::Principal::Reserved {
                    module_id: CORE_MODULE_ID.into(),
                },
                "marks-scope",
                Some(1),
            );
            for path in ["raw", "frozen", "recorded-repair", "worker-replay"] {
                let request = json!({"send_id":path, "prompt":"unchanged",
                    "model":{"provider":"native-provider", "model":"native-model", "variant":"high",
                        "module":"broca", "harness":"broca", "extra":"not a model member"},
                    "core_message_marks_alternate":{"notice":true}});
                match path {
                    "raw" => {
                        if scoped {
                            consumer
                                .scoped_raw_call(
                                    root,
                                    "session",
                                    &scope,
                                    OP_SESSION_SEND,
                                    request.clone(),
                                )
                                .await
                                .unwrap();
                        } else {
                            consumer
                                .raw_call(root, "session", OP_SESSION_SEND, request.clone())
                                .await
                                .unwrap();
                        }
                    }
                    "frozen" => {
                        consumer
                            .send_frozen_in(
                                root,
                                "session",
                                &request.to_string(),
                                scoped.then_some(&scope),
                            )
                            .await
                            .unwrap();
                    }
                    "recorded-repair" => {
                        let recorded: RecordedSend = serde_json::from_str(
                            &json!(RecordedSend {
                                send_id: path.into(),
                                request: request.clone().into(),
                                project_root: Some(root.into()),
                                scope: scoped.then(|| RecordedScope {
                                    scope_ref: "marks-scope".into(),
                                    scope_epoch: 1
                                }),
                            })
                            .to_string(),
                        )
                        .unwrap();
                        consumer
                            .send_recorded(root, "session", &recorded)
                            .await
                            .unwrap();
                        assert_eq!(*recorded.request, request);
                    }
                    "worker-replay" => {
                        // Recorded worker and inbox sends dispatch their saved request through send_call.
                        consumer
                            .send_call(
                                root,
                                "session",
                                scoped.then_some(&scope),
                                OP_SESSION_SEND,
                                request.clone(),
                            )
                            .await
                            .unwrap();
                    }
                    _ => unreachable!(),
                }
                let sent = wire.sends.lock().unwrap().last().unwrap().clone();
                assert_mark(&sent, group, None);
                assert_eq!(sent["send_id"], path);
                assert_eq!(sent["prompt"], "unchanged");
                assert_eq!(
                    sent["model"],
                    json!({"provider":"native-provider", "model":"native-model", "variant":"high"}),
                    "{path}, scoped={scoped}"
                );
                assert!(request.get(crate::message_marks::ALTERNATE).is_some());
            }
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn message_marks_worker_first_steer_followup_held_queued_and_resume() {
    use crate::effect_dispatch::EffectExecutor;
    use prefrontal_core::manager::{provider_policy::SendInput, task_record::RecordTaskInput};
    for group in [true, false] {
        let scratch = prefrontal_core_store::ScratchDir::new("message-marks-worker");
        let store = crate::test_support::runner::store_with_broca_task(&scratch, "unused");
        store
            .register_inbox_test_head("head-author", "opencode", "head-session")
            .unwrap();
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "marks-worker".into(),
                    parent_session_id: Some("head-session".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    substrate: Some("broca".into()),
                    model_json: Some(json!({"providerID":"openai","modelID":"test"}).to_string()),
                    ..Default::default()
                },
                1000,
            )
            .unwrap();
        let task = store.get_task("marks-worker").unwrap().unwrap();
        store
            .set_task_session("marks-worker", "marks-session", task.row_version, 1001)
            .unwrap();
        let wire = wire(group, false);
        let consumer = Arc::new(consumer(wire.clone()));
        consumer.role_description(consumer.connection_epoch()).await;
        let executor = LlmRunnerEffectExecutor::new(
            consumer.clone(),
            store.clone(),
            scratch.path().into(),
            Default::default(),
        );
        for (id, steer) in [
            ("first-brief", false),
            ("work-followup", false),
            ("held-owner-prompt", false),
            ("queued-owner-prompt", false),
            ("owner-resume", false),
            ("work-steer", true),
        ] {
            let task = store.get_task("marks-worker").unwrap().unwrap();
            let mut payload =
                json!({"target_session_id":"marks-session", "parts":[{"type":"text","text":id}]});
            if id == "first-brief" {
                payload[SESSION_SEND_FRAME_KEY] = json!(true);
            } else if id == "owner-resume" {
                payload[crate::message_marks::OWNER_WORDS] = json!(true);
            } else {
                mark_send_input_from(&store, &task, &mut payload, SendInput::OwnerPrompt);
            }
            if steer {
                send_delivery::request_steer(&mut payload);
            }
            if id == "held-owner-prompt" {
                assert_eq!(
                    payload[crate::message_marks::AUTHOR]["agent_id"],
                    "head-author"
                );
                let mut state = LlmRunnerRunState::default();
                hold_worker_send(&mut state, id, payload);
                let restored: LlmRunnerRunState = serde_json::from_value(json!(state)).unwrap();
                payload = restored.held_sends[0].payload.clone();
            }
            executor
                .execute_effect(id, "prompt_session", payload, Some("in_process"))
                .await
                .unwrap();
            let sends = wire.sends.lock().unwrap();
            assert_eq!(sends.last().unwrap()["send_id"], id);
            assert_mark(
                sends.last().unwrap(),
                group && id != "first-brief",
                Some("head-author"),
            );
        }
        // Inbox deliveries to workers are automatic, even when the task's most
        // recent send was attributed to its head.
        let mut request = executor
            .inbox_worker_request(
                "marks-worker",
                "marks-session",
                "worker-ask-answer",
                "answer notice",
            )
            .unwrap();
        request[crate::message_marks::ALTERNATE] = json!({"notice":true});
        let request = serde_json::from_str(&request.to_string()).unwrap();
        executor.inbox_send("marks-worker", &request).await.unwrap();
        assert_mark(wire.sends.lock().unwrap().last().unwrap(), group, None);
    }
}

#[cfg(test)]
#[tokio::test]
async fn message_marks_every_composed_send_uses_notice_and_legacy_is_unchanged() {
    for group in [true, false] {
        let wire = wire(group, false);
        let consumer = consumer(wire.clone());
        for path in [
            "status",
            "nudge",
            "ask-notice",
            "user-answer-notice",
            "wake-digest",
            "flow-digest",
            "worker-result",
            "sidekick-answer",
            "reminder",
            "open-question",
        ] {
            let request = json!({"send_id":path,"prompt":path});
            consumer
                .prepared_raw_call(
                    Path::new("/project"),
                    "head",
                    OP_SESSION_SEND,
                    request.clone(),
                )
                .await
                .unwrap();
            let sent = wire.sends.lock().unwrap().last().unwrap().clone();
            assert_mark(&sent, group, None);
            let mut unmarked = sent;
            crate::message_marks::strip(&mut unmarked);
            let mut expected = request;
            ensure_session_conversation_key("head", &mut expected).unwrap();
            assert_eq!(
                unmarked, expected,
                "mark changed the existing send at {path}"
            );
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn message_marks_refused_speaks_for_resends_once_unmarked() {
    let errors = Arc::new(std::sync::Mutex::new(Vec::new()));
    let _log = tracing::subscriber::set_default(ErrorLog(errors.clone()));
    let wire = wire(true, true);
    let consumer = consumer(wire.clone());
    let mut request = json!({"send_id":"refused-mark","prompt":"head's unchanged words"});
    crate::message_marks::agent_words(&mut request, "head-author");
    consumer
        .prepared_raw_call(Path::new("/project"), "worker", OP_SESSION_SEND, request)
        .await
        .unwrap();
    let sends = wire.sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    assert_mark(&sends[0], true, Some("head-author"));
    assert_mark(&sends[1], false, None);
    let mut first = sends[0].clone();
    crate::message_marks::strip(&mut first);
    assert_eq!(first, sends[1]);
    let errors = errors.lock().unwrap();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("speaks_for"), "{errors:?}");
    assert!(errors[0].contains("prepared_raw_call"), "{errors:?}");
}

#[cfg(test)]
struct ErrorLog(Arc<std::sync::Mutex<Vec<String>>>);
#[cfg(test)]
impl tracing::Subscriber for ErrorLog {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() != tracing::Level::ERROR {
            return;
        }
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!("{}={value:?} ", field.name()));
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

#[cfg(test)]
#[tokio::test]
async fn message_marks_refusal_replay_uses_bounded_stateless_fallback() {
    let scratch = prefrontal_core_store::ScratchDir::new("message-mark-refusal-replay");
    let store = crate::test_support::runner::store_with_broca_task(&scratch, "refusal-worker");
    let wire = wire(true, true);
    let first = consumer(wire.clone()).with_worker_store(store.clone());
    let mut request = json!({"send_id":"remember-refused-mark","prompt":"unchanged words"});
    crate::message_marks::agent_words(&mut request, "head-author");
    first
        .prepared_raw_call(
            scratch.path(),
            "refusal-worker",
            OP_SESSION_SEND,
            request.clone(),
        )
        .await
        .unwrap();
    let path = format!(
        "llm_runner_consumer.prepared_raw_call/{}/refusal-worker",
        first.runner_name()
    );
    let key = format!(
        "message_mark_refused:{}",
        blake3::hash(format!("{path}\0remember-refused-mark").as_bytes()).to_hex()
    );
    assert_eq!(store.load_module_config(&key).unwrap().as_deref(), None);
    drop(first);
    let restarted = consumer(wire.clone()).with_worker_store(store);
    restarted
        .prepared_raw_call(scratch.path(), "refusal-worker", OP_SESSION_SEND, request)
        .await
        .unwrap();
    let sends = wire.sends.lock().unwrap();
    assert_eq!(sends.len(), 4);
    assert_mark(&sends[0], true, Some("head-author"));
    assert_eq!(
        sends[1], sends[3],
        "a keyed replay must retain the unmarked fallback"
    );
    assert_eq!(
        sends[0], sends[2],
        "each attempt may try today's projection only once"
    );
}

#[cfg(test)]
#[tokio::test]
async fn message_marks_survive_non_broca_narrowing_on_both_routes() {
    for group in [true, false] {
        let wire = wire(group, false);
        let mut consumer = consumer(wire.clone());
        consumer.target = RouteTarget::ManagementSurface {
            module_id: THALAMUS_MODULE_ID.into(),
        };
        let scope = subc_client_rs::ScopeSelector::new(
            subc_protocol::Principal::Reserved {
                module_id: CORE_MODULE_ID.into(),
            },
            "marks-scope",
            Some(1),
        );
        for scoped in [false, true] {
            for author in [None, Some("head-author")] {
                let mut request = json!({"send_id":format!("thalamus-{scoped}-{author:?}"),"prompt":"unchanged text","keep_warm":"auto"});
                if let Some(author) = author {
                    crate::message_marks::agent_words(&mut request, author);
                }
                consumer
                    .send_call(
                        Path::new("/project"),
                        "non-broca-session",
                        scoped.then_some(&scope),
                        OP_SESSION_SEND,
                        request,
                    )
                    .await
                    .unwrap();
                let sends = wire.sends.lock().unwrap();
                let sent = sends.last().unwrap();
                assert_mark(sent, group, author);
                assert!(
                    sent.get("keep_warm").is_none(),
                    "the non-Broca policy still narrows runner fields"
                );
            }
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn message_marks_campaign_slice_uses_the_campaigns_owning_head() {
    use prefrontal_core::manager::task_record::RecordTaskInput;
    use prefrontal_core::work_graph::types::{MintGraphInput, MintSliceInput, RigorLevel};
    let scratch = prefrontal_core_store::ScratchDir::new("campaign-message-marks");
    let store = crate::test_support::runner::store_with_broca_task(&scratch, "unused");
    store
        .register_inbox_test_head("campaign-author", "pi", "campaign-head-session")
        .unwrap();
    store
        .register_inbox_test_head("controller", "opencode", "controller-session")
        .unwrap();
    store
        .seed_spec_campaign(
            &prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
                campaign_id: "ct_marks_campaign".into(),
                caller_kind: "primary".into(),
                caller_session: Some("campaign-head-session".into()),
                caller_directory: scratch.path().to_string_lossy().into_owned(),
                prompt_json: "{}".into(),
                resolved_scope_json: "{}".into(),
                roster_json: "[]".into(),
                selection_mode: "roster".into(),
                effective_config_json: None,
                available_models_json: "[]".into(),
                exclude_route_keys_json: "[]".into(),
                subscription_keys_json: "[]".into(),
                caller_provider_id: "provider".into(),
                panel_context: None,
                caller_harness: Some("pi".into()),
                caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot {
                    origin_dir: scratch.path().to_string_lossy().into_owned(),
                    project_id: "fixture-project".into(),
                    provisional: false,
                    provisional_since: None,
                }),
            },
            1_700_000_000_000,
        )
        .unwrap();
    prefrontal_core_store::work_graph_fixtures::spec_test::record_fold_and_mint(
        &store,
        "ct_marks_campaign",
        1_700_000_000_000,
    )
    .unwrap();
    let graph = store
        .mint_graph(&MintGraphInput {
            campaign_id: "ct_marks_campaign".into(),
            revision: 1,
            rigor: RigorLevel::R2,
            epic_title: "marks".into(),
            spec_document_ref: "draft.md".into(),
            slices: vec![MintSliceInput {
                title: "slice".into(),
                acceptance_criteria: vec!["done".into()],
                dependencies: vec![],
                file_fence: vec!["src/implementation.rs".into()],
                description: None,
            }],
        })
        .unwrap();
    let (task, _) = store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: "marks-slice".into(),
                parent_session_id: Some("controller-session".into()),
                substrate: Some("broca".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                model_json: Some(json!({"providerID":"openai","modelID":"test"}).to_string()),
                ..Default::default()
            },
            &graph.item_ids[1],
            2,
        )
        .unwrap();
    for group in [true, false] {
        let wire = wire(group, false);
        let consumer = consumer(wire.clone());
        let mut payload = json!({"prompt":"the owning head's slice brief"});
        payload[SESSION_SEND_FRAME_KEY] = json!(true);
        crate::message_marks::worker_words(&store, &task, &mut payload);
        let request = prepare_task_worker_send(
            &task,
            "slice-session",
            "slice-first",
            payload,
            SendDelivery::Queue,
            &mut Default::default(),
        )
        .unwrap();
        consumer
            .send_call(
                scratch.path(),
                "slice-session",
                None,
                OP_SESSION_SEND,
                request,
            )
            .await
            .unwrap();
        assert_mark(
            wire.sends.lock().unwrap().last().unwrap(),
            group,
            Some("campaign-author"),
        );
    }
}

// Feed a real producer's persisted payload through the normal worker serializer
// and runner transport; producer tests can inspect the final session.send params.
pub async fn send_worker_payload_for_test(mut payload: Value, group: bool) -> Value {
    let wire = wire(group, false);
    let consumer = consumer(wire.clone());
    payload["model"] = json!({"providerID":"openai","modelID":"test"});
    consumer
        .send_worker_turn(
            Path::new("/project"),
            "producer-session",
            "producer-send",
            payload,
        )
        .await
        .unwrap();
    let sent = wire.sends.lock().unwrap().last().unwrap().clone();
    sent
}
#[cfg(test)]
#[test]
fn pinned_runner_kit_has_the_person_yield_and_stop_all_cases() {
    let cases: Vec<_> = cortexkit_role_llm_runner_conformance::CASES
        .iter()
        .filter(|case| case.name.starts_with("call_yield_") || case.name.starts_with("stop_all_"))
        .map(|case| case.name)
        .collect();
    assert_eq!(
        cases,
        [
            "call_yield_without_plans",
            "call_yield_without_delivery_order",
            "call_yield_without_notices",
            "call_yield_without_message_marks",
            "stop_all_without_run_cancel_by_interrupt",
            "stop_all_after_durable_turn_end",
            "stop_all_request_id_replays",
            "stop_all_provider_failure_isolated",
            "stop_all_plan_union_only",
            "stop_all_interrupt_grant_required",
            "stop_all_holds_queued_send",
            "stop_all_turn_not_ended_is_retryable",
            "stop_all_same_request_id_at_once",
            "stop_all_provider_on_two_computers",
            "call_yield_queue_does_not_yield",
            "call_yield_marked_message_does_not_yield",
            "call_yield_unmarked_sender_does_not_yield",
            "call_yield_held_reply_never_pauses",
            "call_yield_late_result_is_notice",
            "call_yield_steer_stored_before_waiting",
            "call_yield_stop_never_withdraws",
        ]
    );
}

#[cfg(any(test, feature = "test-support"))]
#[cfg(test)]
use prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign as _;
