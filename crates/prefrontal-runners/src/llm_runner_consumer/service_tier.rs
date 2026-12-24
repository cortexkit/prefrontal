use super::*;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;

pub fn sync(task: &ManagerTaskRecord, state: &mut LlmRunnerRunState) {
    let routing = task
        .routing_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or_default();
    let model = task
        .model_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or_default();
    let requested = routing.get("service_tier").and_then(Value::as_str);
    let chosen = model.get("service_tier_chosen").and_then(Value::as_str);
    if requested.is_none() && chosen.is_none() && state.service_tier_chosen.is_none() {
        return;
    }
    let decision = routing
        .get("decisionID")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if state.service_tier_chosen.is_some() && state.service_tier_decision == decision {
        return;
    }
    state.service_tier_requested = requested.map(str::to_owned);
    state.service_tier_chosen = Some(chosen.unwrap_or("standard").to_owned());
    state.service_tier_decision = decision;
    if let Some(frame) = state.session_send_frame.as_mut() {
        frame.repeated.insert("model".into(), model);
    }
}

pub fn apply(
    task: &ManagerTaskRecord,
    state: &mut LlmRunnerRunState,
    request: &mut Value,
    description: Option<&Value>,
    starts_run: bool,
) {
    request
        .as_object_mut()
        .map(|object| object.remove("service_tier"));
    if !starts_run {
        return;
    }
    let chosen = state.service_tier_chosen.as_deref().unwrap_or("standard");
    if chosen == "standard" && state.service_tier_last_sent.is_none() {
        return;
    }
    // Routing already checked that this runner supports the chosen tier for the selected
    // provider API. Recheck the group because the runner may have changed since selection.
    let supported = description.is_some_and(|description| {
        advertised_groups_of(description)
            .iter()
            .any(|group| group == "service_tier")
    });
    if supported {
        request["service_tier"] = json!(chosen);
        state.service_tier_last_sent = (chosen != "standard").then(|| chosen.to_owned());
    } else {
        log_once(task, state);
        state.service_tier_chosen = Some("standard".into());
        state.service_tier_last_sent = None;
    }
}

fn log_once(task: &ManagerTaskRecord, state: &mut LlmRunnerRunState) {
    if !state.service_tier_logged {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] task {}: service tier {} unavailable on runner; using standard",
            task.background_task_id,
            state.service_tier_chosen.as_deref().unwrap_or("standard")
        );
        state.service_tier_logged = true;
    }
}

pub(super) fn unsupported(error: &CallError) -> bool {
    matches!(error, CallError::Module(body) if body.code == "invalid_params" && body.detail.as_ref().is_some_and(|detail| detail["field"] == "service_tier" && detail["reason"] == "unsupported_tier"))
}

pub(super) fn project(request: &mut Value, description: Option<&Value>) {
    let supported = description.is_some_and(|description| {
        advertised_groups_of(description)
            .iter()
            .any(|group| group == "service_tier")
    });
    if !supported {
        if request.get("service_tier").is_some() {
            eprintln!("[{PREFRONTAL_MODULE_ID}] the runner doesn't advertise service tiers, so this send goes at standard");
        }
        request
            .as_object_mut()
            .map(|object| object.remove("service_tier"));
    }
}

pub(super) async fn send_with_fallback<F, Fut>(
    mut request: Value,
    mut send: F,
) -> (Value, Result<Vec<u8>, CallError>)
where
    F: FnMut(Value) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, CallError>>,
{
    let mut result = send(request.clone()).await;
    if request.get("service_tier").is_some() && result.as_ref().err().is_some_and(unsupported) {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] the runner refused the send's service tier; resending at standard"
        );
        request.as_object_mut().unwrap().remove("service_tier");
        result = send(request.clone()).await;
    }
    (request, result)
}

pub(super) async fn send_with_retention_fallback<F, Fut>(
    runner: &str,
    session: &str,
    request: Value,
    mut send: F,
) -> (Value, Result<Vec<u8>, CallError>)
where
    F: FnMut(Value) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, CallError>>,
{
    let (mut sent, mut result) =
        session_retention::send_with_backup_fallback(runner, session, request, &mut send).await;
    if sent.get("service_tier").is_some() && result.as_ref().err().is_some_and(unsupported) {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] the runner refused the send's service tier; resending at standard"
        );
        sent.as_object_mut().unwrap().remove("service_tier");
        (sent, result) =
            session_retention::send_with_backup_fallback(runner, session, sent, send).await;
    }
    (sent, result)
}

pub(super) fn fallback(
    task: &ManagerTaskRecord,
    state: &mut LlmRunnerRunState,
    request: &mut Value,
) {
    log_once(task, state);
    request.as_object_mut().unwrap().remove("service_tier");
    state.service_tier_chosen = Some("standard".into());
    state.service_tier_last_sent = None;
    let send_id = request["send_id"].as_str().unwrap_or_default();
    for recorded in state
        .last_send
        .iter_mut()
        .chain(state.send_requests.values_mut())
        .chain(state.run_sends.values_mut())
        .chain(state.auth_pause_recoveries.values_mut())
    {
        if recorded.send_id == send_id {
            recorded.request = request.clone().into();
        }
    }
    for pending in state.pending_steers.values_mut() {
        if pending.request["send_id"] == send_id {
            pending.request = request.clone();
        }
    }
}

pub fn label(state: &LlmRunnerRunState) -> Option<String> {
    let chosen = state.service_tier_chosen.as_deref().unwrap_or("standard");
    let requested = state.service_tier_requested.as_deref().unwrap_or(chosen);
    if chosen == "standard" && requested == "standard" {
        return None;
    }
    Some(if chosen == requested {
        format!("tier {chosen}")
    } else {
        format!("tier {chosen} (requested {requested})")
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn send_promote_service_tier_projection_is_unchanged() {
        crate::llm_runner_consumer::send_promote_describe_tests::unchanged(|description| {
            assert!(!super::super::mode3_capability_advertised(
                description,
                "service_tier"
            ));
            let mut results = Vec::new();
            for chosen in ["standard", "fast", "ultrafast"] {
                for starts_run in [false, true] {
                    let mut state = super::super::LlmRunnerRunState::default();
                    state.service_tier_chosen = Some(chosen.into());
                    let mut request = serde_json::json!({"service_tier":chosen});
                    super::project(&mut request, Some(description));
                    super::apply(
                        &Default::default(),
                        &mut state,
                        &mut request,
                        Some(description),
                        starts_run,
                    );
                    assert!(request.get("service_tier").is_none());
                    results.push((
                        request,
                        state.service_tier_chosen,
                        state.service_tier_last_sent,
                    ));
                }
            }
            results
        });
    }

    #[test]
    fn fork_answer_service_tier_gates_and_run_state_are_unchanged() {
        crate::llm_runner_consumer::broca_fork_answer_tests::unchanged(|description| {
            let supported = super::super::mode3_capability_advertised(description, "service_tier");
            assert_eq!(supported, description.get("service_tiers").is_some());
            let mut results = Vec::new();
            for chosen in ["standard", "fast", "ultrafast"] {
                for starts_run in [false, true] {
                    let mut state = super::super::LlmRunnerRunState::default();
                    state.service_tier_chosen = Some(chosen.into());
                    let mut request = serde_json::json!({"service_tier":chosen});
                    super::project(&mut request, Some(description));
                    assert_eq!(request.get("service_tier").is_some(), supported);
                    super::apply(
                        &Default::default(),
                        &mut state,
                        &mut request,
                        Some(description),
                        starts_run,
                    );
                    assert_eq!(
                        request.get("service_tier").is_some(),
                        supported && starts_run && chosen != "standard"
                    );
                    results.push((
                        request,
                        state.service_tier_chosen,
                        state.service_tier_last_sent,
                    ));
                }
            }
            results
        });
    }

    use super::*;

    struct Wire {
        group: bool,
        refuse: bool,
        idle: std::sync::atomic::AtomicBool,
        sends: std::sync::Mutex<Vec<Value>>,
        scopes: std::sync::Mutex<Vec<RecordedScope>>,
    }

    impl RawCallTransport for Wire {
        fn call<'a>(
            &'a self,
            _: RouteTarget,
            _: BindIdentity,
            body: Vec<u8>,
            _: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let body: Value = serde_json::from_slice(&body).unwrap();
                let result = match body["method"].as_str().unwrap() {
                    "role.describe" => {
                        let mut description: Value = cortexkit_role_llm_runner::wire::read_reply(
                            include_bytes!("../../../../test-vectors/broca-service-tiers-v1/role-describe-live.json"),
                        )
                        .unwrap();
                        if !self.group {
                            description["capabilities"]
                                .as_array_mut()
                                .unwrap()
                                .retain(|group| group != "service_tier");
                        }
                        description
                    }
                    OP_RUN_STATUS => {
                        let state = if self.idle.load(std::sync::atomic::Ordering::SeqCst) {
                            if body["params"].get("run_id").is_some() {
                                "completed"
                            } else {
                                "idle"
                            }
                        } else {
                            "active"
                        };
                        json!({"state":state, "run_id":"tier-run"})
                    }
                    "session.baseline" => json!({"state":"ready", "baseline":{}}),
                    OP_SESSION_SEND => {
                        let params = body["params"].clone();
                        self.sends.lock().unwrap().push(params.clone());
                        if self.refuse && params.get("service_tier").is_some() {
                            return Err(CallError::Module(
                                serde_json::from_slice(crate::broca_service_tier_samples::bytes(
                                    "unsupported-level.json",
                                ))
                                .unwrap(),
                            ));
                        }
                        json!({"state":"active", "run_id":"tier-run"})
                    }
                    method => panic!("unexpected method {method}"),
                };
                Ok(serde_json::to_vec(&json!({"result": result})).unwrap())
            })
        }

        fn call_scoped<'a>(
            &'a self,
            target: RouteTarget,
            identity: BindIdentity,
            scope: Option<&subc_client_rs::ScopeSelector>,
            body: Vec<u8>,
            options: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            self.scopes.lock().unwrap().push(RecordedScope::capture(
                scope.expect("recorded worker sends use their scope"),
            ));
            self.call(target, identity, body, options)
        }
    }

    #[tokio::test]
    async fn service_tier_non_mason_send_gates_capability_and_resends_at_standard() {
        for (group, refuse) in [(true, false), (false, false), (true, true)] {
            let scratch = prefrontal_core_store::ScratchDir::new("tier-non-mason-wire");
            let wire = Arc::new(Wire {
                group,
                refuse,
                idle: Default::default(),
                sends: Default::default(),
                scopes: Default::default(),
            });
            let consumer =
                crate::test_support::runner::consumer_with_raw_call_transport(wire.clone());
            let mut payload = json!({"prompt":"read the repository", "model":{"providerID":"openai","modelID":"test","service_tier_chosen":"fast"}});
            mark_raw_session_opening(&mut payload);
            consumer
                .send_with_tool_declarations(
                    scratch.path(),
                    "sidekick:tier",
                    "non-mason-send",
                    payload,
                    json!([]),
                )
                .await
                .unwrap();
            let sends = wire.sends.lock().unwrap();
            assert_eq!(sends.len(), if refuse { 2 } else { 1 });
            assert_eq!(
                sends[0].get("service_tier").and_then(Value::as_str),
                group.then_some("fast")
            );
            if refuse {
                assert!(sends[1].get("service_tier").is_none());
                assert_eq!(sends[0]["send_id"], sends[1]["send_id"]);
            }
        }
    }

    #[tokio::test]
    async fn service_tier_executor_first_send_steer_queue_and_unsupported_fallback() {
        use crate::effect_dispatch::EffectExecutor;
        for (group, refuse) in [(true, false), (false, false), (true, true)] {
            let scratch = prefrontal_core_store::ScratchDir::new("tier-wire");
            let store =
                crate::test_support::runner::store_with_broca_task(&scratch, "tier-session");
            let task = store.get_task("bg_scope_refusal").unwrap().unwrap();
            let updated = store
                .set_live_task_model_and_routing(
                    &task.background_task_id,
                    &json!({"providerID":"openai", "modelID":"test", "service_tier_chosen":"fast"})
                        .to_string(),
                    &json!({"service_tier":"ultrafast","decisionID":"tier-d"}).to_string(),
                    task.row_version,
                    1002,
                )
                .unwrap();
            assert!(matches!(
                updated,
                prefrontal_core::manager::store::TaskCasOutcome::Applied { .. }
            ));
            let wire = Arc::new(Wire {
                group,
                refuse,
                idle: Default::default(),
                sends: Default::default(),
                scopes: Default::default(),
            });
            let consumer = Arc::new(
                crate::test_support::runner::consumer_with_raw_call_transport(wire.clone()),
            );
            consumer.role_description(consumer.connection_epoch()).await;
            let executor = LlmRunnerEffectExecutor::new(
                consumer,
                store.clone(),
                scratch.path().into(),
                Default::default(),
            );
            let mut outcomes = Vec::new();
            for (id, steer, opens) in [
                ("tier-first", false, true),
                ("tier-queue", false, false),
                ("tier-steer", true, false),
            ] {
                let mut payload =
                    json!({"target_session_id":"tier-session","parts":[{"type":"text","text":id}]});
                if opens {
                    payload[SESSION_SEND_FRAME_KEY] = json!(true);
                }
                if steer {
                    send_delivery::request_steer(&mut payload);
                }
                let outcome = executor
                    .execute_effect(id, "prompt_session", payload, Some("in_process"))
                    .await
                    .unwrap();
                outcomes.push(format!("{id}: {outcome:?}"));
            }
            let sends = wire.sends.lock().unwrap();
            assert_eq!(
                sends.len(),
                if refuse { 4 } else { 3 },
                "group={group} refuse={refuse} outcomes={outcomes:?}"
            );
            assert_eq!(sends.last().unwrap()["send_id"], "tier-steer");
            assert_eq!(
                sends[0].get("service_tier").and_then(Value::as_str),
                group.then_some("fast")
            );
            assert!(sends
                .iter()
                .skip(1)
                .all(|request| request.get("service_tier").is_none()));
            let state = parse_run_state(&store.get_task("bg_scope_refusal").unwrap().unwrap());
            assert_eq!(
                state.service_tier_chosen.as_deref(),
                Some(if group && !refuse { "fast" } else { "standard" })
            );
            assert_eq!(
                label(&state).as_deref(),
                Some(if group && !refuse {
                    "tier fast (requested ultrafast)"
                } else {
                    "tier standard (requested ultrafast)"
                })
            );
        }
    }

    #[tokio::test]
    async fn service_tier_mason_stored_choice_reaches_first_and_idle_follow_up_sends() {
        use crate::effect_dispatch::EffectExecutor;
        use prefrontal_core::manager::task_record::RecordTaskInput;

        let scratch = prefrontal_core_store::ScratchDir::new("tier-mason-live-wire");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "tier-mason-live-wire",
                scratch.path().join("store.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        let task = store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_tier_mason".into(),
                    agent: Some("mason".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    substrate: Some("broca".into()),
                    model_json: Some(json!({
                        "providerID":"openai", "modelID":"gpt-6.1-sol", "variant":"xhigh",
                        "runner":{"provider":"openai", "model":"gpt-6.1-sol", "variant":"xhigh"},
                        "service_tier_chosen":"fast"
                    }).to_string()),
                    routing_json: Some(json!({"decisionID":"tier-settings-decision"}).to_string()),
                    ..Default::default()
                },
                1000,
            )
            .unwrap();
        store
            .set_task_session("bg_tier_mason", "tier-session", task.row_version, 1001)
            .unwrap();
        let wire = Arc::new(Wire {
            group: true,
            refuse: false,
            idle: Default::default(),
            sends: Default::default(),
            scopes: Default::default(),
        });
        let consumer =
            Arc::new(crate::test_support::runner::consumer_with_raw_call_transport(wire.clone()));
        let executor = LlmRunnerEffectExecutor::new(
            consumer,
            store.clone(),
            scratch.path().into(),
            Default::default(),
        );
        let first = json!({
            "target_session_id":"tier-session", "parts":[{"type":"text","text":"Implement the change"}],
            SESSION_SEND_FRAME_KEY:true,
            SEND_PLAN_KEY:{"plan":{}, "identity":"tier-plan", "composition_digest":"tier-plan"}
        });
        executor
            .execute_effect("tier-first", "prompt_session", first, Some("in_process"))
            .await
            .unwrap();
        assert_eq!(wire.sends.lock().unwrap()[0]["service_tier"], "fast");

        // The transport only acknowledges the send. Record a confirmed plan baseline
        // before the follow-up; the executor refuses input until that baseline exists.
        let task = store.get_task("bg_tier_mason").unwrap().unwrap();
        let mut state = parse_run_state(&task);
        state.plan.as_mut().unwrap().baseline = Some(json!({}));
        store
            .set_task_substrate_run_json(
                "bg_tier_mason",
                Some(&serde_json::to_string(&state).unwrap()),
                1002,
            )
            .unwrap();

        let mut follow_up = json!({"target_session_id":"tier-session", "parts":[{"type":"text","text":"Continue"}]});
        send_delivery::request_steer(&mut follow_up);
        wire.idle.store(true, std::sync::atomic::Ordering::SeqCst);
        let outcome = executor
            .execute_effect(
                "tier-follow-up",
                "prompt_session",
                follow_up.clone(),
                Some("in_process"),
            )
            .await
            .unwrap();
        assert_eq!(wire.sends.lock().unwrap().len(), 2, "{outcome:?}");
        assert_eq!(wire.sends.lock().unwrap()[1]["service_tier"], "fast");

        wire.idle.store(false, std::sync::atomic::Ordering::SeqCst);
        let outcome = executor
            .execute_effect("tier-join", "prompt_session", follow_up, Some("in_process"))
            .await
            .unwrap();
        let sends = wire.sends.lock().unwrap();
        assert_eq!(sends.len(), 3, "{outcome:?}");
        assert!(sends[2].get("service_tier").is_none());
    }

    #[tokio::test]
    async fn service_tier_recorded_scoped_send_keeps_tier_with_cold_description_cache() {
        // A synthetic record in the shape of a worker's first send: a short prompt, and
        // the tier, model, send identity and worker scope a real one carries.
        let recorded: RecordedSend = serde_json::from_str(include_str!(
            "../../../../test-vectors/broca-service-tiers-v1/mason-initial-send-scoped.json"
        ))
        .unwrap();
        assert_eq!(recorded.request["service_tier"], "fast");
        assert!(recorded.scope.is_some());
        let scratch = prefrontal_core_store::ScratchDir::new("tier-recorded-wire");
        let wire = Arc::new(Wire {
            group: true,
            refuse: false,
            idle: Default::default(),
            sends: Default::default(),
            scopes: Default::default(),
        });
        let consumer = crate::test_support::runner::consumer_with_raw_call_transport(wire.clone());
        assert!(consumer.cached_role_description().is_none());
        consumer
            .send_recorded(scratch.path(), "tier-session", &recorded)
            .await
            .unwrap();
        // The send policy, which decides the tier, ran with the cache cold.
        // The message-mark step (`message_marks::project`, which needs the
        // runner's capability groups) reads the description only after it,
        // so the cache is warm by now.
        assert!(consumer.cached_role_description().is_some());
        let sends = wire.sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0]["service_tier"], "fast");
        assert_eq!(
            wire.scopes.lock().unwrap().as_slice(),
            &[recorded.scope.unwrap()]
        );
    }

    fn description() -> Value {
        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["service_tier"],"service_tiers":{"openai.responses":{"levels":["fast"],"served":"reported"}}})
    }

    #[tokio::test]
    async fn broca_service_tier_real_declaration_controls_send_support() {
        let core = super::super::broca_service_tier_tests::consumer(
            crate::broca_service_tier_samples::bytes("run.status-stated.json"),
        );
        let description = core
            .role_description(core.connection_epoch())
            .await
            .unwrap();
        assert!(advertised_groups_of(&description).contains(&json!("service_tier")));
        assert_eq!(
            description["service_tiers"]["openai.responses"]["levels"],
            json!(["fast", "ultrafast"])
        );
        for tier in ["fast", "ultrafast"] {
            let mut state = LlmRunnerRunState {
                service_tier_chosen: Some(tier.into()),
                ..Default::default()
            };
            let mut request = json!({"send_id":"declared"});
            apply(
                &ManagerTaskRecord::default(),
                &mut state,
                &mut request,
                Some(&description),
                true,
            );
            assert_eq!(request["service_tier"], tier);
            let mut undeclared = (*description).clone();
            undeclared["capabilities"]
                .as_array_mut()
                .unwrap()
                .retain(|group| group != "service_tier");
            apply(
                &ManagerTaskRecord::default(),
                &mut state,
                &mut request,
                Some(&undeclared),
                true,
            );
            assert!(request.get("service_tier").is_none());
        }
    }

    #[test]
    fn broca_service_tier_real_refusal_is_not_a_generic_failure() {
        let body: subc_protocol::ErrorBody = serde_json::from_slice(
            crate::broca_service_tier_samples::bytes("unsupported-level.json"),
        )
        .unwrap();
        assert!(unsupported(&CallError::Module(body.clone())));
        for (code, field, reason) in [
            ("provider_error", "service_tier", "unsupported_tier"),
            ("invalid_params", "model", "unsupported_tier"),
            ("invalid_params", "service_tier", "unavailable"),
        ] {
            let mut other = body.clone();
            other.code = code.into();
            other.detail = Some(json!({"field":field,"reason":reason}));
            assert!(!unsupported(&CallError::Module(other)));
        }
    }

    #[test]
    fn service_tier_run_starts_use_chosen_not_requested_and_joins_inherit() {
        let task = ManagerTaskRecord::default();
        let mut state = LlmRunnerRunState {
            service_tier_chosen: Some("fast".into()),
            service_tier_requested: Some("ultrafast".into()),
            ..Default::default()
        };
        let mut request = json!({"prompt":"hi","send_id":"first"});
        apply(&task, &mut state, &mut request, Some(&description()), true);
        let wire: cortexkit_role_llm_runner::send::SendRequest =
            serde_json::from_value(request.clone()).unwrap();
        assert_eq!(
            wire.service_tier,
            Some(cortexkit_role_llm_runner::service_tier::ServiceTier::Fast)
        );
        assert_eq!(
            label(&state).as_deref(),
            Some("tier fast (requested ultrafast)")
        );
        for delivery in ["steer", "queue"] {
            let mut join = json!({"prompt":"hi","send_id":delivery,"delivery":delivery,"service_tier":"ultrafast"});
            apply(&task, &mut state, &mut join, Some(&description()), false);
            assert!(join.get("service_tier").is_none());
        }
        state.service_tier_chosen = Some("standard".into());
        apply(&task, &mut state, &mut request, Some(&description()), true);
        assert_eq!(request["service_tier"], "standard");
        apply(&task, &mut state, &mut request, Some(&description()), true);
        assert!(request.get("service_tier").is_none());
    }

    #[test]
    fn service_tier_runner_without_group_gets_no_new_member_and_logs_once_per_task() {
        let task = ManagerTaskRecord::default();
        let mut state = LlmRunnerRunState {
            service_tier_chosen: Some("fast".into()),
            service_tier_requested: Some("fast".into()),
            ..Default::default()
        };
        let mut request = json!({"prompt":"hi","send_id":"first"});
        let before = request.clone();
        apply(
            &task,
            &mut state,
            &mut request,
            Some(&json!({"capabilities":[]})),
            true,
        );
        assert_eq!(request, before);
        assert!(state.service_tier_logged);
        assert_eq!(state.service_tier_chosen.as_deref(), Some("standard"));
        assert_eq!(
            label(&state).as_deref(),
            Some("tier standard (requested fast)")
        );
    }

    #[test]
    fn service_tier_refusal_fallback_is_durable_and_does_not_reappear_on_sync() {
        let task = ManagerTaskRecord {
            routing_json: Some(json!({"decisionID":"d","service_tier":"ultrafast"}).to_string()),
            model_json: Some(json!({"service_tier_chosen":"fast"}).to_string()),
            ..Default::default()
        };
        let mut state = LlmRunnerRunState::default();
        sync(&task, &mut state);
        let mut request = json!({"prompt":"hi","send_id":"first","service_tier":"fast"});
        state.last_send = Some(RecordedSend {
            send_id: "first".into(),
            request: request.clone().into(),
            project_root: None,
            scope: None,
        });
        fallback(&task, &mut state, &mut request);
        sync(&task, &mut state);
        assert_eq!(state.service_tier_chosen.as_deref(), Some("standard"));
        assert!(state
            .last_send
            .unwrap()
            .request
            .get("service_tier")
            .is_none());
    }
}
