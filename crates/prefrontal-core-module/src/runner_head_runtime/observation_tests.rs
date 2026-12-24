fn install_isolated_fixture_nonce(nonce: &str) {
    // The test child stands in for a module. Seed its nonce after the shared
    // process builder has started it with a non-module environment.
    std::env::set_var(subc_protocol::SUBC_LAUNCH_NONCE_ENV, nonce);
}
#[tokio::test]
async fn control_no_reset_1116_runner_head_consumes_all_frames_without_activity_changes() {
    use crate::llm_runner_consumer::control_no_reset_1116_tests::CAPTURES;
    use crate::subscription_hub::HeadSubscriptionStream;

    let mut previous_readings = Vec::new();
    for after in [false, true] {
        let (scratch, store, binding) = fixture_on_runner("broca", "broca");
        let rt = runtime(store, scratch.path());
        let (port, _) = port();
        let subscription = chat_subscription(&rt, &binding, &port);
        for (index, (name, before_bytes, after_bytes)) in CAPTURES.iter().enumerate() {
            let bytes = if after { after_bytes } else { before_bytes };
            let raw: Value = serde_json::from_str(bytes).unwrap();
            let before = subscription.observation.lock().unwrap().latest.clone();
            subscription
                .consume(serde_json::from_str(bytes).unwrap())
                .await
                .unwrap_or_else(|error| panic!("{name}, after={after}: {error}"));
            assert_eq!(
                subscription.cursor().unwrap(),
                Some(raw["cursor"].clone()),
                "{name}"
            );
            let mut reading = subscription.observation.lock().unwrap().latest.clone();
            assert_eq!(reading.busy, Some(index != 14), "{name}");
            assert_eq!(
                reading.current_run.as_deref(),
                (index != 14).then_some("r1"),
                "{name}"
            );
            if matches!(index, 5 | 6 | 13) {
                let mut cursor_only = reading.clone();
                cursor_only.cursor = before.cursor.clone();
                assert_eq!(
                    cursor_only, before,
                    "{name}: neither reset nor absent event changes head activity"
                );
            }
            // Fresh fixtures observe the same events at different wall-clock
            // times and with distinct bound cursors, not different activity.
            reading.cursor = None;
            reading.observed_at_ms = reading.observed_at_ms.map(|_| 0);
            reading.last_turn_end_ms = reading.last_turn_end_ms.map(|_| 0);
            if let Some(position) = reading
                .turn_end
                .as_mut()
                .and_then(|end| end.position.as_mut())
            {
                assert_eq!(
                    Some(position.incarnation.as_str()),
                    raw["cursor"]["incarnation"].as_str()
                );
                position.incarnation.clear();
            }
            if after {
                assert_eq!(
                    reading, previous_readings[index],
                    "{name}: runner-head before/after"
                );
            } else {
                previous_readings.push(reading);
            }
        }
        subscription.flush(true).unwrap();
        assert_eq!(port.results.lock().unwrap().as_slice(), ["r1"]);
        assert!(subscription
            .unknown_control_kinds
            .lock()
            .unwrap()
            .is_empty());
        let persisted_cursor = subscription
            .observation
            .lock()
            .unwrap()
            .persisted
            .cursor
            .clone();
        assert_eq!(persisted_cursor, subscription.cursor().unwrap());
    }
}

#[tokio::test]
async fn rich_ui_changed_does_not_interrupt_runner_head_stream() {
    use crate::llm_runner_consumer::control_no_reset_1116_tests::CAPTURES;
    use crate::subscription_hub::HeadSubscriptionStream;

    let (scratch, store, binding) = fixture_on_runner("broca", "broca");
    let rt = runtime(store, scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    let (_, _, start) = CAPTURES.first().unwrap();
    let (_, _, finish) = CAPTURES.last().unwrap();
    subscription
        .consume(serde_json::from_str(start).unwrap())
        .await
        .unwrap();
    let before = subscription.observation.lock().unwrap().latest.clone();
    assert_eq!(before.busy, Some(true));
    assert_eq!(before.current_run.as_deref(), Some("r1"));

    let mut cursor = before.cursor.clone().unwrap();
    cursor["wal_seq"] = json!(4);
    subscription
        .consume(
            serde_json::from_value(json!({
                "kind": "control",
                "cursor": cursor,
                "event": {"type": "rich_ui_changed", "rich_ui": null},
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let after = subscription.observation.lock().unwrap().latest.clone();
    assert_eq!(
        after,
        prefrontal_core_store::runner_head::RunnerHeadObservation {
            cursor: Some(cursor),
            ..before
        }
    );
    assert!(subscription
        .unknown_control_kinds
        .lock()
        .unwrap()
        .is_empty());

    subscription
        .consume(serde_json::from_str(finish).unwrap())
        .await
        .unwrap();
    subscription.flush(true).unwrap();
    let finished = subscription.observation.lock().unwrap().latest.clone();
    assert_eq!(finished.busy, Some(false));
    assert!(finished.current_run.is_none());
    assert_eq!(port.results.lock().unwrap().as_slice(), ["r1"]);
}

#[test]
fn send_promote_scoped_describe_preserves_flags_and_cache() {
    const CHILD: &str = "CORE_SEND_PROMOTE_DESCRIBE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // The launch nonce is process-cached; isolate the fake daemon's nonce.
        let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
            .args(["--exact", "runner_head_runtime::observation_tests::send_promote_scoped_describe_preserves_flags_and_cache", "--nocapture"])
            .env(CHILD, "1")
            .env(subc_protocol::SUBC_LAUNCH_NONCE_ENV, "send-promote-reader-check")
            .env_remove("SUBC_LAUNCH_NONCE_FD")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return;
    }
    use crate::llm_runner_consumer::send_promote_describe_tests as samples;
    use crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon;
    let daemon = FakeSubcDaemon::for_refused_send_tests("send-promote-head-describe");
    let (scratch, store, binding) = fixture_on_runner("opencode", "thalamus");
    store
        .register_head_session_scope(&binding.agent_id, 1)
        .unwrap();
    let manager = runtime(store.clone(), scratch.path());
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let head_scope = store.resolve_head_scope(&binding.native_session).unwrap();
        let selector = crate::outbound_scope::core_scope_selector(
            &head_scope.scope_ref,
            head_scope.scope_epoch,
            &head_scope.attributes,
            "thalamus",
        )
        .unwrap();
        let mut port = SubcRunnerHeadPort {
            switching: false,
            manager: (*manager).clone(),
            read_access: manager.subscription_hub().runner_head_read_access(
                &binding.agent_id,
                "thalamus",
                "opencode",
                &binding.native_session,
                &binding.project_root,
            ),
            consumer: Arc::new(
                CatalogConsumer::connect(daemon.connection_file(), Default::default())
                    .await
                    .unwrap(),
            ),
            cached: None,
            module: "thalamus".into(),
            identity: BindIdentity::new("opencode".to_owned(), binding.native_session.clone()),
            selector,
            refresh_relaunch: false,
            plan_notes: false,
            capabilities: None,
            text_port: crate::fetch_plan::production::SubcPreflightPort::new(
                daemon.connection_file(),
            )
            .with_head_scope(head_scope.clone()),
            head_scope,
            root: scratch.path().to_path_buf(),
        };
        for (name, [before, after]) in samples::pairs() {
            let cache = RunnerHeadDescribeCache::default();
            let mut recorded = Vec::new();
            for description in [&before, &after] {
                daemon.set_describe_result(description.clone());
                cache.clear().await;
                let observed = cache.get_or_try_init_typed(port.describe()).await.unwrap();
                assert_eq!(&observed, description, "{name}");
                assert_eq!(
                    cache
                        .get_or_try_init(async { panic!("cached description must not refetch") })
                        .await
                        .unwrap(),
                    observed
                );
                assert_eq!(
                    port.declares_refresh_relaunch(),
                    !name.contains("claude-code"),
                    "{name}"
                );
                assert_eq!(port.declares_plan_notes(), !name.contains("-pi."), "{name}");
                let groups = port.declared_capabilities().unwrap();
                assert!(groups.windows(2).all(|pair| pair[0] < pair[1]));
                recorded.push(groups);
            }
            assert!(!recorded[0].iter().any(|group| group == "send_promote"));
            assert_eq!(
                recorded[1]
                    .iter()
                    .filter(|group| *group == "send_promote")
                    .count(),
                1
            );
            recorded[1].retain(|group| group != "send_promote");
            assert_eq!(recorded[0], recorded[1], "{name}");
        }
    });
}

#[test]
fn fork_answer_scoped_describe_records_new_group_but_preserves_flags_and_cache() {
    const CHILD: &str = "CORE_FORK_ANSWER_DESCRIBE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // The launch nonce is cached for the process. A child isolates the
        // fake daemon's nonce from other tests, including plain cargo test.
        let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
            .args(["--exact", "runner_head_runtime::observation_tests::fork_answer_scoped_describe_records_new_group_but_preserves_flags_and_cache", "--nocapture"])
            .env(CHILD, "1")
            .env(subc_protocol::SUBC_LAUNCH_NONCE_ENV, "fork-answer-reader-check")
            .env_remove("SUBC_LAUNCH_NONCE_FD")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return;
    }
    use crate::llm_runner_consumer::broca_fork_answer_tests as samples;
    use crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon;
    let daemon = FakeSubcDaemon::for_refused_send_tests("fork-answer-head-describe");
    let (scratch, store, binding) = fixture_on_runner("broca", "broca");
    store
        .register_head_session_scope(&binding.agent_id, 1)
        .unwrap();
    let manager = runtime(store.clone(), scratch.path());
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let head_scope = store.resolve_head_scope(&binding.native_session).unwrap();
        let selector = crate::outbound_scope::core_scope_selector(
            &head_scope.scope_ref,
            head_scope.scope_epoch,
            &head_scope.attributes,
            "broca",
        )
        .unwrap();
        let mut port = SubcRunnerHeadPort {
            switching: false,
            manager: (*manager).clone(),
            read_access: manager.subscription_hub().runner_head_read_access(
                &binding.agent_id,
                "broca",
                "broca",
                &binding.native_session,
                &binding.project_root,
            ),
            consumer: Arc::new(
                CatalogConsumer::connect(daemon.connection_file(), Default::default())
                    .await
                    .unwrap(),
            ),
            cached: None,
            module: "broca".into(),
            identity: BindIdentity::new("broca".to_owned(), binding.native_session.clone()),
            selector,
            refresh_relaunch: false,
            plan_notes: false,
            capabilities: None,
            text_port: crate::fetch_plan::production::SubcPreflightPort::new(
                daemon.connection_file(),
            )
            .with_head_scope(head_scope.clone()),
            head_scope,
            root: scratch.path().to_path_buf(),
        };
        for (name, [before, after]) in samples::pairs() {
            let cache = RunnerHeadDescribeCache::default();
            let mut recorded = Vec::new();
            for description in [&before, &after] {
                daemon.set_describe_result(description.clone());
                cache.clear().await;
                let observed = cache.get_or_try_init_typed(port.describe()).await.unwrap();
                assert_eq!(&observed, description, "{name}");
                assert_eq!(
                    cache
                        .get_or_try_init(async { panic!("cached description must not refetch") })
                        .await
                        .unwrap(),
                    observed
                );
                assert!(!port.declares_refresh_relaunch());
                assert!(!port.declares_plan_notes());
                let groups = port.declared_capabilities().unwrap();
                assert!(groups.windows(2).all(|pair| pair[0] < pair[1]));
                recorded.push(groups);
            }
            assert!(!recorded[0].iter().any(|group| group == "fork_answer"));
            assert_eq!(
                recorded[1]
                    .iter()
                    .filter(|group| *group == "fork_answer")
                    .count(),
                1
            );
            recorded[1].retain(|group| group != "fork_answer");
            assert_eq!(recorded[0], recorded[1], "{name}");
        }
    });
}

mod access_tests;
mod account_wait_tests;
mod activity_fence_tests;
mod broca_reply_method_tests;
mod call_times_v1_tests;
mod catalog_turn_tests;
mod fixtures;
mod plan_application_tests;
mod refetch_tests;
mod restart_prompt_tests;
mod run_awaits_tests;
mod session_description;
mod subscription_retry_tests;
mod tool_input_delta_v1_tests;
mod tool_name_1118_tests;
mod tool_versions_v1_tests;
mod turn_failure_tests;
use super::*;
use fixtures::*;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::{runner_head::RunnerHeadBinding, AlfonsoCoreStore};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

#[test]
fn runner_head_catalog_refetch_keeps_plan_hire_eligibility() {
    use crate::fetch_plan::plan::PlanSpec;
    use crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon;

    let daemon = FakeSubcDaemon::start("runner-head-hire-catalog", vec![]);
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        for (label, role, probe, may_hire) in [
            ("project head", "head", false, true),
            ("hired Alfonso", "hiree", false, false),
            ("probe head", "head", true, false),
        ] {
            let (scratch, store, binding) = fixture();
            let root = scratch.path();
            store
                .with_board_write_for_test(|conn| {
                    conn.execute(
                        "UPDATE agent SET role=?1 WHERE agent_id=?2",
                        rusqlite::params![role, binding.agent_id],
                    )
                })
                .unwrap();
            store.register_head_session_scope(&binding.agent_id, 3).unwrap();
            let head = store.resolve_head_scope(&binding.native_session).unwrap();
            let manager = ManagerRuntime::new_for_tests(
                store.clone(),
                daemon.connection_file().into(),
                root.join("core.sqlite"),
                root.into(),
            );
            crate::core_config::applied::fixtures::publish_project(
                manager.core_config_files(),
                root,
                json!({}),
            );
            use crate::persona_selection_test_support::{package_pin, publish_catalog};
            let pin = package_pin(root, json!({
                "schema":"ck-package/v1", "name":prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA,
                "version":"1.0.0", "kind":"persona", "summary":"Fixture persona",
                "license":"MIT", "source":"https://example.test/personas",
                "requires":{"capabilities":[],"packages":{}},
                "body":{"prompt":"PROMPT.md","skills":[],"flows":[], "capabilities":[
                    {"capability":prefrontal_base::fetch_plan::head_tool_groups::HIRE,"need":"mandatory"}
                ]}
            }), None, "Fixture persona.", true);
            publish_catalog(&manager, root, &[pin]).await;
            let capabilities = json!([]);
            let (_, options) = manager
                .capture_runner_head_persona(&head.agent_id, root, probe)
                .unwrap();
            let mut spec = PlanSpec::default();
            manager
                .compose_runner_core_tools(
                    &mut spec, &[], root, &head.agent_id, probe, false, &capabilities, &options,
                )
                .await
                .unwrap();
            assert_eq!(
                spec.tool_items[0].tools.iter().any(|tool| tool.name == "hire"),
                may_hire,
                "{label} plan"
            );

            if probe {
                store.record_runner_head_plan_mode(&binding, true, 4).unwrap();
            }
            // Refetch with stale plan parameters that don't omit ineligible tools.
            let answer = manager
                .runner_head_core_catalog(
                    &head,
                    root,
                    json!({"preset": crate::runner_head_tools::PRESET, "params": {"omit_head_tools": []}}),
                    &capabilities,
                )
                .await
                .unwrap();
            assert_eq!(
                answer["tools"].as_array().unwrap().iter().any(|tool| tool["name"] == "hire"),
                may_hire,
                "{label} refetch"
            );
        }
    });
}

type Opened = (Value, mpsc::UnboundedSender<Vec<u8>>);

struct ScriptedPort {
    subscribe_errors: Mutex<std::collections::VecDeque<ErrorBody>>,
    close_errors: Mutex<std::collections::VecDeque<ErrorBody>>,
    opened: mpsc::UnboundedSender<Opened>,
    operations: Mutex<Vec<&'static str>>,
    head_response: Mutex<Result<Value, String>>,
    head_failures: Mutex<usize>,
    baseline_response: Mutex<Option<Value>>,
    results: Mutex<Vec<String>>,
    result_failures: Mutex<usize>,
    result_refusal: Mutex<Option<ErrorBody>>,
    result_response: Mutex<Option<Value>>,
    catalog_status: Mutex<std::collections::HashMap<String, Value>>,
    catalog_receipts: Mutex<std::collections::HashMap<String, Value>>,
    on_catalog_status: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    message_senders: bool,
    describe_cache: RunnerHeadDescribeCache,
    describe_calls: Mutex<usize>,
    describe_failures: Mutex<usize>,
    captured_result: Option<&'static [u8]>,
}

#[async_trait]
impl RunnerHeadPort for ScriptedPort {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        if matches!(method, "run.status" | "run.result" | "session.send_status") {
            let (map, id) = match method {
                "session.send_status" => (&self.catalog_receipts, &params["send_id"]),
                _ => (&self.catalog_status, &params["run_id"]),
            };
            return map
                .lock()
                .unwrap()
                .get(id.as_str().unwrap())
                .cloned()
                .ok_or_else(|| ErrorBody::new("unscripted_read", "no test reply"));
        }
        assert_eq!(method, "session.baseline");
        assert_eq!(params, json!({}));
        self.operations.lock().unwrap().push("baseline");
        self.baseline_response
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| ErrorBody::new("unscripted_baseline", "no test baseline"))
    }
}

#[async_trait]
impl RunnerHeadObservationPort for ScriptedPort {
    async fn catalog_send_status(&self, send: &str) -> Result<Option<Value>, ErrorBody> {
        let action = self.on_catalog_status.lock().unwrap().take();
        if let Some(action) = action {
            action();
        }
        self.call(
            cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
            json!({"send_id":send}),
        )
        .await
        .map(Some)
    }

    async fn head(&self) -> Result<observation_port::HeadReading, String> {
        self.operations.lock().unwrap().push("head");
        let mut failures = self.head_failures.lock().unwrap();
        if *failures > 0 {
            *failures -= 1;
            return Err("test head read failed".into());
        }
        let value = self.head_response.lock().unwrap().clone()?;
        observation_port::HeadReading::decode(value)
    }

    async fn describe(&self) -> Result<Value, String> {
        self.describe_cache.get_or_try_init(async {
            *self.describe_calls.lock().unwrap() += 1;
            let mut failures = self.describe_failures.lock().unwrap();
            if *failures > 0 {
                *failures -= 1;
                return Err("role.describe refused".into());
            }
            Ok(json!({"capabilities": if self.message_senders { vec!["message_senders", "history_display", "live_events"] } else { vec!["live_events"] }}))
        }).await
    }

    async fn subscribe(
        &self,
        from: Value,
    ) -> Result<crate::llm_runner_consumer::DrainedSubscription, ErrorBody> {
        self.describe_cache.clear().await;
        self.describe()
            .await
            .map_err(|error| refuse("runner_head_not_sent", error))?;
        let (send, receive) = mpsc::unbounded_channel();
        self.operations.lock().unwrap().push("subscribe");
        if let Some(error) = self.subscribe_errors.lock().unwrap().pop_front() {
            return Err(error);
        }
        self.opened
            .send((from, send))
            .map_err(|e| refuse("runner_head_not_sent", e.to_string()))?;
        let closed = self
            .close_errors
            .lock()
            .unwrap()
            .pop_front()
            .map_or(Ok(()), |error| {
                Err(subc_client_rs::CallError::Module(error))
            });
        Ok(
            crate::llm_runner_consumer::DrainedSubscription::from_test_channel_with_close(
                receive, closed,
            ),
        )
    }

    async fn result(
        &self,
        run_id: &str,
    ) -> Result<crate::llm_runner_consumer::LlmRunnerRunResult, ErrorBody> {
        self.results.lock().unwrap().push(run_id.to_owned());
        {
            let mut failures = self.result_failures.lock().unwrap();
            if *failures > 0 {
                *failures -= 1;
                return Err(ErrorBody::new(
                    "runner_head_not_sent",
                    "run.result timed out",
                ));
            }
        }
        if let Some(refusal) = self.result_refusal.lock().unwrap().clone() {
            return Err(refusal);
        }
        let invalid = |error: serde_json::Error| {
            ErrorBody::new("runner_head_reply_invalid", error.to_string())
        };
        if let Some(bytes) = self.captured_result {
            return serde_json::from_value(crate::broca_contract_0748_fixtures::result(bytes))
                .map_err(invalid);
        }
        if let Some(response) = self.result_response.lock().unwrap().clone() {
            return serde_json::from_value(response).map_err(invalid);
        }
        serde_json::from_value(json!({"run_id": run_id, "state": "completed",
            "final_message": {"ordinal": 1, "mid": format!("assistant-{run_id}"), "text": if run_id == "run-one" { "Should I deploy?" } else { "Done." }},
        })).map_err(invalid)
    }
}

fn runtime(store: Arc<AlfonsoCoreStore>, root: &Path) -> Arc<ManagerRuntime> {
    Arc::new(ManagerRuntime::new_for_tests(
        store,
        root.join("absent-connection.json"),
        root.join("core.sqlite"),
        root.to_owned(),
    ))
}

fn port() -> (Arc<ScriptedPort>, mpsc::UnboundedReceiver<Opened>) {
    let (opened, receiver) = mpsc::unbounded_channel();
    (
        Arc::new(ScriptedPort {
            subscribe_errors: Mutex::default(),
            close_errors: Mutex::default(),
            opened,
            operations: Mutex::default(),
            head_failures: Mutex::default(),
            head_response: Mutex::new(Ok(json!({"history_version":0,"incarnation":"runner-one"}))),
            baseline_response: Mutex::new(None),
            results: Mutex::new(vec![]),
            result_failures: Mutex::new(0),
            result_refusal: Mutex::new(None),
            result_response: Mutex::new(None),
            catalog_status: Mutex::default(),
            catalog_receipts: Mutex::default(),
            on_catalog_status: Mutex::default(),
            message_senders: false,
            describe_cache: Default::default(),
            describe_calls: Mutex::new(0),
            describe_failures: Mutex::new(0),
            captured_result: None,
        }),
        receiver,
    )
}

#[tokio::test]
async fn forgotten_cursor_is_persisted_and_the_next_open_follows_live_and_reads_the_head() {
    use crate::subscription_hub::HeadSubscriptionStream;
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    // A cursor persisted before the runner restored its store.
    let stale = json!({"sub_index":0,"wal_seq":907});
    subscription.observation.lock().unwrap().latest.cursor = Some(stale.clone());
    subscription.flush(true).unwrap();
    assert_eq!(subscription.cursor().unwrap(), Some(stale));
    subscription.forget_cursor().unwrap();
    assert_eq!(subscription.cursor().unwrap(), None);
    assert_eq!(
        subscription.observation.lock().unwrap().persisted.cursor,
        None,
        "a core restart must not resume the refused cursor either"
    );
    subscription
        .open(subscription.cursor().unwrap())
        .await
        .unwrap();
    let (from, _sender) = opened.recv().await.unwrap();
    assert_eq!(from, json!("live"));
    assert_eq!(*port.operations.lock().unwrap(), vec!["subscribe", "head"]);
}

fn question(store: &AlfonsoCoreStore, id: &str, at: i64, fields: Value) {
    let mut input = json!({"requestID":id, "recipientKind":"user", "askerSessionID":"ses_observed",
        "question":"Which layout?", "askedAt":at});
    input
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    store
        .record(&serde_json::from_value(input).unwrap())
        .unwrap();
}

fn chat_port(declared: bool) -> Arc<ScriptedPort> {
    let (mut port, _) = port();
    Arc::get_mut(&mut port).unwrap().message_senders = declared;
    port
}

fn message_started(
    mid: &str,
    position: u64,
) -> cortexkit_role_llm_runner::subscribe::SubscribeEvent {
    serde_json::from_value(json!({"kind":"control", "cursor":{"position":position},
        "event":{"type":"message_started", "mid":mid}}))
    .unwrap()
}

fn chat_subscription(
    rt: &Arc<ManagerRuntime>,
    binding: &RunnerHeadBinding,
    port: &Arc<ScriptedPort>,
) -> RunnerHeadSubscription {
    RunnerHeadSubscription::new(
        rt,
        binding.clone(),
        port.clone(),
        rt.store.runner_head_observation(&binding.agent_id).unwrap(),
    )
}

async fn observe_run(subscription: &RunnerHeadSubscription, position: u64, kind: &str) {
    subscription
        .consume(
            serde_json::from_value(json!({
                "kind": "control", "cursor": {"opaque_position": position},
                "event": {"type": kind, "run_id": "activity-run", "reason": "completed"}
            }))
            .unwrap(),
        )
        .await
        .unwrap();
}

fn progress(position: u64) -> cortexkit_role_llm_runner::subscribe::SubscribeEvent {
    serde_json::from_value(json!({"kind":"control", "cursor":{"position":position}})).unwrap()
}

#[tokio::test]
async fn runner_head_replayed_controls_do_not_repeat_turn_stamps_or_leaks() {
    use std::sync::atomic::Ordering;
    let (scratch, store, mut binding) = fixture();
    binding.plan = json!({"senders":[{"module":"occipital"}]});
    store.record_runner_head_plan(&binding, 3).unwrap();
    let rt = runtime(store.clone(), scratch.path());
    let port = chat_port(true);
    question(&store, "replayed-question", 10, json!({}));
    let subscription = chat_subscription(&rt, &binding, &port);
    let frames: Vec<cortexkit_role_llm_runner::subscribe::SubscribeEvent> = vec![
        serde_json::from_value(json!({"kind":"control","cursor":{"position":1},"event":{"type":"run_started","run_id":"run-one"}})).unwrap(),
        message_started("chat-mid", 2),
        serde_json::from_value(json!({"kind":"control","cursor":{"position":3},"event":{"type":"run_finished","run_id":"run-one","reason":"completed"}})).unwrap(),
    ];
    for frame in &frames {
        subscription.consume(frame.clone()).await.unwrap();
    }
    subscription.consume(progress(4)).await.unwrap();
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .cursor,
        Some(json!({"position":3}))
    );
    assert_eq!(subscription.turn_complete_stamps.load(Ordering::Relaxed), 1);
    assert_eq!(
        health(&store, &binding)["rung2Counters"]["turnFinalQuestionsWithoutAsk"],
        1
    );
    // A crash loses pending progress, without running the graceful-drop flusher.
    {
        let mut state = subscription.observation.lock().unwrap();
        state.latest = state.persisted.clone();
    }
    drop(subscription);
    drop(rt);
    let restarted = runtime(store.clone(), scratch.path());
    let replay = chat_subscription(&restarted, &binding, &port);
    // After a restart the runtime has no in-memory record of which turns it already
    // handled, so only the persisted observation can stop the replay repeating effects.
    for frame in frames {
        replay.consume(frame).await.unwrap();
    }
    replay.consume(progress(4)).await.unwrap();
    assert_eq!(replay.turn_complete_stamps.load(Ordering::Relaxed), 0);
    assert_eq!(*port.results.lock().unwrap(), vec!["run-one"]);
    assert_eq!(
        health(&store, &binding)["rung2Counters"]["turnFinalQuestionsWithoutAsk"],
        1
    );
    assert!(store
        .get("replayed-question")
        .unwrap()
        .unwrap()
        .answer
        .is_none());
}

#[tokio::test]
async fn a_finished_run_the_runner_no_longer_knows_settles_and_the_stream_moves_on() {
    use std::sync::atomic::Ordering;
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let port = chat_port(true);
    let subscription = chat_subscription(&rt, &binding, &port);
    let finished = |run: &str, position: u64| {
        serde_json::from_value(json!({"kind":"control","cursor":{"position":position},
            "event":{"type":"run_finished","run_id":run,"reason":"completed"}}))
        .unwrap()
    };
    // The runner's per-run `unknown`: it holds no record of the run.
    *port.result_response.lock().unwrap() = Some(json!({"run_id":"run-gone","state":"unknown"}));
    subscription.consume(finished("run-gone", 1)).await.unwrap();
    let stored = store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(stored.cursor, Some(json!({"position":1})));
    assert_eq!(stored.last_finished_run.as_deref(), Some("run-gone"));
    // An explicit refusal naming an unknown run settles the same way.
    *port.result_refusal.lock().unwrap() = Some(ErrorBody::new(
        "unknown_run",
        "the session has no run 'run-refused'",
    ));
    subscription
        .consume(finished("run-refused", 2))
        .await
        .unwrap();
    let stored = store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(stored.cursor, Some(json!({"position":2})));
    assert_eq!(stored.last_finished_run.as_deref(), Some("run-refused"));
    assert_eq!(subscription.turn_complete_stamps.load(Ordering::Relaxed), 0);
    // A replay of the settled finish asks the runner nothing more.
    subscription
        .consume(finished("run-refused", 2))
        .await
        .unwrap();
    assert_eq!(
        *port.results.lock().unwrap(),
        vec!["run-gone", "run-refused"]
    );
}

#[tokio::test]
async fn a_finished_run_records_turn_end_on_the_first_result_read() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let port = chat_port(true);
    let subscription = chat_subscription(&rt, &binding, &port);
    let mut reads = Vec::new();
    for (index, (state, ended_without_control)) in [
        ("completed", true),
        ("max_steps", true),
        ("budget_exhausted", true),
        ("context_ceiling", true),
        ("cancelled", true),
        ("interrupted", true),
        ("error", true),
        ("transform_unavailable", true),
        ("runner_specific_stop", false),
    ]
    .into_iter()
    .enumerate()
    {
        let run = format!("run-{state}");
        let position = index as u64 + 1;
        let parsed: crate::llm_runner_consumer::LlmRunnerLineageRunState =
            serde_json::from_value(json!(state)).unwrap();
        assert_eq!(
            crate::llm_runner_consumer::run_state_has_ended(Some(parsed)),
            ended_without_control,
            "{state} without a run_finished control"
        );
        *port.result_response.lock().unwrap() = Some(json!({"run_id": run, "state": state}));
        let frame = serde_json::from_value(json!({"kind":"control","cursor":{"position":position},
            "event":{"type":"run_finished","run_id":run,"reason":state}}))
        .unwrap();
        subscription
            .consume(frame)
            .await
            .unwrap_or_else(|error| panic!("first run.result read for {state}: {error}"));
        let stored = store.runner_head_observation(&binding.agent_id).unwrap();
        assert_eq!(stored.last_finished_run.as_deref(), Some(run.as_str()));
        assert_eq!(
            stored.turn_end.as_ref().map(|end| end.run_id.as_str()),
            Some(run.as_str()),
            "turn-end effects were skipped for {state}"
        );
        reads.push(run);
        assert_eq!(*port.results.lock().unwrap(), reads);
    }
}

#[tokio::test]
async fn a_finished_run_whose_result_keeps_failing_settles_after_the_attempt_cap() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let port = chat_port(true);
    let subscription = chat_subscription(&rt, &binding, &port);
    let finished = || {
        serde_json::from_value(json!({"kind":"control","cursor":{"position":1},
            "event":{"type":"run_finished","run_id":"run-stuck","reason":"completed"}}))
        .unwrap()
    };
    *port.result_failures.lock().unwrap() = usize::MAX;
    for _ in 1..FINISHED_RESULT_ATTEMPTS {
        assert!(subscription.consume(finished()).await.is_err());
        assert_eq!(
            store
                .runner_head_observation(&binding.agent_id)
                .unwrap()
                .cursor,
            None,
            "a failure that may still clear must hold the stream at this finish"
        );
    }
    subscription.consume(finished()).await.unwrap();
    let stored = store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(stored.cursor, Some(json!({"position":1})));
    assert_eq!(stored.last_finished_run.as_deref(), Some("run-stuck"));
    assert_eq!(
        port.results.lock().unwrap().len(),
        FINISHED_RESULT_ATTEMPTS as usize
    );
}

/// An attach claims the head's residence under the head's refresh lock, so
/// it can't land while a refresh of that head composes for the old
/// session. A refresh that starts after the claim is refused as moved and
/// leaves the binding as it was.
#[tokio::test]
async fn an_attach_waits_for_its_heads_refresh_and_a_later_refresh_is_refused_as_moved() {
    let (scratch, store, binding) = fixture_on_runner("pi", "pi-runner");
    // The registration the runner's session claims under, so the store
    // lets that session take the residence over.
    rusqlite::Connection::open(scratch.path().join("core.sqlite"))
        .unwrap()
        .execute(
            "UPDATE agent SET residence_address_json=json_set(residence_address_json,
             '$.registration_id','runner:pi-runner:ses_attached') WHERE agent_id=?1",
            [&binding.agent_id],
        )
        .unwrap();
    let rt = runtime(store.clone(), scratch.path());
    let session = || {
        let residence = store
            .get_agent_row(&binding.agent_id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        movable_session(&binding.agent_id, &residence).unwrap().1
    };
    let refreshing = crate::runner_head_refresh::head_lock(&binding.agent_id).await;
    let attach = rt.claim_attached_head(
        "pi-runner",
        "ses_attached",
        scratch.path(),
        "project-head-observed",
    );
    tokio::pin!(attach);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), &mut attach)
            .await
            .is_err(),
        "the claim must wait for the head's refresh"
    );
    assert_eq!(session(), "ses_observed");
    drop(refreshing);
    let (agent, claimed) = tokio::time::timeout(std::time::Duration::from_secs(5), attach)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(agent, binding.agent_id);
    drop(claimed);
    assert_eq!(session(), "ses_attached");
    let error = rt
        .runner_head_refresh(json!({"agent_id": binding.agent_id}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "runner_head_scope_mismatch");
    assert_eq!(
        store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .unwrap(),
        binding
    );
}

#[tokio::test]
async fn runner_head_live_control_replay_preserves_activity_and_turn_effects() {
    use std::sync::atomic::Ordering;
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let port = chat_port(true);
    let subscription = chat_subscription(&rt, &binding, &port);
    let frame = |kind: &str, run: &str, position: u64| {
        serde_json::from_value(json!({"kind":"control","cursor":{"position":position},
            "event":{"type":kind,"run_id":run,"reason":"completed"}}))
        .unwrap()
    };
    for (run, position) in [("run-one", 1), ("run-two", 3)] {
        subscription
            .consume(frame("run_started", run, position))
            .await
            .unwrap();
        subscription
            .consume(frame("run_finished", run, position + 1))
            .await
            .unwrap();
    }
    subscription
        .consume(frame("run_started", "run-three", 5))
        .await
        .unwrap();
    // Make a clock reset observable without relying on sleeps or millisecond timing.
    {
        let mut state = subscription.observation.lock().unwrap();
        state.latest.observed_at_ms = Some(10);
    }
    for event in [
        frame("run_started", "run-one", 1),
        frame("run_finished", "run-one", 2),
        frame("run_started", "run-three", 5),
        serde_json::from_value(json!({"kind":"control","cursor":{"position":6},
            "event":{"type":"tool_started","mid":"m","tool_call_id":"c","tool_name":"bash","arguments":"{}","run_id":"run-three"}})).unwrap(),
        serde_json::from_value(json!({"kind":"display","event":{"type":"display_reset"}})).unwrap(),
    ] {
        subscription.consume(event).await.unwrap();
        let reading = subscription.observation.lock().unwrap().latest.clone();
        assert_eq!(reading.busy, Some(true));
        assert_eq!(reading.current_run.as_deref(), Some("run-three"));
        assert_eq!(reading.observed_at_ms, Some(10));
    }
    subscription
        .consume(frame("run_finished", "run-three", 7))
        .await
        .unwrap();
    subscription.flush_observation(true).unwrap();
    drop(subscription);
    // The finished-run fences survive losing the in-memory subscription.
    let replay = chat_subscription(&rt, &binding, &port);
    let before = replay.observation.lock().unwrap().latest.clone();
    for run in ["run-one", "run-two", "run-three"] {
        replay.consume(frame("run_started", run, 1)).await.unwrap();
        replay.consume(frame("run_finished", run, 2)).await.unwrap();
        let after = replay.observation.lock().unwrap().latest.clone();
        assert_eq!(after.busy, before.busy);
        assert_eq!(after.current_run, before.current_run);
        assert_eq!(after.observed_at_ms, before.observed_at_ms);
        assert_eq!(after.last_finished_run, before.last_finished_run);
        assert_eq!(after.recent_finished_runs, before.recent_finished_runs);
    }
    assert_eq!(replay.turn_complete_stamps.load(Ordering::Relaxed), 0);
    assert_eq!(
        *port.results.lock().unwrap(),
        ["run-one", "run-two", "run-three"]
    );
}

#[tokio::test]
async fn runner_head_live_replayed_start_cannot_overwrite_terminal_head_read() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store, scratch.path());
    let port = chat_port(false);
    *port.head_response.lock().unwrap() =
        Ok(json!({"history_version":1,"incarnation":"runner-one",
        "last_run_state":{"run_id":"run-ended","state":"completed"}}));
    let subscription = chat_subscription(&rt, &binding, &port);
    let before = subscription.reconcile_activity().await.unwrap();
    for kind in ["run_started", "run_finished"] {
        subscription
            .consume(
                serde_json::from_value(json!({"kind":"control","cursor":{"kind":kind},
            "event":{"type":kind,"run_id":"run-ended","reason":"completed"}}))
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            subscription.observation.lock().unwrap().latest.busy,
            Some(false)
        );
    }
    assert_eq!(before.busy, Some(false));
    assert_eq!(
        *port.results.lock().unwrap(),
        ["run-ended"],
        "the finish still needs its result effects"
    );
}

#[tokio::test]
async fn runner_head_live_replay_history_is_bounded() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store, scratch.path());
    let port = chat_port(false);
    let subscription = chat_subscription(&rt, &binding, &port);
    for position in 1..=12 {
        let frame = serde_json::from_value(json!({"kind":"control","cursor":{"position":position},
            "event":{"type":"run_finished","run_id":format!("run-{position}"),"reason":"completed"}})).unwrap();
        subscription.consume(frame).await.unwrap();
    }
    let reading = subscription.observation.lock().unwrap().latest.clone();
    assert_eq!(reading.last_finished_run.as_deref(), Some("run-12"));
    assert_eq!(
        reading.recent_finished_runs,
        (4..12).map(|n| format!("run-{n}")).collect::<Vec<_>>()
    );
}

/// Every live head has a subscription for as long as it lives.
#[tokio::test]
async fn runner_head_subscription_keeps_no_plan_body() {
    const VALUES: usize = 64 * 1024;
    let (scratch, store, mut binding) = fixture();
    binding.plan["padding"] = Value::Array(vec![Value::Null; VALUES]);
    store.record_runner_head_plan(&binding, 3).unwrap();
    let binding = store
        .runner_head_binding(&binding.agent_id)
        .unwrap()
        .unwrap();
    assert!(binding.plan["padding"].is_array());
    let rt = runtime(store, scratch.path());
    let (result, kept) = crate::test_heap::retained_heap_bytes(|| {
        rt.reconcile_runner_head_subscriptions(&mut Default::default())
    });
    result.unwrap();
    let hub = rt.subscription_hub();
    assert!(hub.has_task_lifecycle_subscription(&subscription_key(&binding)));
    assert!(
        kept < VALUES * std::mem::size_of::<Value>() / 2,
        "a new subscription kept {kept} bytes"
    );
    hub.stop_subscription(&subscription_key(&binding));
}

#[tokio::test]
async fn runner_head_unchanged_reconcile_uses_one_narrow_read() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _opened) = port();
    rt.ensure_runner_head_subscription(binding.clone(), port)
        .unwrap();
    let before = store.connection_access_call_count();
    rt.reconcile_runner_head_subscriptions(&mut Default::default())
        .unwrap();
    assert_eq!(store.connection_access_call_count() - before, 1);
    let hub = rt.subscription_hub();
    assert_eq!(hub.active_subscriptions(), 1);
    assert!(hub.has_task_lifecycle_subscription(&subscription_key(&binding)));
    hub.stop_subscription(&subscription_key(&binding));
}

#[tokio::test]
async fn runner_head_control_eligibility_uses_no_store_access() {
    use crate::subscription_hub::{
        HeadSubscriptionStream, SubscriptionConsumer, SubscriptionEligibility,
    };
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let port = chat_port(false);
    let subscription = Arc::new(chat_subscription(&rt, &binding, &port));
    let before = store.connection_access_call_count();
    for _ in 0..100 {
        assert!(matches!(
            subscription.subscription_context(""),
            SubscriptionEligibility::Ready(_)
        ));
    }
    assert_eq!(store.connection_access_call_count(), before);
    let hub = rt.subscription_hub();
    hub.ensure_task_lifecycle_subscription(&subscription_key(&binding), subscription.clone());
    hub.retain_runner_head_subscriptions(&Default::default());
    assert!(matches!(
        subscription.subscription_context(""),
        SubscriptionEligibility::Ineligible
    ));
    assert_eq!(store.connection_access_call_count(), before);
    assert!(subscription.cursor().unwrap().is_none());
}

#[tokio::test]
async fn runner_head_unchanged_forced_reconcile_does_not_write() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let port = chat_port(false);
    let subscription = chat_subscription(&rt, &binding, &port);
    subscription.reconcile_activity().await.unwrap();
    let before = store.writer_access_call_count();
    for _ in 0..5 {
        subscription.reconcile_activity().await.unwrap();
    }
    assert_eq!(store.writer_access_call_count(), before);
    assert_eq!(port.operations.lock().unwrap().as_slice(), ["head"; 6]);
}

#[tokio::test(start_paused = true)]
async fn runner_head_repeated_attach_replay_close_backs_off_without_rewriting_unchanged_state() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    let subscription = Arc::new(chat_subscription(&rt, &binding, &port));
    observe_run(&subscription, 1, "run_started").await;
    rt.subscription_hub()
        .ensure_task_lifecycle_subscription(&subscription_key(&binding), subscription.clone());
    let (from, mut sender) = opened.recv().await.unwrap();
    assert_eq!(from, json!({"opaque_position":1}));
    let before = store.writer_access_call_count();
    let base_delays = [
        200, 400, 800, 1600, 3200, 6400, 12800, 25600, 51200, 60000, 60000,
    ];
    for (attempt, base_ms) in base_delays.into_iter().enumerate() {
        send(&sender, 1, 1, "run_started", "activity-run");
        drop(sender);
        // Paused time advances the reconnect timer without measuring elapsed
        // wall time. Opening the next stream proves the previous one drained.
        let (from, next_sender) = opened.recv().await.unwrap();
        sender = next_sender;
        assert_eq!(from, json!({"opaque_position":1}));
        let delays = rt.subscription_hub().retry_delays_for_test();
        assert_eq!(delays.len(), attempt + 1);
        let delay_ms = delays[attempt].as_millis();
        assert!(
            (base_ms * 80 / 100..=base_ms * 120 / 100).contains(&delay_ms),
            "attempt {attempt}: expected jitter around {base_ms}ms, got {delay_ms}ms"
        );
        // A zero writer-access delta is stronger than counting row updates:
        // the unchanged replay never even asks for a writer connection.
        assert_eq!(store.writer_access_call_count(), before);
    }
    assert_eq!(
        port.operations.lock().unwrap().as_slice(),
        ["subscribe"; 12]
    );
    send(&sender, 1, 2, "run_started", "new-run");
    drop(sender);
    let (from, sender) = opened.recv().await.unwrap();
    assert_eq!(from, json!({"opaque_position":2}));
    let delays = rt.subscription_hub().retry_delays_for_test();
    assert_eq!(delays.len(), 12);
    assert!((160..=240).contains(&delays[11].as_millis()));
    assert!(store.writer_access_call_count() > before);
    rt.subscription_hub()
        .stop_subscription_and_wait(&subscription_key(&binding))
        .await;
    drop(sender);
}

#[tokio::test(start_paused = true)]
async fn open_transient_1113_subscribe_refusals_reconnect_with_the_same_cursor() {
    use crate::broca_open_transient_samples::{refusal, READ};
    for bytes in [READ.before, READ.after] {
        let (scratch, store, binding) = fixture_on_runner("broca", "broca");
        let rt = runtime(store.clone(), scratch.path());
        let (port, mut opened) = port();
        port.close_errors.lock().unwrap().push_back(refusal(bytes));
        let subscription = Arc::new(chat_subscription(&rt, &binding, &port));
        observe_run(&subscription, 1, "run_started").await;
        rt.subscription_hub()
            .ensure_task_lifecycle_subscription(&subscription_key(&binding), subscription.clone());
        let (from, sender) = opened.recv().await.unwrap();
        assert_eq!(from, json!({"opaque_position":1}));
        drop(sender);
        let (from, sender) = opened.recv().await.unwrap();
        assert_eq!(
            from,
            json!({"opaque_position":1}),
            "an open refusal does not expire the cursor"
        );
        assert_eq!(rt.subscription_hub().retry_delays_for_test().len(), 1);
        assert!(store
            .inbox_pending_signals(&prefrontal_core_store::inbox::InboxTarget::Head(
                binding.agent_id.clone()
            ))
            .unwrap()
            .is_empty());
        rt.subscription_hub()
            .stop_subscription_and_wait(&subscription_key(&binding))
            .await;
        drop(sender);
    }
}

#[tokio::test]
async fn runner_head_progress_is_throttled_but_state_changes_persist_immediately() {
    use crate::subscription_hub::HeadSubscriptionStream;
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let port = chat_port(false);
    let subscription = chat_subscription(&rt, &binding, &port);
    let before = store.connection_access_call_count();
    let writes_before = store.writer_access_call_count();
    for position in 1..=20 {
        subscription.consume(progress(position)).await.unwrap();
    }
    // Twenty progress events persist once: one reader-side comparison,
    // then one write.
    assert_eq!(store.writer_access_call_count() - writes_before, 1);
    assert_eq!(store.connection_access_call_count() - before, 2);
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .cursor,
        Some(json!({"position":1}))
    );
    assert_eq!(subscription.cursor().unwrap(), Some(json!({"position":20})));
    observe_run(&subscription, 21, "run_started").await;
    let reading = store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(reading.busy, Some(true));
    assert_eq!(reading.cursor, Some(json!({"opaque_position":21})));
    subscription.consume(progress(22)).await.unwrap();
    // A change to the cursor alone waits for the cursor interval, not the
    // one-second interval other changes use. Advance only the persistence
    // clock; run activity timestamps remain real wall time.
    subscription.observation.lock().unwrap().last_write =
        Some(std::time::Instant::now() - OBSERVATION_SAVE_INTERVAL);
    subscription.flush(false).unwrap();
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .cursor,
        Some(json!({"opaque_position":21}))
    );
    subscription.observation.lock().unwrap().last_write =
        Some(std::time::Instant::now() - CURSOR_SAVE_INTERVAL);
    subscription.flush(false).unwrap();
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .cursor,
        Some(json!({"position":22}))
    );
    observe_run(&subscription, 23, "run_finished").await;
    let reading = store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(reading.busy, Some(false));
    assert_eq!(reading.last_finished_run.as_deref(), Some("activity-run"));
    assert_eq!(reading.cursor, Some(json!({"opaque_position":23})));
    subscription.consume(progress(24)).await.unwrap();
    drop(subscription);
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .cursor,
        Some(json!({"position":24}))
    );
}

#[tokio::test]
async fn runner_head_pending_progress_flushes_on_stream_close_and_stop() {
    use crate::subscription_hub::HeadSubscriptionStream;
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    let subscription = Arc::new(chat_subscription(&rt, &binding, &port));
    rt.subscription_hub()
        .ensure_task_lifecycle_subscription(&subscription_key(&binding), subscription.clone());
    let (_, sender) = next_open(&mut opened).await;
    send(&sender, 1, 1, "run_started", "run-two");
    wait_cursor(&store, &binding, 1).await;
    for seq in 2..=3 {
        sender
            .send(
                serde_json::to_vec(
                    &json!({"kind":"control","seq":seq,"cursor":{"opaque_position":seq}}),
                )
                .unwrap(),
            )
            .unwrap();
    }
    drop(sender);
    let (from, sender) = next_open(&mut opened).await;
    assert_eq!(from, json!({"opaque_position":3}));
    wait_cursor(&store, &binding, 3).await;
    sender
        .send(
            serde_json::to_vec(&json!({"kind":"control","seq":1,"cursor":{"opaque_position":4}}))
                .unwrap(),
        )
        .unwrap();
    wait_cursor(&store, &binding, 4).await;
    sender
        .send(
            serde_json::to_vec(&json!({"kind":"control","seq":2,"cursor":{"opaque_position":5}}))
                .unwrap(),
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while subscription.cursor().unwrap() != Some(json!({"opaque_position":5})) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    rt.subscription_hub()
        .stop_subscription_and_wait(&subscription_key(&binding))
        .await;
    wait_cursor(&store, &binding, 5).await;
}

struct PeerReceipt {
    store: Arc<AlfonsoCoreStore>,
    sent: Mutex<Vec<String>>,
    at: i64,
}

impl crate::inbox::scheduler::InboxAdapter for PeerReceipt {
    fn wire_request(&self, _: &prefrontal_core_store::inbox::InboxAttempt, bytes: &[u8]) -> Value {
        json!({"prompt": String::from_utf8_lossy(bytes)})
    }

    fn send(&self, attempt: &prefrontal_core_store::inbox::InboxAttempt) {
        self.sent.lock().unwrap().push(attempt.attempt_id.clone());
        self.store
            .inbox_receipt(
                &attempt.attempt_id,
                &prefrontal_core_store::inbox::ReceiptOutcome::Landed,
                self.at,
            )
            .unwrap();
    }
}

fn low_peer_scheduler(
    rt: &Arc<ManagerRuntime>,
    binding: &RunnerHeadBinding,
    at: i64,
) -> (
    crate::inbox::scheduler::InboxScheduler,
    Arc<PeerReceipt>,
    String,
) {
    use crate::inbox::scheduler::{InboxScheduler, SessionActivityObserver};

    rt.store
        .register_inbox_test_head("head-peer", "opencode", "ses_peer")
        .unwrap();
    assert_eq!(
        crate::agent_registry_ops::queue_peer_delivery(
            &rt.store,
            &binding.agent_id,
            "pm_activity",
            None,
            None,
            true,
            "peer",
            Some("head-peer"),
            None,
            "A low-urgency peer update",
            "low",
        )
        .unwrap(),
        "queued"
    );
    let entries = rt
        .store
        .inbox_listing(&binding.agent_id, at)
        .unwrap()
        .entries;
    let item = &entries
        .iter()
        .find(|entry| entry.item.family == "peer_message")
        .expect("the peer message is pending in the inbox")
        .item;
    assert_eq!(item.source["urgency"], "low");
    assert!(at - item.source["sent_at_ms"].as_i64().unwrap() < 3_600_000);
    let receipt = Arc::new(PeerReceipt {
        store: rt.store.clone(),
        sent: Mutex::default(),
        at,
    });
    let activity = &rt.core_ctx.session_activity;
    let scheduler = InboxScheduler::new(
        rt.store.clone(),
        Arc::new(SessionActivityObserver::new(activity.clone())),
        Arc::new(crate::inbox::family_a::CoreTemplates::new(rt.store.clone())),
        Arc::new(crate::inbox::family_c::PeerReadiness::new(
            rt.store.clone(),
            activity.clone(),
        )),
    )
    .with_adapter(
        crate::inbox::scheduler::TargetKind::Head,
        crate::inbox::runner_head::RUNNER_HEAD_ADAPTER,
        receipt.clone(),
    );
    (scheduler, receipt, item.item_id.clone())
}

#[tokio::test]
async fn runner_head_activity_delivers_low_peer_after_run_has_been_idle_over_a_minute() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _opened) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    observe_run(&subscription, 1, "run_started").await;
    observe_run(&subscription, 2, "run_finished").await;
    let ended_at = store
        .runner_head_observation(&binding.agent_id)
        .unwrap()
        .observed_at_ms
        .unwrap();
    let (scheduler, receipt, item_id) = low_peer_scheduler(&rt, &binding, ended_at + 60_001);

    assert_eq!(scheduler.run_pass(ended_at + 59_999).unwrap().sent, 0);
    assert_eq!(
        store.inbox_get(&item_id).unwrap().unwrap().state,
        cortexkit_role_agent_inbox::read::ItemState::Pending
    );
    let arrival = store.inbox_get(&item_id).unwrap().unwrap().created_at_ms;
    let quiet_since = ended_at.max(arrival);
    assert_eq!(scheduler.run_pass(quiet_since + 59_999).unwrap().sent, 0);
    assert_eq!(scheduler.run_pass(quiet_since + 60_000).unwrap().sent, 1);
    assert_eq!(receipt.sent.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn runner_head_activity_keeps_low_peer_pending_during_an_active_run() {
    use crate::session_activity::SessionActivity;

    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _opened) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    observe_run(&subscription, 1, "run_started").await;
    let started_at = store
        .runner_head_observation(&binding.agent_id)
        .unwrap()
        .observed_at_ms
        .unwrap();
    let now = started_at + 60_001;
    let (scheduler, receipt, item_id) = low_peer_scheduler(&rt, &binding, now);

    assert_eq!(
        rt.core_ctx.session_activity.get(&binding.native_session),
        Some((SessionActivity::Busy, started_at)),
        "an active runner must be known busy, not unknown"
    );
    assert_eq!(scheduler.run_pass(now).unwrap().sent, 0);
    assert!(receipt.sent.lock().unwrap().is_empty());
    assert_eq!(
        store.inbox_get(&item_id).unwrap().unwrap().state,
        cortexkit_role_agent_inbox::read::ItemState::Pending
    );
}

#[tokio::test]
async fn runner_head_activity_reports_busy_and_idle_in_fleet_status() {
    let (scratch, store, binding) = fixture();
    let project_id = store
        .get_agent_row(&binding.agent_id)
        .unwrap()
        .unwrap()
        .project_id
        .unwrap();
    store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark": "1", "last_success_ms": 1, "lag_ms": 0,
                "projects": [{"project_id": project_id, "workspace_id": null,
                    "roots": [binding.project_root]}]
            }))
            .unwrap(),
        )
        .unwrap();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _opened) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    for (position, kind, expected) in [(1, "run_started", "busy"), (2, "run_finished", "idle")] {
        observe_run(&subscription, position, kind).await;
        let observed_at = store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .observed_at_ms
            .unwrap();
        rt.fleet_view().refresh_now().await;
        assert_eq!(
            rt.fleet_view().snapshot().status(),
            &crate::fleet_status::Readiness::Ready
        );
        let rows = rt.fleet_view().snapshot().full_rows();
        let head = rows
            .iter()
            .find(|row| row["agentId"] == binding.agent_id)
            .expect("runner head appears in fleet.status");
        assert_eq!(head["activity"], expected);
        assert_eq!(head["activityAtMs"], observed_at);
    }
}

#[tokio::test]
async fn runner_head_activity_is_seeded_from_stored_observation_after_restart() {
    use crate::session_activity::SessionActivity;

    for (busy, expected) in [
        (true, SessionActivity::Busy),
        (false, SessionActivity::Idle),
    ] {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store.clone(), scratch.path());
        let at = 1_700_000_000_000;
        let observation = prefrontal_core_store::runner_head::RunnerHeadObservation {
            busy: Some(busy),
            observed_at_ms: Some(at),
            ..Default::default()
        };
        assert!(store
            .record_runner_head_observation(&binding, &observation)
            .unwrap());
        drop(rt);
        drop(store);

        let reopened = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "runner-head-observation",
                scratch.path().join("core.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        let rt = runtime(reopened, scratch.path());
        let activity = &rt.core_ctx.session_activity;
        assert_eq!(activity.get(&binding.native_session), None);
        rt.reconcile_runner_head_subscriptions(&mut Default::default())
            .unwrap();
        assert_eq!(
            activity.get(&binding.native_session),
            Some((expected, at)),
            "seed the residence session with the stored time, not the restart time"
        );
        rt.subscription_hub()
            .stop_subscription_and_wait(&subscription_key(&binding))
            .await;
    }
}

#[tokio::test]
async fn broca_contract_0748_runner_head_run_following() {
    use crate::broca_contract_0748_fixtures as samples;
    for &(_, bytes, _) in samples::FINISH {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store.clone(), scratch.path());
        let (mut port, _) = port();
        Arc::get_mut(&mut port).unwrap().captured_result = Some(bytes);
        let run = samples::run_id(bytes);
        let frame = serde_json::from_value(json!({"kind":"control", "cursor":{"position":1},
            "event":{"type":"run_finished", "run_id":run, "reason":"completed"}}))
        .unwrap();
        chat_subscription(&rt, &binding, &port)
            .consume(frame)
            .await
            .unwrap();
        let reading = store.runner_head_observation(&binding.agent_id).unwrap();
        assert_eq!(reading.busy, Some(false));
        assert_eq!(reading.last_finished_run.as_deref(), Some(run.as_str()));
    }
}

#[tokio::test]
async fn kimi_limit_runner_head_samples_finish_once_and_queue_account_waits() {
    use crate::llm_runner_consumer::kimi_limit_tests::PAIRS;
    for scenario in PAIRS.chunks_exact(2) {
        for bytes in [scenario[1].0, scenario[1].1] {
            let envelope: Value = serde_json::from_slice(bytes).unwrap();
            let run = envelope["result"]["run_id"].as_str().unwrap();
            let (scratch, store, binding) = fixture_on_runner("broca", "broca");
            let rt = runtime(store.clone(), scratch.path());
            let (mut port, _) = port();
            Arc::get_mut(&mut port).unwrap().captured_result = Some(bytes);
            let decoded = port.result(run).await.unwrap();
            assert_eq!(
                decoded.state,
                crate::llm_runner_consumer::LlmRunnerLineageRunState::Error
            );
            assert_eq!(
                serde_json::to_value(&decoded).unwrap()["error"],
                envelope["result"]["error"]
            );
            port.results.lock().unwrap().clear();
            let subscription = chat_subscription(&rt, &binding, &port);
            for position in [1, 2] {
                let frame = serde_json::from_value(
                    json!({"kind":"control", "cursor":{"position":position},
                    "event":{"type":"run_finished", "run_id":run, "reason":"error"}}),
                )
                .unwrap();
                subscription.consume(frame).await.unwrap();
            }
            let reading = store.runner_head_observation(&binding.agent_id).unwrap();
            assert_eq!(reading.busy, Some(false));
            assert_eq!(reading.last_finished_run.as_deref(), Some(run));
            assert_eq!(*port.results.lock().unwrap(), vec![run.to_string()]);
            assert_eq!(
                subscription
                    .turn_complete_stamps
                    .load(std::sync::atomic::Ordering::Relaxed),
                0
            );
            assert!(port.operations.lock().unwrap().is_empty());
            let pending = store
                .inbox_pending_signals(&prefrontal_core_store::inbox::InboxTarget::Head(
                    binding.agent_id.clone(),
                ))
                .unwrap()
                .into_iter()
                .map(|signal| store.inbox_get(&signal.item_id).unwrap().unwrap())
                .collect::<Vec<_>>();
            let is_wait = envelope["result"]["error"]["provider_code"]
                .as_str()
                .is_some_and(cortexkit_role_llm_runner::errors::is_account_wait);
            assert_eq!(pending.len(), usize::from(is_wait));
            if is_wait {
                assert_eq!(
                    pending[0].notice.attention,
                    cortexkit_role_agent_inbox::post::Attention::Wake
                );
                let error = &envelope["result"]["error"];
                if let Some(delay) = crate::routing_wait::runner_retry_after_ms(error) {
                    assert_eq!(
                        pending[0].notice.deliver_after_ms,
                        Some((pending[0].created_at_ms + delay) as u64)
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn account_continue_runner_head_samples_keep_error_and_finish_once() {
    use crate::broca_account_continue_samples as samples;
    for sample in samples::SAMPLES {
        let (scratch, store, binding) = fixture_on_runner("broca", "broca");
        let rt = runtime(store.clone(), scratch.path());
        let (mut port, _) = port();
        Arc::get_mut(&mut port).unwrap().captured_result = Some(Box::leak(
            samples::response(sample.result).into_boxed_slice(),
        ));
        sample.assert_result(&port.result("r1").await.unwrap());
        port.results.lock().unwrap().clear();
        let subscription = chat_subscription(&rt, &binding, &port);
        for position in [1, 2] {
            let frame =
                serde_json::from_value(json!({"kind":"control", "cursor":{"position":position},
                "event":{"type":"run_finished", "run_id":"r1", "reason":"error"}}))
                .unwrap();
            subscription.consume(frame).await.unwrap();
        }
        let reading = store.runner_head_observation(&binding.agent_id).unwrap();
        assert_eq!(reading.busy, Some(false));
        assert_eq!(reading.last_finished_run.as_deref(), Some("r1"));
        assert_eq!(*port.results.lock().unwrap(), vec!["r1".to_string()]);
        assert!(port.operations.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn runner_head_user_message_with_open_question_sends_no_ride() {
    for harness in ["opencode", "pi"] {
        let (scratch, store, mut binding) = fixture_on_runner(harness, "thalamus-harness");
        binding.plan = json!({"senders":[{"module":"occipital"}]});
        store.record_runner_head_plan(&binding, 3).unwrap();
        let rt = runtime(store.clone(), scratch.path());
        let port = chat_port(true);
        question(&store, "still-open", 10, json!({}));

        chat_subscription(&rt, &binding, &port)
            .consume(message_started("m-app", 1))
            .await
            .unwrap();

        assert!(store
            .get("still-open")
            .unwrap()
            .unwrap()
            .answered_at
            .is_none());
        assert_eq!(
            *port.describe_calls.lock().unwrap(),
            0,
            "chat must not look up a question reminder"
        );
        assert!(port.operations.lock().unwrap().is_empty());
    }
}

struct ChatPushLookup;

impl crate::callosum_consumer::PushTargetsLookup for ChatPushLookup {
    fn read(&self) -> crate::callosum_consumer::PushTargetsLookupFuture<'_> {
        use crate::callosum_consumer::{
            PushDeviceReadResult, PushDeviceRoute, PushRouteEnvironment, PushTarget,
        };
        Box::pin(async {
            Ok(vec![PushTarget {
                fingerprint: "test-fingerprint".into(),
                name: "test-phone".into(),
                target_x25519_pubkey_hex: "11".repeat(32),
                push: PushDeviceReadResult::Ready {
                    push_seal_pubkey:
                        "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a".into(),
                    routes: vec![PushDeviceRoute {
                        environment: PushRouteEnvironment::Sandbox,
                        platform_token: "test-token".into(),
                    }],
                },
            }])
        })
    }
}

#[derive(Default)]
struct ChatPushTransport(Mutex<Vec<crate::push_sender::PushKind>>);

impl crate::push_sender::PushTransport for ChatPushTransport {
    fn submit<'a>(
        &'a self,
        submission: crate::push_sender::PushSubmission,
    ) -> crate::push_sender::PushFuture<'a, Value> {
        self.0.lock().unwrap().push(submission.kind);
        Box::pin(async { json!({"ok":true}) })
    }
}

#[tokio::test]
async fn runner_head_chat_reply_keeps_the_question_push_visible() {
    use crate::push_sender::PushKind;
    let (scratch, store, mut binding) = fixture();
    binding.plan = json!({"senders":[{"module":"thalamus-harness"}]});
    store.record_runner_head_plan(&binding, 3).unwrap();
    let mut rt = runtime(store.clone(), scratch.path());
    let transport = Arc::new(ChatPushTransport::default());
    Arc::get_mut(&mut rt)
        .unwrap()
        .configure_push_sender_transport_for_test(Arc::new(ChatPushLookup), transport.clone());
    crate::runtime_tests::others::push_auth::configure_lab_sender(
        rt.push_auth(),
        &["test-fingerprint"],
    );
    let now = crate::clock::now_ms();
    question(&store, "push", now - 10, json!({}));
    rt.push_ask(
        &store.get("push").unwrap().unwrap(),
        PushKind::Delivery,
        now - 10,
        now,
    )
    .await;
    assert_eq!(*transport.0.lock().unwrap(), vec![PushKind::Delivery]);
    let port = chat_port(true);
    let subscription = chat_subscription(&rt, &binding, &port);
    subscription
        .consume(message_started("m-push", 1))
        .await
        .unwrap();
    subscription
        .consume(message_started("m-push", 2))
        .await
        .unwrap();
    assert_eq!(*transport.0.lock().unwrap(), vec![PushKind::Delivery]);
}

async fn next_open(receiver: &mut mpsc::UnboundedReceiver<Opened>) -> Opened {
    tokio::time::timeout(Duration::from_secs(3), receiver.recv())
        .await
        .expect("head subscription opens")
        .unwrap()
}

fn send(sender: &mpsc::UnboundedSender<Vec<u8>>, seq: u64, position: u64, kind: &str, run: &str) {
    sender.send(serde_json::to_vec(&json!({"kind":"control", "seq":seq,
        "cursor":{"opaque_position":position}, "event":{"type":kind,"run_id":run,"reason":"completed"},
    })).unwrap()).unwrap();
}

async fn wait_cursor(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding, position: u64) {
    // A change to the cursor alone may wait CURSOR_SAVE_INTERVAL to be saved.
    tokio::time::timeout(CURSOR_SAVE_INTERVAL + Duration::from_secs(3), async {
        loop {
            if store
                .runner_head_observation(&binding.agent_id)
                .unwrap()
                .cursor
                == Some(json!({"opaque_position":position}))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("head subscription ingests the control cursor");
}

fn health(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding) -> Value {
    store
        .board_agent_health(&binding.agent_id)
        .unwrap()
        .health_block
        .unwrap()
}

const BOUNDARY_A: &str = "run_000000000000000000000001";
const BOUNDARY_B: &str = "run_000000000000000000000002";

fn boundary_frames() -> Vec<Vec<u8>> {
    include_str!("../../../../test-vectors/thalamus-run-boundary-v1/frames.jsonl")
        .lines()
        .map(|line| line.as_bytes().to_vec())
        .collect()
}

fn with_seq(bytes: &[u8], seq: u64) -> Vec<u8> {
    let mut frame: Value = serde_json::from_slice(bytes).unwrap();
    frame["seq"] = json!(seq);
    serde_json::to_vec(&frame).unwrap()
}

async fn wait_boundary_cursor(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding, bytes: &[u8]) {
    let frame: Value = serde_json::from_slice(bytes).unwrap();
    // A change to the cursor alone may wait CURSOR_SAVE_INTERVAL to be saved.
    tokio::time::timeout(CURSOR_SAVE_INTERVAL + Duration::from_secs(5), async {
        loop {
            if store
                .runner_head_observation(&binding.agent_id)
                .unwrap()
                .cursor
                == Some(frame["cursor"].clone())
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the exact per-frame WAL cursor is persisted");
}

async fn thalamus_boundary(restart: bool, fail_result: bool) {
    let (scratch, mut store, binding) = fixture();
    let mut rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    let mut subscription = Arc::new(chat_subscription(&rt, &binding, &port));
    subscription
        .consume(
            serde_json::from_value(json!({"kind":"control","cursor":{"opaque_position":50},
        "event":{"type":"run_started","run_id":BOUNDARY_A}}))
            .unwrap(),
        )
        .await
        .unwrap();
    rt.subscription_hub()
        .ensure_task_lifecycle_subscription(&subscription_key(&binding), subscription.clone());
    let (_, mut sender) = next_open(&mut opened).await;
    let frames = boundary_frames();
    for bytes in &frames[..5] {
        sender.send(bytes.clone()).unwrap();
    }
    wait_boundary_cursor(&store, &binding, &frames[4]).await;
    if restart {
        rt.subscription_hub()
            .stop_subscription_and_wait(&subscription_key(&binding))
            .await;
        drop(sender);
        drop(subscription);
        drop(rt);
        drop(store);
        store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "runner-head-observation",
                scratch.path().join("core.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        rt = runtime(store.clone(), scratch.path());
        subscription = Arc::new(chat_subscription(&rt, &binding, &port));
        rt.subscription_hub()
            .ensure_task_lifecycle_subscription(&subscription_key(&binding), subscription.clone());
        let (from, reopened) = next_open(&mut opened).await;
        let started: Value = serde_json::from_slice(&frames[4]).unwrap();
        assert_eq!(from, started["cursor"]);
        sender = reopened;
    }
    *port.result_failures.lock().unwrap() = usize::from(fail_result);
    sender
        .send(with_seq(&frames[5], if restart { 1 } else { 6 }))
        .unwrap();
    if fail_result {
        let (from, reopened) = next_open(&mut opened).await;
        let started: Value = serde_json::from_slice(&frames[4]).unwrap();
        assert_eq!(
            from, started["cursor"],
            "a failed result must replay the old finish, not lose B's start"
        );
        sender = reopened;
        sender.send(with_seq(&frames[5], 1)).unwrap();
    }
    wait_boundary_cursor(&store, &binding, &frames[5]).await;
    let reading = store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(
        reading.busy,
        Some(true),
        "A's delayed finish must not clear B's activity"
    );
    assert_eq!(reading.current_run.as_deref(), Some(BOUNDARY_B));
    assert_eq!(reading.last_finished_run.as_deref(), Some(BOUNDARY_A));
    assert!(reading.primary_registered);
    assert_eq!(
        subscription
            .turn_complete_stamps
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    assert_eq!(
        port.results.lock().unwrap().len(),
        if fail_result { 2 } else { 1 }
    );
    sender
        .send(with_seq(
            &frames[6],
            if restart || fail_result { 2 } else { 7 },
        ))
        .unwrap();
    wait_boundary_cursor(&store, &binding, &frames[6]).await;
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .busy,
        Some(true)
    );
    assert_eq!(
        rt.session_activity_reading(&binding.native_session)
            .unwrap()
            .0,
        "busy"
    );
    rt.subscription_hub()
        .stop_subscription_and_wait(&subscription_key(&binding))
        .await;
}

#[tokio::test]
async fn runner_head_thalamus_delayed_finish_preserves_new_run() {
    thalamus_boundary(false, false).await;
}

#[tokio::test]
async fn runner_head_thalamus_delayed_finish_preserves_new_run_after_restart() {
    thalamus_boundary(true, false).await;
}

#[tokio::test]
async fn runner_head_thalamus_delayed_finish_retries_result_without_clearing_new_run() {
    thalamus_boundary(false, true).await;
}

#[tokio::test]
async fn runner_head_ordered_same_write_boundary_survives_result_retry() {
    for fail_result in [false, true] {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store.clone(), scratch.path());
        let (port, mut opened) = port();
        rt.ensure_runner_head_subscription(binding.clone(), port.clone())
            .unwrap();
        let (_, mut sender) = next_open(&mut opened).await;
        send(&sender, 1, 51, "run_started", BOUNDARY_A);
        wait_cursor(&store, &binding, 51).await;
        let frame = |sub_index, kind: &str, run| {
            serde_json::to_vec(&json!({
            "kind":"control", "seq": sub_index + 2, "cursor":{"wal_seq":52,"sub_index":sub_index},
            "event":{"type":kind,"run_id":run,"reason":"completed"}
        })).unwrap()
        };
        let ended = frame(0, "run_finished", BOUNDARY_A);
        let started = frame(1, "run_started", BOUNDARY_B);
        *port.result_failures.lock().unwrap() = usize::from(fail_result);
        sender.send(ended.clone()).unwrap();
        sender.send(started.clone()).unwrap();
        if fail_result {
            let (from, reopened) = next_open(&mut opened).await;
            assert_eq!(from, json!({"opaque_position":51}));
            sender = reopened;
            sender.send(with_seq(&ended, 1)).unwrap();
            sender.send(with_seq(&started, 2)).unwrap();
        }
        wait_boundary_cursor(&store, &binding, &started).await;
        assert_eq!(
            store
                .runner_head_observation(&binding.agent_id)
                .unwrap()
                .busy,
            Some(true)
        );
        let message = serde_json::to_vec(
            &json!({"kind":"control","seq":if fail_result { 3 } else { 4 },
            "cursor":{"wal_seq":53,"sub_index":0},
            "event":{"type":"message_started","mid":"after-boundary"}}),
        )
        .unwrap();
        sender.send(message.clone()).unwrap();
        wait_boundary_cursor(&store, &binding, &message).await;
        rt.subscription_hub()
            .stop_subscription_and_wait(&subscription_key(&binding))
            .await;
    }
}

#[tokio::test]
async fn runner_head_message_and_tool_recover_idle_observation_and_keep_head_reading() {
    for kind in ["message_started", "tool_started"] {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store.clone(), scratch.path());
        let (port, _) = port();
        let reading = prefrontal_core_store::runner_head::RunnerHeadObservation {
            busy: Some(false),
            last_finished_run: Some(BOUNDARY_A.into()),
            ..Default::default()
        };
        store
            .record_runner_head_observation(&binding, &reading)
            .unwrap();
        *port.head_response.lock().unwrap() =
            Ok(json!({"history_version":0,"incarnation":"runner-one",
            "last_run_state":{"run_id":BOUNDARY_B,"state":"active"}}));
        let subscription = chat_subscription(&rt, &binding, &port);
        subscription.consume(serde_json::from_value(json!({"kind":"control","cursor":{"position":1},
            "event":{"type":kind,"mid":"activity-mid","tool_call_id":"activity-call","name":"read","arguments":"{}"}})).unwrap()).await.unwrap();
        subscription.consume(progress(2)).await.unwrap();
        subscription.flush_observation(true).unwrap();
        let reading = store.runner_head_observation(&binding.agent_id).unwrap();
        assert_eq!(
            reading.busy,
            Some(true),
            "later {kind} must repair an idle row"
        );
        assert_eq!(reading.current_run.as_deref(), Some(BOUNDARY_B));
        assert_eq!(reading.last_finished_run.as_deref(), Some(BOUNDARY_A));
        assert_eq!(*port.operations.lock().unwrap(), ["head"]);
    }
}

#[tokio::test]
async fn runner_head_twenty_idle_messages_make_one_recovery_head_read() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    store
        .record_runner_head_observation(
            &binding,
            &prefrontal_core_store::runner_head::RunnerHeadObservation {
                busy: Some(false),
                ..Default::default()
            },
        )
        .unwrap();
    let subscription = chat_subscription(&rt, &binding, &port);
    for position in 1..=20 {
        subscription
            .consume(message_started("outside-run", position))
            .await
            .unwrap();
    }
    assert_eq!(*port.operations.lock().unwrap(), ["head"]);
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .busy,
        Some(false)
    );
}

#[tokio::test]
async fn runner_head_idle_recovery_throttle_expires_and_run_boundaries_reset_it() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    store
        .record_runner_head_observation(
            &binding,
            &prefrontal_core_store::runner_head::RunnerHeadObservation {
                busy: Some(false),
                ..Default::default()
            },
        )
        .unwrap();
    let subscription = chat_subscription(&rt, &binding, &port);
    subscription
        .consume(message_started("outside-run", 1))
        .await
        .unwrap();
    let measured_at = subscription
        .observation
        .lock()
        .unwrap()
        .latest
        .observed_at_ms;
    subscription
        .consume(message_started("outside-run", 2))
        .await
        .unwrap();
    assert_eq!(
        subscription
            .observation
            .lock()
            .unwrap()
            .latest
            .observed_at_ms,
        measured_at,
        "a skipped head read must not refresh the activity measurement"
    );
    assert_eq!(*port.operations.lock().unwrap(), ["head"]);

    *subscription.last_activity_reconcile.lock().unwrap() =
        Some(std::time::Instant::now() - Duration::from_secs(10));
    subscription
        .consume(message_started("outside-run", 3))
        .await
        .unwrap();
    assert_eq!(*port.operations.lock().unwrap(), ["head", "head"]);

    observe_run(&subscription, 4, "run_started").await;
    assert!(subscription
        .last_activity_reconcile
        .lock()
        .unwrap()
        .is_none());
    // Seed a recent attempt to check that a finish resets the throttle too.
    *subscription.last_activity_reconcile.lock().unwrap() = Some(std::time::Instant::now());
    observe_run(&subscription, 5, "run_finished").await;
    subscription
        .consume(message_started("outside-run", 6))
        .await
        .unwrap();
    assert_eq!(*port.operations.lock().unwrap(), ["head", "head", "head"]);
}

#[tokio::test]
async fn runner_head_unknown_controls_preserve_activity_and_warn_once_per_kind() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    let frame = |position, event| {
        serde_json::from_value(json!({
            "kind":"control","cursor":{"position":position},"event":event
        }))
        .unwrap()
    };
    for position in [1, 2] {
        subscription
            .consume(frame(
                position,
                json!({"type":"run_future_state","run_id":BOUNDARY_B}),
            ))
            .await
            .unwrap();
    }
    let reading = store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(reading.busy, Some(true));
    assert_eq!(reading.current_run.as_deref(), Some(BOUNDARY_B));
    assert_eq!(subscription.unknown_control_kinds.lock().unwrap().len(), 1);
    subscription
        .consume(frame(
            3,
            json!({"type":"run_finished","run_id":BOUNDARY_B,"reason":"completed"}),
        ))
        .await
        .unwrap();
    subscription
        .consume(frame(
            4,
            json!({"type":"run_future_state","run_id":BOUNDARY_B}),
        ))
        .await
        .unwrap();
    subscription.flush_observation(true).unwrap();
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .busy,
        Some(false),
        "an unknown event for the last finished run must not resurrect it"
    );
    *port.head_response.lock().unwrap() =
        Ok(json!({"history_version":0,"incarnation":"runner-one",
        "last_run_state":{"run_id":BOUNDARY_A,"state":"active"}}));
    subscription
        .consume(frame(5, json!({"type":"run_future_without_id"})))
        .await
        .unwrap();
    let reading = store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(reading.busy, Some(true));
    assert_eq!(reading.current_run.as_deref(), Some(BOUNDARY_A));
    assert_eq!(*port.operations.lock().unwrap(), ["head"]);
    // The extra field does not prevent a genuinely newer start from
    // taking over once the head read confirms that this run is active.
    *port.head_response.lock().unwrap() =
        Ok(json!({"history_version":0,"incarnation":"runner-one",
        "last_run_state":{"run_id":"future-run","state":"active"}}));
    subscription
        .consume(frame(
            6,
            json!({"type":"run_started","run_id":"future-run","rich_ui":5}),
        ))
        .await
        .unwrap();
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .current_run
            .as_deref(),
        Some("future-run")
    );
    assert_eq!(subscription.unknown_control_kinds.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn runner_head_initial_head_read_survives_the_next_control() {
    use crate::subscription_hub::HeadSubscriptionStream;
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, _opened) = port();
    *port.head_response.lock().unwrap() =
        Ok(json!({"history_version":0,"incarnation":"runner-one",
        "last_run_state":{"run_id":BOUNDARY_B,"state":"active"}}));
    let subscription = chat_subscription(&rt, &binding, &port);
    let _stream = subscription.open(None).await.unwrap();
    subscription.consume(progress(1)).await.unwrap();
    subscription.flush(true).unwrap();
    let reading = store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(reading.busy, Some(true));
    assert_eq!(reading.current_run.as_deref(), Some(BOUNDARY_B));
}

#[test]
fn runner_head_thalamus_reconstructed_run_controls_decode_strictly() {
    use cortexkit_role_llm_runner::live::LiveEvent;
    let frames = boundary_frames();
    let delivered: cortexkit_role_llm_runner::subscribe::SubscribeEvent =
        serde_json::from_slice(&frames[3]).unwrap();
    assert!(delivered.body.get("event").is_none());
    assert_eq!(delivered.body["runner_event"], "delivered");
    let start: Value = serde_json::from_slice(&frames[4]).unwrap();
    assert!(
        matches!(LiveEvent::decode_strict(&start["event"]).unwrap(), LiveEvent::RunStarted(started) if started.run_id == BOUNDARY_B)
    );
    let finish: Value = serde_json::from_slice(&frames[5]).unwrap();
    assert!(
        matches!(LiveEvent::decode_strict(&finish["event"]).unwrap(), LiveEvent::RunFinished(ended) if ended.run_id == BOUNDARY_A)
    );
}

#[tokio::test]
async fn runner_head_message_event_does_not_stall_run_following() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (mut port, mut opened) = port();
    Arc::get_mut(&mut port).unwrap().message_senders = true;
    rt.ensure_runner_head_subscription(binding.clone(), port.clone())
        .unwrap();
    let (_, sender) = next_open(&mut opened).await;
    sender
        .send(
            serde_json::to_vec(
                &json!({"kind":"control", "seq":1, "cursor":{"opaque_position":1},
        "event":{"type":"message_started", "mid":"unreadable"}}),
            )
            .unwrap(),
        )
        .unwrap();
    wait_cursor(&store, &binding, 1).await;
    send(&sender, 2, 2, "run_started", "run-two");
    wait_cursor(&store, &binding, 2).await;
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .busy,
        Some(true)
    );
    send(&sender, 3, 3, "run_finished", "run-two");
    wait_cursor(&store, &binding, 3).await;
    let reading = store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(reading.busy, Some(false));
    assert_eq!(reading.last_finished_run.as_deref(), Some("run-two"));
    assert_eq!(*port.results.lock().unwrap(), vec!["run-two"]);
    assert_eq!(*port.describe_calls.lock().unwrap(), 1);
    assert!(
        opened.try_recv().is_err(),
        "a message event must not reopen the stream"
    );
}

#[tokio::test]
async fn runner_head_describe_retries_errors_and_caches_success_until_reopen() {
    let (mut port, mut opened) = port();
    Arc::get_mut(&mut port).unwrap().message_senders = true;
    *port.describe_failures.lock().unwrap() = 1;
    assert!(port.describe().await.is_err());
    port.describe().await.unwrap();
    port.describe().await.unwrap();
    assert_eq!(*port.describe_calls.lock().unwrap(), 2);
    let _stream = port.subscribe(json!("live")).await.unwrap();
    let _opened = next_open(&mut opened).await;
    port.describe().await.unwrap();
    assert_eq!(
        *port.describe_calls.lock().unwrap(),
        3,
        "a reopened stream reads fresh groups once"
    );
}

#[tokio::test]
async fn runner_head_subscription_tracks_runs_and_preserves_the_native_board() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .busy,
        None
    );
    assert!(store.list_primary_session_evidence().unwrap().is_empty());
    rt.ensure_runner_head_subscription(binding.clone(), port.clone())
        .unwrap();
    rt.ensure_runner_head_subscription(binding.clone(), port.clone())
        .unwrap();
    let (from, sender) = next_open(&mut opened).await;
    assert_eq!(from, json!("live"));
    assert_eq!(rt.subscription_hub().active_subscriptions(), 1);

    send(&sender, 1, 1, "run_started", "run-one");
    wait_cursor(&store, &binding, 1).await;
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .busy,
        Some(true)
    );
    assert_eq!(
        rt.session_activity_reading(&binding.native_session)
            .unwrap()
            .0,
        "busy"
    );
    send(&sender, 2, 2, "run_finished", "run-one");
    wait_cursor(&store, &binding, 2).await;
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .busy,
        Some(false)
    );
    assert_eq!(
        rt.session_activity_reading(&binding.native_session)
            .unwrap()
            .0,
        "idle"
    );
    let owner =
        prefrontal_core::rooms::types::RoomIdentity::new(&binding.harness, &binding.native_session);
    assert!(store.board_caller_is_primary(&owner).unwrap());
    assert_eq!(
        health(&store, &binding)["rung2Counters"]["turnFinalQuestionsWithoutAsk"],
        1
    );
    let before = store.board_agent_health(&binding.agent_id).unwrap();
    send(&sender, 3, 3, "run_started", "run-two");
    send(&sender, 4, 4, "run_finished", "run-two");
    wait_cursor(&store, &binding, 4).await;
    assert!(store.board_caller_is_primary(&owner).unwrap());
    assert!(
        store
            .board_agent_health(&binding.agent_id)
            .unwrap()
            .head_seq
            >= before.head_seq
    );
    assert_eq!(*port.results.lock().unwrap(), ["run-one", "run-two"]);
    assert!(
        store.list_primary_session_evidence().unwrap().is_empty(),
        "runner intake must not create idle-check-in candidates"
    );
    rt.subscription_hub()
        .stop_subscription_and_wait(&subscription_key(&binding))
        .await;
}

#[tokio::test]
async fn runner_head_subscription_opens_live_before_reading_head() {
    for (state, busy, activity) in [("active", true, "busy"), ("completed", false, "idle")] {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store.clone(), scratch.path());
        let (port, mut opened) = port();
        *port.head_response.lock().unwrap() = Ok(json!({
            "history_version": 0, "incarnation": "runner-one",
            "last_run_state": {"run_id": "before-open", "state": state}
        }));
        rt.ensure_runner_head_subscription(binding.clone(), port.clone())
            .unwrap();
        let (from, _sender) = next_open(&mut opened).await;
        assert_eq!(from, json!("live"));
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if store
                    .runner_head_observation(&binding.agent_id)
                    .unwrap()
                    .busy
                    == Some(busy)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("head state is recorded without a streamed run event");
        let reading = store.runner_head_observation(&binding.agent_id).unwrap();
        assert!(reading.observed_at_ms.is_some());
        assert!(reading.cursor.is_none());
        assert_eq!(
            rt.session_activity_reading(&binding.native_session)
                .unwrap()
                .0,
            activity
        );
        assert_eq!(*port.operations.lock().unwrap(), ["subscribe", "head"]);
        assert!(port.results.lock().unwrap().is_empty());
        rt.subscription_hub()
            .stop_subscription_and_wait(&subscription_key(&binding))
            .await;
    }
}

#[tokio::test]
async fn broca_reply_tags_head_reconciles_idle_on_both_versions() {
    for side in ["base", "fix"] {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store.clone(), scratch.path());
        let (port, _) = port();
        *port.head_response.lock().unwrap() = Ok(
            crate::llm_runner_consumer::broca_reply_tags_tests::body(side, "session-head"),
        );
        let subscription = chat_subscription(&rt, &binding, &port);
        let reading = subscription.reconcile_activity().await.unwrap();
        assert_eq!(reading.busy, Some(false));
        assert!(reading.current_run.is_none());
        assert!(reading.observed_at_ms.is_some());
        assert_eq!(
            rt.session_activity_reading(&binding.native_session)
                .unwrap()
                .0,
            "idle"
        );
        assert_eq!(
            store
                .runner_head_observation(&binding.agent_id)
                .unwrap()
                .busy,
            Some(false)
        );
        assert_eq!(*port.operations.lock().unwrap(), ["head"]);
    }
}

#[tokio::test]
async fn runner_head_subscription_head_read_failure_keeps_live_state_unknown() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    *port.head_response.lock().unwrap() = Err("head unavailable".into());
    rt.ensure_runner_head_subscription(binding.clone(), port.clone())
        .unwrap();
    let (from, sender) = next_open(&mut opened).await;
    assert_eq!(from, json!("live"));
    sender
        .send(
            serde_json::to_vec(&json!({"kind":"control", "seq":1,
                "cursor":{"opaque_position":1}}))
            .unwrap(),
        )
        .unwrap();
    wait_cursor(&store, &binding, 1).await;
    let reading = store.runner_head_observation(&binding.agent_id).unwrap();
    assert_eq!(reading.busy, None);
    assert_eq!(reading.observed_at_ms, None);
    let activity = &rt.core_ctx.session_activity;
    assert_eq!(activity.get(&binding.native_session), None);
    assert_eq!(*port.operations.lock().unwrap(), ["subscribe", "head"]);
    assert!(
        opened.try_recv().is_err(),
        "head read must not reopen the stream"
    );
    assert_eq!(rt.subscription_hub().active_subscriptions(), 1);
    send(&sender, 2, 2, "run_started", "run-two");
    wait_cursor(&store, &binding, 2).await;
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .busy,
        Some(true)
    );
    rt.subscription_hub()
        .stop_subscription_and_wait(&subscription_key(&binding))
        .await;
}

#[tokio::test]
async fn broca_contract_0821_runner_head_notice_delivered_decoder() {
    use crate::subscription_hub::HeadSubscriptionStream;
    for frame in
        crate::runtime_tests::runner::llm_runner_consumer_broca_contract_0821::notice_frames()
    {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store, scratch.path());
        let (port, _) = port();
        let subscription = chat_subscription(&rt, &binding, &port);
        subscription
            .consume(serde_json::from_value(frame.clone()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            subscription.cursor().unwrap(),
            Some(frame["cursor"].clone())
        );
        subscription.flush(true).unwrap();
        assert_eq!(
            subscription.observation.lock().unwrap().persisted.cursor,
            Some(frame["cursor"].clone())
        );
    }
}

#[tokio::test]
async fn broca_contract_0811_all_runner_head_live_decoders() {
    use crate::subscription_hub::HeadSubscriptionStream;
    let mut frames = 0;
    for directory in ["before/", "after/", "before-denied/", "after-denied/"] {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store, scratch.path());
        let (port, _) = port();
        let subscription = chat_subscription(&rt, &binding, &port);
        let mut expected = None;
        for (path, bytes) in crate::llm_runner_consumer::broca_contract_0811_tests::CAPTURES
            .iter()
            .filter(|(path, _)| {
                path.starts_with(directory)
                    && (path.contains("/subscribe.") || path.contains("/live."))
            })
        {
            frames += 1;
            let raw: Value = serde_json::from_slice(bytes).unwrap();
            subscription
                .consume(serde_json::from_slice(bytes).unwrap())
                .await
                .unwrap_or_else(|error| panic!("{path}: {error}"));
            if raw["kind"] == "control" {
                expected = Some(raw["cursor"].clone());
            }
            assert_eq!(subscription.cursor().unwrap(), expected, "{path}");
        }
        subscription.flush(true).unwrap();
        assert_eq!(
            subscription.observation.lock().unwrap().persisted.cursor,
            expected
        );
        if !directory.contains("denied") {
            assert_eq!(
                subscription.observation.lock().unwrap().persisted.busy,
                Some(false)
            );
        }
    }
    assert_eq!(frames, 41);
}

#[tokio::test]
async fn broca_contract_0811_head_cursor_survives_store_restart() {
    use crate::subscription_hub::HeadSubscriptionStream;
    for bytes in [
        include_bytes!("../../../../test-vectors/broca-llm-runner-0811-v1/before/subscribe.0.json")
            .as_slice(),
        include_bytes!("../../../../test-vectors/broca-llm-runner-0811-v1/after/subscribe.0.json")
            .as_slice(),
    ] {
        let raw: Value = serde_json::from_slice(bytes).unwrap();
        let (scratch, store, binding) = fixture();
        let rt = runtime(store.clone(), scratch.path());
        let (port, mut opened) = port();
        let subscription = chat_subscription(&rt, &binding, &port);
        subscription
            .consume(serde_json::from_slice(bytes).unwrap())
            .await
            .unwrap();
        subscription.flush(true).unwrap();
        assert_eq!(
            store
                .runner_head_observation(&binding.agent_id)
                .unwrap()
                .cursor
                .as_ref(),
            Some(&raw["cursor"])
        );
        let weak_store = Arc::downgrade(&store);
        drop(subscription);
        drop(rt);
        drop(store);
        assert!(weak_store.upgrade().is_none());

        let reopened = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "runner-head-observation",
                scratch.path().join("core.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        let rt = runtime(reopened, scratch.path());
        let subscription = chat_subscription(&rt, &binding, &port);
        subscription
            .open(subscription.cursor().unwrap())
            .await
            .unwrap();
        let (from, _sender) = next_open(&mut opened).await;
        assert_eq!(from, raw["cursor"]);
        assert_eq!(*port.operations.lock().unwrap(), ["subscribe"]);
    }
}

#[tokio::test]
async fn runner_head_subscription_resumes_stored_cursor_without_head_read() {
    let (scratch, store, binding) = fixture();
    let cursor = json!({"opaque": {"epoch": "runner-one", "offset": [17, "tail"]}});
    let reading = prefrontal_core_store::runner_head::RunnerHeadObservation {
        cursor: Some(cursor.clone()),
        busy: Some(false),
        observed_at_ms: Some(crate::clock::now_ms()),
        ..Default::default()
    };
    assert!(store
        .record_runner_head_observation(&binding, &reading)
        .unwrap());
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    rt.ensure_runner_head_subscription(binding.clone(), port.clone())
        .unwrap();
    let (from, sender) = next_open(&mut opened).await;
    assert_eq!(from, cursor);
    assert_eq!(
        rt.session_activity_reading(&binding.native_session)
            .unwrap()
            .0,
        "idle"
    );
    send(&sender, 1, 18, "run_started", "run-two");
    wait_cursor(&store, &binding, 18).await;
    assert_eq!(*port.operations.lock().unwrap(), ["subscribe"]);
    rt.subscription_hub()
        .stop_subscription_and_wait(&subscription_key(&binding))
        .await;
}

#[tokio::test]
async fn runner_head_subscription_resumes_after_route_drop_and_core_restart_without_approval() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    rt.ensure_runner_head_subscription(binding.clone(), port.clone())
        .unwrap();
    let (_, sender) = next_open(&mut opened).await;
    send(&sender, 1, 1, "run_started", "run-one");
    send(&sender, 2, 2, "run_finished", "run-one");
    wait_cursor(&store, &binding, 2).await;
    drop(sender);
    let (from, sender) = next_open(&mut opened).await;
    assert_eq!(from, json!({"opaque_position":2}));
    rt.subscription_hub()
        .stop_subscription_and_wait(&subscription_key(&binding))
        .await;
    drop(sender);
    drop(rt);
    drop(store);

    let reopened = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "runner-head-observation",
            scratch.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    );
    let rt = runtime(reopened.clone(), scratch.path());
    let project = reopened
        .get_agent_row(&binding.agent_id)
        .unwrap()
        .unwrap()
        .project_id
        .unwrap();
    rt.shared_projects_consumer().store(Arc::new(
        crate::task_lifecycle::launch_admission::tests::FixtureRootAuthority(project, Some(false)),
    ));
    rt.ensure_runner_head_subscription(binding.clone(), port.clone())
        .unwrap();
    let (from, sender) = next_open(&mut opened).await;
    assert_eq!(from, json!({"opaque_position":2}));
    // Display frames never advance the durable cursor or repeat terminal effects.
    sender
        .send(
            serde_json::to_vec(&json!({"kind":"display","seq":1,"event":{"type":"display_reset"}}))
                .unwrap(),
        )
        .unwrap();
    send(&sender, 2, 3, "run_started", "run-two");
    send(&sender, 3, 4, "run_finished", "run-two");
    wait_cursor(&reopened, &binding, 4).await;
    assert_eq!(*port.results.lock().unwrap(), ["run-one", "run-two"]);
    assert_eq!(
        health(&reopened, &binding)["rung2Counters"]["turnFinalQuestionsWithoutAsk"],
        1
    );
    rt.subscription_hub()
        .stop_subscription_and_wait(&subscription_key(&binding))
        .await;
}

#[tokio::test]
async fn pi_runner_replacement_closes_the_old_stream_and_starts_without_its_cursor() {
    let (scratch, store, binding) = fixture_on_runner("pi", "thalamus-pi");
    let rt = runtime(store.clone(), scratch.path());
    let project_id = store
        .get_agent_row(&binding.agent_id)
        .unwrap()
        .unwrap()
        .project_id
        .unwrap();
    let params = json!({"harness":"pi", "session":binding.native_session,
        "project_root":scratch.path(), "model":binding.model});
    // Seed the retired runner's stored residence without admitting a new attach.
    let first: crate::runner_head::AttachRequest = serde_json::from_value(params.clone()).unwrap();
    assert_eq!(
        rt.claim_attached_head("thalamus-pi", &first.session, scratch.path(), &project_id)
            .await
            .unwrap()
            .0,
        binding.agent_id
    );
    let residence_address = || {
        let residence = store
            .get_agent_row(&binding.agent_id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        serde_json::from_str::<Value>(&residence.address_json).unwrap()
    };
    assert_eq!(
        residence_address()["registration_id"],
        "runner:thalamus-pi:ses_observed"
    );
    assert!(store
        .record_runner_head_observation(
            &binding,
            &prefrontal_core_store::runner_head::RunnerHeadObservation {
                primary_registered: true,
                last_finished_run: Some("run-one".into()),
                ..Default::default()
            }
        )
        .unwrap());
    let (port, mut opened) = port();
    rt.ensure_runner_head_subscription(binding.clone(), port.clone())
        .unwrap();
    let (_, sender) = next_open(&mut opened).await;
    send(&sender, 1, 17, "run_started", "run-two");
    wait_cursor(&store, &binding, 17).await;

    let next = crate::runner_head::decode_attach_request("thalamus-harness", params).unwrap();
    assert_eq!(
        rt.claim_attached_head(
            "thalamus-harness",
            &next.session,
            scratch.path(),
            &project_id
        )
        .await
        .unwrap()
        .0,
        binding.agent_id
    );
    assert_eq!(residence_address()["session"], "ses_observed");
    assert_eq!(
        residence_address()["registration_id"],
        "runner:thalamus-harness:ses_observed"
    );
    let mut replacement = binding.clone();
    replacement.runner_module = "thalamus-harness".into();
    store.record_runner_head_plan(&replacement, 3).unwrap();
    rt.reconcile_runner_head_subscriptions(&mut Default::default())
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), sender.closed())
        .await
        .unwrap();
    assert_eq!(rt.subscription_hub().active_subscriptions(), 0);
    assert!(store
        .runner_head_observation(&binding.agent_id)
        .unwrap()
        .cursor
        .is_none());
    store
        .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 4)
        .unwrap();
    replacement = store
        .runner_head_binding(&binding.agent_id)
        .unwrap()
        .unwrap();
    assert_ne!(subscription_key(&binding), subscription_key(&replacement));
    rt.ensure_runner_head_subscription(replacement.clone(), port.clone())
        .unwrap();
    let (from, sender) = next_open(&mut opened).await;
    assert_eq!(from, json!("live"));
    send(&sender, 1, 18, "run_finished", "run-one");
    wait_cursor(&store, &replacement, 18).await;
    assert!(port.results.lock().unwrap().is_empty());
    assert!(
        store
            .runner_head_observation(&replacement.agent_id)
            .unwrap()
            .primary_registered
    );
    rt.subscription_hub()
        .stop_subscription_and_wait(&subscription_key(&replacement))
        .await;
}

#[tokio::test]
async fn runner_head_subscription_is_removed_when_binding_is_replaced_or_released() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    let (port, mut opened) = port();
    rt.ensure_runner_head_subscription(binding.clone(), port.clone())
        .unwrap();
    let (_, sender) = next_open(&mut opened).await;
    let mut replacement = binding.clone();
    replacement.plan_identity = "plan-two".into();
    store.record_runner_head_plan(&replacement, 3).unwrap();
    rt.reconcile_runner_head_subscriptions(&mut Default::default())
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), sender.closed())
        .await
        .unwrap();
    assert_eq!(rt.subscription_hub().active_subscriptions(), 0);
    assert!(store
        .runner_head_observation(&binding.agent_id)
        .unwrap()
        .cursor
        .is_none());
    store
        .mark_runner_head_adopted(&binding.agent_id, "plan-two", 4)
        .unwrap();
    replacement = store
        .runner_head_binding(&binding.agent_id)
        .unwrap()
        .unwrap();
    rt.ensure_runner_head_subscription(replacement.clone(), port.clone())
        .unwrap();
    let (_, sender) = next_open(&mut opened).await;
    assert_ne!(subscription_key(&binding), subscription_key(&replacement));
    store.inbox_test_mark_not_live(&binding.agent_id).unwrap();
    rt.reconcile_runner_head_subscriptions(&mut Default::default())
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), sender.closed())
        .await
        .unwrap();
    assert_eq!(rt.subscription_hub().active_subscriptions(), 0);
}

#[tokio::test]
async fn runner_head_subscription_leaves_a_plugin_head_untouched() {
    let (scratch, store, mut binding) = fixture();
    binding.plan_identity = "not-adopted".into();
    store.record_runner_head_plan(&binding, 3).unwrap();
    let rt = runtime(store.clone(), scratch.path());
    rt.reconcile_runner_head_subscriptions(&mut Default::default())
        .unwrap();
    assert_eq!(rt.subscription_hub().active_subscriptions(), 0);
    assert_eq!(
        store
            .runner_head_observation(&binding.agent_id)
            .unwrap()
            .busy,
        None
    );
    assert!(store.list_primary_session_evidence().unwrap().is_empty());
    assert_eq!(
        store
            .board_agent_health(&binding.agent_id)
            .unwrap()
            .head_seq,
        0
    );
}
