use prefrontal_core_store::runner_head_typed::{ScopePark, ToolDefinitions};
use prefrontal_core_store::AlfonsoCoreStore;

fn accept_plan(
    store: &AlfonsoCoreStore,
    value: &Value,
    cause: Option<&str>,
    policy: Policy,
    tools: Option<ToolDefinitions>,
    since: i64,
) -> i64 {
    let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    let head = store.typed_runner_head_for(&binding).unwrap().unwrap();
    let identity = crate::fetch_plan::plan::plan_identity(value).unwrap();
    let plan = PreparedPlan::new(&identity, value)
        .unwrap()
        .with_tool_definitions(tools);
    let row = JournalEntry {
        policy: Some(policy),
        original_send_policy: Some(policy),
        requested_at_ms: Some(since),
        request: Some(RefreshRequest {
            urgency_cause: cause.map(str::to_owned),
            ..Default::default()
        }),
        ..Default::default()
    };
    let generation = store
        .reserve_typed_runner_head_refresh(&binding, &head, &head.state, &plan, row, None, since)
        .unwrap()
        .unwrap();
    assert!(store
        .acknowledge_typed_runner_head_refresh(
            &binding,
            generation,
            Acknowledgement {
                outcome: Outcome::Accepted,
                reply: None,
                refused_runner_capabilities: None,
                accepted_plan: Some(&plan),
                head_change: None,
            },
            since
        )
        .unwrap());
    generation
}

fn observe_application(store: &AlfonsoCoreStore, generation: i64) {
    let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    let head = store.typed_runner_head_for(&binding).unwrap().unwrap();
    let mut next = head.state.clone();
    next.details.baseline = Some(Baseline {
        applied_generation: generation,
        accepted_generation: Some(generation),
        pending: None,
        pending_failure: None,
        extensions: Default::default(),
    });
    assert!(store
        .record_typed_runner_head_state(&binding, &head.state, &next, None, 4)
        .unwrap());
}

#[derive(Default)]
struct PlanSamples(BTreeMap<String, String>);

impl PlanSamples {
    fn add(&mut self, case: &str, method: &str, params: Value, replies: Vec<Value>) {
        let value = json!({"consumers":["desktop"], "request":{"method":method,"params":params},"replies":replies});
        assert!(self
            .0
            .insert(
                format!("{case}.json"),
                format!("{}\n", serde_json::to_string_pretty(&value).unwrap())
            )
            .is_none());
    }

    fn check_or_record(self) {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/plan-change-view-v1");
        let output = std::env::var_os("PLAN_CHANGE_VIEW_VECTOR_OUTPUT");
        let update = output.is_some() || std::env::var_os("RECORD_PLAN_CHANGE_VIEW_SAMPLES").is_some();
        let root = output.map_or(root, std::path::PathBuf::from);
        if update {
            std::fs::create_dir_all(&root).unwrap();
        }
        for (name, bytes) in self.0 {
            let path = root.join(&name);
            if update {
                std::fs::write(&path, &bytes).unwrap();
            }
            assert_eq!(std::fs::read_to_string(path).unwrap(), bytes, "{name}");
        }
    }
}

async fn capture_pending_samples(samples: &mut PlanSamples) {
    let params = json!({"agent_id":HEAD});
    let (runtime, backend, _, _dir) = fixture();
    let store = &backend.base.store;
    let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    let original = binding.plan;
    let reply = runtime
        .runner_head_pending_changes(params.clone(), true)
        .await
        .unwrap();
    assert_eq!(reply["pending"], false);
    assert!(reply.get("applies").is_none());
    assert!(reply.get("next_view_supported").is_none());
    let empty = reply.clone();
    samples.add(
        "pending-none",
        OP_PENDING_CHANGES,
        params.clone(),
        vec![reply],
    );

    let mut plan = original.clone();
    plan["model"] = binding.model;
    plan["model"]["model"] = json!("claude-opus-5-5");
    accept_plan(
        store,
        &plan,
        Some("explicit_override"),
        Policy::Immediately,
        Some(ToolDefinitions::new()),
        3,
    );
    let reply = runtime
        .runner_head_pending_changes(params.clone(), true)
        .await
        .unwrap();
    assert_eq!(reply, empty);
    samples.add(
        "pending-model",
        OP_PENDING_CHANGES,
        params.clone(),
        vec![reply],
    );

    let (runtime, backend, _, dir) = fixture();
    let store = &backend.base.store;
    let mut plan = original.clone();
    plan["tool_items"] = json!([{"provider":"example-tools","params":{}}]);
    plan["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"provider":"example-tools","tools":[{"name":"example","capabilities":[]}]}));
    let initial = json!({"type":"object","properties":{"limit":{"type":"integer"}}});
    let changed = json!({"type":"object","properties":{"limit":{"type":"integer","maximum":10}}});
    let definitions = |schema: Value| {
        ToolDefinitions::from([(
            "example".into(),
            json!({"name":"example","module":"example-tools","input_schema":schema}),
        )])
    };
    let first = accept_plan(
        store,
        &plan,
        Some("explicit_override"),
        Policy::Immediately,
        Some(definitions(initial.clone())),
        1,
    );
    observe_application(store, first);
    let second = accept_plan(
        store,
        &plan,
        Some("explicit_override"),
        Policy::NotesUntilRebuild,
        Some(definitions(changed.clone())),
        3,
    );
    let reply = runtime
        .runner_head_pending_changes(params.clone(), true)
        .await
        .unwrap();
    assert_eq!(
        reply["tools_changed"],
        json!([{"name":"example","module":"example-tools","before_schema":initial,"after_schema":changed}])
    );
    assert_eq!(reply["tools_added"], json!([]));
    assert_eq!(reply["tools_removed"], json!([]));
    assert_eq!(reply["other_plan_details_changed"], false);
    assert_eq!(reply["applies"], "rebuild");
    assert_eq!(reply["apply_mode"], "free_points");
    assert_eq!(reply["next_view_supported"], false);
    assert_eq!(reply["next_view_at_ms"], 21_600_003);
    assert!(reply.get("deadline_ms").is_none());
    assert!(reply.get("schemas").is_none());
    samples.add(
        "pending-tool-schema",
        OP_PENDING_CHANGES,
        params.clone(),
        vec![reply],
    );
    let third = accept_plan(
        store,
        &plan,
        Some("explicit_override"),
        Policy::NotesUntilRebuild,
        Some(definitions(changed)),
        4,
    );
    let db = rusqlite::Connection::open(dir.join("store.sqlite")).unwrap();
    let stored_definitions = || {
        db.query_row(
            "SELECT count(*) FROM runner_head_tool_definition",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(
        stored_definitions(),
        2,
        "identical accepted definitions share storage"
    );
    observe_application(store, second);
    assert!(store
        .runner_head_tool_snapshot(HEAD, first)
        .unwrap()
        .is_none());
    assert!(store
        .runner_head_tool_snapshot(HEAD, third)
        .unwrap()
        .is_some());
    assert_eq!(
        stored_definitions(),
        1,
        "advancing applied prunes the unreferenced definition"
    );

    let (runtime, backend, _, _dir) = fixture();
    let mut plan = original.clone();
    plan["senders"] = json!([{"module":"example-notices","templates":[{"name":"example"}]}]);
    accept_plan(
        &backend.base.store,
        &plan,
        Some("senders_only"),
        Policy::NotesUntilRebuild,
        None,
        3,
    );
    let reply = runtime
        .runner_head_pending_changes(params.clone(), true)
        .await
        .unwrap();
    assert_eq!(reply["applies"], "rebuild");
    assert_eq!(reply["notice_templates_changed"], true);
    assert_eq!(reply["other_plan_details_changed"], false);
    assert!(reply.get("deadline_ms").is_none());
    samples.add(
        "pending-templates-only",
        OP_PENDING_CHANGES,
        params.clone(),
        vec![reply],
    );

    let (runtime, backend, _, _dir) = fixture();
    let store = &backend.base.store;
    let mut plan = original;
    plan["system_text_items"] = json!([{
        "provider":"aft", "preset":"head", "params":{},
        "facts":{
            "harness":{"id":"broca", "facts":[]}, "idle_start":[],
            "model":{"provider":"anthropic", "id":"claude-sonnet-4-6"},
            "tools":["ctx_search", "read"]
        }
    }]);
    let applied = accept_plan(store, &plan, Some("explicit_override"), Policy::Immediately, None, 1);
    observe_application(store, applied);
    plan["system_text_items"][0]["facts"]["tools"] = json!(["read"]);
    accept_plan(store, &plan, None, Policy::NotesUntilRebuild, None, 3);
    let reply = runtime.runner_head_pending_changes(params.clone(), true).await.unwrap();
    assert_eq!(reply["system_text"], json!([]));
    assert_eq!(reply["notice_templates_changed"], false);
    assert_eq!(reply["other_plan_details_changed"], true);
    samples.add(
        "pending-facts-only",
        OP_PENDING_CHANGES,
        params,
        vec![reply],
    );
}

#[tokio::test]
async fn pending_change_timing_distinguishes_explicit_apply_now() {
    for (cause, mode) in [
        (Some("explicit_override"), "now"),
        (Some("inherited_immediate"), "next_run"),
        (Some("overdue_six_hours"), "next_run"),
        (None, "next_run"),
    ] {
        let (runtime, backend, _, _dir) = fixture();
        let store = &backend.base.store;
        let mut plan = store.runner_head_binding(HEAD).unwrap().unwrap().plan;
        plan["senders"] = json!([{"module":"example-notices","templates":[{"name":"new"}]}]);
        accept_plan(store, &plan, cause, Policy::Immediately, None, 3);
        let reply = runtime
            .runner_head_pending_changes(json!({"agent_id":HEAD}), true)
            .await
            .unwrap();
        assert_eq!(reply["applies"], "next_run", "{cause:?}");
        assert_eq!(reply["apply_mode"], mode, "{cause:?}");
        assert!(reply.get("deadline_ms").is_none(), "{cause:?}");
    }
}

async fn flush_after_one_pending_plan(
    pending_generation: Option<i64>,
) -> (Value, SelectionBackend) {
    let (runtime, backend, _, _dir) = fixture();
    let store = &backend.base.store;
    let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    assert_eq!(accept_pending(store, &binding.plan, None), 1);
    let shown = runtime
        .runner_head_pending_changes(json!({"agent_id":HEAD}), true)
        .await
        .unwrap();
    assert_eq!(shown["generation"], 1);
    backend.replies.lock().unwrap().extend([
        Ok(json!({"state":"ready","baseline":{"accepted_generation":1,"applied_generation":0,"pending":{"generation":1,"policy":"notes_until_rebuild"}}})),
        Ok(json!({"accepted_generation":2,"pending":{"generation":2,"policy":"immediately"},"run_in_progress":false,"applies_from_next_run":true})),
    ]);
    let mut params = json!({"agent_id":HEAD});
    if let Some(generation) = pending_generation {
        params["pending_generation"] = json!(generation);
    }
    let reply = runtime
        .runner_head_flush_using(params, true, &backend)
        .await
        .unwrap();
    (reply, backend)
}

#[tokio::test]
async fn flush_pending_generation_match_applies() {
    let (reply, backend) = flush_after_one_pending_plan(Some(1)).await;
    assert_eq!(reply["outcome"], "accepted");
    assert_eq!(reply["generation"], 2);
    let calls = backend.base.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].0, "session.refresh");
    assert_eq!(calls[1].1["policy"], "immediately");
}

#[tokio::test]
async fn flush_without_pending_generation_applies_as_before() {
    let (reply, backend) = flush_after_one_pending_plan(None).await;
    assert_eq!(reply["outcome"], "accepted");
    assert_eq!(reply["generation"], 2);
    assert_eq!(backend.base.calls.lock().unwrap().len(), 2);
}

async fn capture_pending_changed_sample(samples: &mut PlanSamples) {
    let (runtime, backend, _, _dir) = fixture();
    let store = &backend.base.store;
    let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    assert_eq!(accept_pending(store, &binding.plan, None), 1);
    let mut replacement = binding.plan.clone();
    replacement["senders"] =
        json!([{"module":"example-notices","templates":[{"name":"replacement"}]}]);
    assert_eq!(accept_pending(store, &replacement, None), 2);
    let shown = runtime
        .runner_head_pending_changes(json!({"agent_id":HEAD}), true)
        .await
        .unwrap();
    assert_eq!(shown["generation"], 2);
    let params = json!({"agent_id":HEAD,"pending_generation":1});
    let refusal = runtime
        .runner_head_flush_using(params.clone(), true, &backend)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "pending_changed");
    assert_eq!(refusal.detail, Some(json!({"pending_generation":2})));
    assert!(refusal.message.starts_with("The waiting plan changed after it was shown"));
    assert!(backend.base.calls.lock().unwrap().is_empty());
    assert_eq!(backend.base.compositions.load(Ordering::SeqCst), 0);
    let current = runtime
        .runner_head_pending_changes(json!({"agent_id":HEAD}), true)
        .await
        .unwrap();
    assert_eq!(current["generation"], 2);
    assert_eq!(current["pending"], true);
    samples.add(
        "flush-pending-changed",
        OP_FLUSH,
        params,
        vec![serde_json::to_value(refusal).unwrap()],
    );
}

#[tokio::test]
async fn flush_pending_generation_mismatch_refuses_without_applying() {
    capture_pending_changed_sample(&mut PlanSamples::default()).await;
}

#[tokio::test]
async fn flush_pending_generation_reports_null_when_nothing_waits() {
    let (runtime, backend, _, _dir) = fixture();
    let refusal = runtime
        .runner_head_flush_using(
            json!({"agent_id":HEAD,"pending_generation":1}),
            true,
            &backend,
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "pending_changed");
    assert_eq!(refusal.detail, Some(json!({"pending_generation":null})));
    assert!(backend.base.calls.lock().unwrap().is_empty());
}

async fn capture_batch_pending_changed_sample(samples: &mut PlanSamples) {
    let (runtime, backend, _, dir) = fixture();
    let store = &backend.base.store;
    let other = flush_batch::UNCHANGED_HEAD;
    flush_batch::seed_runner_head(store, &dir, other);
    let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    assert_eq!(accept_pending(store, &binding.plan, None), 1);
    let mut replacement = binding.plan.clone();
    replacement["senders"] =
        json!([{"module":"example-notices","templates":[{"name":"replacement"}]}]);
    assert_eq!(accept_pending(store, &replacement, None), 2);
    let other_binding = store.runner_head_binding(other).unwrap().unwrap();
    assert_eq!(
        accept_pending_for(store, other, &other_binding.plan, None),
        1
    );
    backend.replies.lock().unwrap().extend([
        Ok(json!({"state":"ready","baseline":{"accepted_generation":1,"applied_generation":0,"pending":{"generation":1,"policy":"notes_until_rebuild"}}})),
        Ok(json!({"accepted_generation":2,"pending":{"generation":2,"policy":"immediately"},"run_in_progress":false,"applies_from_next_run":true})),
    ]);
    let params = json!({
        "agent_ids":[HEAD,other],
        "pending_generation":{(HEAD):1,(other):1},
    });
    let reply = runtime
        .runner_head_flush_using(params.clone(), true, &backend)
        .await
        .unwrap();
    assert_eq!(reply["results"][0]["agent_id"], HEAD);
    assert_eq!(reply["results"][0]["outcome"], "refused");
    assert_eq!(reply["results"][0]["code"], "pending_changed");
    assert_eq!(reply["results"][0]["pending_generation"], 2);
    assert!(
        reply["results"][0]["message"]
            .as_str()
            .unwrap()
            .starts_with("The waiting plan changed after it was shown")
    );
    assert_eq!(reply["results"][1]["agent_id"], other);
    assert_eq!(reply["results"][1]["outcome"], "accepted");
    assert_eq!(reply["results"][1]["generation"], 2);
    assert_eq!(backend.base.calls.lock().unwrap().len(), 2);
    samples.add(
        "flush-batch-pending-changed",
        OP_FLUSH,
        params,
        vec![reply],
    );
}

#[tokio::test]
async fn flush_batch_pending_generation_refuses_only_the_mismatched_agent() {
    capture_batch_pending_changed_sample(&mut PlanSamples::default()).await;
}

async fn capture_flush_samples(samples: &mut PlanSamples) {
    let params = json!({"agent_id":HEAD});
    for (name, in_progress, params) in [
        ("flush-idle", false, params.clone()),
        ("flush-running", true, params.clone()),
        ("flush-explicit-now", true, json!({"agent_id":HEAD,"when":"now"})),
    ] {
        let (runtime, backend, _, dir) = fixture();
        let store = &backend.base.store;
        let mut binding = store.runner_head_binding(HEAD).unwrap().unwrap();
        let mut pending_plan = binding.plan.clone();
        if !in_progress {
            binding.runner_module = crate::llm_runner_consumer::MODULE_ID.into();
            store.record_runner_head_plan(&binding, 2).unwrap();
            assert!(store
                .mark_runner_head_adopted(HEAD, &binding.plan_identity, 2)
                .unwrap());
            pending_plan["senders"] = json!([{"module":"example-notices","templates":[{"name":"new"}]}]);
        }
        assert_eq!(accept_pending(store, &pending_plan, None), 1);
        let refresh_reply = if in_progress {
            json!({"accepted_generation":2,"pending":{"generation":2,"policy":"immediately"},"run_in_progress":true,"applies_from_next_run":true})
        } else {
            json!({"accepted_generation":2,"pending":{"generation":2,"policy":"immediately"}})
        };
        backend.replies.lock().unwrap().extend([
            Ok(json!({"state":"ready","baseline":{"accepted_generation":1,"applied_generation":0,"pending":{"generation":1,"policy":"notes_until_rebuild"}}})),
            Ok(refresh_reply),
        ]);
        let reply = runtime
            .runner_head_flush_using(params.clone(), true, &backend)
            .await
            .unwrap();
        assert_eq!(reply["generation"], 2);
        assert_eq!(reply["outcome"], "accepted");
        assert_eq!(reply["applied_generation"], 0);
        assert_eq!(reply["run_in_progress"], in_progress);
        assert_eq!(reply["applies_from_next_run"], true);
        assert_eq!(backend.base.calls.lock().unwrap()[1].1["policy"], "immediately");
        samples.add(name, OP_FLUSH, params.clone(), vec![reply]);
        if !in_progress {
            pin_requested_time(&dir, 2);
            let pending_params = json!({"agent_id":HEAD});
            let pending = runtime
                .runner_head_pending_changes(pending_params.clone(), true)
                .await
                .unwrap();
            assert_eq!(pending["pending"], true);
            assert_eq!(pending["generation"], 2);
            assert_eq!(pending["pending_generation"], 2);
            assert_eq!(pending["applied_generation"], 0);
            assert_eq!(pending["apply_mode"], "now");
            samples.add("pending-after-idle-apply-now", OP_PENDING_CHANGES, pending_params, vec![pending]);

            backend.replies.lock().unwrap().push_back(Ok(json!({"state":"ready","baseline":{
                "accepted_generation":2,"applied_generation":0,"pending":{"generation":2,"policy":"immediately"}}})));
            let repeat = runtime.runner_head_flush_using(params, true, &backend).await.unwrap();
            assert_eq!(repeat, json!({"agent_id":HEAD,"generation":2,"applied_generation":0,"outcome":"already_pending","run_in_progress":false,"applies_from_next_run":true}));
            let calls = backend.base.calls.lock().unwrap();
            assert_eq!(calls.len(), 3);
            assert_eq!(calls[2].0, "session.baseline");
        }
    }

    let (runtime, backend, _, _dir) = fixture();
    let reply = runtime
        .runner_head_flush_using(params.clone(), true, &backend)
        .await
        .unwrap();
    assert_eq!(reply["outcome"], "unchanged");
    assert!(backend.base.calls.lock().unwrap().is_empty());
    samples.add("flush-unchanged", OP_FLUSH, params.clone(), vec![reply]);

    capture_pending_changed_sample(samples).await;
    capture_batch_pending_changed_sample(samples).await;

    let store = &backend.base.store;
    let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    let head = store.typed_runner_head_for(&binding).unwrap().unwrap();
    let mut next = head.state.clone();
    next.details.scope_park = Some(ScopePark {
        scope: None,
        latest_started_run: None,
    });
    assert!(store
        .record_typed_runner_head_state(&binding, &head.state, &next, None, 3)
        .unwrap());
    backend.replies.lock().unwrap().extend([
        Ok(json!({"accepted_generation":1,"pending":{"generation":1,"policy":"immediately"},"applies_from_next_run":true,"run_in_progress":false})),
        Ok(json!({"pending_generation":1})),
    ]);
    let reply = runtime
        .runner_head_flush_using(params.clone(), true, &backend)
        .await
        .unwrap();
    assert_eq!(reply["outcome"], "accepted");
    assert_eq!(reply["generation"], 1);
    assert_eq!(backend.base.compositions.load(Ordering::SeqCst), 1);
    assert_eq!(
        backend
            .base
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|call| call.0.as_str())
            .collect::<Vec<_>>(),
        ["session.refresh", "session.flush_prefix"]
    );
    samples.add("flush-parked", OP_FLUSH, params, vec![reply]);

    let unknown = json!({"agent_id":"agent_00000099"});
    let error = runtime
        .runner_head_flush_using(unknown.clone(), true, &backend)
        .await
        .unwrap_err();
    assert_eq!(error.code, "runner_head_not_runner_head");
    samples.add(
        "flush-refused",
        OP_FLUSH,
        unknown,
        vec![serde_json::to_value(error).unwrap()],
    );
}

async fn capture_next_view(samples: &mut PlanSamples) {
    let (runtime, backend, _, _dir) = fixture();
    let store = &backend.base.store;
    let mut plan = store.runner_head_binding(HEAD).unwrap().unwrap().plan;
    plan["senders"] = json!([{"module":"example-notices","templates":[{"name":"new"}]}]);
    assert_eq!(accept_plan(store, &plan, None, Policy::NotesUntilRebuild, None, 3), 1);
    backend.replies.lock().unwrap().extend([
        Ok(next_view_baseline(true, true)),
        Ok(json!({"pending":{"generation":1,"policy":cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW}})),
    ]);
    let flush_params = json!({"agent_id":HEAD,"when":"next_view","pending_generation":1});
    let reply = runtime
        .runner_head_flush_using(flush_params.clone(), true, &backend)
        .await
        .unwrap();
    assert_eq!(reply["generation"], 1);
    assert_eq!(reply["outcome"], "accepted");
    assert_eq!(reply["applies_from_next_run"], false);
    let pending_params = json!({"agent_id":HEAD});
    let pending = runtime
        .runner_head_pending_changes(pending_params.clone(), true)
        .await
        .unwrap();
    assert_eq!(pending["apply_mode"], "next_view");
    assert_eq!(pending["next_view_supported"], true);
    let calls = backend.base.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].0, "session.refresh_policy");
    assert_eq!(calls[1].1["generation"], 1);
    assert_eq!(calls[1].1["policy"], cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW);
    drop(calls);
    let mut baseline = next_view_baseline(true, true);
    baseline["baseline"]["pending"]["policy"] = json!("on_next_view");
    backend.replies.lock().unwrap().push_back(Ok(baseline));
    let repeated = runtime.runner_head_flush_using(flush_params.clone(), true, &backend).await.unwrap();
    assert_eq!(repeated, json!({"agent_id":HEAD,"generation":1,"applied_generation":0,"outcome":"already_pending","run_in_progress":false,"applies_from_next_run":false}));
    let calls = backend.base.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2].0, "session.baseline");
    samples.add("flush-next-view", OP_FLUSH, flush_params, vec![reply]);
    samples.add("pending-next-view", OP_PENDING_CHANGES, pending_params, vec![pending]);
}

#[tokio::test]
async fn flush_next_view_ends_the_wait_for_the_same_generation() {
    capture_next_view(&mut PlanSamples::default()).await;
}

const NEXT_VIEW_UNSUPPORTED_MESSAGE: &str = "This runner can't apply a plan at the next context reduction right now, so the plan stays waiting. Use Apply now, or let it apply by itself when its wait ends.";

fn next_view_baseline(tools: bool, text: bool) -> Value {
    let rungs = |supported| {
        if supported {
            json!(["immediately", "on_next_view"])
        } else {
            json!(["immediately"])
        }
    };
    json!({"state":"ready","baseline":{
        "accepted_generation":1,"applied_generation":0,
        "pending":{"generation":1,"policy":"notes_until_rebuild"},
        "rungs":{"tools":rungs(tools),"system_text":rungs(text)}
    }})
}

fn seed_waiting_next_view(store: &AlfonsoCoreStore, parked: bool) {
    let mut binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    binding.plan["senders"] = json!([{"module":"example-notices","templates":[{"name":"new"}]}]);
    assert_eq!(accept_plan(store, &binding.plan, None, Policy::NotesUntilRebuild, None, 3), 1);
    if parked {
        let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
        let head = store.typed_runner_head_for(&binding).unwrap().unwrap();
        let mut next = head.state.clone();
        next.details.scope_park = Some(ScopePark { scope: None, latest_started_run: None });
        assert!(store.record_typed_runner_head_state(&binding, &head.state, &next, None, 4).unwrap());
    }
}

#[tokio::test]
async fn flush_reports_a_fixed_member_refusal_instead_of_the_previous_accepted_send() {
    let (runtime, mut backend, _, _dir) = fixture();
    backend.describe["capabilities"].as_array_mut().unwrap().retain(|group| group != "head_selection");
    let store = &backend.base.store;
    let mut previous = store.runner_head_binding(HEAD).unwrap().unwrap().plan;
    previous["compaction_item"] = json!({"provider":"magic-context"});
    let generation = accept_plan(store, &previous, None, Policy::Immediately, None, 3);
    observe_application(store, generation);
    let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    let head = store.typed_runner_head_for(&binding).unwrap().unwrap();
    let mut next = head.state.clone();
    next.details.scope_park = Some(ScopePark { scope: None, latest_started_run: None });
    assert!(store.record_typed_runner_head_state(&binding, &head.state, &next, None, 4).unwrap());
    backend.replies.lock().unwrap().extend((0..2).map(|_| Ok(json!({"state":"ready","baseline":{
        "accepted_generation":generation,"applied_generation":generation,"pending":null
    }}))));

    let reply = runtime.runner_head_flush_using(json!({"agent_ids":[HEAD]}), true, &backend).await.unwrap();
    let pending = &reply["results"][0];
    assert_eq!(pending["outcome"], "refused");
    assert_eq!(pending["code"], "runner_head_fixed_member_pending");
    assert_eq!(pending["detail"]["retryable"], true);
    assert!(pending.get("generation").is_none());
    let head = store.typed_runner_head_for(&binding).unwrap().unwrap();
    let mut next = head.state.clone();
    let change = next.details.fixed_member_changes.as_mut().unwrap().get_mut("compaction_item.provider").unwrap();
    assert_eq!(pending["detail"]["retry_at_ms"], change.since_ms + 600_000);
    change.since_ms -= 600_000;
    assert!(store.record_typed_runner_head_state(&binding, &head.state, &next, None, 5).unwrap());

    let confirmed = runtime.runner_head_flush_using(json!({"agent_id":HEAD}), true, &backend).await.unwrap_err();
    assert_eq!(confirmed.code, "runner_head_fixed_member_changed");
    assert!(confirmed.detail.as_ref().is_none_or(|detail| detail["retryable"] != true && detail.get("generation").is_none()));
    let calls = backend.base.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().all(|(method, _)| method == "session.baseline"));
}

async fn capture_next_view_unsupported(samples: &mut PlanSamples, batch: bool) {
    let (runtime, backend, _, dir) = fixture();
    let store = &backend.base.store;
    seed_waiting_next_view(store, batch);
    let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    let before = store.typed_runner_head_for(&binding).unwrap().unwrap().state;
    backend.replies.lock().unwrap().extend([
        Ok(next_view_baseline(false, false)),
        Ok(if batch {
            json!({"accepted_generation":2,"pending":{"generation":2,"policy":"immediately"},"run_in_progress":false,"applies_from_next_run":true})
        } else {
            json!({"pending":{"generation":1,"policy":"immediately"}})
        }),
    ]);
    let (name, params, reply) = if batch {
        let other = flush_batch::UNCHANGED_HEAD;
        flush_batch::seed_runner_head(store, &dir, other);
        let params = json!({"agent_ids":[HEAD,other],"when":"next_view","pending_generation":{(HEAD):1}});
        let reply = runtime.runner_head_flush_using(params.clone(), true, &backend).await.unwrap();
        assert_eq!(reply, json!({"results":[
            {"agent_id":HEAD,"outcome":"refused","code":"next_view_unsupported","message":NEXT_VIEW_UNSUPPORTED_MESSAGE},
            {"agent_id":other,"outcome":"unchanged","generation":0,"applied_generation":0,"run_in_progress":false,"applies_from_next_run":false}
        ]}));
        ("flush-batch-next-view-unsupported", params, reply)
    } else {
        let params = json!({"agent_id":HEAD,"when":"next_view","pending_generation":1});
        let error = runtime.runner_head_flush_using(params.clone(), true, &backend).await.unwrap_err();
        assert_eq!(error.code, "next_view_unsupported");
        assert_eq!(error.message, NEXT_VIEW_UNSUPPORTED_MESSAGE);
        assert_eq!(error.detail, None);
        ("flush-next-view-unsupported", params, serde_json::to_value(error).unwrap())
    };
    assert_eq!(backend.base.compositions.load(Ordering::SeqCst), 0);
    let calls = backend.base.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "session.baseline");
    assert_eq!(store.typed_runner_head_for(&binding).unwrap().unwrap().state, before);
    samples.add(name, OP_FLUSH, params, vec![reply]);
}

#[tokio::test]
async fn flush_next_view_unsupported_refuses_without_changing_the_waiting_plan() {
    capture_next_view_unsupported(&mut PlanSamples::default(), false).await;
}

#[tokio::test]
async fn flush_batch_next_view_unsupported_refuses_before_recomposition() {
    capture_next_view_unsupported(&mut PlanSamples::default(), true).await;
}

#[tokio::test]
async fn flush_next_view_refuses_when_a_touched_surface_lacks_the_rung() {
    for parked in [false, true] {
        let (runtime, backend, _, _dir) = fixture();
        let store = &backend.base.store;
        seed_waiting_next_view(store, parked);
        backend.base.plan_revision.store(1, Ordering::SeqCst);
        let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
        let before = store.typed_runner_head_for(&binding).unwrap().unwrap().state;
        let baselines = if parked { 2 } else { 1 };
        backend.replies.lock().unwrap().extend(
            (0..baselines).map(|_| Ok(next_view_baseline(true, false))).chain([
                Ok(if parked {
                    json!({"accepted_generation":2,"pending":{"generation":2,"policy":"immediately"},"run_in_progress":false,"applies_from_next_run":true})
                } else {
                    json!({"pending":{"generation":1,"policy":"immediately"}})
                }),
            ]),
        );

        let params = json!({"agent_id":HEAD,"when":"next_view","pending_generation":1});
        let error = runtime.runner_head_flush_using(params, true, &backend).await.unwrap_err();
        assert_eq!(error.code, "next_view_unsupported", "parked={parked}, calls={:?}", backend.base.calls.lock().unwrap());
        assert_eq!(error.message, NEXT_VIEW_UNSUPPORTED_MESSAGE);
        assert_eq!(error.detail, None);
        let calls = backend.base.calls.lock().unwrap();
        assert_eq!(calls.len(), baselines);
        assert!(calls.iter().all(|(method, _)| method == "session.baseline"));
        assert_eq!(store.typed_runner_head_for(&binding).unwrap().unwrap().state, before);
    }
}

#[tokio::test]
async fn flush_next_view_does_not_retry_after_the_runner_refuses_the_rung() {
    for parked in [false, true] {
        let (runtime, backend, _, _dir) = fixture();
        let store = &backend.base.store;
        seed_waiting_next_view(store, parked);
        backend.base.plan_revision.store(1, Ordering::SeqCst);
        let read = || runtime.runner_head_pending_changes(json!({"agent_id":HEAD}), true);
        let before = read().await.unwrap();
        let baselines = if parked { 2 } else { 1 };
        backend.replies.lock().unwrap().extend(
            (0..baselines).map(|_| Ok(next_view_baseline(true, true))).chain([
                Err(subc_protocol::ErrorBody::new("rung_unsupported", "The supported rungs changed.")),
                Ok(if parked {
                    json!({"accepted_generation":2,"pending":{"generation":2,"policy":"immediately"},"run_in_progress":false,"applies_from_next_run":true})
                } else {
                    json!({"pending":{"generation":1,"policy":"immediately"}})
                }),
            ]),
        );

        let params = json!({"agent_id":HEAD,"when":"next_view","pending_generation":1});
        let error = runtime.runner_head_flush_using(params, true, &backend).await.unwrap_err();
        assert_eq!(error.code, "next_view_unsupported", "parked={parked}, calls={:?}", backend.base.calls.lock().unwrap());
        assert_eq!(error.message, NEXT_VIEW_UNSUPPORTED_MESSAGE);
        assert_eq!(error.detail, Some(json!({"runner_asked":true})));
        let after = read().await.unwrap();
        for field in ["generation", "applied_generation", "apply_mode", "next_view_at_ms"] {
            assert_eq!(before[field], after[field], "{field}, parked={parked}");
        }
        assert_eq!(after["pending"], true);
        let calls = backend.base.calls.lock().unwrap();
        assert_eq!(calls.len(), baselines + 1);
        assert_eq!(calls[baselines].0, if parked { "session.refresh" } else { "session.refresh_policy" });
        assert_eq!(calls[baselines].1["policy"], "on_next_view");
    }
}

#[tokio::test]
async fn flush_next_view_reports_a_plan_already_queued_for_the_next_run() {
    let (runtime, backend, _, _dir) = fixture();
    let store = &backend.base.store;
    let mut plan = store.runner_head_binding(HEAD).unwrap().unwrap().plan;
    plan["senders"] = json!([{"module":"example-notices","templates":[{"name":"new"}]}]);
    assert_eq!(accept_plan(store, &plan, Some("explicit_override"), Policy::Immediately, None, 3), 1);
    let mut baseline = next_view_baseline(true, true);
    baseline["baseline"]["pending"]["policy"] = json!("immediately");
    backend.replies.lock().unwrap().push_back(Ok(baseline));

    let params = json!({"agent_id":HEAD,"when":"next_view","pending_generation":1});
    let reply = runtime.runner_head_flush_using(params, true, &backend).await.unwrap();
    assert_eq!(reply["outcome"], "already_pending");
    assert_eq!(reply["generation"], 1);
    assert_eq!(reply["applies_from_next_run"], true);
    assert_eq!(reply["urgency_cause"], "explicit_override");
    let calls = backend.base.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "session.baseline");
}

#[tokio::test]
async fn flush_next_view_does_not_replay_an_unresolved_immediate_send() {
    let (runtime, backend, _, _dir) = fixture();
    let store = &backend.base.store;
    seed_waiting_next_view(store, true);
    let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    let head = store.typed_runner_head_for(&binding).unwrap().unwrap();
    let plan = PreparedPlan::new(&binding.plan_identity, &binding.plan).unwrap();
    let row = JournalEntry {
        policy: Some(Policy::Immediately),
        request: Some(RefreshRequest::default()),
        ..Default::default()
    };
    assert_eq!(store.reserve_typed_runner_head_refresh(&binding, &head, &head.state, &plan, row, None, 5).unwrap(), Some(2));
    backend.replies.lock().unwrap().push_back(Ok(next_view_baseline(true, true)));

    let params = json!({"agent_id":HEAD,"when":"next_view"});
    let error = runtime.runner_head_flush_using(params, true, &backend).await.unwrap_err();
    assert_eq!(error.code, "runner_head_outcome_unknown");
    let calls = backend.base.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "session.baseline");
    assert_eq!(backend.base.compositions.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn pending_plan_deadline_reloads_live() {
    let (mut runtime, backend, _, _dir) = fixture();
    runtime.use_core_config_files_for_test(crate::core_config::AppliedSettings::new());
    let store = &backend.base.store;
    let mut plan = store.runner_head_binding(HEAD).unwrap().unwrap().plan;
    plan["senders"] = json!([{"module":"example-notices","templates":[{"name":"new"}]}]);
    accept_plan(store, &plan, None, Policy::NotesUntilRebuild, None, 3);
    let settings = runtime.core_config_files();
    let params = json!({"agent_id":HEAD});
    let read = || runtime.runner_head_pending_changes(params.clone(), true);
    assert_eq!(read().await.unwrap()["next_view_at_ms"], 21_600_003);
    let default = crate::core_config::parse_config_value(&json!({"plans":{}})).unwrap();
    assert_eq!(default["plans"]["apply_at_next_view_after_hours"], 6);
    assert_eq!(default["plans"]["apply_at_next_view"], true);
    assert!(crate::core_config::parse_config_value(&json!({"plans":{"apply_at_next_view_after_hours":-1}})).is_err());
    for (enabled, hours, deadline) in [(true, json!(0.25), json!(900_003)), (false, json!(0), Value::Null), (true, json!(0), json!(3))] {
        let user = json!({"plans": {"apply_at_next_view": enabled, "apply_at_next_view_after_hours": hours}});
        let effective = crate::core_config::parse_config_value(&user).unwrap();
        assert_eq!(effective["plans"]["apply_at_next_view_after_hours"], hours);
        // The effective config includes defaults for fields the user layer cannot set.
        settings.publish(crate::core_config::applied::fixtures::view(Some(user), None));
        let reply = read().await.unwrap();
        assert_eq!(reply["next_view_at_ms"], deadline);
        assert_eq!(reply.get("next_view_at_ms").is_none(), deadline.is_null());
    }
}

#[tokio::test]
async fn plan_change_view_vectors_match_real_handlers() {
    let mut samples = PlanSamples::default();
    capture_pending_samples(&mut samples).await;
    samples.check_or_record();
    let mut samples = PlanSamples::default();
    capture_flush_samples(&mut samples).await;
    capture_next_view(&mut samples).await;
    capture_next_view_unsupported(&mut samples, false).await;
    capture_next_view_unsupported(&mut samples, true).await;
    samples.check_or_record();
}

#[tokio::test]
async fn pending_empty_replies_report_applied_generation() {
    let (runtime, backend, _, _dir) = fixture();
    let store = &backend.base.store;
    let params = json!({"agent_id": HEAD});
    // Nothing waits: the phone reads this after a flush tap to tell
    // "it applied" from "nothing is waiting".
    let reply = runtime
        .runner_head_pending_changes(params.clone(), true)
        .await
        .unwrap();
    assert_eq!(reply["pending"], false);
    assert_eq!(reply["applied_generation"], 0);

    // A model-only waiting plan stays hidden until the next message, but the
    // reply still reports the observed baseline.
    let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    let mut plan = binding.plan.clone();
    plan["model"] = binding.model.clone();
    plan["model"]["model"] = json!("claude-opus-5-5");
    let generation = accept_plan(
        store,
        &plan,
        Some("explicit_override"),
        Policy::Immediately,
        Some(ToolDefinitions::new()),
        3,
    );
    let reply = runtime
        .runner_head_pending_changes(params.clone(), true)
        .await
        .unwrap();
    assert_eq!(reply["pending"], false);
    assert_eq!(reply["applied_generation"], 0);

    // Once the runner applies that generation, the empty reply reports it.
    observe_application(store, generation);
    let reply = runtime
        .runner_head_pending_changes(params.clone(), true)
        .await
        .unwrap();
    assert_eq!(reply["pending"], false);
    assert_eq!(reply["applied_generation"], generation);
}
