use super::*;
use prefrontal_base::runner_head::RunnerHeadPort;
use prefrontal_base::runner_head_refresh::{self, PlanWait, RefreshAction};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::runner_head_typed::{
    Acknowledgement, Baseline, JournalEntry, Outcome, Policy, PreparedPlan, PreparedText,
    RefreshRequest, ToolDefinitions,
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Change {
    NoticeTemplates,
    OtherDetails,
    ToolAdded,
    ToolSchema,
    SystemText,
    Model,
}

fn seed_pending_change(
    store: &AlfonsoCoreStore,
    agent: &str,
    change: Change,
    start_after: Option<i64>,
) -> i64 {
    let mut binding = store.runner_head_binding(agent).unwrap().unwrap();
    // Install a typed initial generation through the same admission path as a new head.
    store
        .with_board_write_for_test(|c| {
            c.execute("DELETE FROM runner_head_binding WHERE agent_id=?1", [agent])
        })
        .unwrap();
    binding.plan =
        json!({"model":{"provider":"anthropic","model":"claude"},"composition":{"providers":[]}});
    let tools =
        json!([{"provider":"example-tools","tools":[{"name":"example","capabilities":[]}]}]);
    if change == Change::NoticeTemplates {
        binding.plan["senders"] =
            json!([{"module":"example-notices","templates":[{"name":"example-old"}]}]);
    }
    if change == Change::ToolSchema {
        binding.plan["composition"]["providers"] = tools.clone();
    }
    let definitions = |kind: &str| {
        ToolDefinitions::from([(
            "example".into(),
            json!({"name":"example","module":"example-tools","input_schema":{"type":kind}}),
        )])
    };
    binding.plan_identity =
        prefrontal_base::fetch_plan::plan::plan_identity(&binding.plan).unwrap();
    binding.adopted_at_ms = None;
    store.record_runner_head_plan(&binding, 1).unwrap();
    store
        .seed_runner_head_tool_snapshot(
            &binding,
            &if change == Change::ToolSchema {
                definitions("object")
            } else {
                ToolDefinitions::new()
            },
        )
        .unwrap();
    store
        .mark_runner_head_adopted(agent, &binding.plan_identity, 2)
        .unwrap();
    let binding = store.runner_head_binding(agent).unwrap().unwrap();
    let mut next = binding.plan.clone();
    if matches!(change, Change::ToolAdded | Change::Model) {
        next["composition"]["providers"] = tools;
    }
    if change == Change::Model {
        next["model"]["model"] = json!("claude-new");
    }
    if change == Change::NoticeTemplates {
        next["senders"] = json!([{"module":"example-notices","templates":[{"name":"example"}]}]);
    }
    if change == Change::OtherDetails {
        next["cache"] = json!({"ttl":"1h"});
    }
    let text = (change == Change::SystemText).then(|| {
        PreparedText::new(&[
            json!({"item":{"provider":"example-text"},"sha256":"text-digest","text":"Sample text"}),
        ])
        .unwrap()
    });
    let prepared = PreparedPlan::new(
        &prefrontal_base::fetch_plan::plan::plan_identity(&next).unwrap(),
        &next,
    )
    .unwrap()
    .with_tool_definitions(Some(
        if matches!(change, Change::ToolAdded | Change::ToolSchema) {
            definitions(if change == Change::ToolSchema {
                "string"
            } else {
                "object"
            })
        } else {
            ToolDefinitions::new()
        },
    ));
    let mut row = JournalEntry {
        policy: Some(if change == Change::Model {
            Policy::Immediately
        } else {
            Policy::OnPrefixRebuild
        }),
        requested_at_ms: Some(AT),
        request: Some(RefreshRequest {
            urgency_cause: (change == Change::ToolSchema).then(|| "explicit_override".into()),
            ..Default::default()
        }),
        ..Default::default()
    };
    if let Some(text) = &text {
        row.snapshot = text.snapshot();
    }
    accept_change(store, &binding, &prepared, row, text.as_ref(), start_after)
}

fn accept_change(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    prepared: &PreparedPlan,
    row: JournalEntry,
    text: Option<&PreparedText>,
    start_after: Option<i64>,
) -> i64 {
    let head = store.typed_runner_head_for(binding).unwrap().unwrap();
    let mut next = head.state.clone();
    if let Some(generation) = start_after {
        next.details.observed_generation = Some(generation);
    }
    let generation = store
        .reserve_typed_runner_head_refresh(binding, &head, &next, prepared, row, text, AT)
        .unwrap()
        .unwrap();
    assert!(store
        .acknowledge_typed_runner_head_refresh(
            binding,
            generation,
            Acknowledgement {
                outcome: Outcome::Accepted,
                reply: None,
                refused_runner_capabilities: None,
                accepted_plan: Some(prepared),
                head_change: None,
            },
            AT
        )
        .unwrap());
    generation
}

fn observe_application(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding, generation: i64) {
    let head = store.typed_runner_head_for(binding).unwrap().unwrap();
    let mut next = head.state.clone();
    next.details.baseline = Some(Baseline {
        applied_generation: generation,
        accepted_generation: Some(generation),
        pending: None,
        pending_failure: None,
        extensions: Default::default(),
    });
    assert!(store
        .record_typed_runner_head_state(binding, &head.state, &next, None, AT + 1)
        .unwrap());
}

fn seed_inherited_immediate(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding, explicit: bool) {
    let mut plan = binding.plan.clone();
    plan["senders"] = json!([{"module":"example-notices","templates":[{"name":"Sample text"}]}]);
    let prepared = PreparedPlan::new(
        &prefrontal_base::fetch_plan::plan::plan_identity(&plan).unwrap(),
        &plan,
    )
    .unwrap();
    for generation in 177..=189 {
        let binding = store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .unwrap();
        let cause = match generation {
            189 => "inherited_immediate",
            188 if !explicit => "inherited_immediate",
            185..=188 if explicit => "explicit_override",
            184 if !explicit => "explicit_override",
            _ => "restored_tools",
        };
        assert_eq!(
            accept_change(
                store,
                &binding,
                &prepared,
                JournalEntry {
                    policy: Some(Policy::Immediately),
                    requested_at_ms: Some(AT),
                    request: Some(RefreshRequest {
                        urgency_cause: Some(cause.into()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                None,
                None,
            ),
            generation,
        );
    }
}

#[derive(Clone, Copy)]
enum Schedule {
    FreePoints,
    Now,
    NextViewFallback,
    InheritedImmediate { explicit: bool },
}

struct IdleRunner;

#[subc_client_rs::async_trait]
impl RunnerHeadPort for IdleRunner {
    async fn call(&self, method: &str, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        Ok(match method {
            "session.baseline" => json!({"state":"ready","baseline":{
                "accepted_generation":1,"applied_generation":0,"pending":{"generation":1,"policy":"on_prefix_rebuild"}}}),
            "session.refresh" => {
                assert_eq!(params["generation"], 2);
                assert_eq!(params["policy"], "immediately");
                json!({"accepted_generation":2,"pending":{"generation":2,"policy":"immediately"},
                    "run_in_progress":false,"applies_from_next_run":true})
            }
            "session.refresh_policy" => {
                assert_eq!(params["generation"], 1);
                assert_eq!(params["policy"], "immediately");
                json!({"pending":{"generation":1,"policy":"immediately"}})
            }
            _ => panic!("unexpected call: {method}"),
        })
    }
}

async fn capture(change: Change, schedule: Schedule) -> (Value, Vec<Value>, Value) {
    let (handler, _) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    seed_source(store, "opencode2");
    let inherited = matches!(schedule, Schedule::InheritedImmediate { .. });
    let applied = if inherited { 176 } else { 0 };
    assert_eq!(
        seed_pending_change(store, AGENT, change, inherited.then_some(175)),
        if inherited { 176 } else { 1 },
    );
    let binding = store.runner_head_binding(AGENT).unwrap().unwrap();
    let (generation, count, apply_mode, applies) = match schedule {
        Schedule::FreePoints => (1, 1, "free_points", "rebuild"),
        Schedule::Now => {
            let outcome = runner_head_refresh::flush_current(store, &binding, &IdleRunner, AT)
                .await
                .unwrap();
            assert_eq!(outcome.action, RefreshAction::Sent);
            assert_eq!(outcome.status["generation"], 2);
            (2, 2, "now", "next_run")
        }
        Schedule::NextViewFallback => {
            runner_head_refresh::reconcile_pending_plans(
                store,
                &binding,
                &IdleRunner,
                AT,
                PlanWait::AfterMs(0),
            )
            .await
            .unwrap();
            (1, 1, "next_run", "next_run")
        }
        Schedule::InheritedImmediate { explicit } => {
            observe_application(store, &binding, applied);
            seed_inherited_immediate(store, &binding, explicit);
            (
                189,
                13,
                if explicit { "now" } else { "next_run" },
                "next_run",
            )
        }
    };
    let mut module = ModuleHarness::start(|_| handler, std::iter::empty()).await;
    let terminal = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(198, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("test-terminal", "test-terminal"),
            )
            .with_principal(Principal::Direct),
        )
        .await;
    let corr = request(
        &mut module,
        terminal,
        "runner_head.pending_changes",
        json!({"agent_id":AGENT}),
    )
    .await;
    let reply = module.read_reply(terminal, corr).await;
    assert_eq!(reply.header.ty, FrameType::Response);
    let pending = serde_json::from_slice::<Value>(&reply.body).unwrap()["result"].take();
    let internal = change == Change::OtherDetails;
    assert_eq!(pending["pending"], change != Change::Model, "{change:?}");
    if change != Change::Model {
        assert_eq!(pending["pending_generation"], generation);
        assert_eq!(pending["applied_generation"], applied);
        assert_eq!(
            pending["notice_templates_changed"],
            change == Change::NoticeTemplates,
            "{change:?}"
        );
        assert_eq!(
            pending["other_plan_details_changed"],
            change == Change::OtherDetails,
            "{change:?}"
        );
        if change == Change::ToolSchema {
            assert_eq!(pending["tools_changed"][0]["name"], "example");
        }
        if change == Change::SystemText {
            assert_eq!(pending["system_text"][0]["module"], "example-text");
        }
    }

    let route = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(197, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:baa6a4f7006ef70e", "ckios-install"),
            )
            .with_principal(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        )
        .await;

    let corr = request(&mut module, route, "fleet.status", json!({})).await;
    let reply = module.read_reply(route, corr).await;
    assert_eq!(reply.header.ty, FrameType::Response);
    let mut result = serde_json::from_slice::<Value>(&reply.body).unwrap()["result"].take();
    let expected = json!({"pending":count,"pending_generation":generation,"apply_mode":apply_mode,
        "since_ms":AT,"applies":applies,"model_change":false,"internal_only":internal});
    replace_fleet_token(&mut result, "token", 1);

    let corr = request(&mut module, route, "fleet.status_watch", json!({})).await;
    let mut initial = notice(&mut module, route, corr).await;
    assert_eq!(initial["kind"], "resync");
    replace_fleet_token(&mut initial, "cursor", 1);
    if change == Change::Model {
        assert!(fleet_row(&result).get("plan").is_none());
        assert!(fleet_row(&initial).get("plan").is_none());
        module.shutdown().await;
        return (result, vec![initial], pending);
    }
    assert_eq!(fleet_row(&result)["plan"], expected);
    assert_eq!(fleet_row(&initial)["plan"], expected);
    assert_eq!(pending["applies"], applies);
    assert_eq!(pending["apply_mode"], apply_mode);

    let binding = store.runner_head_binding(AGENT).unwrap().unwrap();
    observe_application(store, &binding, generation);
    let mut patch = notice(&mut module, route, corr).await;
    assert_eq!(patch["kind"], "changes");
    assert_eq!(fleet_row(&patch).get("plan"), Some(&Value::Null));
    replace_fleet_token(&mut patch, "cursor", 2);

    let corr = request(&mut module, route, "fleet.status", json!({})).await;
    let reply = module.read_reply(route, corr).await;
    assert_eq!(reply.header.ty, FrameType::Response);
    let after_apply = serde_json::from_slice::<Value>(&reply.body).unwrap();
    assert!(fleet_row(&after_apply["result"]).get("plan").is_none());
    module.shutdown().await;
    (result, vec![initial, patch], pending)
}

#[tokio::test]
async fn plan_change_fleet_watch_vectors_match_real_handlers() {
    let (fleet, watch, _) = capture(Change::ToolAdded, Schedule::FreePoints).await;
    let (internal_fleet, internal_watch, _) =
        capture(Change::OtherDetails, Schedule::FreePoints).await;
    let (notice_fleet, notice_watch, _) =
        capture(Change::NoticeTemplates, Schedule::FreePoints).await;
    let (model_fleet, model_watch, _) = capture(Change::Model, Schedule::FreePoints).await;
    let (now_fleet, _, _) = capture(Change::NoticeTemplates, Schedule::Now).await;
    let (fallback_fleet, _, _) = capture(Change::NoticeTemplates, Schedule::NextViewFallback).await;
    for (name, fleet) in [
        ("response.pending-plan-model-visible.json", &notice_fleet),
        ("response.pending-plan-internal-only.json", &internal_fleet),
        ("response.pending-plan-idle-apply-now.json", &now_fleet),
        (
            "response.pending-plan-next-view-fallback.json",
            &fallback_fleet,
        ),
    ] {
        let mut fleet = fleet.clone();
        fleet["token"] = json!("opaque-view-token");
        check_or_record("fleet-status-v1", name, &fleet);
    }
    for (name, method, replies) in [
        ("fleet-status.json", "fleet.status", vec![fleet]),
        ("fleet-status-watch.json", "fleet.status_watch", watch),
        (
            "fleet-status-internal-only.json",
            "fleet.status",
            vec![internal_fleet],
        ),
        (
            "fleet-status-watch-internal-only.json",
            "fleet.status_watch",
            internal_watch,
        ),
        (
            "fleet-status-notice-templates.json",
            "fleet.status",
            vec![notice_fleet],
        ),
        (
            "fleet-status-watch-notice-templates.json",
            "fleet.status_watch",
            notice_watch,
        ),
        // A waiting model change applies at the head's next message, so its
        // row carries no `plan` at all.
        (
            "fleet-status-model-change.json",
            "fleet.status",
            vec![model_fleet],
        ),
        (
            "fleet-status-watch-model-change.json",
            "fleet.status_watch",
            model_watch,
        ),
    ] {
        let value = json!({"consumers":["desktop"],"request":{"method":method,"params":{}},"replies":replies});
        check_or_record("plan-change-view-v1", name, &value);
    }
}

async fn capture_inherited_vectors(origin: &str, explicit: bool) {
    let (mut fleet, watch, pending) = capture(
        Change::NoticeTemplates,
        Schedule::InheritedImmediate { explicit },
    )
    .await;
    for (name, method, params, replies) in [
        (
            format!("pending-inherited-{origin}.json"),
            "runner_head.pending_changes",
            json!({"agent_id":AGENT}),
            vec![pending],
        ),
        (
            format!("fleet-status-watch-inherited-{origin}.json"),
            "fleet.status_watch",
            json!({}),
            watch,
        ),
    ] {
        let value = json!({"consumers":["desktop"],"request":{"method":method,"params":params},"replies":replies});
        check_or_record("plan-change-view-v1", &name, &value);
    }
    fleet["token"] = json!("opaque-view-token");
    check_or_record(
        "fleet-status-v1",
        &format!("response.pending-plan-inherited-{origin}.json"),
        &fleet,
    );
}

#[tokio::test]
async fn plan_change_inherited_explicit_vectors_match_real_handlers() {
    capture_inherited_vectors("explicit", true).await;
}

#[tokio::test]
async fn plan_change_inherited_automatic_vectors_match_real_handlers() {
    capture_inherited_vectors("automatic", false).await;
}

fn check_or_record(set: &str, name: &str, value: &Value) {
    let bytes = format!("{}\n", serde_json::to_string_pretty(value).unwrap());
    if let Some(output) = std::env::var_os("PLAN_CHANGE_FLEET_VECTOR_OUTPUT") {
        let dir = Path::new(&output).join(set);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(name), bytes).unwrap();
        return;
    }
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(set)
        .join(name);
    if std::env::var_os("RECORD_PLAN_CHANGE_VIEW_SAMPLES").is_some() {
        fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(fs::read_to_string(path).unwrap(), bytes, "{name}");
}

#[tokio::test]
async fn plan_change_fleet_classifies_schema_and_text_as_model_visible() {
    for change in [Change::ToolSchema, Change::SystemText] {
        capture(change, Schedule::FreePoints).await;
    }
}
