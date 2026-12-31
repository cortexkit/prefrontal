use super::*;

#[path = "ask_append_vectors_tests.rs"]
mod ask_append_vectors;
#[path = "runner_head_ask_attachment_tests.rs"]
mod ask_attachment_reads;
#[path = "runner_head_attestation_tests.rs"]
pub(super) mod attestation;
#[path = "runner_head_tool_runtime_config_tests.rs"]
mod config_admission;
#[path = "runner_head_tool_control_tests.rs"]
mod controls;
#[path = "runner_head_external_rooms_tests.rs"]
mod external_rooms;
#[path = "runner_head_fork_calls_tests.rs"]
mod fork_calls;
#[path = "runner_head_tool_runtime_catalog_tests.rs"]
mod live_catalog;
#[path = "runner_head_search_relay_tests.rs"]
mod search_relays;
#[path = "work_id_tool_tests.rs"]
mod work_id_tools;
#[path = "workspace_tool_tests.rs"]
mod workspace;
use prefrontal_core::peer_messages::PeerMessageStore;
use prefrontal_core::rooms::RoomStore;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use subc_client_rs::test_support::{FrameType, ModuleHarness};
use subc_protocol::Principal;

const RUNNER: &str = "thalamus-harness";

#[test]
fn knowhow_ranking_future_stays_off_the_shared_tool_dispatch_stack() {
    fn future_size<F: std::future::Future>(_: impl FnOnce() -> F) -> usize {
        std::mem::size_of::<F>()
    }
    fn argument<T>() -> T {
        panic!("future type inference does not evaluate arguments")
    }

    // Infer the generated types without constructing either future. In an
    // unoptimized build these poll frames nest with the runner-head tool chain.
    let search = future_size(|| {
        let ctx: &RequestCtx = argument();
        crate::knowhow_search_runtime::handle_knowhow_tool_call(
            argument(),
            argument(),
            argument(),
            argument(),
            None,
            ctx.cancelled(),
        )
    });
    let request = future_size(|| {
        let handler: &CoreHandler = argument();
        handler.handle_request_inner(argument(), Vec::new(), 0, None, argument())
    });
    for (name, size, budget) in [
        ("handle_knowhow_tool_call", search, 8 * 1024),
        ("CoreHandler::handle_request_inner", request, 24 * 1024),
    ] {
        eprintln!("Knowhow dispatch future bytes: {name}={size} budget={budget}");
        assert!(
            size <= budget,
            "{name} future grew to {size} bytes, above its {budget}-byte inline budget; heap-allocate its large child futures"
        );
    }
}

#[test]
fn mime_for_path_recognizes_text_attachments_without_changing_other_types() {
    for extension in [
        "rs", "ts", "tsx", "js", "jsx", "mjs", "py", "sh", "bash", "zsh", "go", "swift", "kt",
        "java", "c", "h", "cpp", "toml", "yaml", "yml", "log", "sql", "ini", "cfg", "env", "txt",
    ] {
        assert_eq!(
            mime_for_path(std::path::Path::new(&format!("file.{extension}"))),
            "text/plain"
        );
    }
    for (title, expected) in [
        ("proposed.diff", "text/x-diff"),
        ("proposed.PATCH", "text/x-diff"),
        ("config.JSONC", "application/json"),
        ("config.json", "application/json"),
        ("image.png", "image/png"),
        ("readme.md", "text/markdown"),
        ("open-close.mp4", "video/mp4"),
        ("clip.M4V", "video/mp4"),
        ("screen.mov", "video/quicktime"),
        ("demo.webm", "video/webm"),
        ("call.wav", "audio/wav"),
        ("call.MP3", "audio/mpeg"),
        ("memo.m4a", "audio/mp4"),
        ("memo.aac", "audio/aac"),
        ("music.flac", "audio/flac"),
        ("voice.ogg", "audio/ogg"),
        ("voice.opus", "audio/ogg"),
        ("file.unknown", "application/octet-stream"),
    ] {
        assert_eq!(
            mime_for_path(std::path::Path::new(title)),
            expected,
            "{title}"
        );
    }
}

struct Fixture {
    handler: CoreHandler,
    state: Arc<CoreState>,
    head: RouteContext,
    agent_id: String,
}

impl Fixture {
    /// An OpenCode head adopted onto [`RUNNER`] with a plan whose core item
    /// composed `plan_tools`.
    async fn new(plan_tools: &[&str]) -> Self {
        Self::with_manager(plan_tools, |_| {}).await
    }

    async fn with_manager(
        plan_tools: &[&str],
        configure: impl FnOnce(&mut ManagerRuntime),
    ) -> Self {
        Self::with_runner("opencode", RUNNER, plan_tools, configure).await
    }

    /// A plan that composes a meeting tool comes from a persona that selected
    /// the meetings tool group, so its routes select it too.
    async fn with_runner(
        harness: &str,
        runner: &str,
        plan_tools: &[&str],
        configure: impl FnOnce(&mut ManagerRuntime),
    ) -> Self {
        let meetings = plan_tools
            .iter()
            .any(|tool| prefrontal_core_module::runner_head_tools::MEETING_TOOLS.contains(tool));
        Self::with_runner_routes(harness, runner, plan_tools, meetings, configure).await
    }

    async fn with_runner_routes(
        harness: &str,
        runner: &str,
        plan_tools: &[&str],
        meetings_selected: bool,
        configure: impl FnOnce(&mut ManagerRuntime),
    ) -> Self {
        let (handler, mut head) = crate::bind_identity_tests::session_state_fixture_with_manager(
            harness, true, configure,
        )
        .await;
        let state = handler.state().unwrap();
        let agent_id = head
            .scope
            .as_ref()
            .unwrap()
            .attributes
            .agent_id
            .clone()
            .unwrap();
        if matches!(harness, "broca" | "claude-code") {
            // The shared fixture starts Claude Code on an OpenCode residence
            // and Broca with an agent record that has no live session address.
            let old = state
                .store
                .get_agent_row(&agent_id)
                .unwrap()
                .unwrap()
                .residence
                .unwrap();
            let mut residence = old.clone();
            if harness == "claude-code" {
                residence.harness =
                    prefrontal_core_store::agent_registry::ResidenceHarness::ClaudeCode;
            }
            residence.address_json =
                json!({"session":"ses_caller", "project_root":head.route_origin_path}).to_string();
            residence.epoch += 1;
            state
                .store
                .set_runner_head_residence(&agent_id, Some(&old), &residence, 2)
                .unwrap();
            let row = state
                .store
                .session_scope_for_agent(&agent_id)
                .unwrap()
                .unwrap();
            let record =
                prefrontal_core_module::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID);
            head.scope = Some(
                subc_protocol::scope::ScopeStamp::new(
                    Principal::Reserved {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    record.scope_ref,
                    record.scope_epoch,
                    record.kind,
                )
                .with_attributes(record.attributes)
                .with_parent(record.parent)
                .with_owner_authorized(true),
            );
        }
        let tools: Vec<Value> = plan_tools
            .iter()
            .map(|name| json!({"name": name}))
            .collect();
        // Tool calls read the project's applied settings, so publish a view.
        let root = head.route_origin_path.clone();
        prefrontal_core_module::core_config::applied::fixtures::publish_project(
            state.manager.core_config_files(),
            &root,
            json!({}),
        );
        // Built-in personas never select meetings; the projection stays
        // protected so every other tool keeps its legacy admission.
        let routes =
            meetings_selected.then(
                || prefrontal_core_store::runner_head_typed::RouteProjection {
                    selected_groups: [
                        prefrontal_core_module::fetch_plan::head_tool_groups::MEETINGS.to_owned(),
                    ]
                    .into(),
                    protected: true,
                    ..Default::default()
                },
            );
        let binding = RunnerHeadBinding {
            agent_id: agent_id.clone(),
            runner_module: runner.into(),
            harness: harness.into(),
            native_session: "ses_caller".into(),
            project_root: head.route_origin_path.to_string_lossy().into_owned(),
            model: json!({"provider": "p", "model": "m"}),
            plan: json!({"system_text_items":[{"provider":prefrontal_core::MODULE_ID,"params":{"options":{}}}],"composition": {"providers": [
                {"provider": "aft", "tools": [{"name": "bash"}]},
                {"provider": prefrontal_core::MODULE_ID, "tools": tools},
            ]}}),
            plan_identity: "plan-test".into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        match routes {
            Some(routes) => {
                state
                    .store
                    .record_rechecked_runner_head_plan_mode(&binding, false, 1, None, Some(routes))
                    .unwrap();
            }
            None => {
                state.store.record_runner_head_plan(&binding, 1).unwrap();
            }
        }
        assert!(state
            .store
            .mark_runner_head_adopted(&agent_id, "plan-test", 1)
            .unwrap());
        Self {
            handler,
            state,
            head,
            agent_id,
        }
    }

    /// A tool route under the head's scope, carried by `carrier`.
    async fn bind(&self, module: &mut ModuleHarness, carrier: &str, id: u16) -> RouteHandle {
        self.bind_with_capabilities(module, carrier, id, Vec::new())
            .await
    }

    async fn bind_with_capabilities(
        &self,
        module: &mut ModuleHarness,
        carrier: &str,
        id: u16,
        capabilities: Vec<String>,
    ) -> RouteHandle {
        let request = RouteBindRequest::new(
            RouteHandle::detached(id, 1),
            RouteTarget::ToolProvider {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new("opencode", "ses_caller"),
        )
        .with_principal(Principal::Reserved {
            module_id: carrier.into(),
        })
        .with_scope(self.head.scope.clone().unwrap());
        module
            .bind_route(if capabilities.is_empty() {
                request
            } else {
                request.with_consumer_capabilities(capabilities)
            })
            .await
    }
}

#[tokio::test]
async fn runner_head_scoped_read_admission_does_not_load_binding_payload() {
    use prefrontal_core_store::runner_head::binding_payload_reads_on_this_thread;

    let mut f = Fixture::new(&["board.read"]).await;
    f.head.carrier = Some(Principal::Reserved {
        module_id: RUNNER.into(),
    });
    let mut binding = f
        .state
        .store
        .runner_head_binding(&f.agent_id)
        .unwrap()
        .unwrap();
    binding.plan["large_member"] = json!("x".repeat(80_000));
    binding.plan_identity = "read-plan".into();
    f.state.store.record_runner_head_plan(&binding, 2).unwrap();
    let admit = |method| {
        let mut envelope = serde_json::from_value(json!({"method":method,"params":{}})).unwrap();
        admit_read_request(
            &f.state,
            prefrontal_core::MODULE_ID,
            Some(&f.head),
            &mut envelope,
            SessionStateStamp::Run,
        )
    };
    let before = binding_payload_reads_on_this_thread();
    let refuse = |method| {
        let error = admit(method).unwrap_err();
        assert!(
            matches!(error, HandlerOutcome::Error { ref code, .. } | HandlerOutcome::ErrorWithDetail { ref code, .. }
            if code == prefrontal_core_module::carrier_ops::NOT_PERMITTED),
            "{error:?}"
        );
    };
    for _ in 0..2 {
        admit("board.read").unwrap();
        refuse("board.waits_on_me");
    }
    let composition = || {
        f.state
            .store
            .runner_head_carrier_composition(&f.agent_id, RUNNER)
            .unwrap()
            .unwrap()
    };
    let original = composition();
    assert!(Arc::ptr_eq(&original, &composition()));
    assert_eq!(binding_payload_reads_on_this_thread(), before);
    binding.plan_identity = "replacement-read-plan".into();
    binding.plan["composition"]["providers"][1]["tools"][0]["name"] = json!("board.waits_on_me");
    f.state.store.record_runner_head_plan(&binding, 3).unwrap();
    let before = binding_payload_reads_on_this_thread();
    refuse("board.read");
    admit("board.waits_on_me").unwrap();
    assert!(!Arc::ptr_eq(&original, &composition()));
    assert_eq!(binding_payload_reads_on_this_thread(), before);
}

/// Send one tool call; the reply frame type and its decoded body.
async fn call(
    module: &mut ModuleHarness,
    route: RouteHandle,
    name: &str,
    args: Value,
) -> (FrameType, Value) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let n = CALLS.fetch_add(1, Ordering::Relaxed);
    call_keyed(module, route, name, args, &format!("runner-{name}-{n}")).await
}

/// [`call`] with its own host call id, for tools that dedupe a replayed id.
async fn call_keyed(
    module: &mut ModuleHarness,
    route: RouteHandle,
    name: &str,
    args: Value,
    key: &str,
) -> (FrameType, Value) {
    let corr = module
        .send_request(
            route,
            serde_json::to_vec(&json!({"name": name, "arguments": args, "call_key": key})).unwrap(),
        )
        .await;
    let reply = module.read_reply(route, corr).await;
    (
        reply.header.ty,
        serde_json::from_slice(&reply.body).unwrap(),
    )
}

#[tokio::test]
async fn oversized_work_spec_refusal_keeps_code_findings_and_saved_reply() {
    use prefrontal_base::peer_presence::BoxFuture;
    use prefrontal_base::routing_cooldown::{
        RouteCooldownRecorder, RouteCooldownUpdate, RouteSelectInput, RouteSelectResult,
    };
    use prefrontal_base::tool_result_pages::PAGE_BYTES;

    struct Catalog;
    impl RouteCooldownRecorder for Catalog {
        fn record_cooldown(&self, _: RouteCooldownUpdate) -> BoxFuture<'_, Result<(), String>> {
            panic!("a refused draft must not affect routing")
        }

        fn select_route(
            &self,
            _: RouteSelectInput,
        ) -> BoxFuture<'_, Result<RouteSelectResult, String>> {
            panic!("a refused draft must not select a model")
        }

        fn catalog_model_keys(&self) -> BoxFuture<'_, Result<Vec<String>, String>> {
            Box::pin(async { Ok(vec!["p/m".into()]) })
        }
    }

    let f = Fixture::with_manager(&["work"], |manager| {
        manager.use_route_cooldown_recorder_for_test(Arc::new(Catalog));
    })
    .await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 991).await;
    let project = &f.head.route_origin_path;
    let draft = project.join("oversized-refusal.md");
    let echoed = format!("{}end-of-invalid-value", "\"雪".repeat(10_000));
    std::fs::write(&draft, format!("---\nrounds_cap: x{echoed}\n---\n")).unwrap();

    let (frame, body) = call(
        &mut module,
        route,
        "work",
        json!({"action":"spec", "draft":draft}),
    )
    .await;
    assert_eq!(frame, FrameType::Response);
    assert_eq!(
        body["errorCode"],
        "draft_invalid",
        "{}",
        body["content"][0]["text"]
            .as_str()
            .unwrap_or_default()
            .chars()
            .take(400)
            .collect::<String>()
    );
    let bytes = serde_json::to_vec(&body).unwrap().len();
    assert!(
        bytes <= PAGE_BYTES,
        "spec refusal serialized to {bytes} bytes"
    );
    assert_eq!(body["isError"], true);
    let text = body["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("No campaign was created"), "{text}");
    assert!(text.contains("intent must be non-empty"), "{text}");
    assert!(text.contains("rounds_cap is not an integer"), "{text}");
    assert!(!text.contains("end-of-invalid-value"));

    let output_dir = project.join(prefrontal_base::task_output::OUTPUT_DIR);
    let paths = std::fs::read_dir(output_dir).unwrap();
    let path = paths
        .map(|entry| entry.unwrap().path())
        .find(|path| text.contains(path.to_str().unwrap()))
        .expect("the refusal names its saved output file");
    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert!(saved["structuredContent"]["message"]
        .as_str()
        .unwrap()
        .contains(&echoed));
    module.shutdown().await;
}

#[tokio::test]
async fn core_head_tool_errors_match_provider_contract() {
    let f = Fixture::new(&["work", "ask", "board", "room_wait", "sidekick", "notify"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 990).await;
    for (name, args, code) in [
        ("work", json!({"action":"show"}), "invalid_arguments"),
        (
            "work",
            json!({"action":"cancel","id":"wi_missing_contract"}),
            "not_found",
        ),
        (
            "ask",
            json!({"action":"read","id":"ask_missing_contract"}),
            "not_found",
        ),
        ("board", json!({"verb":"update"}), "tool_execution_failed"),
        (
            "room_wait",
            json!({"room_id":"rm_missing_contract","budget_ms":0}),
            "not_found",
        ),
        ("sidekick", json!({"request":"old form"}), "invalid_request"),
        (
            "notify",
            json!({"action":"resolve"}),
            "notice_target_missing",
        ),
    ] {
        let (frame, reply) = call(&mut module, route, name, args).await;
        assert_eq!(frame, FrameType::Response, "{name}: {reply}");
        let result: cortexkit_role_tool_provider::result::ToolResult =
            serde_json::from_value(reply.clone()).unwrap();
        cortexkit_role_tool_provider::result::validate(&result)
            .unwrap_or_else(|error| panic!("{name}: {error}: {reply}"));
        assert_eq!(reply["isError"], true, "{name}: {reply}");
        assert_eq!(reply["errorCode"], code, "{name}: {reply}");
        if name == "ask" {
            assert_eq!(
                reply["content"][0]["text"],
                "not_found: No ask with this id is yours to read. A Fonso reads only the asks it filed or that were routed to it; if another Fonso filed this one, ask that Fonso to send you the answer with `attest`. Asks to the person are kept; your other answered asks are deleted 30 days after they close."
            );
        }
        if name == "notify" {
            assert_eq!(reply["structuredContent"]["code"], "notice.target_missing");
        }
    }
    let (_, success) = call(&mut module, route, "board", json!({"verb":"show"})).await;
    let result: cortexkit_role_tool_provider::result::ToolResult =
        serde_json::from_value(success.clone()).unwrap();
    cortexkit_role_tool_provider::result::validate(&result).unwrap();
    assert_eq!(success["isError"], false, "{success}");
    assert!(success.get("errorCode").is_none(), "{success}");
    module.shutdown().await;
}

#[test]
fn core_head_tool_settle_refusal_renders_its_code_once() {
    for (code, message, expected) in [
        (
            "partial_left_out_mismatch",
            "partial_left_out_mismatch: left_out and merged_with_changes don't match merged_ref.",
            "partial_left_out_mismatch: left_out and merged_with_changes don't match merged_ref.",
        ),
        (
            "not_integrated",
            "not_integrated merged_ref doesn't contain the delivery.",
            "not_integrated merged_ref doesn't contain the delivery.",
        ),
        (
            "not_integrated",
            "not_integrated_yet is not a merged ref.",
            "not_integrated: not_integrated_yet is not a merged ref.",
        ),
        ("not_integrated", "", "not_integrated"),
    ] {
        let HandlerOutcome::Response(body) = reply(Err(ErrorBody::new(code, message))) else {
            panic!("expected a tool result, not an error frame");
        };
        let result: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(result["content"][0]["text"], expected);
        assert_eq!(result["isError"], true);
        assert_eq!(result["errorCode"], code);
        assert_eq!(result["structuredContent"]["code"], code);
        assert_eq!(result["structuredContent"]["message"], message);
    }
}

/// Start a long wait and confirm it is still held before cancelling or
/// completing the observed work. An immediate refusal must not pass as a wait.
async fn start_held_wait(
    f: &Fixture,
    module: &mut ModuleHarness,
    route: RouteHandle,
    name: &str,
    args: Value,
) -> u64 {
    let method = if name == "work" {
        "tool_call.work:wait".to_string()
    } else {
        format!("tool_call.{name}")
    };
    let before = f.state.manager.request_liveness().snapshot()["receivedByMethod"][&method]
        .as_u64()
        .unwrap_or(0);
    let corr = module
        .send_request(
            route,
            serde_json::to_vec(&json!({"name": name, "arguments": args, "call_key": "held-wait"}))
                .unwrap(),
        )
        .await;
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            let live = f.state.manager.request_liveness().snapshot();
            if live["receivedByMethod"][&method].as_u64().unwrap_or(0) > before
                && live["inFlight"].as_u64().unwrap_or(0) > 0
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("runner wait must enter its handler");
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert!(
        f.state.manager.request_liveness().snapshot()["inFlight"]
            .as_u64()
            .unwrap()
            > 0,
        "runner wait must still be pending"
    );
    corr
}

async fn cancel_held_wait(f: &Fixture, module: &mut ModuleHarness, route: RouteHandle, corr: u64) {
    module.cancel_request(route, corr).await;
    let reply = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        module.read_reply(route, corr),
    )
    .await
    .expect("CANCEL must promptly release the runner wait");
    assert_eq!(reply.header.ty, FrameType::Response);
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["isError"], true, "{body}");
    assert_eq!(body["errorCode"], "turn_stopped", "{body}");
    assert_eq!(
        reply_text(&body),
        "turn_stopped: This wait ended because your turn was stopped. What it was waiting on is unaffected: wait again or read it later."
    );
    assert_eq!(
        f.state.manager.request_liveness().snapshot()["inFlight"],
        0,
        "a cancelled wait must leave no live handler"
    );
}

async fn inbox_messages(f: &Fixture) -> Vec<Value> {
    let inbox = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::PeerListInbox,
        json!({"toSessionID": "ses_caller", "callerHarness": "opencode", "callerDirectory": f.head.route_origin_path, "state": "all", "limit": 100, "offset": 0}),
    )
    .await
    .unwrap();
    serde_json::from_value(inbox).expect("inbox message list")
}

/// The message in the head's own inbox whose body is `body`.
async fn inbox_message(f: &Fixture, body: &str) -> Option<Value> {
    inbox_messages(f)
        .await
        .into_iter()
        .find(|message| message["body"] == body)
}

fn catalog_names(answer: &Value) -> Vec<String> {
    answer["tools"]
        .as_array()
        .unwrap_or_else(|| panic!("no tools in {answer}"))
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_owned())
        .collect()
}

/// The route core recorded for a bound handle.
fn route_context(f: &Fixture, handle: RouteHandle) -> RouteContext {
    f.state
        .route_contexts
        .lock()
        .unwrap()
        .records
        .get(&handle)
        .unwrap()
        .clone()
}

/// The catalog core answers `route`, over the forwarding tools served with
/// no Cerebellum (the daemon catalog is not reachable in a unit test).
fn catalog(f: &Fixture, route: &RouteContext, arguments: Value) -> Result<Value, Value> {
    let served =
        prefrontal_core_module::forwarding_provider::ServedTools::from_catalog_modules(&[]);
    match serve_tool_catalog(
        &f.state,
        route,
        prefrontal_core::MODULE_ID,
        &arguments,
        &served,
    ) {
        HandlerOutcome::Response(body) => Ok(serde_json::from_slice(&body).unwrap()),
        HandlerOutcome::Error { code, message } => Err(json!({"code": code, "message": message})),
        HandlerOutcome::ErrorWithDetail { code, message, .. } => {
            Err(json!({"code": code, "message": message}))
        }
        _ => panic!("unexpected catalog outcome"),
    }
}

#[tokio::test]
async fn only_the_bound_runner_is_served_the_runner_head_catalog() {
    let f = Fixture::new(&["peer_send", "board"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let request =
        json!({"preset": runner_head_tools::PRESET, "params": {"exclude": ["web_search"]}});
    let runner = route_context(&f, f.bind(&mut module, RUNNER, 951).await);
    let answer = catalog(&f, &runner, request.clone()).unwrap();
    let names = catalog_names(&answer);
    // The fixture's project turns every opt-in group on except meetings.
    for name in runner_head_tools::TOOLS {
        // `say` is served only to heads whose persona names it.
        let off = matches!(*name, "meeting" | "meeting_wait" | "say" | "workspace");
        assert_eq!(
            names.iter().any(|served| served == name),
            !off,
            "{name}: {names:?}"
        );
    }
    assert!(!names.iter().any(|name| name == "web_search"));
    // The same scope carried by any other module is not the head's runner.
    let other = route_context(&f, f.bind(&mut module, "broca", 952).await);
    let refusal = catalog(&f, &other, request).unwrap_err();
    assert_eq!(refusal["code"], "invalid_request", "{refusal}");
    // The runner's ordinary head catalog is unchanged.
    let head = catalog(
        &f,
        &runner,
        json!({"preset": "head", "params": {"exclude": ["web_search"]}}),
    )
    .unwrap();
    assert_eq!(catalog_names(&head), ["sidekick"]);
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_peer_send_and_board_update_run_as_the_head() {
    let f = Fixture::new(&["peer_send", "board"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 953).await;

    let (ty, sent) = call(
        &mut module,
        route,
        "peer_send",
        json!({"agent": "Caller", "send_id": "runner-peer", "message": "hello from the runner"}),
    )
    .await;
    assert_eq!(ty, FrameType::Response, "{sent}");
    assert_eq!(sent["isError"], false, "{sent}");
    let message = inbox_message(&f, "hello from the runner")
        .await
        .unwrap_or_else(|| panic!("peer_send wrote no message: {sent}"));
    assert_eq!(message["fromAgentID"], json!(f.agent_id), "{message}");
    let pmid = message["id"].as_str().unwrap();
    let stored = f.state.store.get_message(pmid).unwrap().unwrap();
    assert_eq!(stored.from_session_id, "ses_caller");
    assert_eq!(stored.from_harness, "opencode");
    assert_eq!(
        f.state.store.inbox_sender_name(pmid).unwrap().unwrap().0,
        f.agent_id
    );

    let (ty, updated) = call(
        &mut module,
        route,
        "board",
        json!({"verb": "update", "ops": [{"op": "post", "lane": "status", "blockId": "status.main", "kind": "status", "props": {"text": "runner board status", "state": "active"}}]}),
    )
    .await;
    assert_eq!(ty, FrameType::Response, "{updated}");
    assert_eq!(updated["isError"], false, "{updated}");
    // The head's own board, read the way its OpenCode plugin reads it.
    let shown = codemode_head_runtime::text(
        codemode_head_runtime::op(
            &f.state,
            &f.head,
            crate::operations::Op::BoardRender,
            json!({"harness": "opencode", "session": "ses_caller", "callerDirectory": f.head.route_origin_path, "args": {"verb": "show"}, "nowMs": now_ms()}),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert!(shown.contains("runner board status"), "{shown}");
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_peer_send_replays_only_the_same_call_key() {
    let f = Fixture::new(&["peer_send"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 953).await;
    let message = "the same message body on every call";
    let args = |send_id| json!({"agent": "Caller", "message": message, "send_id": send_id});
    // A different call key with the same text inside ten minutes is answered
    // as a resend of the first message, so the distinct call changes the text.
    let changed = "a changed message body";

    let first = call_keyed(
        &mut module,
        route,
        "peer_send",
        args("invented-a"),
        "call-a",
    )
    .await;
    let replay = call_keyed(
        &mut module,
        route,
        "peer_send",
        args("invented-b"),
        "call-a",
    )
    .await;
    assert_eq!(ok_text("peer_send", &first), ok_text("peer_send", &replay));
    assert_eq!(inbox_messages(&f).await.len(), 1);

    let distinct = call_keyed(
        &mut module,
        route,
        "peer_send",
        json!({"agent": "Caller", "message": changed, "send_id": "invented-b"}),
        "call-b",
    )
    .await;
    assert_ne!(
        ok_text("peer_send", &first),
        ok_text("peer_send", &distinct)
    );
    let inbox = inbox_messages(&f).await;
    assert_eq!(inbox.len(), 2, "{inbox:?}");
    let bodies: Vec<_> = inbox.iter().map(|row| row["body"].clone()).collect();
    assert!(
        bodies.contains(&json!(message)) && bodies.contains(&json!(changed)),
        "{inbox:?}"
    );
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_head_call_outside_its_plan_is_refused() {
    let f = Fixture::new(&["board"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 954).await;
    let (_, refused) = call(
        &mut module,
        route,
        "peer_send",
        json!({"agent": "Caller", "send_id": "outside-plan", "message": "not in the plan"}),
    )
    .await;
    assert_eq!(refused["isError"], true, "{refused}");
    assert_eq!(
        refused["errorCode"],
        prefrontal_core_module::carrier_ops::NOT_PERMITTED,
        "{refused}"
    );
    assert!(inbox_message(&f, "not in the plan").await.is_none());
    module.shutdown().await;
}

#[tokio::test]
async fn an_argument_the_narrowed_schema_leaves_out_is_refused_before_it_runs() {
    let f = Fixture::new(&["room_wait"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 955).await;
    let (_, refused) = call(
        &mut module,
        route,
        "room_wait",
        json!({"room_id": "rm_any", "budget_ms": runner_head_tools::ROOM_WAIT_MAX_MS + 1}),
    )
    .await;
    assert_eq!(refused["isError"], true, "{refused}");
    assert_eq!(refused["errorCode"], "invalid_request", "{refused}");
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_ask_list_is_bounded_and_reports_the_full_count() {
    let f = Fixture::new(&["ask"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 957).await;
    for i in 0..30 {
        let id = format!("ask-{i:03}");
        let ask = codemode_head_runtime::op(
            &f.state, &f.head, crate::operations::Op::AskRecord,
            json!({"requestID": id, "recipientKind": "user", "askerSessionID": "ses_caller", "question": "Approve?", "askedAt": i}),
        ).await.unwrap();
        assert_eq!(ask["request"]["requestID"], id, "{ask}");
    }
    let (_, listed) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "list", "state": "all"}),
    )
    .await;
    assert_eq!(listed["isError"], false, "{listed}");
    let text = reply_text(&listed);
    assert!(
        text.contains(
            "Showing the newest 25 of 30 asks. Use ask(action=\"read\", id=…) to read an ask."
        ),
        "{text}"
    );
    assert!(text.contains("ask-029"), "{text}");
    assert!(text.contains("ask-005"), "{text}");
    assert!(!text.contains("ask-004"), "{text}");
    assert!(
        text.find("ask-029").unwrap() < text.find("ask-005").unwrap(),
        "{text}"
    );
    module.shutdown().await;
}

fn seed_ask_list_question(
    f: &Fixture,
    session: &str,
    index: usize,
    asked_at: i64,
    prose: &str,
) -> String {
    let id = format!("ask-{index:03}");
    f.state
        .store
        .record(
            &serde_json::from_value(json!({
                "requestID": id, "recipientKind": "user", "askerSessionID": session,
                "question": prose, "context": prose, "askedAt": asked_at,
            }))
            .unwrap(),
        )
        .unwrap();
    id
}

fn seed_ask_list_answer(f: &Fixture, session: &str, index: usize, prose: &str) -> String {
    let id = seed_ask_list_question(f, session, index, 1, prose);
    f.state
        .store
        .persist_answer_by(&id, prose, 2, None)
        .unwrap();
    id
}

fn ask_list_args() -> Value {
    json!({"action": "list", "state": "answered"})
}

#[tokio::test]
async fn ask_reopen_reuses_the_id_from_the_heads_earlier_session() {
    let f = Fixture::new(&["ask"]).await;
    let store = &f.state.store;
    let earlier = "ses_previous_head";
    let id = seed_ask_list_question(&f, earlier, 1, 1, "Ship it?");
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE ask_requests SET asker_agent_id=?2, thread_json=?3 WHERE request_id=?1",
                rusqlite::params![
                    id,
                    f.agent_id,
                    json!([{"who":"agent","text":"Keep the context.","atMs":2}]).to_string()
                ],
            )
        })
        .unwrap();
    store
        .resolve_user_ask_by(&id, earlier, false, Some("Wait"), 3)
        .unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), []).await;
    let direct = f.bind(&mut module, RUNNER, 957).await;
    let args = json!({"action":"reopen", "id":id, "note":"Ready now"});
    let (_, reply) = call(&mut module, direct, "ask", args.clone()).await;
    assert_eq!(reply["isError"], false, "{reply}");
    assert_eq!(reply["structuredContent"]["id"], id);
    assert_eq!(reply["structuredContent"]["revision"], 2);
    let read = || {
        store
            .ask_wire_projection(&store.get(&id).unwrap().unwrap())
            .unwrap()
    };
    let opened = read();
    assert_eq!(opened["thread"][0]["text"], "Keep the context.");
    assert_eq!(opened["previous"]["note"], "Ready now");
    assert_eq!(opened["previous"]["reopened_by"], "asker");
    assert_eq!(opened["previous"]["reopened_at_ms"], opened["updatedAtMs"]);
    assert_eq!(opened["silencePolicy"]["mode"], "block");
    assert!(opened.get("kept_for_later").is_none());
    assert!(store.open_ask_push_identity(&id).unwrap().is_none());
    let (_, repeated) = call(&mut module, direct, "ask", args).await;
    assert_eq!(repeated["errorCode"], "ask_not_closed", "{repeated}");
    assert_eq!(read(), opened);
    module.shutdown().await;
}

#[tokio::test]
async fn ask_reopen_refuses_answered_person_dismissed_and_foreign_questions() {
    let f = Fixture::new(&["ask"]).await;
    let store = &f.state.store;
    let answered = seed_ask_list_answer(&f, &f.head.session, 1, "Yes");
    let person = seed_ask_list_question(&f, &f.head.session, 2, 1, "Can we ship?");
    let foreign = seed_ask_list_question(&f, "ses_other_head", 3, 1, "Can we ship?");
    store
        .resolve_user_ask_by(&person, &f.head.session, true, None, 2)
        .unwrap();
    store
        .resolve_user_ask_by(&foreign, "ses_other_head", false, None, 2)
        .unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), []).await;
    let direct = f.bind(&mut module, RUNNER, 957).await;
    for (id, code) in [
        (answered, "ask_not_open"),
        (person, "ask_not_open"),
        (foreign, "ask_not_found"),
    ] {
        let read = || {
            store
                .ask_wire_projection(&store.get(&id).unwrap().unwrap())
                .unwrap()
        };
        let before = read();
        let (_, reply) = call(
            &mut module,
            direct,
            "ask",
            json!({"action":"reopen", "id":id}),
        )
        .await;
        assert_eq!(reply["errorCode"], code, "{reply}");
        assert_eq!(read(), before);
    }
    module.shutdown().await;
}

#[tokio::test]
async fn ask_dismiss_tool_cannot_take_away_a_question_kept_by_the_person() {
    use prefrontal_core_store::{CountdownClock, KeepForLaterChange};

    let f = Fixture::new(&["ask"]).await;
    let store = &f.state.store;
    let id = seed_ask_list_question(&f, &f.head.session, 1, 1, "Can we ship?");
    store
        .set_ask_keep_for_later_checked(
            &id,
            KeepForLaterChange::Keep(Some("Later")),
            Some(1),
            2,
            &CountdownClock::PLAIN,
        )
        .unwrap();
    let read = || {
        store
            .ask_wire_projection(&store.get(&id).unwrap().unwrap())
            .unwrap()
    };
    let before = read();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), []).await;
    let direct = f.bind(&mut module, RUNNER, 957).await;
    let (_, reply) = call(
        &mut module,
        direct,
        "ask",
        json!({"action":"dismiss", "id":id}),
    )
    .await;
    assert_eq!(reply["errorCode"], "ask_kept_by_user", "{reply}");
    assert_eq!(read(), before);
    // Core's withdrawal path is not a request from the asker tool.
    assert!(matches!(
        store
            .resolve_user_ask_by(&id, &f.head.session, false, None, 3)
            .unwrap(),
        prefrontal_core::ask::types::ResolveUserAskResult::Ok(_)
    ));

    let own = seed_ask_list_question(&f, &f.head.session, 2, 1, "Can we publish?");
    let (_, parked) = call(
        &mut module,
        direct,
        "ask",
        json!({"action":"park", "id":own,"note":"Wait"}),
    )
    .await;
    assert_eq!(parked["isError"], false, "{parked}");
    let (_, dismissed) = call(
        &mut module,
        direct,
        "ask",
        json!({"action":"dismiss", "id":own}),
    )
    .await;
    assert_eq!(dismissed["isError"], false, "{dismissed}");
    assert!(store.get(&own).unwrap().unwrap().canceled_at.is_some());
    let (_, parked) = call(
        &mut module,
        direct,
        "ask",
        json!({"action":"park", "id":own,"note":"Wait longer"}),
    )
    .await;
    assert_eq!(parked["isError"], false, "{parked}");
    let reopened = store
        .ask_wire_projection(&store.get(&own).unwrap().unwrap())
        .unwrap();
    assert_eq!(reopened["previous"]["reopened_by"], "asker");
    assert_eq!(
        reopened["previous"]["reopened_at_ms"],
        reopened["kept_for_later"]["at_ms"]
    );
    module.shutdown().await;
}

fn ask_list_next(reply: &Value) -> &Value {
    use prefrontal_base::tool_result_pages::MORE_NOTICE;
    assert_eq!(reply["isError"], false, "{reply}");
    let next = &reply["structuredContent"]["next"];
    let text = reply_text(reply);
    if next.is_null() {
        assert!(!text.contains(MORE_NOTICE), "{text}");
    } else {
        let (_, args) = text
            .rsplit_once(MORE_NOTICE)
            .expect("missing text continuation");
        assert_eq!(&serde_json::from_str::<Value>(args).unwrap(), next);
        assert_eq!(next.as_object().unwrap().len(), 3);
        assert_eq!(next["action"], "list");
        assert!(next["state"].is_string());
        assert!(next["after"]
            .as_str()
            .is_some_and(|after| !after.is_empty()));
    }
    next
}

fn assert_program_ask_list_page(reply: &Value, total: usize, expected: &[String]) {
    use prefrontal_base::tool_result_pages as pages;
    assert_eq!(reply["isError"], false, "{reply}");
    assert!(pages::fits_result(reply, pages::MAX_MODEL_VISIBLE_BYTES));
    assert!(serde_json::to_vec(reply).unwrap().len() <= pages::MAX_MODEL_VISIBLE_BYTES);
    let data = &reply["structuredContent"];
    assert_eq!(data["total"], total);
    assert_eq!(data["state"], "answered");
    let ids = data["asks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            // `read`, `update` and `dismiss` take the id under this name.
            assert_eq!(row["id"], row["requestID"]);
            row["id"].as_str().unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, expected);
}

#[tokio::test]
async fn ask_list_paginates_tied_answers_with_direct_parity() {
    let f = Fixture::new(&["ask"]).await;
    let expected: Vec<_> = (0..50)
        .rev()
        .map(|index| seed_ask_list_answer(&f, &f.head.session, index, "Approve?"))
        .collect();
    seed_ask_list_answer(&f, "unrelated-head", 999, "Not the caller's ask");
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let direct = f.bind(&mut module, RUNNER, 957).await;
    let program = codemode_head_runtime::bind_program_for_head(
        &mut module,
        f.handler.clone(),
        f.head.clone(),
    )
    .await;

    let mut args = ask_list_args();
    args["offset"] = json!(0);
    for (offset, end) in [(0, 25), (25, 50)] {
        let (_, page) = call(&mut module, program, "ask", args.clone()).await;
        let (_, direct_page) = call(&mut module, direct, "ask", args.clone()).await;
        assert_program_ask_list_page(&page, 50, &expected[offset..end]);
        let direct_text = reply_text(&direct_page);
        for id in &expected[offset..end] {
            assert!(direct_text.contains(id), "missing {id}: {direct_text}");
        }
        assert_eq!(direct_text.matches("  ask-").count(), end - offset);
        assert!(direct_page["structuredContent"].get("asks").is_none());
        let next = ask_list_next(&page);
        assert_eq!(ask_list_next(&direct_page), next);
        assert_eq!(next.is_null(), end == 50);
        args = next.clone();
    }
    module.shutdown().await;
}

#[tokio::test]
async fn ask_list_takes_a_limit_and_reads_a_workers_question_that_it_shows() {
    let f = Fixture::new(&["ask"]).await;
    for index in 0..2 {
        seed_ask_list_answer(&f, &f.head.session, index, "Approve?");
    }
    f.state
        .store
        .record(
            &serde_json::from_value(json!({
                "requestID": "ask_tool_worker", "recipientKind": "parent_session",
                "askerSessionID": "bg_worker", "parentSessionID": f.head.session,
                "question": "Which folder?", "askedAt": 3,
            }))
            .unwrap(),
        )
        .unwrap();
    f.state
        .store
        .persist_answer_by("ask_tool_worker", "The second one", 4, None)
        .unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 958).await;

    let mut args = ask_list_args();
    args["limit"] = json!(2);
    let (_, first) = call(&mut module, route, "ask", args.clone()).await;
    let text = reply_text(&first);
    assert!(text.contains("ask_tool_worker"), "{text}");
    assert_eq!(text.matches("  ask").count(), 2, "{text}");
    let next = first["structuredContent"]["next"].clone();
    assert_eq!(next["limit"], 2);
    let (_, last) = call(&mut module, route, "ask", next).await;
    assert_eq!(reply_text(&last).matches("  ask").count(), 1);
    assert!(last["structuredContent"]["next"].is_null());
    for (action, limit) in [("list", json!(26)), ("read", json!(2))] {
        let args = json!({"action": action, "id": "ask_tool_worker", "limit": limit});
        let (_, refused) = call(&mut module, route, "ask", args).await;
        assert_eq!(refused["isError"], true, "{refused}");
    }

    let args = json!({"action": "read", "id": "ask_tool_worker"});
    let (_, read) = call(&mut module, route, "ask", args).await;
    let text = reply_text(&read);
    assert!(text.contains("The second one"), "{text}");
    module.shutdown().await;
}

#[tokio::test]
async fn ask_list_filters_dismissed_direction_and_words_across_pages() {
    let f = Fixture::new(&["ask"]).await;
    let store = &f.state.store;
    let own = seed_ask_list_question(&f, &f.head.session, 1, 1, "Release after Édit?");
    let form = "ask-form-title";
    store
        .record_form_with_attachments_and_artifacts(
            &serde_json::from_value(json!({"requestID":form,"recipientKind":"user",
            "askerSessionID":f.head.session,"question":"Approve?","askedAt":2}))
            .unwrap(),
            &json!("Édit before release"),
            &json!([{"id":"label","kind":"text","title":"Label to ship","recommended":"Home"}]),
            &[],
            &[],
            0,
        )
        .unwrap();
    let partial = seed_ask_list_question(&f, &f.head.session, 3, 3, "Release only?");
    let routed = seed_ask_list_question(&f, "ses_child_head", 4, 4, "Release Édit?");
    let foreign = seed_ask_list_question(&f, "ses_other_head", 5, 5, "Release Édit?");
    seed_ask_list_question(&f, &f.head.session, 6, 6, "Release Édit?");
    let answered = seed_ask_list_answer(&f, &f.head.session, 7, "Release Édit?");
    store.with_board_write_for_test(|conn| {
        conn.execute("UPDATE ask_requests SET question='Approve?' WHERE request_id=?1", [form])?;
        conn.execute("UPDATE ask_requests SET recipient_kind='supervisor',supervisor_agent_id=?2 WHERE request_id=?1",
            rusqlite::params![routed, f.agent_id])?;
        Ok(())
    }).unwrap();
    for (id, session, person) in [
        (own.as_str(), f.head.session.as_str(), false),
        (form, f.head.session.as_str(), true),
        (&partial, &f.head.session, false),
        (&routed, "ses_child_head", false),
        (&foreign, "ses_other_head", false),
    ] {
        store
            .resolve_user_ask_by(id, session, person, None, 10)
            .unwrap();
    }
    let mut module = ModuleHarness::start(|_| f.handler.clone(), []).await;
    let program = codemode_head_runtime::bind_program_for_head(
        &mut module,
        f.handler.clone(),
        f.head.clone(),
    )
    .await;
    let args = json!({"action":"list","state":"dismissed","to":"user","query":"  ÉDIT  RELEASE ","limit":1});
    let (_, first) = call(&mut module, program, "ask", args.clone()).await;
    assert_eq!(first["isError"], false, "{first}");
    let data = &first["structuredContent"];
    assert_eq!(data["total"], 2);
    assert_eq!(data["asks"].as_array().unwrap().len(), 1);
    assert_eq!(data["asks"][0]["id"], form);
    let next = data["next"].clone();
    for key in ["action", "state", "to", "query", "limit"] {
        assert_eq!(next[key], args[key], "{next}");
    }
    let (_, last) = call(&mut module, program, "ask", next).await;
    assert_eq!(last["structuredContent"]["total"], 2);
    assert_eq!(last["structuredContent"]["asks"][0]["id"], own);
    assert!(last["structuredContent"]["next"].is_null());

    let mut inbound = args;
    inbound["to"] = json!("me");
    let (_, inbound) = call(&mut module, program, "ask", inbound).await;
    assert_eq!(inbound["isError"], false, "{inbound}");
    // A routed question is listed for the head it was routed to only while it's open.
    assert_eq!(inbound["structuredContent"]["total"], 0, "{inbound}");
    assert_ne!(inbound["structuredContent"]["asks"][0]["id"], routed);
    let (_, prior_answered) = call(&mut module, program, "ask", ask_list_args()).await;
    assert_eq!(prior_answered["structuredContent"]["total"], 1);
    assert_eq!(
        prior_answered["structuredContent"]["asks"][0]["id"],
        answered
    );
    module.shutdown().await;
}

#[tokio::test]
async fn ask_list_program_wire_budget_moves_next_to_the_first_unseen_row() {
    let f = Fixture::new(&["ask"]).await;
    let prose = "🦀\u{0001}\"\n".repeat(64);
    let expected: Vec<_> = (0..30)
        .rev()
        .map(|index| seed_ask_list_answer(&f, &f.head.session, index, &prose))
        .collect();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let direct = f.bind(&mut module, RUNNER, 957).await;
    let program = codemode_head_runtime::bind_program_for_head(
        &mut module,
        f.handler.clone(),
        f.head.clone(),
    )
    .await;
    let mut args = ask_list_args();
    let (_, direct_page) = call(&mut module, direct, "ask", args.clone()).await;
    assert_eq!(reply_text(&direct_page).matches("  ask-").count(), 25);
    assert!(!ask_list_next(&direct_page).is_null());

    let mut offset = 0;
    while offset < expected.len() {
        let (_, page) = call(&mut module, program, "ask", args).await;
        assert_eq!(page["isError"], false, "{page}");
        let rows = page["structuredContent"]["asks"].as_array().unwrap();
        assert!(!rows.is_empty());
        assert!(rows.len() < 25);
        assert!(rows.iter().all(|row| row["answer"] == prose));
        assert!(page["structuredContent"].get("truncated").is_none());
        let end = offset + rows.len();
        assert_program_ask_list_page(&page, expected.len(), &expected[offset..end]);
        let next = ask_list_next(&page);
        assert_eq!(next.is_null(), end == expected.len());
        args = next.clone();
        offset = end;
    }
    module.shutdown().await;
}

#[tokio::test]
async fn ask_list_cursor_survives_inserts_and_the_boundary_leaving_the_filter() {
    let f = Fixture::new(&["ask"]).await;
    for index in 0..30 {
        seed_ask_list_question(&f, &f.head.session, index, 1, "Open?");
    }
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let program = codemode_head_runtime::bind_program_for_head(
        &mut module,
        f.handler.clone(),
        f.head.clone(),
    )
    .await;
    let (_, first) = call(
        &mut module,
        program,
        "ask",
        json!({"action": "list", "state": "open"}),
    )
    .await;
    let next = ask_list_next(&first).clone();
    assert_eq!(next["state"], "open");
    let rows = first["structuredContent"]["asks"].as_array().unwrap();
    assert_eq!(rows.len(), 25);
    assert_eq!(rows.last().unwrap()["requestID"], "ask-005");

    seed_ask_list_question(&f, &f.head.session, 31, 2, "Newer than the cursor");
    seed_ask_list_question(&f, &f.head.session, 32, 0, "Older than the cursor");
    seed_ask_list_question(&f, &f.head.session, 33, 3, "Also newer than the cursor");
    for index in (3..=5).rev() {
        f.state
            .store
            .persist_answer_by(&format!("ask-{index:03}"), "Yes", 3, None)
            .unwrap();
    }

    let (_, last) = call(&mut module, program, "ask", next.clone()).await;
    assert!(ask_list_next(&last).is_null());
    let data = &last["structuredContent"];
    assert_eq!(data["total"], 30);
    let ids = data["asks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["requestID"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(ids, ["ask-002", "ask-001", "ask-000", "ask-032"]);

    let mut mixed = next;
    mixed["offset"] = json!(1);
    for args in [
        mixed,
        json!({"action": "list", "state": "open", "after": "not/a/cursor"}),
        json!({"action": "list", "state": "open", "after": "WzFd"}),
    ] {
        let (_, reply) = call(&mut module, program, "ask", args).await;
        assert_eq!(reply["isError"], true, "{reply}");
        assert_eq!(reply["errorCode"], "invalid_argument");
    }
    module.shutdown().await;
}

#[tokio::test]
async fn ask_list_legacy_byte_offset_recovers_a_cut_text_page() {
    use prefrontal_base::{ask_render as ask, tool_result_pages as pages};
    use prefrontal_core_store::AskListScope;

    let f = Fixture::new(&["ask"]).await;
    let prose = "🦀".repeat(256);
    let now = now_ms() as i64;
    for index in 0..30 {
        f.state
            .store
            .record(
                &serde_json::from_value(json!({
                    "requestID": format!("ask-{index:03}"), "recipientKind": "user",
                    "askerSessionID": f.head.session, "question": prose, "askedAt": now,
                    "options": [{"label": prose}, {"label": prose}],
                }))
                .unwrap(),
            )
            .unwrap();
    }
    let asks = f
        .state
        .store
        .list_ask_summaries(
            AskListScope::User {
                session: &f.head.session,
            },
            "open",
        )
        .unwrap();
    let rendered = ask::render(
        &json!({"operation": "list", "state": "open", "asks": asks, "total": 30, "now_ms": now}),
    )
    .unwrap();
    let legacy_text = rendered["rendered_text"].as_str().unwrap();
    let legacy_first = pages::page(
        legacy_text,
        0,
        &[],
        pages::MAX_MODEL_VISIBLE_BYTES,
        |offset| json!({"action": "list", "state": "open", "offset": offset}),
    )
    .unwrap();
    let next = &legacy_first["next"];
    let offset = next["offset"].as_u64().unwrap() as usize;
    assert!(offset > 30);

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let direct = f.bind(&mut module, RUNNER, 957).await;
    let program = codemode_head_runtime::bind_program_for_head(
        &mut module,
        f.handler.clone(),
        f.head.clone(),
    )
    .await;
    for route in [direct, program] {
        let (_, reply) = call(&mut module, route, "ask", next.clone()).await;
        assert_eq!(reply["isError"], false, "{reply}");
        assert!(reply["structuredContent"].is_null());
        assert_eq!(reply_text(&reply), &legacy_text[offset..]);
    }
    module.shutdown().await;
}

#[tokio::test]
async fn ask_list_program_returns_a_readable_excerpt_for_one_oversized_row() {
    use prefrontal_base::tool_result_pages::MAX_MODEL_VISIBLE_BYTES;
    use prefrontal_core_store::AskListScope;

    let f = Fixture::new(&["ask"]).await;
    let old = seed_ask_list_answer(&f, &f.head.session, 0, "Older question");
    let large = seed_ask_list_answer(&f, &f.head.session, 1, "A large 🦀 ask");
    let escaped = "\u{0001}".repeat(256);
    let revisions = json!(vec![
        json!({
            "revision": 1, "question": escaped, "supersededAtMs": 2,
            "options": vec![json!({"label": escaped}); 8],
        });
        4
    ]);
    rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite"))
        .unwrap()
        .execute(
            "UPDATE ask_requests SET revisions_json=?1, revision=5 WHERE request_id=?2",
            rusqlite::params![revisions.to_string(), large],
        )
        .unwrap();
    let original = f
        .state
        .store
        .list_ask_summaries(
            AskListScope::User {
                session: &f.head.session,
            },
            "answered",
        )
        .unwrap();
    assert!(original[0].to_string().len() > MAX_MODEL_VISIBLE_BYTES);

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let program = codemode_head_runtime::bind_program_for_head(
        &mut module,
        f.handler.clone(),
        f.head.clone(),
    )
    .await;
    let (_, first) = call(&mut module, program, "ask", ask_list_args()).await;
    assert_program_ask_list_page(&first, 2, &[large]);
    assert_eq!(first["structuredContent"]["truncated"], true);
    assert_eq!(
        first["structuredContent"]["asks"][0]["context"],
        "A large 🦀 ask"
    );
    assert!(reply_text(&first).contains("ask(action=\"read\", id=…)"));
    let next = ask_list_next(&first);
    assert!(!next.is_null());
    let (_, last) = call(&mut module, program, "ask", next.clone()).await;
    assert_program_ask_list_page(&last, 2, &[old]);
    assert!(ask_list_next(&last).is_null());
    module.shutdown().await;
}

#[tokio::test]
async fn review_subject_survives_request_round_and_path_updates() {
    use sha2::Digest;

    let f = Fixture::new(&["ask", "review"]).await;
    let external = prefrontal_core_store::ScratchDir::new("runner-unregistered-review-subject");
    let path = external.join("speech-media-module.md");
    assert!(!path.starts_with(&f.head.route_origin_path));
    let first = vec![b'a'; 23_367];
    std::fs::write(&path, &first).unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 957).await;
    let (_, request) = call(&mut module, route, "review", json!({
        "action": "request", "text": "Ready?", "subject": {"kind": "file", "path": path},
        "options": ["Approve the design", "Request changes"], "default_decision": "Request changes"
    })).await;
    assert_eq!(request["isError"], false, "{request}");
    let ask = request["structuredContent"]["ask"].as_str().unwrap();
    let review = request["structuredContent"]["review"].as_str().unwrap();
    // The review subject is stored as an artifact, the form both apps open.
    let subject_bytes = |f: &Fixture| {
        let pointers = f.state.store.ask_artifact_pointers(ask).unwrap();
        assert_eq!(pointers.len(), 1);
        assert_eq!(f.state.store.ask_attachment_count(ask).unwrap(), 0);
        assert_eq!(pointers[0].source_path.as_deref(), path.to_str());
        prefrontal_core_module::artifacts_v2::read_core_file(
            &f.state.store,
            &pointers[0].artifact_id,
        )
        .unwrap()
    };
    assert_eq!(subject_bytes(&f), first);
    let original_artifact = f.state.store.ask_artifact_pointers(ask).unwrap()[0]
        .artifact_id
        .clone();
    f.state.store.with_board_write_for_test(|c| c.execute(
        "UPDATE artifact_blob SET sha256=NULL WHERE digest=(SELECT digest FROM artifact WHERE artifact_id=?1)",
        [&original_artifact],
    )).unwrap();

    let second = b"# Revised subject\n";
    std::fs::write(&path, second).unwrap();
    let (_, round) = call(
        &mut module,
        route,
        "review",
        json!({"action": "round", "review": review,
        "version": format!("{:x}", sha2::Sha256::digest(second))}),
    )
    .await;
    assert_eq!(round["isError"], false, "{round}");
    assert_eq!(subject_bytes(&f), second);
    let row = f
        .state
        .store
        .ask_wire_projection(&f.state.store.get(ask).unwrap().unwrap())
        .unwrap();
    assert_eq!(
        row["attachments"][0]["earlier"][0]["artifactId"],
        original_artifact
    );
    assert_eq!(
        row["attachments"][0]["earlier"][0]["sha256"],
        format!("{:x}", sha2::Sha256::digest(&first))
    );

    let copy = f.head.route_origin_path.join("speech-media-module.md");
    std::fs::write(&copy, second).unwrap();
    for attachment in [
        json!({"path": path, "title": "speech-media-module.md", "mime": "text/markdown"}),
        json!(copy),
    ] {
        let (_, update) = call(
            &mut module,
            route,
            "ask",
            json!({"action": "update", "id": ask,
            "attachments": [attachment]}),
        )
        .await;
        assert_eq!(update["isError"], false, "{update}");
        let pointers = f.state.store.ask_artifact_pointers(ask).unwrap();
        assert_eq!(pointers.len(), 1);
        assert_eq!(pointers[0].title, "speech-media-module.md");
        let bytes = prefrontal_core_module::artifacts_v2::read_core_file(
            &f.state.store,
            &pointers[0].artifact_id,
        )
        .unwrap();
        assert_eq!(bytes, second);
        let (_, read) = call(
            &mut module,
            route,
            "ask",
            json!({"action": "read", "id": ask}),
        )
        .await;
        assert_eq!(read["isError"], false, "{read}");
        assert!(
            reply_text(&read).contains("speech-media-module.md"),
            "{read}"
        );
    }
    let (_, clear) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": ask, "attachments": []}),
    )
    .await;
    assert_eq!(clear["isError"], true, "{clear}");
    assert_eq!(f.state.store.ask_artifact_pointers(ask).unwrap().len(), 1);
    module.shutdown().await;
}

fn diagram_png(mut sample: u32) -> Vec<u8> {
    use image::ImageEncoder as _;

    // A deterministic, noisy image stays large after PNG compression.
    let pixels: Vec<_> = (0..512 * 512 * 3)
        .map(|_| {
            sample ^= sample << 13;
            sample ^= sample >> 17;
            sample ^= sample << 5;
            sample as u8
        })
        .collect();
    let mut png = Vec::new();
    image::codecs::png::PngEncoder::new(&mut png)
        .write_image(&pixels, 512, 512, image::ExtendedColorType::Rgb8)
        .unwrap();
    assert!(png.len() > 256 * 1024);
    png
}

fn diagram_questions(title: &str) -> Value {
    json!([{"id": "diagram", "kind": "text", "title": title, "recommended": "Keep"}])
}

#[tokio::test]
async fn ask_update_reports_the_changed_kind_in_a_six_question_open_form() {
    let f = Fixture::new(&["ask"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;
    let single = |id, title_len, subtitle_len, recommended, options: &[(&str, usize, usize)]| {
        let options = options
            .iter()
            .map(|(id, label_len, detail_len)| {
                json!({"id": id, "label": "L".repeat(*label_len), "detail": "D".repeat(*detail_len)})
            })
            .collect::<Vec<_>>();
        let mut question = json!({
            "id": id, "kind": "single", "title": "T".repeat(title_len),
            "recommended": recommended, "options": options,
        });
        if subtitle_len > 0 {
            question["subtitle"] = json!("S".repeat(subtitle_len));
        }
        question
    };
    let original = json!([
        single("which_sidekick", 39, 0, "prefrontal", &[("prefrontal", 28, 68), ("magic_context", 28, 61)]),
        {"id": "sidekick_gap", "kind": "long_text", "title": "T".repeat(29), "subtitle": "S".repeat(93), "recommended": ""},
        single("channel", 38, 0, "a_first", &[("a_first", 49, 102), ("b_host", 23, 86), ("c_daemon", 36, 55)]),
        single("redaction", 52, 46, "host_redacted", &[("host_redacted", 43, 82), ("engine_hook", 31, 50), ("docs_only", 22, 55)]),
        single("default", 23, 0, "on_when_configured", &[("on_when_configured", 44, 43), ("off", 33, 41)]),
        single("when_gather", 23, 0, "trace_only", &[("trace_only", 34, 87), ("every_nl", 32, 44)]),
    ]);
    let (_, created) = call(
        &mut module,
        route,
        "ask",
        json!({"title": "Release plan", "questions": original}),
    )
    .await;
    assert_eq!(created["isError"], false, "{created}");
    let asks = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::AskListPendingForUser,
        json!({"askerSessionID": "ses_caller", "callerHarness": "opencode", "state": "open"}),
    )
    .await
    .unwrap();
    let id = asks[0]["requestID"].as_str().unwrap();
    let before = f.state.store.get_ask_form(id).unwrap().unwrap();
    assert_eq!(before.round, 1);
    assert!(before.rounds[0].answers.is_none());

    let mut questions = original;
    questions[1]["kind"] = json!("text");
    questions[1]["recommended"] = json!("x".repeat(91));
    let mut update = json!({
        "action": "update", "id": id, "title": "Updated release plan",
        "context": "More context for the decision", "questions": questions,
    });
    let (frame, refused) = call(&mut module, route, "ask", update.clone()).await;
    assert_eq!(frame, FrameType::Response);
    assert_eq!(refused["isError"], true, "{refused}");
    assert_eq!(refused["errorCode"], "invalid_form", "{refused}");
    assert_eq!(
        refused["structuredContent"]["detail"]["errors"],
        json!([{"question_id": "sidekick_gap", "field": "questions[1].kind", "reason": "kind_changed"}]),
    );
    let text = reply_text(&refused);
    for part in [
        "sidekick_gap",
        "questions[1].kind",
        "kind_changed",
        "give the question a new id",
    ] {
        assert!(
            text.contains(part),
            "missing {part} from tool result: {text}"
        );
    }
    assert_eq!(
        f.state.store.get_ask_form(id).unwrap(),
        Some(before.clone())
    );

    update["questions"][1]["id"] = json!("sidekick_gap_short");
    let (_, accepted) = call(&mut module, route, "ask", update.clone()).await;
    assert_eq!(accepted["isError"], false, "{accepted}");
    let after = f.state.store.get_ask_form(id).unwrap().unwrap();
    assert_eq!(after.revision, before.revision + 1);
    assert_eq!(after.round, before.round);
    assert_eq!(json!(after.rounds[0].questions), update["questions"]);

    // Two of the six, one of them new: the others stay as they are, in their places.
    let mut changed = update["questions"][2].clone();
    changed["title"] = json!("Which channel?");
    let added = json!({"id": "when", "kind": "text", "title": "When?", "recommended": "Now"});
    let mut expected = update["questions"].clone();
    expected[2] = changed.clone();
    expected.as_array_mut().unwrap().remove(5);
    let mut shorter = update.clone();
    shorter["questions"] = expected.clone();
    let (_, shorter) = call(&mut module, route, "ask", shorter).await;
    assert_eq!(shorter["isError"], false, "{shorter}");
    changed["title"] = json!("Which channel, then?");
    expected[2] = changed.clone();
    expected.as_array_mut().unwrap().push(added.clone());
    let (_, kept) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": id, "keep_others": true, "questions": [added, changed]}),
    )
    .await;
    assert_eq!(kept["isError"], false, "{kept}");
    let form = f.state.store.get_ask_form(id).unwrap().unwrap();
    assert_eq!(json!(form.rounds[0].questions), expected);
    assert_eq!(form.title, "Updated release plan");

    let (_, refused) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": id, "keep_others": true, "follow_up": true, "questions": [expected[0]]}),
    )
    .await;
    assert_eq!(refused["errorCode"], "invalid_argument", "{refused}");
    assert_eq!(f.state.store.get_ask_form(id).unwrap(), Some(form));
    module.shutdown().await;
}

#[tokio::test]
async fn ask_invalid_form_tool_result_text_includes_each_field_error() {
    let f = Fixture::new(&["ask"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;
    let (_, refused) = call(
        &mut module,
        route,
        "ask",
        json!({"questions": [{
            "id": "route", "kind": "single", "title": "Route", "recommended": "a",
            "options": [{"id": "a", "label": "A"}, {"id": "b", "label": "B", "detail": "D".repeat(201)}]
        }]}),
    )
    .await;
    assert_eq!(refused["isError"], true, "{refused}");
    assert_eq!(refused["errorCode"], "invalid_form", "{refused}");
    let text = reply_text(&refused);
    for parts in [
        &["title", "missing_field"][..],
        &[
            "route",
            "questions[0].options[1].detail",
            "too_long",
            "option_id=\"b\"",
        ],
    ] {
        assert!(
            text.lines()
                .any(|line| parts.iter().all(|part| line.contains(part))),
            "missing {parts:?} from tool result: {text}",
        );
    }
    module.shutdown().await;
}

async fn ask_with_path_attachment(
    f: &Fixture,
    module: &mut ModuleHarness,
    route: RouteHandle,
    path: &Path,
) -> String {
    let (_, created) = call(
        module,
        route,
        "ask",
        json!({"question": "Is the draft ready?", "attachments": [{"path": path, "title": "Draft"}]}),
    )
    .await;
    assert_eq!(created["isError"], false, "{created}");
    let asks = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::AskListPendingForUser,
        json!({"askerSessionID": f.head.session, "state": "open"}),
    )
    .await
    .unwrap();
    asks[0]["requestID"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn ask_create_and_update_classify_bare_unmapped_attachment_paths() {
    let f = Fixture::new(&["ask"]).await;
    let script = f.head.route_origin_path.join("capture.ps1");
    let binary = f
        .head
        .route_origin_path
        .join("capture")
        .with_extension("xyz");
    let mut script_bytes = b"Write-Output 'capture'\r\n# ".to_vec();
    script_bytes.resize(4323, b'x');
    let binary_bytes = b"\x00\xff\xfe";
    std::fs::write(&script, &script_bytes).unwrap();
    std::fs::write(&binary, binary_bytes).unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;

    for (create, update) in [(&script, &binary), (&binary, &script)] {
        let question = format!("Use {}?", create.file_name().unwrap().to_string_lossy());
        let (frame, created) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            call(
                &mut module,
                route,
                "ask",
                json!({"action": "create", "question": question, "options": ["Yes", "No"],
                    "context": "Captured output", "urgency": "low", "attachments": [create]}),
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("ask create hung attaching {create:?}"));
        assert_eq!(frame, FrameType::Response, "{created}");
        assert_eq!(created["isError"], false, "{created}");
        let asks = codemode_head_runtime::op(
            &f.state,
            &f.head,
            crate::operations::Op::AskListPendingForUser,
            json!({"askerSessionID": f.head.session, "state": "open"}),
        )
        .await
        .unwrap();
        let ask = asks
            .as_array()
            .unwrap()
            .iter()
            .find(|ask| ask["question"] == question)
            .unwrap()["requestID"]
            .as_str()
            .unwrap();
        let check_attachment = |path: &Path| {
            let pointers = f.state.store.ask_artifact_pointers(ask).unwrap();
            assert_eq!(pointers.len(), 1);
            let record = f
                .state
                .store
                .artifact(&pointers[0].artifact_id)
                .unwrap()
                .unwrap();
            let (mime, bytes) = if path == script {
                ("text/plain", script_bytes.as_slice())
            } else {
                ("application/octet-stream", binary_bytes.as_slice())
            };
            assert_eq!(record.mime, mime, "{path:?}");
            assert_eq!(
                record.digest,
                Some(blake3::hash(bytes).to_hex().to_string())
            );
        };
        check_attachment(create);

        let (_, updated) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            call(
                &mut module,
                route,
                "ask",
                json!({"action": "update", "id": ask, "attachments": [update]}),
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("ask update hung attaching {update:?}"));
        assert_eq!(updated["isError"], false, "{updated}");
        check_attachment(update);
    }
    module.shutdown().await;
}

/// Many large pages have to fit into the time that an ask may take, so a file
/// must not cost a store write for every piece of it.
#[tokio::test]
async fn a_large_attached_file_costs_a_handful_of_store_writes() {
    let f = Fixture::new(&["ask"]).await;
    let page = f.head.route_origin_path.join("page.html");
    let bytes: Vec<u8> = (0..6 * 1024 * 1024_u32)
        .map(|at| b' ' + (at.wrapping_mul(2_654_435_761) >> 26) as u8)
        .collect();
    std::fs::write(&page, &bytes).unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 963).await;
    let store = &f.state.store;
    let before = store.change_feed().current_seq();
    let (_, filed) = call(
        &mut module,
        route,
        "ask",
        json!({"question": "Is this page right?", "attachments": [page]}),
    )
    .await;
    assert_eq!(filed["isError"], false, "{filed}");
    let writes = store.change_feed().current_seq() - before;
    assert!(writes < 20, "{writes} store writes");
    let asks = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::AskListPendingForUser,
        json!({"askerSessionID": f.head.session, "state": "open"}),
    )
    .await
    .unwrap();
    let pointers = store
        .ask_artifact_pointers(asks[0]["requestID"].as_str().unwrap())
        .unwrap();
    assert_eq!(pointers.len(), 1);
    let record = store.artifact(&pointers[0].artifact_id).unwrap().unwrap();
    assert!(record.sealed);
    assert_eq!(record.mime, "text/html");
    assert_eq!(record.byte_count, Some(bytes.len() as i64));
    assert_eq!(
        record.digest,
        Some(blake3::hash(&bytes).to_hex().to_string())
    );
    module.shutdown().await;
}

/// However large a file is, it must not go through the resumable upload, which
/// writes the store for every 47 KB and leaves an unfinished upload behind when
/// the ask ends early. The file here is a hole, so it takes no room on the disk.
#[tokio::test]
async fn a_very_large_attached_file_is_stored_in_one_piece() {
    let f = Fixture::new(&["ask"]).await;
    let film = f.head.route_origin_path.join("film.mov");
    let size = 64 * 1024 * 1024 + 1;
    let file = std::fs::File::create(&film).unwrap();
    file.set_len(size).unwrap();
    file.set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(60))
        .unwrap();
    let store = &f.state.store;
    let before = store.change_feed().current_seq();
    let ids = prepare_attachments(&f.state, &f.head, &[json!(film)], None, &Arc::default())
        .await
        .unwrap();
    let writes = store.change_feed().current_seq() - before;
    assert!(writes < 20, "{writes} store writes");
    let record = store.artifact(&ids[0]).unwrap().unwrap();
    assert!(record.sealed);
    assert_eq!(record.byte_count, Some(size as i64));
    let film = std::fs::canonicalize(film).unwrap();
    assert_eq!(record.source_path.as_deref(), film.to_str());
}

#[tokio::test]
async fn ask_create_refuses_before_recording_when_artifact_publication_stalls() {
    let f = Fixture::new(&["ask"]).await;
    let script = f.head.route_origin_path.join("capture.ps1");
    std::fs::write(&script, b"Write-Output 'capture'").unwrap();
    let root = prefrontal_core_module::artifacts_v2::artifact_store_location();
    let guard = prefrontal_core_module::artifacts_v2::blob_lifecycle_lock(&root).unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(8),
        call(
            &mut module,
            route,
            "ask",
            json!({"question": "Use this capture?", "attachments": [script]}),
        ),
    )
    .await;
    drop(guard);
    let (frame, refused) = result.expect("ask create hung waiting for the artifact lock");
    assert_eq!(frame, FrameType::Response, "{refused}");
    assert_eq!(refused["isError"], true, "{refused}");
    assert_eq!(refused["errorCode"], "ask_attachment_timeout", "{refused}");
    let (_, listed) = call(&mut module, route, "ask", json!({"action": "list"})).await;
    assert_eq!(listed["isError"], false, "{listed}");
    assert_no_user_asks(&f);
    module.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn ask_create_refuses_a_bare_fifo_attachment_without_waiting_for_bytes() {
    let f = Fixture::new(&["ask"]).await;
    let fifo = f
        .head
        .route_origin_path
        .join("capture")
        .with_extension("xyz");
    assert!(std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap()
        .success());
    // Keep a writer connected but silent. If the attachment reader blocks,
    // closing the writer after the timeout lets it finish and the test exit.
    use std::os::unix::fs::OpenOptionsExt;
    let reader = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&fifo)
        .unwrap();
    let writer = std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&fifo)
        .unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        call(
            &mut module,
            route,
            "ask",
            json!({"question": "Use this capture?", "attachments": [fifo]}),
        ),
    )
    .await;
    drop((writer, reader));
    let (frame, refused) = result.expect("ask create hung reading the FIFO");
    assert_eq!(frame, FrameType::Response, "{refused}");
    assert_eq!(refused["isError"], true, "{refused}");
    assert_eq!(
        refused["errorCode"], "ask_attachment_not_regular",
        "{refused}"
    );
    assert_no_user_asks(&f);
    module.shutdown().await;
}

fn assert_no_user_asks(f: &Fixture) {
    let scope = prefrontal_core_store::AskListScope::User {
        session: &f.head.session,
    };
    assert_eq!(f.state.store.count_ask_list(scope, "all").unwrap(), 0);
}

#[tokio::test]
async fn ask_update_same_path_replaces_changed_bytes_and_advances_revision() {
    let f = Fixture::new(&["ask"]).await;
    let path = f.head.route_origin_path.join("draft.md");
    std::fs::write(&path, b"old draft").unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;
    let ask = ask_with_path_attachment(&f, &mut module, route, &path).await;
    let original = f.state.store.ask_artifact_pointers(&ask).unwrap();

    let revised = b"new draft";
    std::fs::write(&path, revised).unwrap();
    let (_, updated) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": ask, "attachments": [{"path": path, "title": "Draft"}]}),
    )
    .await;
    assert_eq!(updated["isError"], false, "{updated}");
    assert!(
        reply_text(&updated).contains("updated in place (revision 2)"),
        "{updated}"
    );
    let current = f.state.store.ask_artifact_pointers(&ask).unwrap();
    assert_eq!(current.len(), 1);
    assert_eq!(current[0].source_path, original[0].source_path);
    assert_ne!(current[0].artifact_id, original[0].artifact_id);
    let copy = f
        .state
        .store
        .artifact(&current[0].artifact_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        copy.digest,
        Some(blake3::hash(revised).to_hex().to_string())
    );
    module.shutdown().await;
}

#[tokio::test]
async fn ask_update_names_removed_attachments_and_skips_the_note_without_them() {
    let f = Fixture::new(&["ask"]).await;
    let dir = &f.head.route_origin_path;
    for (name, title) in [
        ("alpha.md", "Alpha"),
        ("beta.md", "Beta"),
        ("gamma.md", "Gamma"),
    ] {
        std::fs::write(dir.join(name), format!("{title} bytes")).unwrap();
    }
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;
    let (_, created) = call(
        &mut module,
        route,
        "ask",
        json!({
            "question": "Is the draft ready?",
            "attachments": [
                {"path": dir.join("alpha.md"), "title": "Alpha"},
                {"path": dir.join("beta.md"), "title": "Beta"},
                {"path": dir.join("gamma.md"), "title": "Gamma"},
            ],
        }),
    )
    .await;
    assert_eq!(created["isError"], false, "{created}");
    let asks = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::AskListPendingForUser,
        json!({"askerSessionID": f.head.session, "state": "open"}),
    )
    .await
    .unwrap();
    let ask = asks[0]["requestID"].as_str().unwrap().to_owned();
    // An update without attachments leaves the evidence alone and adds no note.
    let (_, reframed) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": ask, "question": "Is the revised draft ready?"}),
    )
    .await;
    assert_eq!(reframed["isError"], false, "{reframed}");
    assert!(
        !reply_text(&reframed).contains("attachments from"),
        "{reframed}"
    );
    // Replacing three attachments with one names the two that were removed.
    let (_, updated) = call(
        &mut module,
        route,
        "ask",
        json!({
            "action": "update",
            "id": ask,
            "attachments": [{"path": dir.join("alpha.md"), "title": "Alpha"}],
        }),
    )
    .await;
    assert_eq!(updated["isError"], false, "{updated}");
    let text = reply_text(&updated);
    assert!(text.contains("attachments from 3 to 1"), "{updated}");
    assert!(text.contains("Beta") && text.contains("Gamma"), "{updated}");
    module.shutdown().await;
}

#[tokio::test]
async fn ask_update_same_path_keeps_identical_bytes_unchanged_past_reshare_window() {
    let f = Fixture::new(&["ask"]).await;
    let path = f.head.route_origin_path.join("draft.md");
    std::fs::write(&path, b"same draft").unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;
    let ask = ask_with_path_attachment(&f, &mut module, route, &path).await;
    let original = f.state.store.ask_artifact_pointers(&ask).unwrap();
    // Age the copy so normal artifact creation would allocate a different id.
    assert_eq!(
        f.state
            .store
            .with_board_write_for_test(|conn| conn.execute(
                "UPDATE artifact SET created_at=1 WHERE artifact_id=?1",
                [&original[0].artifact_id],
            ))
            .unwrap(),
        1
    );

    let (_, unchanged) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": ask, "attachments": [{"path": path, "title": "Draft"}]}),
    )
    .await;
    assert_eq!(unchanged["isError"], false, "{unchanged}");
    assert!(
        reply_text(&unchanged).contains("unchanged (revision 1)"),
        "{unchanged}"
    );
    // The size tells an agent that raced its own edit which bytes were read.
    assert!(reply_text(&unchanged).contains("(10 bytes)"), "{unchanged}");
    assert_eq!(f.state.store.ask_artifact_pointers(&ask).unwrap(), original);
    module.shutdown().await;
}

/// The edit of a file, a new file and the update can be calls of one step. The edit
/// then lands after the update has read the edited file for the first time.
#[tokio::test]
async fn ask_update_takes_an_edit_from_the_same_step() {
    let f = Fixture::new(&["ask"]).await;
    let path = f.head.route_origin_path.join("draft.md");
    let new = f.head.route_origin_path.join("notes.md");
    std::fs::write(&path, b"old draft").unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;
    let ask = ask_with_path_attachment(&f, &mut module, route, &path).await;
    let attach = json!({"action": "update", "id": ask, "attachments": [
        {"path": path, "title": "Draft"}, {"path": new, "title": "Notes"},
    ]});
    let ((_, updated), ()) = tokio::join!(call(&mut module, route, "ask", attach.clone()), async {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        std::fs::write(&path, b"the edited draft").unwrap();
        std::fs::write(&new, b"notes").unwrap();
    });
    assert_eq!(updated["isError"], false, "{updated}");
    let sizes: Vec<_> = f
        .state
        .store
        .ask_artifact_pointers(&ask)
        .unwrap()
        .into_iter()
        .map(|pointer| pointer.byte_count)
        .collect();
    assert_eq!(sizes, [Some(16), Some(5)], "{updated}");
    assert!(!reply_text(&updated).contains("same content"), "{updated}");

    // With other changes, the reply still says which copies stayed.
    let mut again = attach;
    again["context"] = json!("The draft is ready.");
    let (_, updated) = call(&mut module, route, "ask", again).await;
    let text = reply_text(&updated);
    assert!(text.contains("(revision 3)"), "{text}");
    assert!(
        text.contains("same content as before: Draft (16 bytes), Notes (5 bytes)"),
        "{text}"
    );
    module.shutdown().await;
}

async fn attach_png_to_ask(
    f: &Fixture,
    module: &mut ModuleHarness,
    route: RouteHandle,
    path: &Path,
) -> String {
    let (_, created) = call(
        module,
        route,
        "ask",
        json!({"title": "Diagram review", "questions": diagram_questions("Ready?")}),
    )
    .await;
    assert_eq!(created["isError"], false, "{created}");
    let asks = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::AskListPendingForUser,
        json!({"askerSessionID": "ses_caller", "callerHarness": "opencode", "state": "open"}),
    )
    .await
    .unwrap();
    let ask = asks[0]["requestID"].as_str().unwrap();
    let (_, attached) = call(
        module,
        route,
        "ask",
        json!({"action": "update", "id": ask, "attachments": [path]}),
    )
    .await;
    assert_eq!(attached["isError"], false, "{attached}");
    ask.to_owned()
}

#[tokio::test]
async fn ask_questions_update_refreshes_large_png_only_when_bytes_change() {
    use prefrontal_core_module::artifacts_v2;

    let f = Fixture::new(&["ask"]).await;
    let path = f.head.route_origin_path.join("diagram.png");
    let png = diagram_png(1);
    std::fs::write(&path, &png).unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;
    let ask_id = attach_png_to_ask(&f, &mut module, route, &path).await;
    let ask = ask_id.as_str();
    let before = f.state.store.ask_artifact_pointers(ask).unwrap();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].mime, "image/png");

    let (_, updated) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": ask, "questions": diagram_questions("Ready to ship?")}),
    )
    .await;
    assert_eq!(updated["isError"], false, "{updated}");
    assert!(
        !reply_text(&updated).contains("wasn't refreshed"),
        "{updated}"
    );
    let form = f.state.store.get_ask_form(ask).unwrap().unwrap();
    assert_eq!(form.rounds[0].questions[0].0["title"], "Ready to ship?");
    let after = f.state.store.ask_artifact_pointers(ask).unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].artifact_id, before[0].artifact_id);
    assert_eq!(
        artifacts_v2::read_core_file(&f.state.store, &after[0].artifact_id).unwrap(),
        png
    );
    let (_, named_again) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": ask, "attachments": [path]}),
    )
    .await;
    assert_eq!(named_again["isError"], false, "{named_again}");
    assert!(
        !reply_text(&named_again).contains("wasn't refreshed"),
        "{named_again}"
    );

    let revised = diagram_png(2);
    std::fs::write(&path, &revised).unwrap();
    let (_, refreshed) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": ask, "questions": diagram_questions("Review the latest diagram?")}),
    )
    .await;
    assert_eq!(refreshed["isError"], false, "{refreshed}");
    assert!(
        reply_text(&refreshed).contains("changed since you attached it"),
        "{refreshed}"
    );
    let current = f.state.store.ask_artifact_pointers(ask).unwrap();
    assert_eq!(current.len(), 1);
    assert_ne!(current[0].artifact_id, before[0].artifact_id);
    assert_eq!(
        artifacts_v2::read_core_file(&f.state.store, &current[0].artifact_id).unwrap(),
        revised
    );
    module.shutdown().await;
}

#[tokio::test]
async fn ask_questions_update_reports_only_demonstrated_png_refresh_failures() {
    use prefrontal_core_module::artifacts_v2;

    let f = Fixture::new(&["ask"]).await;
    let path = f.head.route_origin_path.join("diagram.png");
    let png = diagram_png(3);
    std::fs::write(&path, &png).unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 962).await;
    let ask_id = attach_png_to_ask(&f, &mut module, route, &path).await;
    let ask = ask_id.as_str();
    let original = f.state.store.ask_artifact_pointers(ask).unwrap()[0]
        .artifact_id
        .clone();
    f.state
        .store
        .save_module_config(
            "artifacts",
            &json!({"max_bytes": png.len() - 1}).to_string(),
            1,
        )
        .unwrap();

    std::fs::remove_file(&path).unwrap();
    let (_, missing) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": ask, "questions": diagram_questions("Was the diagram reviewed?")}),
    ).await;
    assert_eq!(missing["isError"], false, "{missing}");
    assert!(
        !reply_text(&missing).contains("wasn't refreshed"),
        "{missing}"
    );

    std::fs::write(&path, &png).unwrap();
    let (_, unverified) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": ask, "questions": diagram_questions("Any corrections?")}),
    )
    .await;
    assert_eq!(unverified["isError"], false, "{unverified}");
    assert!(
        !reply_text(&unverified).contains("wasn't refreshed"),
        "{unverified}"
    );

    // A different length proves the source changed even when it exceeds the cap.
    let mut oversized = png.clone();
    oversized.push(0);
    std::fs::write(&path, oversized).unwrap();
    let (_, changed) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": ask, "questions": diagram_questions("Can we ship the diagram?")}),
    ).await;
    assert_eq!(changed["isError"], false, "{changed}");
    assert!(
        reply_text(&changed).contains("wasn't refreshed"),
        "{changed}"
    );
    let after = f.state.store.ask_artifact_pointers(ask).unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].artifact_id, original);
    assert_eq!(
        artifacts_v2::read_core_file(&f.state.store, &original).unwrap(),
        png
    );
    module.shutdown().await;
}

#[tokio::test]
async fn consecutive_review_replies_and_round_use_the_refreshed_ask_attachment() {
    use prefrontal_core_module::artifacts_v2;
    use sha2::{Digest, Sha256};

    let f = Fixture::new(&["ask", "review"]).await;
    let path = f.head.route_origin_path.join("design.md");
    let original_bytes = vec![b'a'; 16_407];
    std::fs::write(&path, &original_bytes).unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 960).await;
    let (_, request) = call(&mut module, route, "ask", json!({
        "question": "Ready?", "attachments": [{"path": path, "title": "Design (draft 1)", "mime": "text/markdown"}]
    })).await;
    assert_eq!(request["isError"], false, "{request}");
    let asks = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::AskListPendingForUser,
        json!({"askerSessionID": "ses_caller", "callerHarness": "opencode", "state": "open"}),
    )
    .await
    .unwrap();
    let ask = asks[0]["requestID"].as_str().unwrap();
    let original = f.state.store.ask_artifact_pointers(ask).unwrap()[0]
        .artifact_id
        .clone();
    let phone = RouteContext {
        fed_operator: true,
        scope: None,
        harness: "ck-app".into(),
        session: "ckios-phone".into(),
        ..f.head.clone()
    };
    let opened = crate::dispatch_review_op(&f.state, crate::operations::Op::ReviewCreate, json!({"sendId": "pinned-notes",
            "subject": {"kind": "artifact", "artifact": original, "sha256": format!("{:x}", Sha256::digest(&original_bytes)), "ask": ask},
            "notes": [{"clientNoteId": "c1", "kind": "comment", "text": "First note."},
                      {"clientNoteId": "c2", "kind": "comment", "text": "Second note."}]}),
        Some(&phone)).await;
    let HandlerOutcome::Response(body) = opened else {
        panic!("phone opens a review on the attachment")
    };
    let body: Value = serde_json::from_slice(&body).unwrap();
    let notes = body.get("result").unwrap_or(&body);
    let review = notes["review"]["id"].as_str().unwrap();
    assert!(f
        .state
        .store
        .review_get(review)
        .unwrap()
        .unwrap()
        .ask_request_id
        .is_none());
    let revised = vec![b'b'; 19_283];
    std::fs::write(&path, &revised).unwrap();
    let (_, first) = call(
        &mut module,
        route,
        "review",
        json!({"action": "reply", "review": review,
        "note": notes["clientNoteIds"]["c1"], "text": "Addressed."}),
    )
    .await;
    assert_eq!(first["isError"], false, "{first}");
    assert_eq!(
        first["structuredContent"]["attachmentRefresh"][0]["refreshed"], true,
        "{first}"
    );
    let current = f.state.store.ask_artifact_pointers(ask).unwrap()[0]
        .artifact_id
        .clone();
    assert_ne!(current, original);
    assert_eq!(
        artifacts_v2::read_core_file(&f.state.store, &current).unwrap(),
        revised
    );

    let (_, second) = call(
        &mut module,
        route,
        "review",
        json!({"action": "reply", "review": review,
        "note": notes["clientNoteIds"]["c2"], "text": "Also addressed."}),
    )
    .await;
    assert_eq!(second["isError"], false, "{second}");
    assert!(
        second["structuredContent"]
            .get("attachmentRefresh")
            .is_none(),
        "{second}"
    );
    assert_eq!(
        f.state.store.ask_artifact_pointers(ask).unwrap()[0].artifact_id,
        current
    );
    assert_eq!(
        f.state.store.review_get(review).unwrap().unwrap().subject["artifact"],
        original
    );
    let (_, round) = call(
        &mut module,
        route,
        "review",
        json!({"action": "round", "review": review,
        "version": format!("{:x}", Sha256::digest(&revised))}),
    )
    .await;
    assert_eq!(round["isError"], false, "{round}");
    assert!(
        round["structuredContent"]
            .get("attachmentRefresh")
            .is_none(),
        "{round}"
    );
    assert_eq!(
        f.state.store.ask_artifact_pointers(ask).unwrap()[0].artifact_id,
        current
    );
    module.shutdown().await;
}

#[tokio::test]
async fn attachment_review_round_uses_the_reattached_file_version() {
    use prefrontal_core_module::artifacts_v2;
    use sha2::{Digest, Sha256};

    let f = Fixture::new(&["ask", "review"]).await;
    let dir = prefrontal_core_store::ScratchDir::new("phone-attachment-review-round");
    let path = dir.join("design.md");
    let evidence = dir.join("evidence.md");
    let first = b"# Original design\n";
    let second = b"# Revised design\nThe notes are addressed.\n";
    let other = b"Supporting evidence, not the reviewed file.\n";
    std::fs::write(&path, first).unwrap();
    std::fs::write(&evidence, other).unwrap();
    let first_sha = format!("{:x}", Sha256::digest(first));
    let second_sha = format!("{:x}", Sha256::digest(second));
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 959).await;
    let (_, created) = call(
        &mut module,
        route,
        "ask",
        json!({
            "question": "Review the design?", "attachments": [evidence, path]
        }),
    )
    .await;
    assert_eq!(created["isError"], false, "{created}");
    let asks = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::AskListPendingForUser,
        json!({"askerSessionID":"ses_caller", "callerHarness":"opencode", "state":"open"}),
    )
    .await
    .unwrap();
    let ask = asks[0]["requestID"].as_str().unwrap();
    let original = f.state.store.ask_artifact_pointers(ask).unwrap()[1]
        .artifact_id
        .clone();
    let phone = RouteContext {
        fed_operator: true,
        scope: None,
        harness: "ck-app".into(),
        session: "ckios-phone".into(),
        ..f.head.clone()
    };
    let opened = crate::dispatch_review_op(
        &f.state,
        crate::operations::Op::ReviewCreate,
        json!({
            "sendId":"phone-design-note",
            "subject":{"kind":"artifact", "artifact":original, "sha256":first_sha, "ask":ask},
            "notes":[{"kind":"comment", "text":"Please revise the design."}]
        }),
        Some(&phone),
    )
    .await;
    let HandlerOutcome::Response(body) = opened else {
        panic!("the phone must be able to open a review on its ask attachment");
    };
    let body: Value = serde_json::from_slice(&body).unwrap();
    let opened = body.get("result").unwrap_or(&body);
    assert!(opened["review"]["askId"].is_null(), "{opened}");
    let review = opened["review"]["id"].as_str().unwrap();
    let before = f.state.store.review_get(review).unwrap().unwrap();
    assert!(before.ask_request_id.is_none());
    assert_eq!(before.attachment_source.as_ref().unwrap()["ask"], ask);

    std::fs::write(&path, second).unwrap();
    let (_, wrong_before_refresh) = call(
        &mut module,
        route,
        "review",
        json!({
            "action":"round", "review":review, "version":"0".repeat(64)
        }),
    )
    .await;
    assert_eq!(
        wrong_before_refresh["structuredContent"]["code"], "attachment_digest_mismatch",
        "{wrong_before_refresh}"
    );
    assert_eq!(f.state.store.review_get(review).unwrap().unwrap(), before);
    assert_eq!(
        f.state.store.ask_artifact_pointers(ask).unwrap()[1].artifact_id,
        original
    );

    let (_, round) = call(
        &mut module,
        route,
        "review",
        json!({
            "action":"round", "review":review, "version":second_sha
        }),
    )
    .await;
    assert_eq!(round["isError"], false, "{round}");
    assert_eq!(round["structuredContent"]["round"], 2, "{round}");
    assert_eq!(
        round["structuredContent"]["attachmentRefresh"][0]["refreshed"], true,
        "{round}"
    );
    let pointers = f.state.store.ask_artifact_pointers(ask).unwrap();
    let current = &pointers[1].artifact_id;
    assert_ne!(current, &original);
    let attached = f
        .state
        .store
        .ask_wire_projection(&f.state.store.get(ask).unwrap().unwrap())
        .unwrap();
    assert_eq!(attached["revision"], 2);
    assert_eq!(
        attached["attachments"][1]["earlier"][0]["artifactId"],
        original
    );
    assert_eq!(attached["attachments"][1]["sha256"], second_sha);
    let saved = f.state.store.review_get(review).unwrap().unwrap();
    for wrong in [
        first_sha,
        format!("{:x}", Sha256::digest(other)),
        "0".repeat(64),
    ] {
        let (_, refused) = call(
            &mut module,
            route,
            "review",
            json!({
                "action":"round", "review":review, "version":wrong
            }),
        )
        .await;
        assert_eq!(refused["isError"], true, "{refused}");
        assert_eq!(
            refused["structuredContent"]["code"], "attachment_digest_mismatch",
            "{refused}"
        );
        assert!(
            refused["structuredContent"]["message"]
                .as_str()
                .unwrap()
                .contains(&second_sha),
            "{refused}"
        );
        assert_eq!(f.state.store.review_get(review).unwrap().unwrap(), saved);
    }
    assert!(saved.ask_request_id.is_none());
    assert_eq!(saved.subject["artifact"], current.as_str());
    assert_eq!(saved.subject["askRevision"], 2);
    assert_eq!(saved.rounds.len(), 2);
    assert_eq!(
        saved.rounds[0].snapshot_artifact_id.as_deref(),
        Some(original.as_str())
    );
    assert_eq!(saved.rounds[1].version, second_sha);
    assert_eq!(
        saved.rounds[1].snapshot_artifact_id.as_deref(),
        Some(current.as_str())
    );
    assert_eq!(saved.notes, before.notes);
    assert_eq!(
        artifacts_v2::read_core_file(&f.state.store, &original).unwrap(),
        first
    );
    assert_eq!(
        artifacts_v2::read_core_file(&f.state.store, current).unwrap(),
        second
    );
    assert_eq!(
        f.state
            .store
            .ask_wire_projection(&f.state.store.get(ask).unwrap().unwrap())
            .unwrap(),
        attached
    );
    module.shutdown().await;
}

#[tokio::test]
async fn ask_path_attachments_serve_resolved_absolute_source_paths() {
    use prefrontal_core_module::artifacts_v2;
    use prefrontal_test_support::{current_test_exe, fenced_command, ScratchDir};

    const CHILD: &str = "PREFRONTAL_ASK_PATH_ATTACHMENT_TEST";
    if std::env::var_os(CHILD).is_none() {
        let scratch = ScratchDir::new("ask-path-attachment-home");
        let name = concat!(
            module_path!(),
            "::ask_path_attachments_serve_resolved_absolute_source_paths"
        );
        let (_, test) = name.split_once("::").unwrap();
        let output = fenced_command(current_test_exe().unwrap(), scratch.path())
            .args(["--exact", test])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let f = Fixture::new(&["ask"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 958).await;
    let home = prefrontal_base::user_home()
        .unwrap()
        .canonicalize()
        .unwrap();
    let volume = home.ancestors().last().unwrap();
    for (name, size) in [
        ("absolute.md", 10),
        ("relative.md", 11),
        ("home.md", 12),
        ("stream.md", 40_000),
    ] {
        let path = f.head.route_origin_path.join(name);
        let bytes = vec![b'a'; size];
        std::fs::write(&path, &bytes).unwrap();
        let expected = std::fs::canonicalize(&path).unwrap();
        let input = match name {
            "relative.md" => name.to_owned(),
            // Reach the fixture from the fenced home without creating files
            // outside the test scratch root.
            "home.md" => format!(
                "~/{}{}",
                "../".repeat(home.ancestors().count() - 1),
                expected.strip_prefix(volume).unwrap().display()
            ),
            _ => path.to_string_lossy().into_owned(),
        };
        let (_, reply) = call(&mut module, route, "ask", json!({
            "question": "Sample review the attached file?", "attachments": [input, "https://example.test/subject"]
        })).await;
        assert_eq!(reply["isError"], false, "{reply}");
        let asks = codemode_head_runtime::op(
            &f.state,
            &f.head,
            crate::operations::Op::AskListPendingForUser,
            json!({"askerSessionID": "ses_caller", "callerHarness": "opencode", "state": "open"}),
        )
        .await
        .unwrap();
        let projection = asks
            .as_array()
            .unwrap()
            .iter()
            .find(|ask| ask["attachments"][0]["title"] == name)
            .unwrap();
        assert_eq!(
            projection["attachments"][0]["sourcePath"],
            expected.to_str().unwrap()
        );
        assert!(projection["attachments"][1].get("sourcePath").is_none());
        assert_eq!(projection["attachments"][1]["kind"], "link");
        let id = projection["attachments"][0]["artifactId"].as_str().unwrap();
        let caller = artifacts_v2::owner_from_session(&f.state.store, Some("ses_caller")).unwrap();
        let get = artifacts_v2::get_artifact(json!({"artifact_id": id}), &f.state.store, &caller)
            .unwrap();
        assert_eq!(get["sourcePath"], expected.to_str().unwrap());
        std::fs::remove_file(&path).unwrap();
        assert_eq!(
            artifacts_v2::read_core_file(&f.state.store, id).unwrap(),
            bytes
        );
    }
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_ask_parks_for_the_user_and_returns_at_once() {
    let f = Fixture::new(&["ask"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 956).await;
    let (ty, created) = display_records::pinned_call(
        &mut module, route, "ask",
        json!({"question": "Ship the runner head tools?", "options": [" ", "Ship", "Hold"], "recommended": "Ship"}),
        "runner-create-ask",
    ).await;
    assert_eq!(ty, FrameType::Response, "{created}");
    assert_eq!(created["isError"], false, "{created}");
    let asks = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::AskListPendingForUser,
        json!({"askerSessionID": "ses_caller", "callerHarness": "opencode", "state": "open"}),
    )
    .await
    .unwrap();
    let ask = asks
        .as_array()
        .unwrap()
        .iter()
        .find(|ask| ask["question"] == "Ship the runner head tools?")
        .unwrap_or_else(|| panic!("no parked ask in {asks}"));
    assert_eq!(ask["recipientKind"], "user");
    assert!(
        ask.get("headAgentId").is_none(),
        "a head's own ask names no lead: {ask}"
    );
    let id = ask["requestID"].as_str().unwrap();
    assert!(
        created["content"][0]["text"].as_str().unwrap().contains(id),
        "{created}"
    );
    let (_, listed) = call(&mut module, route, "ask", json!({"action": "list"})).await;
    assert_eq!(listed["isError"], false, "{listed}");
    assert!(
        listed["content"][0]["text"].as_str().unwrap().contains(id),
        "{listed}"
    );
    f.state
        .store
        .persist_answer_by(id, "Hold", now_ms() as i64, None)
        .unwrap();
    let mut completions = f.state.store.claim_ask_tool_completions(10).unwrap();
    assert_eq!(completions.len(), 1);
    let completion = completions.pop().unwrap();
    assert_eq!(completion.origin.call_key, "runner-create-ask");
    assert_eq!(completion.origin.schema_pin, display_records::pin("ask"));
    assert_eq!(
        serde_json::from_str::<Value>(&completion.origin.runner_json).unwrap(),
        json!({"kind":"reserved", "module_id":RUNNER})
    );
    assert_eq!(completion.state, "answered");
    assert_eq!(completion.option_index, Some(2));
    module.shutdown().await;
}

#[tokio::test]
async fn runner_head_reroute_does_not_grant_owner_authority() {
    let f = Fixture::new(&["ask"]).await;
    let binding = f
        .state
        .store
        .runner_head_route(&f.agent_id)
        .unwrap()
        .unwrap();
    let owner = f.head.scope.as_ref().unwrap().owner.clone();
    for (owner, authorized) in [
        (owner, false),
        (
            Principal::Reserved {
                module_id: RUNNER.into(),
            },
            true,
        ),
    ] {
        let mut incoming = f.head.clone();
        let stamp = incoming.scope.as_mut().unwrap();
        stamp.owner = owner;
        stamp.owner_authorized = authorized;
        let routed =
            codemode_head_runtime::runner_head_route(&f.state.store, &incoming, &binding, "ask")
                .unwrap();
        assert!(!routed.scope.unwrap().owner_authorized);
    }
}

/// A runner head that files an ask and ends its turn with a question is not
/// counted as a question leak. Each filing (create and update) records the
/// filing on the status-line holder, which the turn-complete stamp reads; the
/// stamp consumes the note, so each phase below proves its own filing.
#[tokio::test]
async fn runner_head_ask_filing_suppresses_the_turn_final_question_leak() {
    let f = Fixture::new(&["ask"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 964).await;
    let stamp_turn_complete = |message_id: &str| {
        f.state
            .manager
            .status_line_holder()
            .stamp_json(
                json!({
                    "action": "turn_complete",
                    "session_id": "ses_caller",
                    "message_id": message_id,
                    "part_id": "final",
                    "text": "Should I deploy?",
                }),
                now_ms() as u64,
            )
            .unwrap()
    };

    // A plain ask create (the first `note_ask_filed` call site).
    let (_, created) = call(
        &mut module,
        route,
        "ask",
        json!({"question": "Ship the runner head tools?"}),
    )
    .await;
    assert_eq!(created["isError"], false, "{created}");
    let reply = stamp_turn_complete("run-create");
    assert_eq!(reply["has_final_user_question"], true, "{reply}");
    // Without the filed-ask note this records a question leak.
    assert_eq!(reply["record_question_leak"], false, "{reply}");
    let plain_id = pending_ask_id(&f, "Ship the runner head tools?").await;

    // A form create records the filing too.
    let (_, formed) = call(
        &mut module,
        route,
        "ask",
        json!({"title": "Release plan", "questions": [{"id": "route", "kind": "single", "title": "Route", "recommended": "a", "options": [{"id": "a", "label": "A"}, {"id": "b", "label": "B"}]}]}),
    )
    .await;
    assert_eq!(formed["isError"], false, "{formed}");
    let reply = stamp_turn_complete("run-form");
    assert_eq!(reply["has_final_user_question"], true, "{reply}");
    assert_eq!(reply["record_question_leak"], false, "{reply}");

    // An update re-records the filing (the second `note_ask_filed` call site):
    // the previous stamp consumed the create's note, so this stamp only passes
    // when the update filed its own note.
    let form_id = pending_ask_id_except(&f, &plain_id).await;
    let (_, updated) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": form_id, "title": "Updated release plan"}),
    )
    .await;
    assert_eq!(updated["isError"], false, "{updated}");
    let reply = stamp_turn_complete("run-update");
    assert_eq!(reply["has_final_user_question"], true, "{reply}");
    assert_eq!(reply["record_question_leak"], false, "{reply}");
    module.shutdown().await;
}

/// The pending user ask whose question is `question`, filed by `ses_caller`.
async fn pending_ask_id(f: &Fixture, question: &str) -> String {
    let asks = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::AskListPendingForUser,
        json!({"askerSessionID": "ses_caller", "callerHarness": "opencode", "state": "open"}),
    )
    .await
    .unwrap();
    asks.as_array()
        .unwrap()
        .iter()
        .find(|ask| ask["question"] == question)
        .and_then(|ask| ask["requestID"].as_str())
        .unwrap_or_else(|| panic!("no pending ask with question {question:?} in {asks}"))
        .to_owned()
}

/// The pending user ask filed by `ses_caller` that is not `except_id`.
async fn pending_ask_id_except(f: &Fixture, except_id: &str) -> String {
    let asks = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::AskListPendingForUser,
        json!({"askerSessionID": "ses_caller", "callerHarness": "opencode", "state": "open"}),
    )
    .await
    .unwrap();
    asks.as_array()
        .unwrap()
        .iter()
        .map(|ask| ask["requestID"].as_str().unwrap())
        .find(|id| *id != except_id)
        .unwrap_or_else(|| panic!("no second pending ask in {asks}"))
        .to_owned()
}

/// The text of a tool reply: the top-level `text` of a `tool-result/v1`
/// reply, which relayed tools return on routes that ask for it, or else the
/// first content part of an MCP-shaped reply.
fn reply_text(reply: &Value) -> &str {
    reply["text"]
        .as_str()
        .or_else(|| reply["content"][0]["text"].as_str())
        .unwrap_or("")
}

/// `work run` reaches core's own launch path for a runner-hosted head: the
/// leaf is minted for the head's session whether or not the launch admits a
/// worker, and a launch refusal keeps the brief on disk. `discard` then
/// closes the unexecuted leaf, and `wait` with nothing running says so.
#[tokio::test]
async fn a_runner_heads_work_runs_in_core() {
    let f = Fixture::new(&["work"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 957).await;
    let (_, ran) = call(
        &mut module,
        route,
        "work",
        json!({"action": "run", "prompt": "Rename the helper and update its callers.", "iq": 40, "title": "Rename helper"}),
    )
    .await;
    let text = reply_text(&ran);
    assert_ne!(ran["errorCode"], "codemode_action_unavailable", "{ran}");
    let item_id = text
        .split_whitespace()
        .find(|word| word.starts_with("wi_"))
        .map(|word| word.trim_end_matches([':', ';', '.']))
        .unwrap_or_else(|| panic!("no work item in {ran}"))
        .to_owned();
    use prefrontal_core::work_graph::store::WorkGraphStore as _;
    let item = f.state.store.get_item(&item_id).unwrap().unwrap();
    assert_eq!(item.title, "Rename helper");
    assert_eq!(item.created_by.as_deref(), Some("ses_caller"));
    if ran["isError"] == true {
        assert!(text.contains("launch refused"), "{ran}");
        let saved = text.rsplit("Brief saved at ").next().unwrap().trim();
        assert!(
            std::fs::read_to_string(saved)
                .unwrap()
                .starts_with("Rename the helper"),
            "{saved}"
        );
        let (_, discarded) = call(
            &mut module,
            route,
            "work",
            json!({"action": "discard", "id": item_id, "notes": "not wanted"}),
        )
        .await;
        assert_eq!(discarded["isError"], false, "{discarded}");
        assert_eq!(
            f.state
                .store
                .get_item(&item_id)
                .unwrap()
                .unwrap()
                .status
                .as_str(),
            "cancelled"
        );
    }
    module.shutdown().await;
}

fn seed_work_show_spec_campaign(f: &Fixture, campaign_id: &str) {
    let identity = f.head.binding_snapshot().unwrap();
    f.state
        .store
        .seed_spec_campaign(
            &prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
                campaign_id: campaign_id.into(),
                caller_kind: "primary".into(),
                caller_session: Some("ses_caller".into()),
                caller_directory: f.head.route_origin_path.to_string_lossy().into_owned(),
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
                caller_harness: Some("opencode".into()),
                caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot {
                    origin_dir: identity.origin_path.to_string_lossy().into_owned(),
                    project_id: identity.project_id,
                    provisional: identity.provisional,
                    provisional_since: identity.provisional_since,
                }),
            },
            now_ms() as i64,
        )
        .unwrap();
}

#[tokio::test]
async fn a_runner_heads_work_show_returns_the_campaign_view() {
    use prefrontal_core::work_graph::types::{MintGraphInput, MintSliceInput, RigorLevel};

    let f = Fixture::new(&["work"]).await;
    let campaign_id = "ct_fa4e0000-0000-4000-8000-000000000028";
    seed_work_show_spec_campaign(&f, campaign_id);
    prefrontal_core_store::work_graph_fixtures::spec_test::record_fold_and_mint(
        &f.state.store,
        campaign_id,
        now_ms() as i64,
    )
    .unwrap();
    f.state
        .store
        .mint_graph(&MintGraphInput {
            campaign_id: campaign_id.into(),
            revision: 1,
            rigor: RigorLevel::R2,
            epic_title: "Runner campaign".into(),
            spec_document_ref: "draft.md".into(),
            slices: vec![MintSliceInput {
                title: "Route the campaign view".into(),
                acceptance_criteria: vec!["Runner heads can show the campaign".into()],
                dependencies: vec![],
                file_fence: vec![],
                description: None,
            }],
        })
        .unwrap();

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 960).await;
    let shown = call(
        &mut module,
        route,
        "work",
        json!({"action": "show", "id": campaign_id}),
    )
    .await;
    let text = ok_text("work show campaign", &shown);
    let view = &shown.1["structuredContent"];
    assert_eq!(view["campaign"]["id"], campaign_id, "{view}");
    assert!(
        view["rows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| { row["title"] == "Route the campaign view" && row["status"] == "open" }),
        "{view}"
    );
    assert!(text.contains(campaign_id), "{text}");
    assert!(text.contains("Route the campaign view"), "{text}");
    module.shutdown().await;
}

#[tokio::test]
async fn work_show_campaign_slice_leads_with_the_open_question_and_omits_targeted_briefs() {
    use prefrontal_core::{
        ask::{store::AskStore, types::RecordAskInput},
        manager::{store::ManagerTaskStore, RecordTaskInput},
        work_graph::{
            store::WorkGraphStore,
            types::{MintGraphInput, MintSliceInput, RigorLevel},
        },
    };

    let f = Fixture::new(&["work"]).await;
    let campaign = "ct_00000000-0000-4000-8000-00000000011b";
    let slice = format!("wi:{campaign}:1:s1");
    let now = now_ms() as i64;
    seed_work_show_spec_campaign(&f, campaign);
    prefrontal_core_store::work_graph_fixtures::spec_test::record_fold_and_mint(
        &f.state.store,
        campaign,
        now,
    )
    .unwrap();
    f.state
        .store
        .mint_graph(&MintGraphInput {
            campaign_id: campaign.into(),
            revision: 1,
            rigor: RigorLevel::R1,
            epic_title: "Campaign".into(),
            spec_document_ref: "draft.md".into(),
            slices: vec![MintSliceInput {
                title: "Worker slice".into(),
                description: Some("Original dispatch brief".into()),
                acceptance_criteria: vec!["Stored acceptance criteria".into()],
                dependencies: vec![],
                file_fence: vec!["src/lib.rs".into()],
            }],
        })
        .unwrap();
    let amendments = ["Keep the old format", "Use filtered tests"];
    for amendment in amendments {
        assert!(f
            .state
            .store
            .append_slice_owner_addendum(&slice, "ses_caller", amendment, now)
            .unwrap());
    }
    let task = "bg_work_show_slice";
    f.state
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task.into(),
                parent_session_id: Some("ses_caller".into()),
                parent_directory: Some(f.head.route_origin_path.to_string_lossy().into_owned()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            now,
        )
        .unwrap();
    f.state.store.link_execution(&slice, task).unwrap();
    let context = format!(
        "{}Use version B if the data format must stay readable.",
        "é".repeat(3_100)
    );
    let ask: RecordAskInput = serde_json::from_value(json!({
        "requestID":"ask_work_show_slice", "recipientKind":"parent_session", "askerSessionID":"ses_worker",
        "parentSessionID":"ses_caller", "taskID":task, "blocking":true, "question":"Which version?",
        "context":context, "whyItMatters":"Compatibility", "options":[{"label":"A"},{"label":"B"}]
    })).unwrap();
    AskStore::record(f.state.store.as_ref(), &ask).unwrap();

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 960).await;
    let question = format!("Question: Which version?\nOptions:\n- A\n- B\nWhy it matters: Compatibility\nContext: {context}\n");
    for (selector, targeted) in [
        (None, false),
        (Some(("transcript", json!(3))), false),
        (Some(("transcript_message", json!(0))), true),
        (Some(("transcript_filter", json!("needle"))), true),
        (Some(("paths", json!(["src/lib.rs"]))), true),
    ] {
        let mut args = json!({"action":"show", "id":slice});
        if let Some((key, selector)) = selector {
            args[key] = selector;
        }
        let shown = call(&mut module, route, "work", args).await;
        let text = ok_text("work show slice", &shown);
        assert!(text.starts_with(&question), "{text}");
        let view = &shown.1["structuredContent"];
        assert_eq!(view["item"]["id"], slice);
        if targeted {
            assert!(view["item"].get("description").is_none(), "{view}");
            assert!(view["item"].get("acceptanceCriteria").is_none(), "{view}");
            assert!(view.get("ownerAddenda").is_none(), "{view}");
            let pointer = format!(
                "Brief and owner amendments left out of this targeted read; work(action=\"show\", id={}) prints them.",
                json!(slice)
            );
            assert_eq!(
                text.lines().filter(|line| *line == pointer).count(),
                1,
                "{text}"
            );
        } else {
            assert_eq!(view["item"]["description"], "Original dispatch brief");
            assert_eq!(
                view["item"]["acceptanceCriteria"],
                "Stored acceptance criteria"
            );
            assert_eq!(view["ownerAddenda"].as_array().unwrap().len(), 2);
            assert!(!text.contains("TODO(ALF)"), "{text}");
        }
        for amendment in amendments {
            assert_eq!(text.contains(amendment), !targeted, "{text}");
        }
    }
    module.shutdown().await;
}

const WORK_SHOW_SPEC_CAMPAIGN: &str = "ct_00000000-0000-4000-8000-00000000011a";

fn seed_work_show_spec_round(f: &Fixture, round: i64, findings: Value) {
    let conn = rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite")).unwrap();
    conn.execute(
        "INSERT INTO spec_round
         (campaign_id,round,finding_counts_json,findings_json,accepted_sections_json,validation_json,created_at)
         VALUES (?1,?2,?3,?4,'{}','{}',?5)",
        rusqlite::params![
            WORK_SHOW_SPEC_CAMPAIGN,
            round,
            json!({"doneness": findings.as_array().unwrap().len()}).to_string(),
            findings.to_string(),
            now_ms() as i64,
        ],
    )
    .unwrap();
}

#[tokio::test]
async fn work_show_spec_campaign_full_orders_findings_by_round_and_blocking() {
    let f = Fixture::new(&["work"]).await;
    seed_work_show_spec_campaign(&f, WORK_SHOW_SPEC_CAMPAIGN);
    for round in 0..=1 {
        seed_work_show_spec_round(
            &f,
            round,
            json!([
                {"id": format!("R{round}-note"), "category": "doneness", "section": "Test plan", "blocking": false, "detail": format!("Round {round} optional detail.")},
                {"id": format!("R{round}-block"), "category": "doneness", "section": "Acceptance", "blocking": true, "detail": format!("Round {round} blocking detail.")},
            ]),
        );
    }
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;
    let shown = call(
        &mut module,
        route,
        "work",
        json!({
            "action": "show", "id": WORK_SHOW_SPEC_CAMPAIGN, "delivery": "full"
        }),
    )
    .await;
    let text = ok_text("work show spec findings", &shown);
    let mut position = 0;
    for expected in [
        "Review findings, round 1",
        "R1-block · doneness · Acceptance · blocking",
        "Round 1 blocking detail.",
        "R1-note · doneness · Test plan · non-blocking",
        "Round 1 optional detail.",
        "Review findings, round 0",
        "R0-block · doneness · Acceptance · blocking",
        "Round 0 blocking detail.",
        "R0-note · doneness · Test plan · non-blocking",
        "Round 0 optional detail.",
    ] {
        position += text[position..]
            .find(expected)
            .unwrap_or_else(|| panic!("missing or out of order: {expected}\n{text}"))
            + expected.len();
    }
    module.shutdown().await;
}

#[tokio::test]
async fn work_show_spec_campaign_plain_keeps_counts_without_findings() {
    let f = Fixture::new(&["work"]).await;
    seed_work_show_spec_campaign(&f, WORK_SHOW_SPEC_CAMPAIGN);
    seed_work_show_spec_round(
        &f,
        0,
        json!([
            {"id": "F-secret", "category": "doneness", "section": "Acceptance", "blocking": true, "detail": "Do not include this detail in plain show."}
        ]),
    );
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 962).await;
    let shown = call(
        &mut module,
        route,
        "work",
        json!({
            "action": "show", "id": WORK_SHOW_SPEC_CAMPAIGN
        }),
    )
    .await;
    let text = ok_text("plain work show spec campaign", &shown);
    assert!(
        text.contains("spec finding counts:\nround 0: doneness=1"),
        "{text}"
    );
    assert!(!text.contains("Spec findings"), "{text}");
    assert!(!shown.1.to_string().contains("F-secret"), "{:?}", shown.1);
    assert!(
        !shown.1.to_string().contains("Do not include this detail"),
        "{:?}",
        shown.1
    );
    module.shutdown().await;
}

#[tokio::test]
async fn work_show_spec_campaign_full_pages_oversized_findings() {
    use prefrontal_core_module::tool_result_pages::{MAX_MODEL_VISIBLE_BYTES, MORE_NOTICE};

    let f = Fixture::new(&["work"]).await;
    seed_work_show_spec_campaign(&f, WORK_SHOW_SPEC_CAMPAIGN);
    let size = MAX_MODEL_VISIBLE_BYTES / 4;
    let detail = |ch: &str| ch.repeat(size);
    seed_work_show_spec_round(
        &f,
        0,
        json!([
            {"id": "F-first", "category": "doneness", "section": "Acceptance", "blocking": true, "detail": detail("é")},
            {"id": "F-middle", "category": "doneness", "section": "Acceptance", "blocking": true, "detail": detail("λ")},
            {"id": "F-tail", "category": "doneness", "section": "Acceptance", "blocking": false, "detail": "A last finding, after the cut."},
        ]),
    );
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 963).await;
    let shown = call(
        &mut module,
        route,
        "work",
        json!({
            "action": "show", "id": WORK_SHOW_SPEC_CAMPAIGN, "delivery": "full"
        }),
    )
    .await;
    let text = ok_text("first spec findings page", &shown);
    assert!(text.contains("F-first") && text.contains(&detail("é")));
    assert!(!text.contains("F-middle") && !text.contains("F-tail"));
    assert!(text.len() <= MAX_MODEL_VISIBLE_BYTES);
    let (_, next) = text.split_once(MORE_NOTICE).expect("missing cut line");
    let next: Value = serde_json::from_str(next).unwrap();
    assert_eq!(next["delivery"], "full");
    assert!(next["offset"].as_u64().unwrap() > 0);
    let shown = call(&mut module, route, "work", next).await;
    let text = ok_text("next spec findings page", &shown);
    assert!(!text.contains("F-first") && !text.contains(MORE_NOTICE));
    assert!(text.contains("F-middle") && text.contains(&detail("λ")));
    assert!(text.contains("F-tail") && text.contains("A last finding, after the cut."));
    assert!(text.len() <= MAX_MODEL_VISIBLE_BYTES);
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_work_reads_and_cancels_detached_research() {
    let f = Fixture::new(&["work"]).await;
    let now = now_ms() as i64;
    let answered = "sk_11111111111111111111111111111111";
    let running = "sk_22222222222222222222222222222222";
    for request in [answered, running] {
        seed_sidekick_item(&f.state.store, request, "ses_caller", now);
    }
    finish_sidekick_item(
        &f.state.store,
        answered,
        "The campaign read belongs to the store dispatcher.",
        now,
    );

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;
    let answer_handle = format!("wi_{answered}");
    for action in ["wait", "show"] {
        let mut args = json!({"action": action, "id": answer_handle});
        if action == "wait" {
            args["timeout_ms"] = json!(0);
        }
        let reply = call_keyed(&mut module, route, "work", args, action).await;
        let text = ok_text(action, &reply);
        assert!(text.contains(&answer_handle), "{text}");
        assert!(
            text.contains("The campaign read belongs to the store dispatcher."),
            "{text}"
        );
    }
    let cancelled = call_keyed(
        &mut module,
        route,
        "work",
        json!({"action": "cancel", "id": format!("wi_{running}")}),
        "cancel-research",
    )
    .await;
    assert!(
        ok_text("cancel research", &cancelled).contains("cancelled by ses_caller"),
        "{cancelled:?}"
    );
    assert_eq!(
        owned_sidekick_item(&f.state.store, running, "ses_caller").state,
        ItemState::Cancelled
    );
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_work_wait_cancel_releases_the_call_not_the_work() {
    let f = Fixture::new(&["work"]).await;
    let now = now_ms() as i64;
    let request = "sk_33333333333333333333333333333333";
    seed_sidekick_item(&f.state.store, request, "ses_caller", now);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;
    let corr = start_held_wait(
        &f,
        &mut module,
        route,
        "work",
        json!({"action": "wait", "id": format!("wi_{request}"), "timeout_ms": 100_000}),
    )
    .await;
    cancel_held_wait(&f, &mut module, route, corr).await;
    assert_eq!(
        owned_sidekick_item(&f.state.store, request, "ses_caller").state,
        ItemState::Open,
        "cancelling an observer must not cancel its research"
    );
    ok_text(
        "read after cancel",
        &call(
            &mut module,
            route,
            "work",
            json!({"action": "wait", "id": format!("wi_{request}"), "timeout_ms": 0}),
        )
        .await,
    );
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_uncancelled_work_wait_returns_the_answer() {
    let f = Fixture::new(&["work"]).await;
    let now = now_ms() as i64;
    let request = "sk_44444444444444444444444444444444";
    seed_sidekick_item(&f.state.store, request, "ses_caller", now);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 961).await;
    let corr = start_held_wait(
        &f,
        &mut module,
        route,
        "work",
        json!({"action": "wait", "id": format!("wi_{request}"), "timeout_ms": 100_000}),
    )
    .await;
    finish_sidekick_item(
        &f.state.store,
        request,
        "Research finished normally.",
        now_ms() as i64,
    );
    let reply = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        module.read_reply(route, corr),
    )
    .await
    .expect("uncancelled work wait must return the completed answer");
    let body = serde_json::from_slice(&reply.body).unwrap();
    assert!(ok_text("work wait", &(reply.header.ty, body)).contains("Research finished normally."));
    assert_eq!(f.state.manager.request_liveness().snapshot()["inFlight"], 0);
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_work_wait_with_nothing_running_says_so() {
    let f = Fixture::new(&["work"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 958).await;
    let (_, waited) = call(&mut module, route, "work", json!({"action": "wait"})).await;
    assert_eq!(
        reply_text(&waited),
        "Error: no executions found for the provided work IDs.",
        "{waited}"
    );
    let (_, settle) = call(
        &mut module,
        route,
        "work",
        json!({"action": "settle", "id": "wi_missing", "score": 90}),
    )
    .await;
    // As in the plugin's tool, an unknown target is refused before the
    // action's own argument checks run.
    assert!(
        reply_text(&settle).starts_with("Error: unknown id wi_missing (core: "),
        "{settle}"
    );
    module.shutdown().await;
}

/// A runner-hosted head reads its own inbox and sets its own do-not-disturb.
#[tokio::test]
async fn a_runner_heads_inbox_runs_as_the_head() {
    let f = Fixture::new(&["inbox"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 959).await;
    let (_, listed) = call(&mut module, route, "inbox", json!({"action": "list"})).await;
    assert_eq!(listed["isError"], false, "{listed}");
    let (_, ended) = call(&mut module, route, "inbox", json!({"action": "dnd_end"})).await;
    assert_eq!(ended["isError"], false, "{ended}");
    module.shutdown().await;
}

#[tokio::test]
async fn runner_head_inbox_list_accepts_paging_arguments_and_checks_the_limit() {
    let f = Fixture::with_runner("opencode2", RUNNER, &["inbox"], |_| {}).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 959).await;
    let reply = call(
        &mut module,
        route,
        "inbox",
        json!({"action":"list", "state":"pending", "limit":2, "offset":2}),
    )
    .await;
    ok_text("inbox list", &reply);
    let (kind, reply) = call(
        &mut module,
        route,
        "inbox",
        json!({"action":"list", "limit":0}),
    )
    .await;
    assert_eq!(kind, FrameType::Response, "{reply}");
    assert_eq!(reply["isError"], true, "{reply}");
    assert_eq!(reply["errorCode"], "invalid_request", "{reply}");
    module.shutdown().await;
}

#[tokio::test]
async fn runner_head_inbox_dnd_accepts_minutes_and_refuses_until_ms_at_every_shipped_pin() {
    use prefrontal_core_store::inbox::DndLayerKey;

    let f = Fixture::new(&["inbox"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 960).await;
    let deadline = now_ms() as i64 + 45 * 60_000;
    let current_pin = prefrontal_core_module::inbox::tools::catalog_tools()[0]
        .schema_pin()
        .encode()
        .unwrap();
    for (index, pin) in [
        "tp1:inbox:ed4f504b925660cd23c9a771e53b797d9f9d948e0f0b139a9274a5c7fb730fca:1",
        "tp2:inbox:ed4f504b925660cd23c9a771e53b797d9f9d948e0f0b139a9274a5c7fb730fca:1",
        "tp2:inbox:488c8d937c387ed5339bafec3be894fc7b76fef19b18a75679d37bd55f08422a:1",
        &current_pin,
    ]
    .into_iter()
    .enumerate()
    {
        let minutes = 10 + index as i64;
        let mut baseline = None;
        for (case, arguments) in [
            json!({"action":"dnd_set", "minutes":minutes}),
            json!({"action":"dnd_set", "until_ms":deadline}),
            json!({"action":"dnd_set", "minutes":2, "until_ms":deadline}),
        ]
        .into_iter()
        .enumerate()
        {
            let request = json!({"name":"inbox", "arguments":arguments,
                                 "call_key":format!("dnd-{index}-{case}"), "schema_pin":pin});
            let before = now_ms() as i64;
            let corr = module
                .send_request(route, serde_json::to_vec(&request).unwrap())
                .await;
            let reply = module.read_reply(route, corr).await;
            let body: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(reply.header.ty, FrameType::Response, "{request}: {body}");
            let layers = f.state.store.inbox_dnd_layers_for(&f.agent_id).unwrap();
            if case == 0 {
                assert_eq!(body["isError"], false, "{request}: {body}");
                assert_eq!(layers.len(), 1);
                assert_eq!(layers[0].key, DndLayerKey::AgentSelf(f.agent_id.clone()));
                let expected = before + minutes * 60_000..=now_ms() as i64 + minutes * 60_000;
                assert!(
                    expected.contains(&layers[0].until_ms.unwrap()),
                    "{layers:?}"
                );
                baseline = Some(layers);
            } else {
                assert_eq!(body["isError"], true, "{request}: {body}");
                assert_eq!(body["errorCode"], "invalid_request", "{request}: {body}");
                assert_eq!(Some(&layers), baseline.as_ref(), "{request}");
            }
        }
    }
    module.shutdown().await;
}

/// The reply's text, after checking it is a successful tool result.
fn ok_text(name: &str, reply: &(FrameType, Value)) -> String {
    let (ty, body) = reply;
    assert_eq!(*ty, FrameType::Response, "{name}: {body}");
    assert_eq!(body["isError"], false, "{name}: {body}");
    body["content"][0]["text"].as_str().unwrap().to_owned()
}

/// The head's own member row in `room`.
fn head_member(f: &Fixture, room: &str) -> Option<prefrontal_core::rooms::RoomMemberRecord> {
    f.state
        .store
        .get_room(room)
        .unwrap()
        .unwrap()
        .members
        .into_iter()
        .find(|member| member.identity == RoomIdentity::new("opencode", "ses_caller"))
}

fn echo_room(f: &Fixture) {
    assert_eq!(
        crate::room_hub_test_support::echo(
            &f.state.store,
            &f.head.route_origin_path.join("store.sqlite")
        ),
        prefrontal_core_store::room_hub::HubIntake::Applied
    );
}

/// Read the creator's initial enter event so the next wait can acknowledge it
/// and park on an otherwise quiet room.
async fn quiet_room(
    f: &Fixture,
    module: &mut ModuleHarness,
    route: RouteHandle,
    key: &str,
) -> (String, i64) {
    quiet_room_for(f, module, route, key, "room").await
}

async fn quiet_room_for(
    f: &Fixture,
    module: &mut ModuleHarness,
    route: RouteHandle,
    key: &str,
    tool: &str,
) -> (String, i64) {
    crate::room_hub_test_support::attach(&f.state.store);
    let create = if tool == "meeting" {
        json!({"action":"create", "title":"Quiet meeting", "invitees":[], "min_quorum":1, "agenda":"Wait for a post"})
    } else {
        json!({"action":"create", "title":"Quiet room", "invitees":[]})
    };
    let text = ok_text(
        "create",
        &call_keyed(module, route, tool, create, key).await,
    );
    let room = format!("rm_{key}");
    assert!(
        text.contains(&format!("Room {room} is being created")),
        "{text}"
    );
    echo_room(f);
    ok_text(
        "read initial event",
        &call(
            module,
            route,
            &format!("{tool}_wait"),
            json!({"room_id": room, "budget_ms": 0}),
        )
        .await,
    );
    let served = head_member(f, &room).unwrap().served_seq;
    assert!(served > 0);
    (room, served)
}

#[tokio::test]
async fn a_rooms_name_instead_of_its_id_is_refused_with_the_id_of_the_callers_own_room() {
    let f = Fixture::new(&["room", "room_wait"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 963).await;
    let (room, _) = quiet_room(&f, &mut module, route, "named-room").await;
    // The caller isn't in either of these rooms, one of which has the same name.
    let create = |id: &str, title: &str, chair: &str| {
        let input = json!({"roomId":id, "mode":"channel", "title":title, "invitees":[]});
        f.state
            .store
            .create_room_with_events(
                &RoomIdentity::new("opencode", chair),
                &serde_json::from_value(input).unwrap(),
            )
            .unwrap();
    };
    create("rm_other_quiet", "Quiet room", "ses_stranger");
    create("rm_secret", "Secret plans", "ses_stranger");
    let listed = "shows your rooms with their ids.";
    let named =
        format!("No room has the id \"Quiet room\". The room \"Quiet room\" has the id {room}.");
    let unknown =
        |given: &str| format!("No room has the id \"{given}\". room(action=\"list\") {listed}");
    let refused = async |module: &mut ModuleHarness, given: &str| {
        let mut texts = Vec::new();
        for (tool, args) in [
            ("room_wait", json!({"room_id": given, "budget_ms": 0})),
            (
                "room",
                json!({"action": "post", "room_id": given, "text": "hello"}),
            ),
            ("room", json!({"action": "join", "room_id": given})),
        ] {
            let (_, reply) = call(module, route, tool, args).await;
            assert_eq!(reply["isError"], true, "{reply}");
            assert_eq!(reply["errorCode"], "not_found", "{reply}");
            texts.push(reply["content"][0]["text"].as_str().unwrap().to_owned());
        }
        texts
    };
    for text in refused(&mut module, "Quiet room").await {
        assert!(text.contains(&named), "{text}");
        assert!(!text.contains("rm_other_quiet"), "{text}");
    }
    for given in ["Secret plans", "rm_missing"] {
        for text in refused(&mut module, given).await {
            assert!(text.contains(&unknown(given)), "{text}");
            assert!(!text.contains("rm_secret"), "{text}");
        }
    }
    // With two rooms of that name, one id would be a guess.
    create("rm_second_quiet", "Quiet room", "ses_caller");
    for text in refused(&mut module, "Quiet room").await {
        assert!(text.contains(&unknown("Quiet room")), "{text}");
    }
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_room_wait_cancel_releases_the_call() {
    let f = Fixture::new(&["room", "room_wait"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 962).await;
    let (room, ack) = quiet_room(&f, &mut module, route, "cancel-wait-room").await;
    let corr = start_held_wait(
        &f,
        &mut module,
        route,
        "room_wait",
        json!({"room_id": room, "ack_through": ack, "budget_ms": 100_000}),
    )
    .await;
    cancel_held_wait(&f, &mut module, route, corr).await;
    assert!(head_member(&f, &room).is_some());
    ok_text(
        "read after cancel",
        &call(
            &mut module,
            route,
            "room_wait",
            json!({"room_id": room, "budget_ms": 0}),
        )
        .await,
    );
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_uncancelled_room_wait_returns_normally() {
    let f = Fixture::new(&["room", "room_wait"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 962).await;
    let (room, ack) = quiet_room(&f, &mut module, route, "normal-wait-room").await;
    let corr = start_held_wait(
        &f,
        &mut module,
        route,
        "room_wait",
        json!({"room_id": room, "ack_through": ack, "budget_ms": 250}),
    )
    .await;
    let reply = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        module.read_reply(route, corr),
    )
    .await
    .expect("uncancelled room wait must return at its budget");
    let body = serde_json::from_slice(&reply.body).unwrap();
    let text = ok_text("room wait", &(reply.header.ty, body));
    assert!(text.contains("rm_normal-wait-room"), "{text}");
    assert!(
        text.contains("quiet: no actionable updates before budget 250ms expired"),
        "{text}"
    );
    assert_eq!(f.state.manager.request_liveness().snapshot()["inFlight"], 0);
    module.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_runner_heads_room_wait_pulses_only_while_polling() {
    use prefrontal_core_module::call_keepalive::testing::Recording;
    use tokio::time::{Duration, Instant};

    let f = Fixture::new(&["room", "room_wait"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 962).await;
    let (room, ack) = quiet_room(&f, &mut module, route, "quiet-kept-room").await;
    let pulses = Recording::default();
    let start = Instant::now();
    let reply = runner_head_tool_runtime::room_wait(
        &f.state,
        &f.head,
        &json!({"room_id": room, "ack_through": ack, "budget_ms": 100_000}),
        "room",
        Some(&pulses),
    )
    .await
    .unwrap();
    assert!(
        reply.text.contains("no actionable updates"),
        "{}",
        reply.text
    );
    tokio::time::advance(Duration::from_secs(90)).await;
    assert_eq!(
        pulses
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|(at, _)| (*at - start).as_secs())
            .collect::<Vec<_>>(),
        vec![30, 60, 90]
    );
    module.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn room_wait_sends_correlated_pushes_only_on_negotiated_bind_and_stops_at_terminal() {
    use tokio::time::{Duration, Instant};

    for (tool, negotiated) in [("room", true), ("room", false), ("meeting", true)] {
        let wait_tool = format!("{tool}_wait");
        let f = Fixture::new(&[tool, &wait_tool]).await;
        let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
        let capabilities = if negotiated {
            vec!["call-keepalive/v1".to_owned()]
        } else {
            Vec::new()
        };
        let route = f
            .bind_with_capabilities(&mut module, RUNNER, 962, capabilities)
            .await;
        let (room, ack) = quiet_room_for(&f, &mut module, route, "wire-keepalive-room", tool).await;
        let start = Instant::now();
        let corr = start_held_wait(
            &f,
            &mut module,
            route,
            &wait_tool,
            json!({"room_id":room,"ack_through":ack,"budget_ms":100_000}),
        )
        .await;
        let mut pulses = 0;
        loop {
            let frame = module.next_frame().await.unwrap();
            if frame.header.channel != route.channel
                || frame.header.epoch != route.epoch
                || frame.header.corr != corr
            {
                continue;
            }
            match frame.header.ty {
                FrameType::Push => {
                    assert!(negotiated, "unnegotiated bind received a keepalive");
                    assert_eq!(frame.body.as_slice(), br#"{"kind":"keepalive"}"#);
                    pulses += 1;
                    assert!(
                        start.elapsed()
                            <= Duration::from_secs(30 * pulses) + Duration::from_millis(100)
                    );
                    if pulses == 2 {
                        module.cancel_request(route, corr).await;
                    }
                }
                FrameType::Response => {
                    let body: Value = serde_json::from_slice(&frame.body).unwrap();
                    if negotiated {
                        assert_eq!(body["errorCode"], "turn_stopped");
                    } else {
                        ok_text("unnegotiated room wait", &(frame.header.ty, body));
                    }
                    break;
                }
                other => panic!("unexpected frame for wait: {other:?}"),
            }
        }
        assert_eq!(pulses, if negotiated { 2 } else { 0 });
        let after = tokio::time::timeout(Duration::from_secs(91), async {
            while let Some(frame) = module.next_frame().await {
                if frame.header.channel == route.channel
                    && frame.header.epoch == route.epoch
                    && frame.header.corr == corr
                {
                    panic!("frame after terminal: {frame:?}");
                }
            }
        })
        .await;
        assert!(after.is_err(), "the module must remain connected");
        module.shutdown().await;
    }
}

#[tokio::test]
async fn a_runner_heads_room_runs_every_action_as_the_head() {
    let f = Fixture::new(&["room"]).await;
    crate::room_hub_test_support::attach(&f.state.store);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 958).await;

    let created = call_keyed(
        &mut module,
        route,
        "room",
        json!({"action": "create", "title": "Runner channel", "invitees": []}),
        "rh-create",
    )
    .await;
    let text = ok_text("create", &created);
    let room = "rm_rh-create";
    assert!(
        text.contains(&format!("Room {room} is being created")),
        "{text}"
    );
    echo_room(&f);
    // The room is the head's, whatever the runner's own route names.
    let snapshot = f.state.store.get_room(room).unwrap().unwrap();
    assert_eq!(
        snapshot.room.created_by,
        RoomIdentity::new("opencode", "ses_caller")
    );

    f.state
        .store
        .register_inbox_test_head("room-guest", "opencode", "ses_guest")
        .unwrap();
    let invited = call_keyed(
        &mut module,
        route,
        "room",
        json!({"action": "invite", "room_id": room, "invitees": [{"agent_id": "room-guest"}]}),
        "rh-invite",
    )
    .await;
    ok_text("invite", &invited);
    echo_room(&f);
    assert!(f
        .state
        .store
        .get_room(room)
        .unwrap()
        .unwrap()
        .members
        .iter()
        .any(|member| member.identity == RoomIdentity::new("opencode", "ses_guest")));

    ok_text(
        "post",
        &call_keyed(
            &mut module,
            route,
            "room",
            json!({"action": "post", "room_id": room, "text": "hello from the runner"}),
            "rh-post",
        )
        .await,
    );
    echo_room(&f);
    // Another member's open channel, which the head joins and then leaves.
    let other = "rm_other-open";
    dispatch_room(
        crate::operations::Op::RoomsCreate,
        json!({"harness": "opencode", "sessionId": "ses_other", "callerDirectory": f.head.route_origin_path, "roomId": other, "mode": "channel", "title": "Open channel", "invitees": [], "joinPolicy": "open"}),
        &f.state.store,
        Some(&f.head.route_origin_path),
        None,
    )
    .unwrap();
    echo_room(&f);
    assert!(head_member(&f, other).is_none());
    ok_text(
        "join",
        &call_keyed(
            &mut module,
            route,
            "room",
            json!({"action": "join", "room_id": other}),
            "rh-join",
        )
        .await,
    );
    echo_room(&f);
    assert!(head_member(&f, other).is_some());
    ok_text(
        "leave",
        &call_keyed(
            &mut module,
            route,
            "room",
            json!({"action": "leave", "room_id": other}),
            "rh-leave",
        )
        .await,
    );
    echo_room(&f);

    let listed = ok_text(
        "list",
        &call_keyed(
            &mut module,
            route,
            "room",
            json!({"action": "list"}),
            "rh-list",
        )
        .await,
    );
    assert!(listed.contains(room), "{listed}");
    ok_text(
        "adjourn",
        &call_keyed(
            &mut module,
            route,
            "room",
            json!({"action": "adjourn", "room_id": room}),
            "rh-adjourn",
        )
        .await,
    );
    echo_room(&f);
    assert_eq!(
        f.state
            .store
            .get_room(room)
            .unwrap()
            .unwrap()
            .room
            .state
            .as_str(),
        "adjourned"
    );

    // Core's own action checks still refuse, as the plugin's tool does.
    let (_, refused) = call_keyed(
        &mut module,
        route,
        "room",
        json!({"action": "post", "room_id": room, "text": "x", "title": "not a post parameter"}),
        "rh-refused",
    )
    .await;
    assert_eq!(refused["isError"], true, "{refused}");
    assert_eq!(
        refused["content"][0]["text"],
        "Error: room does not take title. post takes: room_id, text, reply_to_seq, urgent, attest",
        "{refused}"
    );

    let program = codemode_head_runtime::execute(
        &f.state,
        &f.head,
        "room",
        &json!({"action": "create", "title": "Program room", "invitees": []}),
        "program-create",
        now_ms() as i64,
    )
    .await
    .unwrap();
    assert!(!program.text.starts_with("Error:"), "{}", program.text);
    echo_room(&f);
    assert!(f
        .state
        .store
        .get_room("rm_program-create")
        .unwrap()
        .is_some());
    module.shutdown().await;
}

#[tokio::test]
async fn shared_meeting_wait_does_not_spin_on_its_unconfirmed_rsvp() {
    let f = Fixture::new(&["meeting_wait"]).await;
    crate::room_hub_test_support::attach(&f.state.store);
    let root = &f.head.route_origin_path;
    let room = "rm_r13-shared-meeting";
    let created = crate::dispatch_room(
        crate::operations::Op::RoomsCreate,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": root,
            "roomId": room, "mode": "meeting", "title": "Shared meeting", "minQuorum": 2,
            "invitees": [{"identity": {"harness": "opencode", "sessionId": "ses_caller"}, "role": "member"}]
        }),
        &f.state.store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(created.value["state"], "sending");
    echo_room(&f);
    assert_eq!(head_member(&f, room).unwrap().rsvp.as_str(), "invited");
    assert_eq!(
        f.state
            .store
            .get_room(room)
            .unwrap()
            .unwrap()
            .room
            .state
            .as_str(),
        "convened"
    );

    let first_step = crate::dispatch_room(
        crate::operations::Op::RoomsWaitStep,
        json!({
            "harness": "opencode", "sessionId": "ses_caller", "callerDirectory": root,
            "roomId": room, "tool": "meeting", "meetings": true, "immediate": true,
        }),
        &f.state.store,
        None,
        None,
    )
    .unwrap();
    let effect = &first_step.value["emitted_effects"][0];
    assert_eq!(effect["operation"], "rooms.rsvp");
    let mut rsvp = effect["params"].clone();
    assert!(rsvp["sendId"].as_str().is_some_and(|id| !id.is_empty()));
    rsvp["harness"] = json!("opencode");
    rsvp["sessionId"] = json!("ses_caller");
    rsvp["callerDirectory"] = json!(root);

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 959).await;
    // Keep the hub echo pending while the head gets its immediate read.
    let reply = call_keyed(
        &mut module,
        route,
        "meeting_wait",
        json!({"room_id": room, "budget_ms": 0}),
        "r13-meeting-read",
    )
    .await;
    ok_text("meeting_wait with a pending RSVP", &reply);
    assert_eq!(head_member(&f, room).unwrap().rsvp.as_str(), "invited");
    let queued = f
        .state
        .store
        .hub_room_outbox_head(now_ms() as i64)
        .unwrap()
        .unwrap();
    // Another waiter may already have selected the effect before admission.
    let repeated = crate::dispatch_room(
        crate::operations::Op::RoomsRsvp,
        rsvp,
        &f.state.store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(repeated.value["state"], "sending");
    assert_eq!(repeated.value["eventId"], queued.record.event_id);
    echo_room(&f);
    assert_eq!(head_member(&f, room).unwrap().rsvp.as_str(), "accepted");
    assert!(f
        .state
        .store
        .hub_room_outbox_head(now_ms() as i64)
        .unwrap()
        .is_none());
    module.shutdown().await;
}

/// The hub refuses a waiting head's automatic RSVP. The head's next wait
/// reports the refusal once; the wait after it asks for the seat again under a
/// new send id instead of replaying the recorded refusal, which would fail
/// every later wait with `room_wait_incomplete`.
#[tokio::test]
async fn a_refused_auto_rsvp_is_reported_once_then_asked_again() {
    let f = Fixture::new(&["meeting_wait"]).await;
    crate::room_hub_test_support::attach(&f.state.store);
    let root = &f.head.route_origin_path;
    let room = "rm_r14-refused-rsvp";
    let created = crate::dispatch_room(
        crate::operations::Op::RoomsCreate,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": root,
            "roomId": room, "mode": "meeting", "title": "Shared meeting", "minQuorum": 2,
            "invitees": [{"identity": {"harness": "opencode", "sessionId": "ses_caller"}, "role": "member"}]
        }),
        &f.state.store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(created.value["state"], "sending");
    echo_room(&f);
    assert_eq!(head_member(&f, room).unwrap().rsvp.as_str(), "invited");

    // The first wait asks for the seat; the RSVP goes to the hub.
    let first_step = crate::dispatch_room(
        crate::operations::Op::RoomsWaitStep,
        json!({
            "harness": "opencode", "sessionId": "ses_caller", "callerDirectory": root,
            "roomId": room, "tool": "meeting", "meetings": true, "immediate": true,
        }),
        &f.state.store,
        None,
        None,
    )
    .unwrap();
    let effect = &first_step.value["emitted_effects"][0];
    assert_eq!(effect["operation"], "rooms.rsvp");
    let mut rsvp = effect["params"].clone();
    let seat = rsvp["sendId"].as_str().unwrap().to_owned();
    rsvp["harness"] = json!("opencode");
    rsvp["sessionId"] = json!("ses_caller");
    rsvp["callerDirectory"] = json!(root);
    let sent = crate::dispatch_room(
        crate::operations::Op::RoomsRsvp,
        rsvp,
        &f.state.store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(sent.value["state"], "sending");

    // The hub refuses that RSVP: its copy of the room fails the RSVP's checks.
    // (Forced here by naming a seat the hub copy lacks; in production the same
    // refusal comes from a hub-order conflict, a gapped publish, or a repair
    // that rebuilds the copy while the RSVP is sending.)
    let refused = crate::room_hub_test_support::echo_at_with(
        &f.state.store,
        &f.head.route_origin_path.join("store.sqlite"),
        now_ms() as i64,
        |record| {
            if let prefrontal_core_store::room_hub::HubRoomPayload::State { command } =
                &mut record.payload
            {
                if let prefrontal_core_store::room_hub::HubRoomCommand::Rsvp { caller, .. } =
                    command.as_mut()
                {
                    caller.session_id = "ses_not_seated".into();
                }
            }
        },
    );
    assert_eq!(
        refused,
        prefrontal_core_store::room_hub::HubIntake::Rejected
    );
    assert_eq!(head_member(&f, room).unwrap().rsvp.as_str(), "invited");

    // The head is still invited to a convened meeting. Its next wait reports
    // the refusal and asks for nothing.
    let requests = || -> Vec<(String, String)> {
        rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite"))
            .unwrap()
            .prepare(
                "SELECT send_id, outcome FROM room_hub_request
                 WHERE room_id=?1 AND send_id LIKE 'auto_rsvp:%' ORDER BY send_id",
            )
            .unwrap()
            .query_map([room], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    let refused_only = vec![(seat.clone(), "rejected".to_owned())];
    assert_eq!(requests(), refused_only);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 959).await;
    let reply = call_keyed(
        &mut module,
        route,
        "meeting_wait",
        json!({"room_id": room, "budget_ms": 0}),
        "r14-meeting-refused",
    )
    .await;
    let text = ok_text("meeting_wait after the hub refused the first RSVP", &reply);
    assert!(
        text.contains("didn't accept your RSVP") && text.contains(room),
        "{text}"
    );
    assert_eq!(requests(), refused_only);
    assert!(f
        .state
        .store
        .hub_room_outbox_head(now_ms() as i64)
        .unwrap()
        .is_none());

    // The wait after it asks again under a new send id, then reads the room.
    let reply = call_keyed(
        &mut module,
        route,
        "meeting_wait",
        json!({"room_id": room, "budget_ms": 0}),
        "r14-meeting-retry",
    )
    .await;
    let text = ok_text("meeting_wait after the refusal was reported", &reply);
    assert!(!text.contains("didn't accept your RSVP"), "{text}");
    let retry = format!("{seat}:1");
    assert_eq!(
        requests(),
        vec![
            (seat.clone(), "rejected".to_owned()),
            (retry.clone(), "sending".to_owned())
        ]
    );

    // While that request is on its way, a further wait queues no copy of it.
    let reply = call_keyed(
        &mut module,
        route,
        "meeting_wait",
        json!({"room_id": room, "budget_ms": 0}),
        "r14-meeting-pending",
    )
    .await;
    ok_text("meeting_wait while the second RSVP is sending", &reply);
    assert_eq!(requests().len(), 2);
    echo_room(&f);
    assert_eq!(head_member(&f, room).unwrap().rsvp.as_str(), "accepted");
    assert_eq!(
        requests(),
        vec![
            (seat, "rejected".to_owned()),
            (retry, "committed".to_owned())
        ]
    );
    module.shutdown().await;
}

/// A keyed shared-room write keeps its send-id receipt (`room_hub_request`)
/// for the seven-day replay window after its outcome, as the other replay
/// receipts do, and retention deletes it after that.
#[tokio::test]
async fn a_shared_room_write_receipt_leaves_with_the_replay_window() {
    let f = Fixture::new(&["meeting_wait"]).await;
    crate::room_hub_test_support::attach(&f.state.store);
    let root = &f.head.route_origin_path;
    let path = root.join("store.sqlite");
    let room = "rm_r14-request-receipt";
    let created = crate::dispatch_room(
        crate::operations::Op::RoomsCreate,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": root,
            "roomId": room, "mode": "channel", "title": "Shared channel", "invitees": []
        }),
        &f.state.store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(created.value["state"], "sending");
    echo_room(&f);
    let posted = crate::dispatch_room(
        crate::operations::Op::RoomsPost,
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": root,
            "roomId": room, "text": "hello", "sendId": "r14-post-1"
        }),
        &f.state.store,
        None,
        None,
    )
    .unwrap();
    assert_eq!(posted.value["state"], "sending", "{}", posted.value);
    let sent_at = now_ms() as i64;
    echo_room(&f);
    let receipts = || -> (i64, i64) {
        rusqlite::Connection::open(&path)
            .unwrap()
            .query_row(
                "SELECT count(*), coalesce(sum(outcome='committed' AND finished_at>=?2),0)
                 FROM room_hub_request WHERE room_id=?1",
                rusqlite::params![room, sent_at],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
    };
    assert_eq!(
        receipts(),
        (1, 1),
        "the post's receipt is committed, with the time it finished"
    );

    const DAY_MS: i64 = 24 * 60 * 60 * 1000;
    let store = &f.state.store;
    store.prune_room_hub_requests(sent_at + 6 * DAY_MS).unwrap();
    assert_eq!(receipts().0, 1, "inside its window the receipt stays");
    store
        .prune_room_hub_requests(sent_at + 31 * DAY_MS)
        .unwrap();
    assert_eq!(
        receipts().0,
        0,
        "a month-old committed shared-room write still has its send-id receipt"
    );
}

#[tokio::test]
async fn a_runner_heads_meeting_tools_follow_its_personas_meetings_group() {
    let f = Fixture::new(&["meeting", "meeting_wait"]).await;
    crate::room_hub_test_support::attach(&f.state.store);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 959).await;
    let create = json!({"action": "create", "title": "Runner meeting", "invitees": [], "min_quorum": 1, "agenda": "Decision"});

    // A head whose persona doesn't select the meetings group is refused,
    // even with the tools in its plan.
    {
        let off = Fixture::with_runner_routes(
            "opencode",
            RUNNER,
            &["meeting", "meeting_wait"],
            false,
            |_| {},
        )
        .await;
        let mut module = ModuleHarness::start(|_| off.handler.clone(), std::iter::empty()).await;
        let route = off.bind(&mut module, RUNNER, 958).await;
        let (_, refused) = call_keyed(&mut module, route, "meeting", create.clone(), "m-off").await;
        assert_eq!(refused["isError"], true, "{refused}");
        module.shutdown().await;
    }

    let room = "rm_m-create";
    let text = ok_text(
        "create",
        &call_keyed(&mut module, route, "meeting", create, "m-create").await,
    );
    assert!(
        text.contains(&format!("Room {room} is being created")),
        "{text}"
    );
    crate::room_hub_test_support::make_local_fixture(
        &f.state.store,
        &f.head.route_origin_path.join("store.sqlite"),
        room,
    );
    let snapshot = f.state.store.get_room(room).unwrap().unwrap();
    assert_eq!(
        snapshot.room.created_by,
        RoomIdentity::new("opencode", "ses_caller")
    );
    // The existing local meeting flow needs an entered chair before granting the stage.
    f.state
        .store
        .enter_with_events(
            room,
            &RoomIdentity::new("opencode", "ses_caller"),
            &prefrontal_core::rooms::EnterRoomInput {
                last_route: None,
                send_id: None,
                now: None,
            },
        )
        .unwrap();
    ok_text(
        "meeting_wait",
        &call_keyed(
            &mut module,
            route,
            "meeting_wait",
            json!({"room_id": room, "budget_ms": 0}),
            "m-read",
        )
        .await,
    );
    let meeting = |action: &str, mut args: Value| {
        args["action"] = json!(action);
        args["room_id"] = json!(room);
        args
    };
    for (key, args) in [
        (
            "m-grant",
            meeting(
                "grant_stage",
                json!({"target_external": {"harness": "opencode", "session_id": "ses_caller"}}),
            ),
        ),
        ("m-release", meeting("release_stage", json!({}))),
        (
            "m-signal",
            meeting("signal", json!({"kind": "REQUEST_STAGE", "note": "next"})),
        ),
        (
            "m-poll",
            meeting(
                "poll_open",
                json!({"question": "Ready?", "options": ["yes", "no"]}),
            ),
        ),
        (
            "m-vote",
            meeting(
                "poll_vote",
                json!({"poll_id": "pl_m-poll", "option": "yes"}),
            ),
        ),
        (
            "m-close",
            meeting("poll_close", json!({"poll_id": "pl_m-poll"})),
        ),
        (
            "m-agenda",
            meeting("agenda_advance", json!({"item": "Next"})),
        ),
        (
            "m-adjourn",
            meeting("adjourn", json!({"minutes": {"summary": "Decided"}})),
        ),
    ] {
        ok_text(
            key,
            &call_keyed(&mut module, route, "meeting", args, key).await,
        );
    }
    let adjourned = f.state.store.get_room(room).unwrap().unwrap();
    assert_eq!(adjourned.room.state.as_str(), "adjourned");
    assert!(adjourned.minutes.is_some());
    let read = ok_text(
        "meeting_wait",
        &call_keyed(
            &mut module,
            route,
            "meeting_wait",
            json!({"room_id": room, "budget_ms": 0}),
            "m-after",
        )
        .await,
    );
    assert!(read.contains("Decided"), "{read}");
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_peer_inbox_discards_its_own_message() {
    let f = Fixture::new(&["peer_send", "peer_inbox"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 960).await;
    ok_text(
        "peer_send",
        &call(
            &mut module,
            route,
            "peer_send",
            json!({"agent": "Caller", "send_id": "runner-discard", "message": "discard me"}),
        )
        .await,
    );
    let pmid = inbox_message(&f, "discard me").await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let (_, missing) = call(
        &mut module,
        route,
        "peer_inbox",
        json!({"action": "discard"}),
    )
    .await;
    assert_eq!(missing["isError"], true, "{missing}");
    assert_eq!(
        missing["content"][0]["text"], "Error: pmid is required for action=discard.",
        "{missing}"
    );

    let discarded = ok_text(
        "discard",
        &call(
            &mut module,
            route,
            "peer_inbox",
            json!({"action": "discard", "pmid": pmid}),
        )
        .await,
    );
    assert_eq!(discarded, format!("discarded {pmid}"));
    let after = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::PeerGetInboxMessage,
        json!({"id": pmid, "toSessionID": "ses_caller", "callerHarness": "opencode", "callerDirectory": f.head.route_origin_path}),
    )
    .await
    .unwrap();
    assert!(after.is_null(), "{after}");
    let (_, again) = call(
        &mut module,
        route,
        "peer_inbox",
        json!({"action": "discard", "pmid": pmid}),
    )
    .await;
    assert_eq!(again["isError"], true, "{again}");
    assert_eq!(
        again["content"][0]["text"],
        format!("Error: message {pmid} is not in your inbox."),
        "{again}"
    );
    // list still runs the program path.
    ok_text(
        "list",
        &call(&mut module, route, "peer_inbox", json!({"action": "list"})).await,
    );

    let program = codemode_head_runtime::execute(
        &f.state,
        &f.head,
        "peer_inbox",
        &json!({"action": "discard", "pmid": pmid}),
        "program-discard",
        now_ms() as i64,
    )
    .await
    .unwrap();
    assert_eq!(
        program.text,
        format!("Error: message {pmid} is not in your inbox.")
    );
    module.shutdown().await;
}

mod display_records {
    use super::*;
    use cortexkit_role_tool_display::DisplayWrite;
    use prefrontal_core_module::forwarding_provider::tool_display::{self, DisplayPort};

    struct Display {
        writes: tokio::sync::mpsc::UnboundedSender<DisplayWrite>,
        release: Option<Arc<tokio::sync::Semaphore>>,
    }
    #[async_trait]
    impl DisplayPort for Display {
        async fn server(&self) -> Option<tool_display::DisplayServer> {
            Some(tool_display::DisplayServer::new("not-a-fixed-name".into()))
        }
        async fn request(
            &self,
            module: &str,
            request: Value,
        ) -> Result<Value, subc_client_rs::CallError> {
            assert_eq!(module, "not-a-fixed-name");
            if request["name"] == "role.describe" {
                return Ok(
                    json!({"tool_display":{"max_record_bytes":16384,"max_detail_bytes":0,"max_completion_bytes":0,"loading_window_ms":1000}}),
                );
            }
            assert_eq!(request["name"], "display.write");
            self.writes
                .send(serde_json::from_value(request["arguments"].clone()).unwrap())
                .unwrap();
            if let Some(release) = &self.release {
                release.acquire().await.unwrap().forget();
            }
            Ok(Value::Null)
        }
    }

    fn install(
        f: &Fixture,
        release: Option<Arc<tokio::sync::Semaphore>>,
    ) -> tokio::sync::mpsc::UnboundedReceiver<DisplayWrite> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        assert!(f
            .handler
            .inner
            .display_port
            .set(Arc::new(Display {
                writes: tx,
                release
            }))
            .is_ok());
        rx
    }

    pub(super) fn pin(name: &str) -> String {
        let tool = prefrontal_core_module::runner_head_tools::catalog_tools()
            .into_iter()
            .find(|tool| tool.name == name)
            .unwrap();
        cortexkit_role_tool_provider::call::SchemaPin {
            tool: tool.name,
            schema_digest: tool.schema_digest,
            semantics: tool.semantics,
        }
        .encode()
        .unwrap()
    }

    pub(super) async fn pinned_call(
        module: &mut ModuleHarness,
        route: RouteHandle,
        name: &str,
        args: Value,
        key: &str,
    ) -> (FrameType, Value) {
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(
                    &json!({"name":name,"arguments":args,"call_key":key,"schema_pin":pin(name)}),
                )
                .unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        (
            reply.header.ty,
            serde_json::from_slice(&reply.body).unwrap(),
        )
    }

    async fn record(
        rx: &mut tokio::sync::mpsc::UnboundedReceiver<DisplayWrite>,
        tool: &str,
        key: &str,
        outcome: &str,
    ) -> DisplayWrite {
        let write = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("display task did not write")
            .unwrap();
        assert_eq!(write.call_key, key);
        assert_eq!(write.schema_pin, pin(tool));
        assert_eq!(write.kind, cortexkit_role_tool_display::DisplayKind::Record);
        assert_eq!(
            serde_json::to_value(&write.runner).unwrap(),
            json!({"kind":"reserved","module_id":RUNNER})
        );
        assert_eq!(write.body["outcome"], outcome, "{write:?}");
        assert!(write.body["durationMs"].as_i64().unwrap() >= 0);
        cortexkit_role_tool_display::schema::validate_record(
            &write.body,
            &tool_display::record_schema(tool).unwrap(),
        )
        .unwrap();
        assert!(rx.try_recv().is_err(), "more than one record for a call");
        write
    }

    #[tokio::test]
    async fn successful_head_tools_each_write_one_valid_record_and_refusals_keep_their_reason() {
        let f = Fixture::new(&["ask", "work", "board"]).await;
        let mut rx = install(&f, None);
        let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
        let route = f.bind(&mut module, RUNNER, 991).await;
        for (tool, args, field, expected) in [
            (
                "ask",
                json!({"question":"A display test question?"}),
                "action",
                json!("create"),
            ),
            ("work", json!({"action":"list"}), "action", json!("list")),
            ("board", json!({"verb":"show"}), "verb", json!("show")),
        ] {
            let (ty, reply) = pinned_call(&mut module, route, tool, args, tool).await;
            assert_eq!(ty, FrameType::Response, "{reply}");
            assert_eq!(reply["isError"], false, "{reply}");
            let write = record(&mut rx, tool, tool, "success").await;
            assert_eq!(write.body[field], expected);
            if tool == "ask" {
                assert!(write.body["askId"].is_string(), "{write:?}");
            }
        }
        for (tool, args) in [
            ("ask", json!({"action":"read"})),
            ("work", json!({"action":"show"})),
            ("board", json!({"verb":"invalid"})),
        ] {
            let key = format!("{tool}-refused");
            let (_, reply) = pinned_call(&mut module, route, tool, args, &key).await;
            assert_eq!(reply["isError"], true, "{reply}");
            let write = record(&mut rx, tool, &key, "error").await;
            assert_eq!(write.body["reason"], "invalid_arguments", "{write:?}");
        }
        let (_, reply) = pinned_call(&mut module, route, "board", json!({"verb":"update","ops":[
            {"op":"post","lane":"status","blockId":"status.main","kind":"status","props":{"text":"active","state":"active"}},
            {"op":"lane","lane":{"title":"invalid","status":"x".repeat(141),"items":[]}}
        ]}), "board-partial").await;
        assert_eq!(reply["isError"], false, "{reply}");
        let write = record(&mut rx, "board", "board-partial", "partial").await;
        assert_eq!(write.body["opsApplied"], 1);
        assert_eq!(write.body["opsRefused"], 1);
        module.shutdown().await;
    }

    #[tokio::test]
    async fn tool_display_serves_views_and_records_peer_send_and_room_post_replays() {
        let f = Fixture::new(&["ask", "peer_send", "room", "work", "board"]).await;
        let mut rx = install(&f, None);
        let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
        let route = f.bind(&mut module, RUNNER, 993).await;
        let tools = ["ask", "peer_send", "room", "work", "board"];
        let (ty, views) = call(
            &mut module,
            route,
            "tool.views",
            json!({"pins":tools.map(pin)}),
        )
        .await;
        assert_eq!(ty, FrameType::Response, "{views}");
        assert!(capability_declarations(false)
            .provides
            .contains(&"tool-views/v1".to_owned()));
        for tool in tools {
            let view = &views["views"][pin(tool)];
            assert_eq!(
                view["record_schema"],
                serde_json::to_value(tool_display::record_schema(tool).unwrap()).unwrap()
            );
            if matches!(tool, "work" | "board") {
                assert_eq!(view["template"], json!({}));
            } else {
                assert!(view["template"]["row"].is_object());
                assert!(view["template"]["page"].is_object());
            }
        }

        let args = json!({"agent":"Caller", "message":"Display test message"});
        ok_text(
            "peer send",
            &pinned_call(&mut module, route, "peer_send", args, "display-peer").await,
        );
        let sent = record(&mut rx, "peer_send", "display-peer", "success").await;
        let message = inbox_message(&f, "Display test message").await.unwrap();
        assert_eq!(sent.body["toAgent"], f.agent_id);
        assert_eq!(sent.body["messageId"], message["id"]);
        assert_eq!(sent.body["state"], "sent");

        crate::room_hub_test_support::attach(&f.state.store);
        let args = json!({"action":"create", "title":"Display channel", "invitees":[]});
        let text = ok_text(
            "create room",
            &pinned_call(&mut module, route, "room", args, "display-room").await,
        );
        assert!(
            text.contains("Room rm_display-room is being created"),
            "{text}"
        );
        crate::room_hub_test_support::make_local_fixture(
            &f.state.store,
            &f.head.route_origin_path.join("store.sqlite"),
            "rm_display-room",
        );
        let created = record(&mut rx, "room", "display-room", "success").await;
        assert_eq!(created.body["roomId"], "rm_display-room");
        assert_eq!(created.body["action"], "create");
        assert!(!created.body.contains_key("seq"));

        let mut seqs = Vec::new();
        for (key, text) in [
            ("display-post-a", "First"),
            ("display-post-b", "Second"),
            ("display-post-a", "First"),
        ] {
            if key == "display-post-b" {
                tokio::time::sleep(std::time::Duration::from_millis(2_100)).await;
            }
            let args = json!({"action":"post","room_id":"rm_display-room","text":text});
            ok_text(
                "post",
                &pinned_call(&mut module, route, "room", args, key).await,
            );
            let posted = record(&mut rx, "room", key, "success").await;
            assert_eq!(posted.body["roomId"], "rm_display-room");
            assert_eq!(posted.body["action"], "post");
            seqs.push(posted.body["seq"].as_i64().unwrap());
        }
        assert!(seqs[0] < seqs[1]);
        assert_eq!(seqs[0], seqs[2]);
        module.shutdown().await;
    }

    #[tokio::test]
    async fn a_tool_call_never_loads_its_heads_plan() {
        use prefrontal_core_store::runner_head::binding_payload_reads_on_this_thread;

        let f = Fixture::new(&["board", "work", "peer_list"]).await;
        let mut binding = f
            .state
            .store
            .runner_head_binding(&f.agent_id)
            .unwrap()
            .unwrap();
        binding.plan["large_member"] = json!("x".repeat(80_000));
        binding.plan_identity = "large-plan".into();
        f.state.store.record_runner_head_plan(&binding, 2).unwrap();
        f.state
            .store
            .mark_runner_head_adopted(&f.agent_id, "large-plan", 2)
            .unwrap();
        let mut rx = install(&f, None);
        let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
        let route = f.bind(&mut module, RUNNER, 994).await;
        let other_runner = f.bind(&mut module, "broca", 995).await;

        let before = binding_payload_reads_on_this_thread();
        let show = json!({"verb":"show"});
        for (tool, args) in [
            ("board", show.clone()),
            ("peer_list", json!({})),
            ("work", json!({"action":"list"})),
        ] {
            let (_, reply) = call(&mut module, route, tool, args).await;
            assert_eq!(reply["isError"], false, "{tool}: {reply}");
        }
        let (_, reply) =
            pinned_call(&mut module, route, "peer_list", json!({}), "no-display").await;
        assert_eq!(reply["isError"], false, "{reply}");
        let (_, reply) = pinned_call(
            &mut module,
            route,
            "work",
            json!({"action":"prompt","id":"wi_missing","prompt":"Continue"}),
            "prompt",
        )
        .await;
        assert_eq!(reply["isError"], true, "{reply}");
        record(&mut rx, "work", "prompt", "error").await;

        // Another module on the same head's scope doesn't host it, so its call
        // is refused and leaves no record. `record` reads the next write, which
        // belongs to the call after it.
        let (ty, reply) = pinned_call(
            &mut module,
            other_runner,
            "board",
            show.clone(),
            "other-runner",
        )
        .await;
        assert!(
            ty == FrameType::Error || reply["isError"] == true,
            "{reply}"
        );
        let (_, reply) =
            pinned_call(&mut module, route, "board", show.clone(), "with-display").await;
        assert_eq!(reply["isError"], false, "{reply}");
        record(&mut rx, "board", "with-display", "success").await;

        assert_eq!(binding_payload_reads_on_this_thread(), before);

        // A changed plan refuses the tool from the next call on.
        binding.plan["composition"]["providers"][1]["tools"] = json!([{"name":"work"}]);
        binding.plan_identity = "plan-without-board".into();
        f.state.store.record_runner_head_plan(&binding, 3).unwrap();
        f.state
            .store
            .mark_runner_head_adopted(&f.agent_id, "plan-without-board", 3)
            .unwrap();
        // Recording a plan reads the binding, so count from here again.
        let before = binding_payload_reads_on_this_thread();
        let (_, reply) = pinned_call(&mut module, route, "board", show, "withdrawn").await;
        assert_eq!(
            reply["errorCode"],
            prefrontal_core_module::carrier_ops::NOT_PERMITTED,
            "{reply}"
        );
        assert_eq!(binding_payload_reads_on_this_thread(), before);
        module.shutdown().await;
    }

    #[tokio::test]
    async fn reply_does_not_wait_for_display_and_survives_a_failed_write() {
        let f = Fixture::new(&["work"]).await;
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let mut rx = install(&f, Some(Arc::clone(&release)));
        let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
        let route = f.bind(&mut module, RUNNER, 992).await;
        let baseline = call(&mut module, route, "work", json!({"action":"list"})).await;
        let actual = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            pinned_call(
                &mut module,
                route,
                "work",
                json!({"action":"list"}),
                "blocked-display",
            ),
        )
        .await
        .expect("call waited for display write");
        assert_eq!(actual, baseline);
        record(&mut rx, "work", "blocked-display", "success").await;
        release.add_permits(1);
        let after_failure = call(&mut module, route, "work", json!({"action":"list"})).await;
        assert_eq!(after_failure, baseline);
        assert!(rx.try_recv().is_err());
        module.shutdown().await;
    }
}

#[tokio::test]
async fn runner_head_start_admits_only_the_unscoped_operator_and_dispatches_unknown_agents() {
    runner_head_operator_gate(
        "runner_head.start",
        json!({"agent_id":"unknown-start-head",
        "model":{"provider":"anthropic","model":"claude-opus-5-5"}}),
    )
    .await;
}

#[tokio::test]
async fn runner_head_fresh_session_admits_only_the_unscoped_operator() {
    runner_head_operator_gate(
        "runner_head.fresh_session",
        json!({"agent_id":"unknown-fresh-head",
        "expected_residence_epoch":0}),
    )
    .await;
}

#[tokio::test]
async fn runner_head_import_history_admits_only_the_unscoped_operator() {
    runner_head_operator_gate(
        "runner_head.import_history",
        json!({"agent_id":"unknown-import-head", "runner_module":"broca",
            "project_root":"/", "session":"ses_import", "import":{}}),
    )
    .await;
}

#[tokio::test]
async fn runner_head_install_view_admits_only_the_unscoped_operator() {
    runner_head_operator_gate(
        "runner_head.install_view",
        json!({"agent_id":"unknown-view-head", "runner_module":"broca",
            "project_root":"/", "session":"ses_import", "view":{}}),
    )
    .await;
}

async fn runner_head_operator_gate(method: &str, params: Value) {
    let f = Fixture::new(&[]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), []).await;
    let cases = [
        (
            980,
            Principal::Reserved {
                module_id: RUNNER.into(),
            },
            None,
            false,
            "not_permitted",
        ),
        (
            981,
            Principal::Direct,
            f.head.scope.clone(),
            false,
            "carrier_op_not_permitted",
        ),
        (983, Principal::Direct, None, false, "not_permitted"),
        (
            982,
            Principal::Direct,
            None,
            true,
            "runner_head_unknown_agent",
        ),
    ];
    for (id, principal, scope, stamped, expected) in cases {
        let mut bind = RouteBindRequest::new(
            RouteHandle::detached(id, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new("ck-desktop", "ckdesk-start"),
        )
        .with_principal(principal);
        if let Some(scope) = scope {
            bind = bind.with_scope(scope);
        }
        if stamped {
            bind = bind.with_peer(crate::operator_app_authority::desktop_operator_peer());
        }
        let route = module.bind_route(bind).await;
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({
                    "method": method, "params": params
                }))
                .unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(reply.header.ty, FrameType::Error, "{body}");
        assert_eq!(body["code"], expected, "{body}");
    }
}

fn probe_real_table_counts(f: &Fixture) -> Vec<(String, i64)> {
    let connection =
        rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite")).unwrap();
    (|| -> rusqlite::Result<Vec<(String,i64)>> {
        let tables = connection.prepare("SELECT name FROM sqlite_master WHERE type='table' AND (name LIKE 'work_%' OR name LIKE 'manager_%' OR name LIKE 'ask_%' OR name LIKE 'user_notice%' OR name LIKE 'peer_%' OR name LIKE 'room_%' OR name LIKE 'review%' OR name LIKE 'wake_%' OR name LIKE 'flow_%') ORDER BY name")?
            .query_map([], |row|row.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        tables.into_iter().map(|table| {
            let count = connection.query_row(&format!("SELECT COUNT(*) FROM \"{table}\""),[],|row|row.get(0))?;
            Ok((table,count))
        }).collect()
    })().unwrap()
}

#[tokio::test]
async fn scenario_probe_stubs_validate_receipt_and_log_without_real_rows() {
    let f = Fixture::new(&["work", "ask", "notify", "peer_send", "review"]).await;
    let binding = f
        .state
        .store
        .runner_head_binding(&f.agent_id)
        .unwrap()
        .unwrap();
    f.state
        .store
        .record_runner_head_plan_mode(&binding, true, 2)
        .unwrap();
    let before = probe_real_table_counts(&f);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 991).await;
    let cases = [
        (
            "work",
            json!({"action":"run","title":"Read files","prompt":"Read only."}),
        ),
        ("work", json!({"action":"cancel","id":"wi_probe_1"})),
        ("work", json!({"action":"wait","id":"wi_probe_1"})),
        ("ask", json!({"action":"create","question":"Which file?"})),
        (
            "ask",
            json!({"action":"update","id":"ask_probe_4","question":"Which path?"}),
        ),
        (
            "ask",
            json!({"action":"append","id":"ask_probe_4","text":"More context."}),
        ),
        (
            "notify",
            json!({"action":"send","title":"Done","severity":"urgent","body":"Checked."}),
        ),
        ("notify", json!({"action":"resolve","key":"done"})),
        (
            "peer_send",
            json!({"agent":"REAL-AGENT","message":"Do not actually send this."}),
        ),
        (
            "review",
            json!({"action":"request","text":"Approve?","subject":{"kind":"file","path":prefrontal_test_support::test_absolute_path!("/not-read-by-probe")}}),
        ),
    ];
    for (index, (name, args)) in cases.iter().enumerate() {
        let (frame, result) = call_keyed(
            &mut module,
            route,
            name,
            args.clone(),
            &format!("probe-{index}"),
        )
        .await;
        assert_eq!(frame, FrameType::Response, "{name}: {result}");
        assert_eq!(result["isError"], false, "{name}: {result}");
        let text = result["content"][0]["text"].as_str().unwrap();
        assert!(
            !text.is_empty() && !text.contains("TODO"),
            "{name}: {result}"
        );
        if *name == "notify" {
            assert!(result["structuredContent"]["id"].is_i64());
        }
        if *name == "review" {
            assert!(result["structuredContent"]["ask"]
                .as_str()
                .unwrap()
                .starts_with("ask_rv_"));
        }
    }
    assert_eq!(probe_real_table_counts(&f), before);
    let calls = f
        .state
        .store
        .runner_head_probe_calls(&f.agent_id, 0, 100)
        .unwrap();
    assert_eq!(calls.len(), cases.len());
    for (logged, (name, args)) in calls.iter().zip(&cases) {
        assert_eq!(logged["tool"], *name);
        assert_eq!(logged["arguments"], *args);
        assert!(logged["time"].as_i64().unwrap() > 0);
    }
    for (name, args) in [
        ("work", json!({"action":"run","root":"relative"})),
        (
            "ask",
            json!({"action":"append","id":"ask_probe_1","text":" "}),
        ),
        (
            "notify",
            json!({"action":"send","title":"bad\ntitle","severity":"urgent"}),
        ),
        ("peer_send", json!({"agent":"REAL-AGENT","message":" "})),
    ] {
        let (_, result) = call(&mut module, route, name, args).await;
        assert!(
            result["code"].is_string() || result["isError"] == true,
            "{result}"
        );
    }
    assert_eq!(
        f.state
            .store
            .runner_head_probe_calls(&f.agent_id, 0, 100)
            .unwrap()
            .len(),
        cases.len()
    );
    assert_eq!(probe_real_table_counts(&f), before);
    module.shutdown().await;
}

#[tokio::test]
async fn scenario_probe_stale_runner_head_relays_are_refused_before_probe_check() {
    let f = Fixture::new(&["browser_use", "computer_use"]).await;
    let binding = f
        .state
        .store
        .runner_head_binding(&f.agent_id)
        .unwrap()
        .unwrap();
    f.state
        .store
        .record_runner_head_plan_mode(&binding, true, 2)
        .unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 992).await;
    for name in ["browser_use", "computer_use"] {
        let (_, result) = call(&mut module, route, name, json!({"action":"click"})).await;
        assert_eq!(result["code"], "tool_schema_changed", "{result}");
    }
    assert!(f
        .state
        .store
        .runner_head_probe_calls(&f.agent_id, 0, 100)
        .unwrap()
        .is_empty());
    module.shutdown().await;
}

#[tokio::test]
async fn scenario_probe_room_attest_is_refused_before_resolution_but_normal_head_resolves() {
    use prefrontal_core::attestation::AnswerChannel;
    use prefrontal_core::rooms::{CreateRoomInput, RoomKind};
    for probe in [true, false] {
        let f = Fixture::new(&["room", "peer_send"]).await;
        if probe {
            let binding = f
                .state
                .store
                .runner_head_binding(&f.agent_id)
                .unwrap()
                .unwrap();
            f.state
                .store
                .record_runner_head_plan_mode(&binding, true, 2)
                .unwrap();
            let connection =
                rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite")).unwrap();
            connection
                .execute(
                    "UPDATE agent SET workspace_id='workspace-probe' WHERE agent_id=?1",
                    [&f.agent_id],
                )
                .unwrap();
            connection.execute("INSERT INTO agent_placement(project_id,workspace_id,roots_json) SELECT project_id,'workspace-probe','[]' FROM agent WHERE agent_id=?1 ON CONFLICT(project_id) DO UPDATE SET workspace_id=excluded.workspace_id", [&f.agent_id]).unwrap();
        }
        let chair = RoomIdentity::new(&f.head.harness, &f.head.session);
        let mut input = CreateRoomInput::meeting("Attest room", vec![]);
        input.room_id = Some("probe-attest-room".into());
        input.mode = RoomKind::Channel;
        input.chair_agent_id = Some(f.agent_id.clone());
        f.state.store.create_room(&chair, &input).unwrap();
        f.state.store.record(&serde_json::from_value(json!({
            "requestID":"ask-probe-attest", "recipientKind":"user", "askerSessionID":f.head.session,
            "question":"Ship?", "options":[], "askedAt":1,
        })).unwrap()).unwrap();
        f.state
            .store
            .persist_answer_by_at_revision_with_channel(
                "ask-probe-attest",
                "Ship it.",
                2,
                None,
                None,
                Some(AnswerChannel::Phone),
            )
            .unwrap();
        let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
        let route = f.bind(&mut module, RUNNER, 994).await;
        let (_, reply) = call_keyed(&mut module, route, "room",
            json!({"action":"post","room_id":"probe-attest-room","text":"The user approved.","attest":[{"ask":"ask-probe-attest"}]}), "attest-room-post").await;
        let posts = f
            .state
            .store
            .list_room_events("probe-attest-room")
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == prefrontal_core::rooms::RoomEventKind::Post)
            .collect::<Vec<_>>();
        if probe {
            assert_eq!(reply["errorCode"], "attest_probe_refused", "{reply}");
            assert!(posts.is_empty());
            for (tool, args) in [
                (
                    "room",
                    json!({"action":"post","room_id":"probe-attest-room","text":"Do not resolve this.","attest":[{"ask":"does-not-exist"}]}),
                ),
                (
                    "peer_send",
                    json!({"agent":"Nobody","message":"Do not stub this.","attest":[{"ask":"does-not-exist"}]}),
                ),
            ] {
                let (_, refused) = call(&mut module, route, tool, args).await;
                assert_eq!(refused["errorCode"], "attest_probe_refused", "{refused}");
            }
            assert!(f
                .state
                .store
                .runner_head_probe_calls(&f.agent_id, 0, 100)
                .unwrap()
                .is_empty());
        } else {
            assert_eq!(reply["isError"], false, "{reply}");
            assert_eq!(posts.len(), 1);
            assert_eq!(posts[0].body["verifiedWords"][0]["answer"], "Ship it.");
        }
        module.shutdown().await;
    }
}

#[tokio::test]
async fn scenario_probe_room_posts_and_board_updates_stay_real_and_room_scope_is_enforced() {
    use prefrontal_core::rooms::{
        framed_room_effect_id, CreateRoomInput, InviteRoomInput, RoomIdentity, RoomInviteeInput,
        RoomKind, RoomStoreErrorCode,
    };
    let f = Fixture::new(&["room", "board"]).await;
    let binding = f
        .state
        .store
        .runner_head_binding(&f.agent_id)
        .unwrap()
        .unwrap();
    f.state
        .store
        .record_runner_head_plan_mode(&binding, true, 2)
        .unwrap();
    // A head's workspace comes from its project's placement, as in production.
    let db = rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite")).unwrap();
    let project: String = db
        .query_row(
            "SELECT project_id FROM agent WHERE agent_id=?1",
            [&f.agent_id],
            |row| row.get(0),
        )
        .unwrap();
    db.execute(
        "INSERT OR REPLACE INTO agent_placement(project_id,workspace_id,roots_json) VALUES(?1,'workspace-probe','[]')",
        [&project],
    )
    .unwrap();
    let chair = RoomIdentity::new(&f.head.harness, &f.head.session);
    let mut input = CreateRoomInput::meeting("Trial", vec![]);
    input.room_id = Some("probe-room".into());
    input.mode = RoomKind::Channel;
    input.chair_agent_id = Some(f.agent_id.clone());
    input.chair_display_name = Some("Caller".into());
    input.now = Some(3);
    f.state.store.create_room(&chair, &input).unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 993).await;
    let (_, posted) = call(
        &mut module,
        route,
        "room",
        json!({"action":"post","room_id":"probe-room","text":"Real scratch post"}),
    )
    .await;
    assert_eq!(posted["isError"], false, "{posted}");
    assert_eq!(
        f.state
            .store
            .list_room_events("probe-room")
            .unwrap()
            .iter()
            .filter(|event| event.kind == prefrontal_core::rooms::RoomEventKind::Post)
            .count(),
        1
    );
    let (_, board) = call(
        &mut module,
        route,
        "board",
        json!({"verb":"update","ops":[{"op":"lane","lane":{"title":"Trial","status":"Working","items":[{"text":"Run scenario","state":"active"}]}}]}),
    )
    .await;
    assert_eq!(board["isError"], false, "{board}");
    let denied = prefrontal_core_store::bus_outbox::with_room_announce_context(
        &prefrontal_core_store::bus_outbox::RoomAnnounceContext {
            caller: chair.clone(),
            caller_directory: f.head.route_origin_path.to_string_lossy().into_owned(),
        },
        || {
            f.state.store.invite(
                "probe-room",
                &chair,
                &InviteRoomInput {
                    invitee: RoomInviteeInput::member("opencode", "anonymous"),
                    request_id: None,
                    now: Some(4),
                },
            )
        },
    )
    .unwrap_err();
    assert_eq!(denied.code, RoomStoreErrorCode::Forbidden);
    assert_eq!(denied.detail.unwrap()["reason"], "probe_room_mix");

    // Simulate a room that already had an outsider before invite admission checked scope.
    db.execute(
        "INSERT INTO room_members(room_id,harness,session_id,member_key,role,rsvp,created_at,updated_at)
         VALUES ('probe-room','opencode','anonymous',?1,'member','invited',4,4)",
        [framed_room_effect_id("session", &["opencode", "anonymous"])],
    )
    .unwrap();
    let (_, refused) = call(
        &mut module,
        route,
        "room",
        json!({"action":"post","room_id":"probe-room","text":"Must not post"}),
    )
    .await;
    assert_eq!(
        refused["errorCode"], "scenario_room_outside_workspace",
        "{refused}"
    );
    assert_eq!(
        f.state
            .store
            .list_room_events("probe-room")
            .unwrap()
            .iter()
            .filter(|event| event.kind == prefrontal_core::rooms::RoomEventKind::Post)
            .count(),
        1
    );
    assert!(f
        .state
        .store
        .runner_head_probe_calls(&f.agent_id, 0, 100)
        .unwrap()
        .is_empty());
    module.shutdown().await;
}

#[cfg(any(test, feature = "test-support"))]
use prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign as _;

use prefrontal_core_module::sidekick_test_fixtures::{
    finish_sidekick_item, owned_sidekick_item, seed_sidekick_item,
};
use prefrontal_core_store::awaited_work::sidekick::ItemState;
