use super::*;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
use prefrontal_core::work_graph::{
    types::CreateWorkItemInput, types::WorkItemType, WorkGraphStore,
};
use prefrontal_core_module::projects_consumer::{
    ExecutionBinding, ProjectAdmission, ProjectResolveVia, ProjectScope, ProjectsConsumer,
    ProjectsResolveResult,
};
use std::{future::Future, pin::Pin};

#[tokio::test]
async fn work_prompt_surfaces_a_closed_seat_instead_of_reporting_an_answer() {
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture_with_manager("pi", true, |_| {}).await;
    let state = handler.state().unwrap();
    let closed = "The worker that asked has already finished, so core closed its question and passed your answer to no one. Nothing more is needed.";
    let reply = execute_with_call_stub(
        &state,
        &route,
        &json!({"action":"prompt", "id":"acc_example", "prompt":"deny"}),
        "late-permission",
        1,
        Box::new(move |method, params| {
            assert_eq!(method, "manager.prompt");
            assert_eq!(params["backgroundTaskId"], "acc_example");
            Some(Ok(json!({"ok":true,"message":closed})))
        }),
    )
    .await
    .unwrap();
    assert_eq!(reply.text, closed);
}

/// Routing that only lists models: a spec start or refire reads the model list
/// before it calls Athena, and refuses when routing can't give one.
fn catalog_routing(manager: &mut ManagerRuntime) {
    use prefrontal_base::peer_presence::BoxFuture;
    use prefrontal_base::routing_cooldown::{
        RouteCooldownRecorder, RouteCooldownUpdate, RouteSelectInput, RouteSelectResult,
    };

    struct Catalog;
    impl RouteCooldownRecorder for Catalog {
        fn record_cooldown(&self, _: RouteCooldownUpdate) -> BoxFuture<'_, Result<(), String>> {
            panic!("a spec refire must not affect routing")
        }

        fn select_route(
            &self,
            _: RouteSelectInput,
        ) -> BoxFuture<'_, Result<RouteSelectResult, String>> {
            panic!("a spec refire must not select a model")
        }

        fn catalog_model_keys(&self) -> BoxFuture<'_, Result<Vec<String>, String>> {
            Box::pin(async { Ok(vec!["p/m".into()]) })
        }
    }
    manager.use_route_cooldown_recorder_for_test(std::sync::Arc::new(Catalog));
}

#[tokio::test]
async fn oversized_work_spec_refire_receipt_keeps_success_and_evidence_counts() {
    use prefrontal_base::tool_result_pages::{result, MAX_MODEL_VISIBLE_BYTES, PAGE_BYTES};

    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture_with_manager("pi", true, catalog_routing)
            .await;
    let state = handler.state().unwrap();
    let note = format!("evidence: {}last-entry", "\t雪".repeat(11_000));
    let receipt = json!({
        "consultId": "ct_successor",
        "state": "running",
        "evidenceInForce": note,
        "includeEntries": 54,
        "includedFiles": 75,
        "skippedFiles": 32,
        "kind": "spec",
    });
    let full = crate::runner_head_tool_runtime::athena::render_athena_start(&receipt);
    assert!(full.len() < PAGE_BYTES);
    assert!(result(full.clone(), None, None).to_string().len() > MAX_MODEL_VISIBLE_BYTES);

    let reply = execute_with_call_stub(
        &state,
        &route,
        &json!({"action":"spec", "id":"ct_source"}),
        "refire",
        1,
        Box::new(move |method, params| {
            assert_eq!(method, "athena.consult");
            assert_eq!(params["refire"], "ct_source");
            Some(Ok(receipt.clone()))
        }),
    )
    .await
    .unwrap();

    let payload = result(reply.text.clone(), reply.error_code(), reply.structured);
    let bytes = payload.to_string().len();
    assert!(
        bytes <= PAGE_BYTES,
        "spec success serialized to {bytes} bytes"
    );
    assert_eq!(payload["isError"], false);
    for required in [
        "Consult ct_successor started (running)",
        "Evidence include entries: 54",
        "Frozen files: 75",
        "Skipped files: 32",
        "work(action=\"show\", id=\"ct_successor\")",
    ] {
        assert!(reply.text.contains(required), "{}", reply.text);
    }
    let root = route
        .caller_project_from_stamp_or_unstamped_route()
        .folder
        .unwrap();
    let path = std::fs::read_dir(root.join(prefrontal_base::task_output::OUTPUT_DIR))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| reply.text.contains(path.to_str().unwrap()))
        .expect("the receipt names its saved output file");
    assert_eq!(std::fs::read_to_string(path).unwrap(), full);
}

#[test]
fn oversized_runner_work_reply_saves_structured_content() {
    let root = prefrontal_core_store::ScratchDir::new("oversized-runner-work-reply");
    let compact_body = |reply| match bound_runner_work_reply(&root, reply) {
        HandlerOutcome::Response(body) => body,
        other => panic!("expected a tool result, got {other:?}"),
    };
    let small = br#"{"content":[{"type":"text","text":"All caught up"}],"isError":false}"#;
    assert_eq!(
        compact_body(HandlerOutcome::Response(small.to_vec())),
        small
    );
    // The data for programs isn't read by a model, so it doesn't shorten the text.
    let rows = |bytes| json!({"rows":["z".repeat(bytes)]});
    let reply = tool_result("Some work rows".into(), None, Some(rows(200 * 1024)));
    let HandlerOutcome::Response(expected) = &reply else {
        unreachable!()
    };
    let expected = expected.clone();
    assert_eq!(compact_body(reply), expected);

    let large = "z".repeat(cortexkit_role_tool_provider::result::MAX_RESULT_BYTES);
    let reply = tool_result("Some work rows".into(), None, Some(json!({"rows":[large]})));
    let body = compact_body(reply);
    assert!(body.len() <= prefrontal_base::tool_result_pages::PAGE_BYTES);
    let compact: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(compact["isError"], false);
    assert_eq!(compact["content"][0]["text"], "Some work rows");
    assert_eq!(compact["structuredContent"], Value::Null);
    let text = compact["content"][1]["text"].as_str().unwrap();
    let path = std::fs::read_dir(root.join(prefrontal_base::task_output::OUTPUT_DIR))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| text.contains(path.to_str().unwrap()))
        .expect("the result names its saved output file");
    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(saved["structuredContent"]["rows"][0], large);
}

#[tokio::test]
async fn oversized_work_spec_refire_store_error_does_not_claim_no_campaign() {
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture_with_manager("pi", true, catalog_routing)
            .await;
    let state = handler.state().unwrap();
    let error = execute_with_call_stub(
        &state,
        &route,
        &json!({"action":"spec", "id":"ct_source"}),
        "refire",
        1,
        Box::new(|method, _| {
            assert_eq!(method, "athena.consult");
            Some(Err(refused(
                "store_error",
                format!("reading refire receipt: {}", "x".repeat(65_536)),
            )))
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "store_error");
    assert!(error.message.contains("reading refire receipt:"));
    assert!(error.message.contains("No campaign id was returned"));
    assert!(error.message.contains("work(action=\"list\")"));
    assert!(!error.message.contains("No campaign was created"));
}

#[tokio::test]
async fn work_restamp_campaign_forwards_both_lists_and_requires_notes() {
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture_with_manager("pi", true, |_| {}).await;
    let state = handler.state().unwrap();
    let mut args = json!({
        "action": "restamp", "id": "ct_campaign", "merged_ref": "main",
        "merged_with_changes": ["Cargo.lock"], "left_out": ["old.txt"],
    });
    let reply = execute_with_call_stub(
        &state,
        &route,
        &args,
        "restamp",
        1,
        Box::new(|method, _| panic!("unexpected operation {method}")),
    )
    .await
    .unwrap();
    assert!(reply.text.contains("requires notes"), "{}", reply.text);

    args["notes"] = json!("landing fixes");
    let reply = execute_with_call_stub(
        &state,
        &route,
        &args,
        "restamp",
        1,
        Box::new(|method, params| {
            Some(Ok(match method {
                "work.restamp" => {
                    assert_eq!(params["id"], "ct_campaign");
                    assert_eq!(params["merged_with_changes"], json!(["Cargo.lock"]));
                    assert_eq!(params["left_out"], json!(["old.txt"]));
                    assert_eq!(params["reason"], "landing fixes");
                    json!({"outcome": "restamped"})
                }
                "work.render_value" => json!({"rendered_text": "restamped campaign"}),
                _ => panic!("unexpected operation {method}"),
            }))
        }),
    )
    .await
    .unwrap();
    assert_eq!(reply.text, "restamped campaign");
}

/// A program's reply after the size limit that replaces an unpaged reply.
fn program_payload(reply: Result<ProgramReply, ErrorBody>) -> Value {
    let outcome = match reply {
        Ok(reply) => {
            let code = reply.error_code();
            crate::codemode_head_runtime::bound_unpaged_result(tool_result(
                reply.text,
                code,
                reply.structured,
            ))
        }
        Err(error) => crate::codemode_head_runtime::refusal(error),
    };
    match outcome {
        HandlerOutcome::Response(body) => serde_json::from_slice(&body).unwrap(),
        other => panic!("expected a tool result, got {other:?}"),
    }
}

#[tokio::test]
async fn recorded_restamp_with_545_long_paths_says_so_first_also_in_a_program() {
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture_with_manager("pi", true, |_| {}).await;
    let state = handler.state().unwrap();
    let paths = |count: usize, kind: &str| {
        (0..count)
            .map(|index| format!("crates/example-component-with-a-long-name/tests/fixtures/recorded-conversations/{kind}-{index:03}-with-a-descriptive-name.json"))
            .collect::<Vec<_>>()
    };
    let (changed, omitted) = (paths(485, "changed"), paths(60, "omitted"));
    let args = json!({
        "action": "restamp", "id": "ct_campaign", "merged_ref": "main", "notes": "squashed",
        "merged_with_changes": changed, "left_out": omitted,
    });
    for program in [false, true] {
        let reply = execute_inner(
            &state,
            &route,
            &args,
            "restamp",
            1,
            None,
            None,
            program,
            Some(Box::new(|method, params| match method {
                "work.restamp" => Some(Ok(json!({
                    "outcome": "restamped",
                    "corrections": [{
                        "itemId": "wi_slice",
                        "mergedWithChanges": params["merged_with_changes"],
                        "leftOut": params["left_out"],
                    }],
                }))),
                // The real renderer writes the receipt.
                "work.render_value" => None,
                _ => panic!("unexpected operation {method}"),
            })),
        )
        .await;
        let payload = program_payload(reply);
        assert_eq!(payload["isError"], false, "{payload}");
        let text = payload["content"][0]["text"].as_str().unwrap();
        assert!(text.starts_with("work restamp succeeded.\n"), "{text}");
        assert!(text.contains("mergedWithChanges: 485 paths: "), "{text}");
        assert!(text.contains("leftOut: 60 paths: "), "{text}");
        assert!(text.len() < 8_192, "{} bytes", text.len());
    }
}

#[tokio::test]
async fn oversized_write_reply_still_says_whether_it_wrote() {
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture_with_manager("pi", true, |_| {}).await;
    let state = handler.state().unwrap();
    let args = json!({"action": "restamp", "id": "ct_campaign", "merged_ref": "main", "notes": "squashed"});
    let long = format!("first line\n{}", "one more line\n".repeat(5_000));
    let cases = [
        (None, "work restamp succeeded. "),
        (
            Some("partial_left_out_mismatch"),
            "partial_left_out_mismatch: work restamp was refused (partial_left_out_mismatch) and nothing was recorded. ",
        ),
        // A store failure can follow the write, so the reply must not promise anything.
        (
            Some("store_error"),
            "store_error: work restamp was refused (store_error). ",
        ),
    ];
    for (code, start) in cases {
        let sent = long.clone();
        let reply = execute_inner(
            &state,
            &route,
            &args,
            "restamp",
            1,
            None,
            None,
            true,
            Some(Box::new(move |method, _| {
                Some(match (method, code) {
                    ("work.restamp", Some(code)) => Err(refused(code, sent.clone())),
                    ("work.restamp", None) => Ok(json!({})),
                    _ => Ok(json!({"rendered_text": sent})),
                })
            })),
        )
        .await;
        let payload = program_payload(reply);
        assert_eq!(payload["isError"], code.is_some(), "{payload}");
        let text = payload["content"][0]["text"].as_str().unwrap();
        assert!(text.starts_with(start), "{text}");
        assert!(text.contains("first line"), "{text}");
        let saved = text.rsplit_once("Full reply saved to ").unwrap().1;
        assert!(std::fs::read_to_string(saved).unwrap().contains(&long));
    }
}

#[tokio::test]
async fn work_restamp_commit_map_forwards_root_map_and_caller_without_id() {
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture_with_manager("pi", true, |_| {}).await;
    let state = handler.state().unwrap();
    let expected_session = route.session.clone();
    let scratch = prefrontal_core_store::ScratchDir::new("work-restamp");
    let root = scratch.join("checkout");
    let commit_map = root.join(".git").join("filter-repo").join("commit-map");
    let mut args = json!({
        "action": "restamp", "root": root, "commit_map": commit_map,
        "notes": "release scrub",
    });
    let reply = execute_with_call_stub(
        &state,
        &route,
        &args,
        "restamp",
        1,
        Box::new(move |method, params| {
            Some(Ok(match method {
                "work.restamp" => {
                    assert!(params.get("id").is_none());
                    assert_eq!(params["root"], root.to_str().unwrap());
                    assert_eq!(params["commit_map"], commit_map.to_str().unwrap());
                    assert_eq!(params["notes"], "release scrub");
                    assert_eq!(params["callerSessionID"], expected_session);
                    json!({"restamped": {"count": 1, "ids": ["wi_example"]}})
                }
                "work.render_value" => {
                    assert_eq!(params["value"]["restamped"]["ids"], json!(["wi_example"]));
                    json!({"rendered_text": "restamped work"})
                }
                _ => panic!("unexpected operation {method}"),
            }))
        }),
    )
    .await
    .unwrap();
    assert_eq!(reply.text, "restamped work");

    args["id"] = json!("wi_example");
    let reply = execute_with_call_stub(
        &state,
        &route,
        &args,
        "restamp",
        1,
        Box::new(|method, _| panic!("unexpected operation {method}")),
    )
    .await
    .unwrap();
    assert_eq!(reply.text, super::RESTAMP_COMMIT_MAP_ARGS);
}

struct PromptFixture {
    state: Arc<CoreState>,
    head: RouteContext,
    worktree: prefrontal_core_module::worktree::TaskWorktree,
}

const PROMPT_ITEM: &str = "wi_prompt_fixture";

struct RegisteredPromptRepo(String);
type TestFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

impl ProjectsConsumer for RegisteredPromptRepo {
    fn resolve<'a>(&'a self, _: &'a str) -> TestFuture<'a, Option<ProjectsResolveResult>> {
        Box::pin(async { None })
    }

    fn resolve_admission<'a>(
        &'a self,
        root: &'a str,
        _: Option<&'a ExecutionBinding>,
    ) -> TestFuture<'a, ProjectAdmission> {
        Box::pin(async move {
            assert_eq!(root, self.0);
            ProjectAdmission::Resolved {
                project_id: "pj-caller".into(),
                via: ProjectResolveVia::Registered,
                gone: Some(false),
                workspace_root: None,
                scope: ProjectScope {
                    matched_root: Some(root.into()),
                    roots: vec![root.into()],
                    root_records: Some(vec![prefrontal_base::task_lifecycle::launch_admission::tests::fixture_root_record(root.into(), true)]),
                    ..Default::default()
                },
            }
        })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

impl PromptFixture {
    async fn new() -> Self {
        let (handler, mut head) =
            crate::bind_identity_tests::session_state_fixture_with_manager("pi", true, |_| {})
                .await;
        let state = handler.state().unwrap();
        head.classified_project_id = Some("pj-caller".into());
        let root = head.route_origin_path.join("source");
        let worker = head.route_origin_path.join("worker");
        std::fs::create_dir(&root).unwrap();
        let root = root.canonicalize().unwrap();
        // Never init over an existing repository: the fixture root must be scratch.
        assert!(!root.join(".git").exists(), "{}", root.display());
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .arg("-C")
                .arg(&root)
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap()
        };
        git(&["init", "-q"]);
        git(&[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "core.hooksPath=/dev/null",
            "commit",
            "--allow-empty",
            "-qm",
            "base",
        ]);
        // The worker must actually contain the caller's base commit. Two
        // independent empty commits only matched when Git used the same dates.
        git(&["clone", "--quiet", "--local", ".", worker.to_str().unwrap()]);
        let base = git(&["rev-parse", "HEAD"]);
        let worktree = serde_json::from_value(json!({
            "path": worker, "repoRoot": root,
            "branch": "task", "baseSha": base.trim(), "hydratedPaths": []
        }))
        .unwrap();
        let fixture = Self {
            state,
            head,
            worktree,
        };
        let mut input = CreateWorkItemInput::new(WorkItemType::Task, "Prompt context");
        input.id = Some(PROMPT_ITEM.into());
        input.created_by = Some("ses_caller".into());
        let caller_directory = fixture
            .head
            .route_origin_path
            .to_string_lossy()
            .into_owned();
        input.origin_directory = Some(caller_directory.clone());
        let item = fixture.state.store.create_item(&input).unwrap();
        fixture
            .state
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_prompt_context".into(),
                    parent_session_id: Some("ses_caller".into()),
                    parent_agent: fixture
                        .head
                        .scope
                        .as_ref()
                        .and_then(|scope| scope.attributes.agent_id.clone()),
                    parent_directory: Some(caller_directory),
                    agent: Some("mason".into()),
                    substrate: Some("llm_runner".into()),
                    task_state: Some("starting".into()),
                    status_snapshot: "starting".into(),
                    worktree_json: Some(serde_json::to_string(&fixture.worktree).unwrap()),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        fixture
            .state
            .store
            .link_execution(&item.id, "bg_prompt_context")
            .unwrap();
        fixture
    }

    async fn with_pending_checkout() -> Self {
        let mut fixture = Self::new().await;
        std::fs::remove_dir_all(&fixture.worktree.path).unwrap();
        fixture.worktree.pending_create = true;
        fixture.persist_checkout(&fixture.worktree);
        fixture
    }

    fn task(&self) -> prefrontal_core::manager::task_record::ManagerTaskRecord {
        self.state
            .store
            .get_task("bg_prompt_context")
            .unwrap()
            .unwrap()
    }

    fn register_repo_for_readiness(&self) {
        self.state
            .manager
            .shared_projects_consumer()
            .store(Arc::new(RegisteredPromptRepo(
                self.worktree.repo_root.clone(),
            )));
    }

    fn park_ask(&self) -> String {
        let input = serde_json::from_value(json!({
            "recipientKind": "parent_session",
            "askerSessionID": "ses_worker",
            "taskID": "bg_prompt_context",
            "parentSessionID": "ses_caller",
            "question": "Should I use the new inputs?",
            "options": [{"label": "Use them"}, {"label": "Skip them"}],
            "blocking": true,
        }))
        .unwrap();
        AskStore::record(self.state.store.as_ref(), &input)
            .unwrap()
            .request_id
    }

    fn persist_checkout(&self, worktree: &prefrontal_core_module::worktree::TaskWorktree) {
        use prefrontal_core::manager::store::WorktreeCasOutcome;

        let task = self.task();
        let outcome = self
            .state
            .store
            .set_worktree(
                &task.background_task_id,
                &serde_json::to_string(worktree).unwrap(),
                task.worktree_version,
                crate::now_ms() as i64,
            )
            .unwrap();
        assert!(matches!(outcome, WorktreeCasOutcome::Applied { .. }));
    }

    fn write(&self, worker: bool, path: &str, contents: &str) {
        let root = if worker {
            &self.worktree.path
        } else {
            &self.worktree.repo_root
        };
        let path = std::path::Path::new(root).join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }

    fn read_worker(&self, path: &str) -> String {
        std::fs::read_to_string(std::path::Path::new(&self.worktree.path).join(path)).unwrap()
    }

    async fn prompt(&self, text: &str) -> String {
        self.prompt_to("bg_prompt_context", text).await
    }

    async fn prompt_to(&self, id: &str, text: &str) -> String {
        let reply = execute(
            &self.state,
            &self.head,
            &json!({"action":"prompt", "id":id, "prompt":text}),
            "context-prompt",
            crate::now_ms() as i64,
        )
        .await
        .unwrap()
        .text;
        assert!(!reply.starts_with("Error:"), "{reply}");
        reply
    }

    fn copy_initial_context(&self, path: &str) {
        prefrontal_core_module::worktree::hydrate_follow_up_context(&self.worktree, path).unwrap();
    }
}

#[tokio::test]
async fn work_prompt_waits_for_checkout_then_copies_before_delivery() {
    use std::time::Duration;

    let fixture = PromptFixture::with_pending_checkout().await;
    tokio::time::pause();
    let doc = ".cortexkit/internal-docs/startup.md";
    let text = format!("Read {doc}");
    fixture.write(false, doc, "launch notes\n");
    let args = json!({"action":"prompt", "id":"bg_prompt_context", "prompt":text});
    let mut plan = fixture.worktree.clone();
    // Launch can reuse a checkout at a different path than it originally planned.
    plan.path = format!("{}-adopted", plan.path);
    let worker_doc = std::path::Path::new(&plan.path).join(doc);
    let expected_text = text.clone();
    let prompt = execute_with_call_stub(
        &fixture.state,
        &fixture.head,
        &args,
        "prompt-during-checkout",
        crate::now_ms() as i64,
        Box::new(move |method, params| {
            if method != "manager.prompt" {
                return None;
            }
            assert_eq!(params["prompt"], expected_text);
            assert_eq!(
                std::fs::read_to_string(&worker_doc).unwrap(),
                "launch notes\n"
            );
            Some(Ok(
                json!({"ok": true, "action": "steered", "delivery":"delivered_step", "deliveryRef":"after-checkout"}),
            ))
        }),
    );
    tokio::pin!(prompt);
    tokio::select! {
        reply = &mut prompt => panic!("prompt completed before checkout readiness: {reply:?}"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    assert!(!std::path::Path::new(&plan.path).exists());
    let ready =
        prefrontal_core_module::worktree::materialize_task_worktree(&Default::default(), plan)
            .unwrap();
    fixture.persist_checkout(&ready);

    let reply = prompt.await.unwrap().text;
    assert!(
        reply.contains("delivered into a step of the running turn (runner receipt after-checkout)"),
        "{reply}"
    );
    assert!(
        reply.contains("Copied into the worker's checkout: 1 file"),
        "{reply}"
    );
    assert!(!std::path::Path::new(&fixture.worktree.path).exists());
}

#[tokio::test]
async fn work_prompt_checkout_timeout_does_not_store_a_steer() {
    use prefrontal_core::effects::store::EffectStore;
    use std::time::Duration;

    let fixture = PromptFixture::with_pending_checkout().await;
    tokio::time::pause();
    let doc = ".cortexkit/internal-docs/timeout.md";
    fixture.write(false, doc, "not sent");
    let before = fixture.task();
    let started = tokio::time::Instant::now();
    let error = execute(
        &fixture.state,
        &fixture.head,
        &json!({"action":"prompt", "id":"bg_prompt_context", "prompt":format!("Read {doc}")}),
        "checkout-timeout",
        crate::now_ms() as i64,
    )
    .await
    .unwrap_err();

    assert!(started.elapsed() >= Duration::from_secs(30));
    assert_eq!(error.code, "worktree_not_ready");
    let detail = error.detail.unwrap();
    assert_eq!(detail["retryable"], true);
    assert_eq!(detail["delivered"], false);
    assert_eq!(detail["stored"], false);
    assert_eq!(before.progress_json, fixture.task().progress_json);
    assert!(fixture
        .state
        .store
        .get_intent("work-prompt-ses_caller-checkout-timeout")
        .unwrap()
        .is_none());
    assert!(!std::path::Path::new(&fixture.worktree.path).exists());
}

/// A reply can say "ok" while the checks before the send still run. Only the record of
/// the send makes an instruction count for a later retry.
#[tokio::test]
async fn work_prompt_keeps_an_instruction_for_a_retry_only_once_its_send_is_recorded() {
    use prefrontal_core::effects::{store::EffectStore, types::RecordIntentInput};

    let fixture = PromptFixture::new().await;
    for (key, args, sent, ok) in [
        (
            "kept",
            json!({"action":"prompt", "id":"bg_prompt_context", "prompt":"look at the parser"}),
            true,
            true,
        ),
        (
            "nudge",
            json!({"action":"prompt", "id":"bg_prompt_context"}),
            true,
            true,
        ),
        (
            "provisional",
            json!({"action":"prompt", "id":"bg_prompt_context", "prompt":"still being checked"}),
            false,
            true,
        ),
        (
            "refused",
            json!({"action":"prompt", "id":"bg_prompt_context", "prompt":"not this"}),
            false,
            false,
        ),
    ] {
        let store = Arc::clone(&fixture.state.store);
        execute_with_call_stub(
            &fixture.state,
            &fixture.head,
            &args,
            key,
            7,
            Box::new(move |method, _| {
                (method == "manager.prompt").then(|| {
                    if sent {
                        store
                            .record_intent(
                                &RecordIntentInput {
                                    effect_id: format!("work-prompt-ses_caller-{key}"),
                                    task_id: Some("bg_prompt_context".into()),
                                    effect_type: "prompt_session".into(),
                                    target_session: None,
                                    owner_provider: "substrate:broca".into(),
                                    intent_epoch: 0,
                                    transport: None,
                                    payload_json: "{}".into(),
                                    reconcile_deadline: None,
                                },
                                8,
                            )
                            .unwrap();
                    }
                    Ok(if ok {
                        json!({"ok": true, "action": "follow_up", "state": "starting"})
                    } else {
                        json!({"ok": false, "code": "not_sent", "error": "refused"})
                    })
                })
            }),
        )
        .await
        .unwrap();
    }
    let kept = fixture
        .state
        .store
        .worker_prompts("bg_prompt_context")
        .unwrap();
    assert_eq!(
        kept.iter()
            .map(|prompt| (prompt.body.as_str(), prompt.sent_at_ms))
            .collect::<Vec<_>>(),
        [("look at the parser", 7)]
    );
}

/// A worker must not get an instruction that a retry of its item would miss.
#[tokio::test]
async fn work_prompt_sends_nothing_when_the_instruction_cannot_be_kept() {
    let fixture = PromptFixture::new().await;
    fixture
        .state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER disk_full BEFORE INSERT ON worker_prompt
                 BEGIN SELECT RAISE(ABORT,'disk full'); END;",
            )
        })
        .unwrap();
    let error = execute_with_call_stub(
        &fixture.state,
        &fixture.head,
        &json!({"action":"prompt", "id":"bg_prompt_context", "prompt":"look at the parser"}),
        "not-kept",
        7,
        Box::new(|method, _| {
            assert_ne!(method, "manager.prompt", "the prompt must not be sent");
            None
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "store_error");
}

/// A steer core keeps for later delivery reaches the caller with the reply's note and
/// next try, not as "delivery accepted".
#[tokio::test]
async fn work_prompt_shows_a_pending_steers_note_and_next_try() {
    let fixture = PromptFixture::new().await;
    let reply = execute_with_call_stub(
        &fixture.state,
        &fixture.head,
        &json!({"action":"prompt", "id":"bg_prompt_context", "prompt":"look at the parser"}),
        "pending-steer",
        crate::now_ms() as i64,
        Box::new(|method, _| {
            (method == "manager.prompt").then(|| {
                Ok(
                    json!({"ok": true, "action": "steered", "state": "delivery_pending",
                    "note": "pending note", "retryAtMs": 1_704_074_400_000_i64}),
                )
            })
        }),
    )
    .await
    .unwrap()
    .text;
    assert!(
        reply.starts_with("bg_prompt_context steered · pending note"),
        "{reply}"
    );
    assert!(reply.contains("2024-01-01T02:00:00"), "{reply}");
    assert!(!reply.contains("delivery accepted"), "{reply}");
}

#[tokio::test]
async fn work_prompt_keeps_a_named_live_or_paused_execution_but_an_item_uses_its_latest() {
    let fixture = PromptFixture::new().await;
    let store = &fixture.state.store;
    let old = "bg_prompt_context";
    let new = "bg_prompt_retry";
    store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE manager_task SET task_state='running' WHERE background_task_id='bg_prompt_context'", [],
    )).unwrap();
    assert!(store
        .record_task_pause(old, "ses_caller", "hold it", None, 3)
        .unwrap());
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: new.into(),
                parent_session_id: Some("ses_caller".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            4,
        )
        .unwrap();
    // A strictly later link retires the older pause. A tied timestamp leaves
    // the pause open, while the link IDs still determine the item's last execution.
    store.with_board_write_for_test(|conn| conn.execute(
        "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
         SELECT id||'-retry',work_item_id,?1,created_at,origin_directory
         FROM work_item_executions WHERE background_task_id=?2", [new, old],
    )).unwrap();
    assert!(store.is_task_paused(old).unwrap());

    let prompt = |id: &'static str, expected: &'static str| {
        let fixture = &fixture;
        async move {
            let reply = execute_with_call_stub(
                &fixture.state,
                &fixture.head,
                &json!({"action":"prompt", "id":id, "prompt":"continue"}),
                "choose-execution",
                5,
                Box::new(move |method, params| {
                    if method == "manager.prompt" {
                        assert_eq!(params["backgroundTaskId"], expected);
                        assert_eq!(params["steerOnly"], true);
                        return Some(Ok(json!({"action":"steered"})));
                    }
                    None
                }),
            )
            .await
            .unwrap()
            .text;
            assert_eq!(
                reply,
                format!("{expected} prompt: delivery is not confirmed yet; don't resend.")
            );
        }
    };
    prompt(old, old).await;
    prompt(PROMPT_ITEM, new).await;

    // A terminal task no longer wins named selection unless still paused.
    store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE manager_task SET task_state='completed' WHERE background_task_id='bg_prompt_context'", [],
    )).unwrap();
    prompt(old, old).await;
    store.end_task_pause(old, "resumed", 6).unwrap();
    prompt(old, new).await;
}

#[tokio::test]
async fn work_prompt_refuses_an_execution_whose_parent_session_does_not_match() {
    let fixture = PromptFixture::new().await;
    fixture.state.store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE manager_task SET parent_session_id='ses_other' WHERE background_task_id='bg_prompt_context'", [],
    )).unwrap();
    let reply = execute_with_call_stub(
        &fixture.state,
        &fixture.head,
        &json!({"action":"prompt","id":"bg_prompt_context","prompt":"continue"}),
        "wrong-parent",
        5,
        Box::new(|method, _| match method {
            "work.resolve_alias" => Some(Ok(json!({"workItemId":PROMPT_ITEM}))),
            "manager.prompt" => panic!("a foreign execution must not reach manager.prompt"),
            _ => None,
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        reply.text,
        "Error: background task bg_prompt_context is not visible from the current session."
    );
}

#[tokio::test]
async fn work_prompt_adapter_skips_retained_run_and_reads_fresh_receipt_status() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static DENIED: AtomicUsize = AtomicUsize::new(0);

    let fixture = PromptFixture::new().await;
    let store = &fixture.state.store;
    let run = json!({"run_sends":{"run":{"request":{"text":"x".repeat(3 * 1024 * 1024)}}}});
    store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE manager_task SET substrate_run_json=?1,parent_message_id='parent-msg',description='Original brief'
         WHERE background_task_id='bg_prompt_context'", [run.to_string()],
    )).unwrap();
    assert!(fixture.task().substrate_run_json.unwrap().len() > 3 * 1024 * 1024);
    store.deny_task_run_payload_read(&DENIED);
    assert!(
        store.get_task("bg_prompt_context").is_err(),
        "full task read must reach the run column"
    );
    let denied_before = DENIED.load(Ordering::SeqCst);
    assert!(denied_before > 0);

    let store_for_admission = Arc::clone(store);
    let reply = execute_with_call_stub(
        &fixture.state, &fixture.head, &json!({"action":"prompt", "id":"bg_prompt_context"}),
        "fresh-prompt-receipt", 5, Box::new(move |method, params| match method {
            "manager.get_task" => panic!("the adapter must not request the full task"),
            "manager.prompt" => {
                assert_eq!(params["parentMessageId"], "parent-msg");
                assert_eq!(params["instructionSupplied"], false);
                assert_eq!(params["prompt"], "Continue the original brief");
                store_for_admission.with_board_write_for_test(|conn| conn.execute(
                    "UPDATE manager_task SET task_state='running',status_snapshot='stalled_suspect',session_id='ses_worker'
                     WHERE background_task_id='bg_prompt_context'", [],
                )).unwrap();
                Some(Ok(json!({"action":"resumed"})))
            }
            "work.render_prompt" if params["view"] == "continuation" => {
                assert_eq!(params["description"], "Original brief");
                Some(Ok(json!({"rendered_text":"Continue the original brief"})))
            }
            "work.render_prompt" => {
                assert_eq!(params["status"], "stalled_suspect");
                assert_eq!(params["has_session"], true);
                None
            }
            _ => None,
        }),
    ).await.unwrap();
    assert_eq!(
        reply.text,
        "bg_prompt_context prompt: delivery is not confirmed yet; don't resend."
    );
    assert_eq!(DENIED.load(Ordering::SeqCst), denied_before);
    store.clear_sql_fault();
}

#[tokio::test]
async fn work_prompt_keeps_the_consult_clarification_task_fallback() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let fixture = PromptFixture::new().await;
    let target = "ct_pending_clarification";
    fixture
        .state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,
                                     caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,
                                     caller_origin_dir,caller_project_id,caller_project_id_provisional)
                 VALUES(?1,'spec','primary','ses_caller','/fixture','{}','{}','clarify',1,1,'/fixture','pj-caller',0)",
                [target],
            )
        })
        .unwrap();
    assert!(fixture.state.store.get_task(target).unwrap().is_none());
    let lookups = Arc::new(AtomicUsize::new(0));
    let observed_lookups = Arc::clone(&lookups);
    let reply = execute_with_call_stub(
        &fixture.state,
        &fixture.head,
        &json!({"action":"prompt", "id":target, "prompt":"Use this draft"}),
        "clarification-fallback",
        5,
        Box::new(move |method, params| match method {
            "work.campaign_view" => panic!("a campaign prompt must not request the view"),
            "ask.prompt_campaign" => Some(Ok(json!({"handled":false}))),
            "manager.get_task" => {
                assert_eq!(params["backgroundTaskId"], target);
                let after = observed_lookups.fetch_add(1, Ordering::SeqCst) != 0;
                Some(Ok(if after {
                    json!({"found":false})
                } else {
                    json!({
                        "parentSessionId":"ses_caller", "parentMessageId":"", "taskState":"running",
                        "description":"Spec campaign clarify: draft.md",
                    })
                }))
            }
            "manager.prompt" => {
                assert_eq!(params["backgroundTaskId"], target);
                assert_eq!(params["parentMessageId"], "");
                assert_eq!(params["steerOnly"], true);
                Some(Ok(json!({"action":"resumed"})))
            }
            _ => None,
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        reply.text,
        "ct_pending_clarification resumed · worker queued to continue"
    );
    assert_eq!(lookups.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn work_prompt_refuses_an_unknown_campaign_without_requesting_its_view() {
    let fixture = PromptFixture::new().await;
    let id = "ct_missing_campaign";
    let reply = execute_with_call_stub(
        &fixture.state,
        &fixture.head,
        &json!({"action":"prompt", "id":id, "prompt":"Use this draft"}),
        "prompt-unknown-campaign",
        5,
        Box::new(|method, _| panic!("no dispatch expected for an unknown campaign: {method}")),
    )
    .await
    .unwrap();
    assert_eq!(reply.structured, Some(json!({"code":"not_found"})));
    assert_eq!(reply.text, "Error: unknown id ct_missing_campaign; use the item id (wi:... or wi_...) or bg_ execution id that work show or list prints.");
}

#[tokio::test]
async fn work_prompt_names_checkout_recovery_when_the_branch_is_gone() {
    let fixture = PromptFixture::new().await;
    fixture.register_repo_for_readiness();
    std::fs::remove_dir_all(&fixture.worktree.path).unwrap();
    let doc = ".cortexkit/internal-docs/missing-checkout.md";
    fixture.write(false, doc, "read me");
    let error = execute(
        &fixture.state,
        &fixture.head,
        &json!({"action":"prompt", "id":"bg_prompt_context", "prompt":format!("Read {doc}")}),
        "invalid-ready-checkout",
        crate::now_ms() as i64,
    )
    .await
    .unwrap_err();

    assert_eq!(error.code, "worktree_checkout_removed", "{error:?}");
    assert!(!error.message.contains(&error.code), "{error:?}");
    assert!(error.message.contains("checkout was removed"), "{error:?}");
    assert!(
        error
            .message
            .contains("continue_from=\"bg_prompt_context\""),
        "{error:?}"
    );
    assert!(error.message.contains("fresh run"), "{error:?}");
    assert!(!std::path::Path::new(&fixture.worktree.path).exists());
}

#[tokio::test]
async fn work_prompt_restores_branch_tip_and_copies_inputs_before_prompting_same_worker() {
    let mut fixture = PromptFixture::with_pending_checkout().await;
    fixture.register_repo_for_readiness();
    fixture.worktree = prefrontal_core_module::worktree::materialize_task_worktree(
        &Default::default(),
        fixture.worktree.clone(),
    )
    .unwrap();
    fixture.persist_checkout(&fixture.worktree);

    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .arg("-C")
            .arg(&fixture.worktree.path)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    fixture.write(true, ".gitattributes", "delivery.txt -text\n");
    fixture.write(true, "delivery.txt", "branch tip contents\n");
    git(&["add", "--", ".gitattributes", "delivery.txt"]);
    git(&[
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.invalid",
        "-c",
        "commit.gpgsign=false",
        "commit",
        "-qm",
        "delivery",
    ]);
    let tip = git(&["rev-parse", "HEAD"]);
    // The project doesn't have this file anymore, so nothing can bring it back.
    fixture.write(true, "launch.bin", "given at launch");
    prefrontal_core_module::worktree::record_hydrated_files(
        &fixture.worktree.path,
        &["launch.bin".into()],
    )
    .unwrap();
    std::fs::remove_dir_all(&fixture.worktree.path).unwrap();

    let doc = ".cortexkit/internal-docs/follow-up.md";
    fixture.write(false, doc, "review notes\n");
    let item = fixture
        .state
        .store
        .work_item_for_execution("bg_prompt_context")
        .unwrap()
        .unwrap();
    let args = json!({"action":"prompt", "id":item, "prompt":format!("Read {doc}")});
    let path = std::path::PathBuf::from(&fixture.worktree.path);
    let reply = execute_with_call_stub(
        &fixture.state,
        &fixture.head,
        &args,
        "missing-checkout-prompt",
        crate::now_ms() as i64,
        Box::new(move |method, params| {
            if method == "manager.prompt" {
                assert_eq!(params["backgroundTaskId"], "bg_prompt_context");
                assert_eq!(
                    std::fs::read_to_string(path.join(doc)).unwrap(),
                    "review notes\n"
                );
                assert_eq!(
                    std::fs::read_to_string(path.join("delivery.txt")).unwrap(),
                    "branch tip contents\n"
                );
                return Some(Ok(json!({"ok": true, "action": "follow_up"})));
            }
            None
        }),
    )
    .await
    .unwrap()
    .text;
    assert!(
        reply.contains("Copied into the worker's checkout: 1 file"),
        "{reply}"
    );
    assert!(
        reply.ends_with(
            "\nThe checkout was made again. These files from the launch aren't in it: launch.bin."
        ),
        "{reply}"
    );
    assert_eq!(git(&["branch", "--show-current"]), fixture.worktree.branch);
    assert_eq!(git(&["rev-parse", "HEAD"]), tip);
}

#[tokio::test]
async fn work_prompt_copies_new_named_doc_and_script() {
    let fixture = PromptFixture::new().await;
    let doc = ".cortexkit/internal-docs/investigations/core-read-hot-spots.md";
    let script = ".cortexkit/scripts/probe.sh";
    fixture.write(false, doc, "read me\n");
    fixture.write(false, script, "exit 0\n");
    fixture.write(
        false,
        ".cortexkit/internal-docs/unmentioned.md",
        "not requested",
    );
    let reply = fixture
        .prompt(&format!("Read `{doc}` and run `{script}`"))
        .await;
    assert_eq!(fixture.read_worker(doc), "read me\n");
    assert_eq!(fixture.read_worker(script), "exit 0\n");
    assert!(
        reply.contains("Copied into the worker's checkout: 2 files (15 B)."),
        "{reply}"
    );
    assert!(!std::path::Path::new(&fixture.worktree.path)
        .join(".cortexkit/internal-docs/unmentioned.md")
        .exists());
}

#[tokio::test]
async fn work_prompt_copies_six_named_files_and_reports_each_named_skip() {
    let fixture = PromptFixture::new().await;
    let folder = ".cortexkit/internal-docs/contract-ref";
    let docs = [
        ("api/CHANGELOG.md", 25),
        ("api/CONTRACT.md", 139),
        ("schema/CHANGELOG.md", 30),
        ("schema/src/catalog.rs", 85),
        ("schema/src/manifest.rs", 164),
        ("types/CHANGELOG.md", 31),
    ];
    let root = std::path::Path::new(&fixture.worktree.repo_root);
    let worker = std::path::Path::new(&fixture.worktree.path);
    let mut names = Vec::new();
    for (name, kib) in docs {
        let relative = format!("{folder}/{name}");
        fixture.write(false, &relative, &"x".repeat(kib * 1024));
        names.push(format!("`{}`", root.join(relative).display()));
    }
    let skips = ["api/a.md", "api/b.md", "schema/c.md", "types/d.md"];
    for name in skips {
        let relative = format!("{folder}/{name}");
        let path = root.join(&relative);
        std::fs::File::create(&path)
            .unwrap()
            .set_len(64 * 1024 * 1024 + 1)
            .unwrap();
        names.push(format!("`{}`", path.display()));
    }
    for name in ["api/unnamed.md", "schema/src/unnamed.rs"] {
        let path = format!("{folder}/{name}");
        fixture.write(false, &path, "outside the prompt");
    }

    let reply = fixture.prompt(&format!("Read {}.", names.join(", "))).await;
    assert!(
        reply.contains("Copied into the worker's checkout: 6 files"),
        "{reply}"
    );
    for (name, kib) in docs {
        assert_eq!(
            fixture.read_worker(&format!("{folder}/{name}")),
            "x".repeat(kib * 1024),
            "{name}"
        );
    }
    for name in skips {
        let path = format!("{folder}/{name}");
        assert!(!worker.join(&path).exists(), "{path}");
        assert!(reply.lines().any(|line| line.contains(&path) && line.contains("over the 64 MiB limit per file")), "{path}: {reply}");
    }
    assert!(
        reply.contains("2 unnamed files in those folders weren't copied."),
        "{reply}"
    );
    for name in ["api/unnamed.md", "schema/src/unnamed.rs"] {
        assert!(!worker.join(format!("{folder}/{name}")).exists(), "{name}");
    }
}

#[tokio::test]
async fn work_prompt_copies_named_doc_above_old_steer_caps() {
    let fixture = PromptFixture::new().await;
    let doc = ".cortexkit/internal-docs/ref/large.md";
    let contents = "spec text\n".repeat(900 * 1024);
    fixture.write(false, doc, &contents);
    let reply = fixture.prompt(&format!("Read {doc}")).await;
    assert!(
        reply.contains("Copied into the worker's checkout: 1 file"),
        "{reply}"
    );
    assert_eq!(fixture.read_worker(doc), contents);
}

#[cfg(unix)]
#[tokio::test]
async fn work_prompt_copies_named_doc_through_checkout_alias() {
    let fixture = PromptFixture::new().await;
    let root = std::path::Path::new(&fixture.worktree.repo_root);
    let alias = root.with_file_name("source-alias");
    std::os::unix::fs::symlink(root, &alias).unwrap();
    let doc = ".cortexkit/internal-docs/ref/guide.md";
    fixture.write(false, doc, "guide text");
    let reply = fixture
        .prompt(&format!("Read `{}`", alias.join(doc).display()))
        .await;
    assert!(
        reply.contains("Copied into the worker's checkout: 1 file"),
        "{reply}"
    );
    assert_eq!(fixture.read_worker(doc), "guide text");
}

#[tokio::test]
async fn work_prompt_parked_ask_copies_new_named_doc_and_script() {
    let fixture = PromptFixture::new().await;
    let request_id = fixture.park_ask();
    let doc = ".cortexkit/internal-docs/investigations/answer-notes.md";
    let script = ".cortexkit/scripts/probe.sh";
    fixture.write(false, doc, "read me\n");
    fixture.write(false, script, "exit 0\n");

    let answer = format!("Use them: read `{doc}` and run `{script}`.");
    let reply = fixture.prompt_to(&request_id, &answer).await;
    assert!(reply.starts_with("Answered parked ask"), "{reply}");
    assert!(
        reply.contains("\nCopied into the worker's checkout: 2 files"),
        "{reply}"
    );
    assert_eq!(fixture.read_worker(doc), "read me\n");
    assert_eq!(fixture.read_worker(script), "exit 0\n");
    let ask = AskStore::get(fixture.state.store.as_ref(), &request_id)
        .unwrap()
        .unwrap();
    assert_eq!(ask.answer.as_deref(), Some(answer.as_str()));
}

#[tokio::test]
async fn work_prompt_held_ask_writer_history() {
    use prefrontal_core::write_ledger::{store_labelled, with_store_label};
    use prefrontal_core_store::held_worker_ask::HeldWorkerAsk;

    let fixture = PromptFixture::new().await;
    let store = &fixture.state.store;
    let task = fixture.task();
    store
        .set_task_session(&task.background_task_id, "ses_worker", task.row_version, 2)
        .unwrap();
    store
        .set_task_substrate_run_json(
            &task.background_task_id,
            Some(r#"{"latest_run_id":"previous-run"}"#),
            3,
        )
        .unwrap();
    let id = "ask_tool_writer_history";
    let input = serde_json::from_value(json!({
        "requestID": id, "recipientKind": "parent_session", "askerSessionID": "ses_worker",
        "taskID": task.background_task_id, "parentSessionID": "ses_caller",
        "question": "Read the new inputs?", "blocking": true, "askedAt": 10,
    }))
    .unwrap();
    let large = std::env::var_os("WORK_PROMPT_HISTORY_REHEARSAL").is_some();
    let (asks, inbox, tasks) = if large {
        (50_000, 690_000, 50_000)
    } else {
        (2_000, 4_000, 2_000)
    };
    store.with_board_write_for_test(|db| db.execute_batch(&format!(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<{asks})
         INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,question,asked_at,answered_at,consumed_at,asker_agent_id)
         SELECT 'old-ask-'||i,'parent_session','ses_worker','bg_prompt_context','ses_caller','Old question',4,5,6,'old-agent' FROM n;
         WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<{inbox})
         INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,source_json,idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms,terminal_at_ms)
         SELECT 'old-item-'||i,'core','core','worker','bg_prompt_context','parent_answer_to_worker',json_object('key','old-ask-'||i),'old-item-'||i,'{{}}','wake',7,'landed',7,8 FROM n;
         WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<{tasks})
         INSERT INTO manager_task(background_task_id,session_id,task_state,status_snapshot,time_created,time_updated)
         SELECT 'bg_old_'||i,'old-session-'||i,'completed','completed',1,2 FROM n;
         INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
         VALUES ('old-cut','old-agent','[]','exported',8),('active-cut','active-agent','[]','prepared',8);
         INSERT INTO agent_move_tombstone(agent_id,cut_id,destination_machine_id) VALUES ('old-agent','old-cut','away');
         INSERT INTO agent_move_freeze(agent_id,cut_id,inbox_cutoff,entorhinal_epoch) VALUES ('active-agent','active-cut',1,1);
         INSERT INTO agent_move_kept(cut_id,table_name,row_key)
         SELECT 'old-cut','inbox_item',json_array(item_id) FROM inbox_item;
         INSERT INTO agent_move_member(cut_id,table_name,row_key,ordinal)
         SELECT 'active-cut','inbox_item',json_array(item_id),insert_seq FROM inbox_item;
         INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,asked_at)
         VALUES ('head-ask-writer-history','user','ses_caller','fixture-head','Continue?',9);"
    ))).unwrap();
    let docs = [
        ".cortexkit/internal-docs/first.md",
        ".cortexkit/internal-docs/second.md",
        ".cortexkit/internal-docs/third.md",
    ];
    for doc in docs {
        fixture.write(false, doc, "new input\n");
    }
    let answer = format!("Read `{}`, `{}`, and `{}`.", docs[0], docs[1], docs[2]);

    store.take_max_writer_hold_for_rehearsal();
    with_store_label("tool_call.ask", || {
        store.record_held_worker_ask(
            &input,
            &[],
            &[],
            1024,
            &HeldWorkerAsk {
                call_key: "lineage:ask-writer-history",
                scope: cortexkit_role_tool_provider::scope::ScopeIdentity {
                    owner: prefrontal_core::module_name!("reserved:", "").into(),
                    scope_ref: "0123456789abcdef0123456789abcdef".into(),
                    scope_epoch: 1,
                },
            },
        )
    })
    .unwrap();
    eprintln!(
        "worker ask filing maximum writer hold: {:?}",
        store.take_max_writer_hold_for_rehearsal()
    );
    assert!(store.record_ask_owner_seen(id, "ses_caller", 11).unwrap());

    let measure_fence = |id| {
        store.take_max_writer_hold_for_rehearsal();
        let before = store.writer_access_call_count();
        drop(
            with_store_label("ask.persist_answer", || {
                store.begin_move_sensitive_answer(id)
            })
            .unwrap(),
        );
        let held = store.take_max_writer_hold_for_rehearsal();
        let calls = store.writer_access_call_count() - before;
        eprintln!("answer fence {id}: writer checkouts={calls} maximum writer hold={held:?}");
        calls
    };
    let worker_fence_calls = measure_fence(id);
    let head_fence_calls = measure_fence("head-ask-writer-history");

    store.take_max_writer_hold_for_rehearsal();
    let reply = store_labelled("tool_call.work:prompt", fixture.prompt_to(id, &answer)).await;
    let held = store.take_max_writer_hold_for_rehearsal();
    eprintln!("work(prompt) maximum writer hold: {held:?}");
    assert!(reply.starts_with("Answered parked ask"), "{reply}");
    assert!(
        reply.contains("Copied into the worker's checkout: 3 files"),
        "{reply}"
    );
    for doc in docs {
        assert_eq!(fixture.read_worker(doc), "new input\n");
    }
    let ask = store.get(id).unwrap().unwrap();
    assert_eq!(ask.answer.as_deref(), Some(answer.as_str()));
    assert!(
        ask.consumed_at.is_some(),
        "the answer should settle the held call"
    );
    let (_, results) = store.held_worker_ask_results("inc", 0, 100, 12).unwrap();
    assert_eq!(results.entries.len(), 1);
    assert_eq!(
        results.entries[0].result.as_ref().unwrap()["content"][0]["text"],
        answer
    );
    assert_eq!(
        worker_fence_calls, 0,
        "worker ask move preflight must not acquire the writer"
    );
    assert_eq!(
        head_fence_calls, 1,
        "head answer must install its guard under the writer"
    );
}

#[tokio::test]
async fn work_prompt_parked_ask_hydration_failure_leaves_ask_unanswered() {
    let fixture = PromptFixture::new().await;
    let request_id = fixture.park_ask();
    std::fs::remove_dir_all(&fixture.worktree.path).unwrap();
    let doc = ".cortexkit/internal-docs/missing-checkout.md";
    fixture.write(false, doc, "read me");

    let error = execute(
        &fixture.state,
        &fixture.head,
        &json!({"action":"prompt", "id":request_id, "prompt":format!("Use them: read `{doc}`.")}),
        "invalid-parked-ask-checkout",
        crate::now_ms() as i64,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "worktree_hydration_context_failed");
    let ask = AskStore::get(fixture.state.store.as_ref(), &request_id)
        .unwrap()
        .unwrap();
    assert!(ask.answered_at.is_none());
    assert!(ask.answer.is_none());
}

#[tokio::test]
async fn work_prompt_preserves_worker_edited_and_unproven_docs() {
    let fixture = PromptFixture::new().await;
    let edited = ".cortexkit/internal-docs/edited.md";
    let unproven = ".cortexkit/internal-docs/unproven.md";
    fixture.write(false, edited, "launch bytes");
    fixture.copy_initial_context(edited);
    fixture.write(true, edited, "worker bytes");
    fixture.write(false, edited, "parent bytes");
    fixture.write(true, unproven, "worker-created");
    fixture.write(false, unproven, "parent bytes");
    let reply = fixture
        .prompt(&format!("Read {edited} and {unproven}"))
        .await;
    assert_eq!(fixture.read_worker(edited), "worker bytes");
    assert_eq!(fixture.read_worker(unproven), "worker-created");
    assert!(
        reply.contains(edited) && reply.contains(unproven),
        "{reply}"
    );
    assert!(
        reply.contains("the worker already has its own copy of this file"),
        "{reply}"
    );
    assert!(
        !reply.contains("Copied into the worker's checkout:"),
        "{reply}"
    );
}

#[tokio::test]
async fn work_prompt_refreshes_only_unchanged_copied_bytes() {
    let fixture = PromptFixture::new().await;
    let doc = ".cortexkit/internal-docs/refresh.md";
    fixture.write(false, doc, "launch bytes");
    fixture.copy_initial_context(doc);
    fixture.write(false, doc, "revised parent bytes");
    let reply = fixture.prompt(&format!("Read {doc}")).await;
    assert_eq!(fixture.read_worker(doc), "revised parent bytes");
    assert!(
        reply.contains("Copied into the worker's checkout: 1 file (20 B)."),
        "{reply}"
    );
    fixture.write(false, doc, "another revision");
    fixture.prompt(&format!("Read {doc}")).await;
    assert_eq!(
        fixture.read_worker(doc),
        "another revision",
        "refresh must update provenance too"
    );
}

#[tokio::test]
async fn work_prompt_without_named_inputs_copies_nothing() {
    let fixture = PromptFixture::new().await;
    let doc = ".cortexkit/internal-docs/unmentioned.md";
    fixture.write(false, doc, "not requested");
    fixture.write(false, ".cortexkit/scripts/unmentioned.sh", "exit 0");
    let reply = fixture
        .prompt("Continue implementing the original brief.")
        .await;
    assert!(
        !reply.contains("Copied into the worker's checkout:"),
        "{reply}"
    );
    assert!(!std::path::Path::new(&fixture.worktree.path)
        .join(".cortexkit")
        .exists());
}

mod sidekick_ids {
    use super::*;

    const WORKER_ID: &str = "sk_worker_00000000-0000-4000-8000-00000000011c";
    const WORKER_HANDLE: &str = "wi_sk_worker_00000000-0000-4000-8000-00000000011c";

    async fn fixture() -> (Arc<CoreState>, RouteContext) {
        let (handler, route) =
            crate::bind_identity_tests::session_state_fixture_with_manager("pi", true, |_| {})
                .await;
        (handler.state().unwrap(), route)
    }

    #[tokio::test]
    async fn work_sidekick_ids_have_the_same_unsupported_action_refusal() {
        let (state, route) = fixture().await;
        for action in ACTIONS
            .iter()
            .filter(|action| !matches!(**action, "show" | "cancel" | "wait"))
        {
            for id in [WORKER_ID, WORKER_HANDLE] {
                let reply = execute_with_call_stub(
                    &state,
                    &route,
                    &json!({"action":action, "id":id}),
                    "unsupported-sidekick",
                    1,
                    Box::new(|method, _| panic!("unexpected operation {method}")),
                )
                .await
                .unwrap();
                assert_eq!(
                    reply.text,
                    "Error: wi_sk_ research handles can only be used with work show, cancel or wait.",
                    "{action}: {id}"
                );
            }
        }
    }

    #[tokio::test]
    async fn work_raw_hex_id_is_resolved_as_an_item_alias_not_sidekick() {
        let (state, route) = fixture().await;
        let calls = Arc::new(Mutex::new(Vec::new()));
        let captured = calls.clone();
        let raw_hex = "0123456789abcdef0123456789abcdef";
        let reply = execute_with_call_stub(
            &state,
            &route,
            &json!({"action":"cancel", "id":raw_hex}),
            "raw-hex-alias",
            1,
            Box::new(move |method, params| {
                assert_eq!(method, "work.resolve_alias");
                assert_eq!(params["id"], raw_hex);
                captured.lock().unwrap().push(method.to_owned());
                Some(Err(refused("not_found", "item alias was not found")))
            }),
        )
        .await
        .unwrap();
        assert!(
            reply.text.contains("item alias was not found"),
            "{}",
            reply.text
        );
        assert_eq!(*calls.lock().unwrap(), ["work.resolve_alias"]);
    }

    #[tokio::test]
    async fn work_unknown_alias_refusal_has_no_empty_candidate_list() {
        let (state, route) = fixture().await;
        let alias = "missing-campaign:missing-role";
        let reason = format!("No work item, execution or research id matches {alias:?}.");
        let error = core_op(
            &state,
            &route,
            crate::operations::Op::WorkResolveAlias,
            json!({"id":alias, "callerDirectory":route.route_origin_path}),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "not_found");
        assert_eq!(error.message, reason);
        let reply = execute(
            &state,
            &route,
            &json!({"action":"cancel", "id":alias}),
            "unknown-alias",
            1,
        )
        .await
        .unwrap();
        // The work tool quotes core's reason inside its own unknown-id guidance,
        // without the reason's final full stop.
        assert!(
            reply.text.contains(reason.trim_end_matches('.')),
            "{}",
            reply.text
        );
        assert!(!reply.text.contains("candidates:"), "{}", reply.text);
    }

    #[test]
    fn work_sidekick_parser_shares_prefixed_forms_and_keeps_legacy_worker_handles() {
        for id in [
            WORKER_ID,
            WORKER_HANDLE,
            "sk_0123456789abcdef0123456789abcdef",
            "wi_sk_0123456789abcdef0123456789abcdef",
            "sk_worker_0123456789abcdef0123456789abcdef",
            "wi_sk_worker_0123456789abcdef0123456789abcdef",
        ] {
            let suffix = research_handle(id).unwrap();
            assert_eq!(
                format!("sk_{suffix}"),
                prefrontal_core_module::manager_runtime::sidekick_detach::sidekick_request_id_from_work_handle(id).unwrap(),
                "{id}"
            );
        }
        assert_eq!(research_handle("wi_sk_bg_worker"), Some("bg_worker"));
        assert_eq!(research_handle("bg_worker"), None);
        assert_eq!(research_handle("0123456789abcdef0123456789abcdef"), None);
    }

    #[tokio::test]
    async fn work_cancel_resolves_worker_sidekick_ids() {
        let (state, route) = fixture().await;
        for id in [WORKER_ID, WORKER_HANDLE] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let captured = calls.clone();
            let reply = execute_with_call_stub(
                &state,
                &route,
                &json!({"action":"cancel", "id":id}),
                "cancel-sidekick",
                1,
                Box::new(move |method, params| {
                    assert_eq!(method, "gather.cancel");
                    assert_eq!(params["requestId"], WORKER_ID);
                    assert_eq!(params["id"], id);
                    captured.lock().unwrap().push(params);
                    Some(Ok(json!({"state":"cancelled"})))
                }),
            )
            .await
            .unwrap();
            assert!(
                reply.text.starts_with("Cancelled research "),
                "{}",
                reply.text
            );
            assert_eq!(calls.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn work_wait_resolves_worker_sidekick_ids() {
        let (state, route) = fixture().await;
        for id in [json!(WORKER_ID), json!(WORKER_HANDLE), json!([WORKER_ID])] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let captured = calls.clone();
            let reply = execute_with_call_stub(
                &state,
                &route,
                &json!({"action":"wait", "id":id, "timeout_ms":0}),
                "wait-sidekick",
                1,
                Box::new(move |method, params| {
                    captured.lock().unwrap().push(method.to_owned());
                    Some(Ok(match method {
                        "gather.wait_status" => {
                            assert_eq!(params["requestId"], WORKER_ID);
                            assert_eq!(params["id"], WORKER_HANDLE);
                            json!({"id":WORKER_HANDLE, "kind":"visible", "source":"research"})
                        }
                        "work.render_wait" => {
                            assert_eq!(params["task_ids"], json!([WORKER_HANDLE]));
                            assert_eq!(params["visible"][0]["source"], "research");
                            json!({"rendered_text":"sidekick answer"})
                        }
                        other => panic!("unexpected operation {other}"),
                    }))
                }),
            )
            .await
            .unwrap();
            assert!(reply.text.ends_with("sidekick answer"), "{}", reply.text);
            assert_eq!(
                *calls.lock().unwrap(),
                ["gather.wait_status", "work.render_wait"]
            );
        }
    }

    /// Record a running task the route's session may wait on.
    fn seed_running_task(state: &CoreState, route: &RouteContext, id: &str) {
        state
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    parent_session_id: Some(route.session.clone()),
                    agent: Some("mason".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
    }

    /// A wait on a worker that keeps running used to read the worker's
    /// whole task record (run document included) once a second for the whole
    /// wait, although nothing about the task changed.
    #[tokio::test(start_paused = true)]
    async fn work_wait_rereads_an_unchanged_running_task_only_after_it_changes() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (state, route) = fixture().await;
        seed_running_task(&state, &route, "bg_unchanged");
        let session = route.session.clone();
        let reads = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&reads);
        let reply = execute_with_call_stub(
            &state,
            &route,
            &json!({"action":"wait", "id":"bg_unchanged", "timeout_ms": 60_000}),
            "wait-unchanged",
            1,
            Box::new(move |method, _| match method {
                "manager.get_task" => {
                    counted.fetch_add(1, Ordering::SeqCst);
                    Some(Ok(
                        json!({"backgroundTaskId":"bg_unchanged", "parentSessionId": session,
                        "taskState":"running", "statusSnapshot":"running"}),
                    ))
                }
                // The production renderer chooses the poll interval.
                _ => None,
            }),
        )
        .await
        .unwrap();
        assert!(reply.text.contains("bg_unchanged"), "{}", reply.text);
        // One read when the wait starts and one fresh read for the reply at
        // its deadline.
        let reads = reads.load(Ordering::SeqCst);
        assert!(
            reads <= 3,
            "a 60 s wait on an unchanged running task read its full record {reads} times"
        );
    }

    /// The narrow poll still notices a state change: the wait reads the full
    /// record again and ends with the finished task, well before its deadline.
    #[tokio::test(start_paused = true)]
    async fn work_wait_reads_the_full_record_again_when_the_task_changes_state() {
        use prefrontal_core::manager::store::TaskStateUpdate;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use tokio::time::{Duration, Instant};
        let (state, route) = fixture().await;
        seed_running_task(&state, &route, "bg_finishes");
        let session = route.session.clone();
        let reads = Arc::new(AtomicUsize::new(0));
        let finished = Arc::new(AtomicBool::new(false));
        let (counted, done) = (Arc::clone(&reads), Arc::clone(&finished));
        let store = Arc::clone(&state.store);
        let flag = Arc::clone(&finished);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let update = TaskStateUpdate {
                task_state: Some("completed".into()),
                status_snapshot: Some("completed".into()),
                ..Default::default()
            };
            let version = store.get_task("bg_finishes").unwrap().unwrap().row_version;
            store
                .update_task_state("bg_finishes", &update, version, 2)
                .unwrap();
            flag.store(true, Ordering::SeqCst);
        });
        let started = Instant::now();
        let reply = execute_with_call_stub(
            &state,
            &route,
            &json!({"action":"wait", "id":"bg_finishes", "timeout_ms": 60_000}),
            "wait-finishes",
            1,
            Box::new(move |method, _| match method {
                "manager.get_task" => {
                    counted.fetch_add(1, Ordering::SeqCst);
                    let state = if done.load(Ordering::SeqCst) {
                        "completed"
                    } else {
                        "running"
                    };
                    Some(Ok(
                        json!({"backgroundTaskId":"bg_finishes", "parentSessionId": session,
                        "taskState": state, "statusSnapshot": state}),
                    ))
                }
                _ => None,
            }),
        )
        .await
        .unwrap();
        assert!(
            started.elapsed() <= Duration::from_secs(12),
            "the wait ended after {:?}: {}",
            started.elapsed(),
            reply.text
        );
        assert!(reply.text.contains("bg_finishes"), "{}", reply.text);
        assert_eq!(
            reads.load(Ordering::SeqCst),
            2,
            "one read at the start and one after the state changed"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn work_wait_checks_two_live_ids_in_one_window_with_keepalives() {
        use prefrontal_core_module::call_keepalive::testing::Recording;
        use tokio::time::{Duration, Instant};

        let (state, route) = fixture().await;
        let pulses = Arc::new(Recording::default());
        let session = route.session.clone();
        let started = Instant::now();
        let reply = execute_inner(
            &state,
            &route,
            &json!({"action":"wait", "id":["bg_a", "bg_b"]}),
            "wait-both",
            1,
            None,
            Some(pulses.clone()),
            false,
            Some(Box::new(move |method, params| {
                Some(Ok(match method {
                    "manager.get_task" => json!({"parentSessionId": session, "taskState":"running"}),
                    "work.render_wait" => {
                        let elapsed = params["now_ms"].as_i64().unwrap()
                            - params["wait_started_at_ms"].as_i64().unwrap();
                        if elapsed >= 100_000 {
                            json!({"rendered_text": format!("{} is still running", params["task_ids"][0].as_str().unwrap())})
                        } else {
                            json!({"wait_for_ms": 1_000})
                        }
                    }
                    other => panic!("unexpected operation {other}"),
                }))
            })),
        ).await.unwrap();
        assert_eq!(started.elapsed(), Duration::from_secs(100));
        assert_eq!(
            reply.text,
            "bg_a:\nbg_a is still running\n\nbg_b:\nbg_b is still running"
        );
        tokio::time::advance(Duration::from_secs(90)).await;
        assert_eq!(
            pulses
                .0
                .lock()
                .unwrap()
                .iter()
                .map(|(at, _)| (*at - started).as_secs())
                .collect::<Vec<_>>(),
            vec![30, 60, 90]
        );
    }
}

#[tokio::test]
async fn work_settle_unintegrated_ignores_ref_but_still_requires_notes() {
    let fixture = PromptFixture::new().await;
    let mut args = json!({"action":"settle","id":"bg_exact","score":90,
        "unintegrated":true,"merged_ref":"does-not-exist","notes":"Retain for later review"});
    let reply = execute_with_call_stub(
        &fixture.state,
        &fixture.head,
        &args,
        "unintegrated-ref",
        5,
        Box::new(|method, params| {
            Some(Ok(match method {
                "work.resolve_alias" => json!({"workItemId":"wi_exact"}),
                "work.get" => json!({"id":"wi_exact","status":"open"}),
                "work.settle" => {
                    assert!(params.get("merged_ref").is_none());
                    assert_eq!(params["git_effect_policy"], "accept_unintegrated");
                    json!({"status":"settled"})
                }
                "work.render_value" => json!({"rendered_text":"Settled."}),
                other => panic!("unexpected operation {other}"),
            }))
        }),
    )
    .await
    .unwrap();
    assert!(reply.text.contains("Settled."));
    assert!(reply.text.contains("merged_ref"));

    args.as_object_mut().unwrap().remove("notes");
    let reply = execute_with_call_stub(
        &fixture.state,
        &fixture.head,
        &args,
        "unintegrated-no-notes",
        5,
        Box::new(|method, _| {
            Some(Ok(match method {
                "work.resolve_alias" => json!({"workItemId":"wi_exact"}),
                "work.get" => json!({"id":"wi_exact","status":"open"}),
                other => panic!("missing notes must not call {other}"),
            }))
        }),
    )
    .await
    .unwrap();
    assert!(reply.text.contains("requires notes"));
}

#[tokio::test]
async fn work_cancel_passes_reason_or_notes_to_the_cancellation_record() {
    let fixture = PromptFixture::new().await;
    for field in ["reason", "notes"] {
        let mut args = json!({"action":"cancel","id":"bg_exact"});
        args[field] = json!("The test run is no longer needed");
        let reply = execute_with_call_stub(
            &fixture.state,
            &fixture.head,
            &args,
            "cancel-note",
            5,
            Box::new(|method, params| {
                Some(Ok(match method {
                    "work.resolve_alias" => json!({"workItemId":"wi_exact"}),
                    "work.get" => json!({"id":"wi_exact","status":"open"}),
                    "manager.get_task" => json!({"taskState":"running"}),
                    "manager.cancel" => {
                        assert_eq!(params["backgroundTaskId"], "bg_exact");
                        assert_eq!(params["reason"], "The test run is no longer needed");
                        json!({"ok":true,"transition":"cancelled"})
                    }
                    other => panic!("unexpected operation {other}"),
                }))
            }),
        )
        .await
        .unwrap();
        assert_eq!(reply.text, "bg_exact: stopped.");
    }
    let reply = execute_with_call_stub(
        &fixture.state,
        &fixture.head,
        &json!({"action":"cancel","id":"bg_exact","reason":"One","notes":"Two"}),
        "cancel-conflict",
        5,
        Box::new(|method, _| panic!("conflicting reasons must not call {method}")),
    )
    .await
    .unwrap();
    assert!(reply.text.starts_with("Error:"));
}

#[tokio::test]
async fn work_cancel_targets_the_current_item_execution_or_the_exact_named_execution() {
    let fixture = PromptFixture::new().await;
    for (id, expected, transition, text) in [
        ("wi_retry", "bg_retry", "cancelled", "bg_retry: stopped."),
        ("bg_retry", "bg_retry", "cancelled", "bg_retry: stopped."),
        (
            "bg_first",
            "bg_first",
            "noop_already_terminal",
            "bg_first: noop_already_terminal (error).",
        ),
    ] {
        let reply = execute_with_call_stub(
            &fixture.state,
            &fixture.head,
            &json!({"action":"cancel","id":id}),
            "cancel-retry",
            5,
            Box::new(move |method, params| {
                Some(match method {
                    "work.resolve_alias" => Ok(json!({"workItemId":"wi_retry"})),
                    "work.get" => Ok(json!({"id":"wi_retry","status":"open"})),
                    "work.campaign_view" => Err(refused("not_campaign_owned", "not a campaign")),
                    "work.executions" => Ok(json!(["bg_first", "bg_retry"])),
                    "manager.get_task" if params["backgroundTaskId"] == "bg_first" => {
                        Ok(json!({"taskState":"error","finalizedAt":2}))
                    }
                    "manager.get_task" => Ok(json!({"taskState":"running"})),
                    "manager.cancel" => {
                        assert_eq!(params["backgroundTaskId"], expected);
                        Ok(json!({"ok":true,"transition":transition,"state":"error"}))
                    }
                    other => panic!("unexpected operation {other}"),
                })
            }),
        )
        .await
        .unwrap();
        assert_eq!(reply.text, text, "cancel {id}");
    }
}

#[tokio::test]
async fn work_cancel_and_discard_keep_a_named_closed_execution() {
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture_with_manager("pi", true, |_| {}).await;
    let state = handler.state().unwrap();
    for action in ["cancel", "discard"] {
        let older = "bg_closed_older";
        let calls = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&calls);
        execute_with_call_stub(
            &state, &route, &json!({"action": action, "id": older}), "closed-execution", 1,
            Box::new(move |method, params| Some(Ok(match method {
                "work.resolve_alias" => json!({"workItemId": "wi_closed"}),
                "work.get" => json!({"id": "wi_closed", "status": "done"}),
                "work.render_value" => json!({"rendered_text": "discarded"}),
                "manager.get_task" => json!({"found": true, "finalizedAt": 123, "taskState": "cancelled"}),
                "manager.cancel" | "manager.discard" => {
                    assert_eq!(params["backgroundTaskId"], older);
                    captured.lock().unwrap().push(method.to_owned());
                    json!({"ok": true, "backgroundTaskId": older, "worktreeRemovalScheduled": true, "transition": "reclaim_scheduled"})
                }
                other => panic!("unexpected operation {other}"),
            }))),
        ).await.unwrap();
        assert_eq!(*calls.lock().unwrap(), [format!("manager.{action}")]);
    }
}

#[tokio::test]
async fn work_reject_sends_iq_and_eq_with_the_rejection() {
    let fixture = PromptFixture::new().await;
    let reply = execute_with_call_stub(
        &fixture.state,
        &fixture.head,
        &json!({"action":"reject","id":"wi_slice","score":10,"notes":"Too weak","iq":90,"eq":20}),
        "reject-demand",
        5,
        Box::new(|method, params| {
            Some(Ok(match method {
                "work.resolve_alias" => json!({"workItemId":"wi_slice"}),
                "work.get" => json!({"id":"wi_slice","status":"in_progress"}),
                "work.executions" => json!(["bg_slice"]),
                "manager.discard" => {
                    assert_eq!(params["backgroundTaskId"], "bg_slice");
                    assert_eq!(params["outcome"], "rejected");
                    assert_eq!(params["iq"], 90);
                    assert_eq!(params["eq"], 20);
                    json!({"ok":true,"next":"The slice runs again at iq 90."})
                }
                "work.render_value" => {
                    json!({"rendered_text": params["value"]["next"].as_str().unwrap()})
                }
                other => panic!("unexpected operation {other}"),
            }))
        }),
    )
    .await
    .unwrap();
    assert_eq!(reply.text, "The slice runs again at iq 90.");
}
