use super::*;

#[path = "sidekick_lanes_runtime/spend_retry_tests.rs"]
mod spend_retry_tests;
use crate::sidekick::lanes::{LaneRequest, Task};
pub(crate) use crate::test_runtime::sidekick_lanes::{lane_catalog_preflighter, LaneCatalogPort};
use crate::test_runtime::sidekick_lanes::{
    lane_fixture_catalog, RETIRED_CATALOG_CAPABILITY_FILTER,
};

#[test]
fn selections_use_the_lane_workload_and_iq_for_the_sidekick_consumer() {
    for (lane, workload, iq) in [
        (Lane::Review, "sidekick.reviewer", 35),
        (Lane::Map, "sidekick.map", 45),
        (Lane::Explore, "sidekick.reader", 50),
    ] {
        let input = route_input(
            "request-1",
            Path::new("/project"),
            lane,
            vec!["used/model".into()],
        );
        assert_eq!(
            input.consumer.as_deref(),
            Some(format!("{}.sidekick.{}", prefrontal_core::MODULE_ID, lane.as_str()).as_str())
        );
        assert_eq!(input.task_ref.as_deref(), Some("request-1"));
        assert_eq!(input.workload.as_deref(), Some(workload));
        assert_eq!(input.requirements["iq"], iq);
        assert_eq!(input.exclude_route_keys, vec!["used/model"]);
        assert_eq!(lane.iq(), iq);
        // Every lane keeps its session's prompt-cache preference on the public request.
        crate::routing_cooldown::assert_routes_with_prompt_cache(&input);
    }
}

/// A worker's sidekick must select with the primary checkout as its project
/// root: routing finds project and workspace settings, such as a sidekick's
/// service tier, only there, never in the worker's temporary checkout.
#[test]
fn a_worker_checkout_selects_with_its_primary_checkout_as_project_root() {
    let scratch = prefrontal_test_support::ScratchDir::new("sidekick-route-settings-root");
    let project = scratch.path().join("project");
    let worker = scratch.path().join("workers/task-1");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::create_dir_all(worker.parent().unwrap()).unwrap();
    let git = |directory: &Path, args: &[&str]| {
        let output = prefrontal_process::native_git_command()
            .args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "-C",
            ])
            .arg(prefrontal_process::git_path(directory).as_ref())
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    git(&project, &["init", "-q"]);
    std::fs::write(project.join("README.md"), "project\n").unwrap();
    git(&project, &["add", "README.md"]);
    git(&project, &["commit", "-q", "-m", "initial"]);
    git(
        &project,
        &[
            "worktree",
            "add",
            "--quiet",
            "--detach",
            worker.to_str().unwrap(),
            "HEAD",
        ],
    );

    let canonical = |path: &str| Path::new(path).canonicalize().unwrap();
    for root in [&worker, &project] {
        let input = route_input("request-1", root, Lane::Explore, Vec::new());
        assert_eq!(
            canonical(input.project_root.as_deref().unwrap()),
            project.canonicalize().unwrap()
        );
    }
}

#[tokio::test]
async fn every_review_group_and_retry_binds_a_distinct_session_to_its_task_position() {
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let manager = event.runtime();
    let root = manager.core_ctx.project_root.clone();
    manager
        .store
        .record_agent_sidekick_work("sk_task_bindings", "test-agent", "bindings", now_ms())
        .unwrap();
    let (_cancel, cancellation) = tokio::sync::watch::channel(false);
    let call = SidekickCall {
        request_id: "sk_task_bindings".into(),
        module: None,
        review_inputs: Default::default(),
        request: LaneRequest {
            tasks: vec![
                Task::Review {
                    review: "staged".into(),
                    root: None,
                    files: None
                };
                2
            ],
            caller_directory: root.clone(),
            today: "2026-10-25".into(),
        },
        caller_session: "binding-caller".into(),
        cancellation,
        progress: SidekickProgress::new("sk_task_bindings", "binding-caller"),
    };
    let (stop, _) = tokio::sync::watch::channel(false);
    bind_caller_scope(&manager, &call.caller_session);
    let backend = BrocaLanesBackend::new(
        manager.clone(),
        &call,
        "task-bindings".into(),
        ToolModules::Fixed(vec![json!({
            "module_id": "aft", "roles": [{"role": "tool_provider", "tools": READ_TOOLS.map(|name| json!({"name":name,"schema":{"type":"object"}}))}]
        })]),
        Arc::new(stop),
    );
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new("task-bindings");
    let mut opened = Vec::new();
    for (task, group, attempt) in [(1, 1, 1), (1, 1, 2), (1, 1, 3), (1, 2, 1), (2, 1, 1)] {
        let session = backend
            .open(
                SessionKind {
                    slot: Slot {
                        task,
                        lane: Lane::Review,
                        group: Some(group),
                    },
                    attempt,
                },
                &RouteChoice {
                    spend: Default::default(),
                    decision_expires_at_ms: None,
                    runner: None,
                    account_route: None,
                    service_tier: None,
                    model: ResearchModel {
                        provider: "openai".into(),
                        model: "gpt-6-luna".into(),
                        variant: Some("xhigh".into()),
                    },
                    family: None,
                    decision_id: None,
                },
                root.clone(),
            )
            .await
            .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
        assert!(session.tools.is_empty());
        opened.push(session.session_id.clone());
        for first in [true, false] {
            let payload = session.payload("captured targets".into(), first);
            assert_eq!(
                payload["structured_output"],
                crate::sidekick::lanes::review::CONTRACT.send_member()
            );
            assert_eq!(payload["structured_output"]["mode"], "final_text");
        }
        drop(session);
    }
    let rows = manager
        .store
        .agent_sidekick_sessions("sk_task_bindings")
        .unwrap();
    assert_eq!(rows.len(), 5);
    let work = manager
        .store
        .agent_details_work("test-agent", None, 50)
        .unwrap();
    let executions = manager.store.agent_details_executions(&work).unwrap();
    assert_eq!(executions.len(), 1);
    assert_eq!(
        executions[0]
            .iter()
            .map(|e| &e.raw_session)
            .collect::<Vec<_>>(),
        opened.iter().collect::<Vec<_>>()
    );
    assert!(executions[0]
        .iter()
        .all(|e| e.runner == "broca" && e.run_ids.is_empty()));
    assert_eq!(
        rows.iter().map(|row| row.task_position).collect::<Vec<_>>(),
        vec![Some(1), Some(1), Some(1), Some(1), Some(2)]
    );
    assert_eq!(
        rows.iter()
            .map(|row| &row.session_id)
            .collect::<HashSet<_>>()
            .len(),
        5
    );
    let trace = backend.sessions_trace();
    assert_eq!(
        trace
            .as_array()
            .unwrap()
            .iter()
            .map(|session| session["taskPosition"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![1, 1, 1, 1, 2]
    );
}

struct RetryBackend {
    selections: Mutex<Vec<(Slot, Vec<String>)>>,
    opens: AtomicU64,
}
struct RetrySession(bool);
#[async_trait]
impl LaneSession for RetrySession {
    async fn send(&mut self, _: String) -> Result<String, StageError> {
        if self.0 {
            Ok("{\"flags\":[]}".into())
        } else {
            Err(StageError {
                detail: None,
                code: "provider_failed".into(),
                message: "retry".into(),
                transient: None,
            })
        }
    }
}
#[async_trait]
impl LaneBackend for RetryBackend {
    async fn select_route(&self, slot: Slot, excluded: Vec<String>) -> Result<RouteChoice, String> {
        let mut selections = self.selections.lock().unwrap();
        let model = format!("route-{}", selections.len());
        selections.push((slot, excluded));
        Ok(RouteChoice {
            spend: Default::default(),
            decision_expires_at_ms: None,
            runner: None,
            account_route: None,
            service_tier: None,
            model: ResearchModel {
                provider: "test".into(),
                model,
                variant: None,
            },
            family: None,
            decision_id: None,
        })
    }
    async fn open_session(&self, _: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        let n = self.opens.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(RetrySession(n % 3 == 2)))
    }
    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        Vec::new()
    }
    async fn run_task(&self, _: TaskContext) -> TaskResult {
        unreachable!()
    }
}

#[tokio::test]
async fn retries_and_each_review_group_keep_their_lane_demand_and_task_position() {
    let backend = RetryBackend {
        selections: Mutex::default(),
        opens: AtomicU64::new(0),
    };
    let scratch = prefrontal_test_support::ScratchDir::new("sidekick-lane-retries");
    for (position, task) in [
        Task::Map {
            map: "map".into(),
            root: None,
        },
        Task::Explore {
            explore: "explore".into(),
            root: None,
        },
        Task::Review {
            review: "staged".into(),
            root: None,
            files: None,
        },
    ]
    .into_iter()
    .enumerate()
    {
        let lane = task.lane();
        let context = TaskContext {
            position: position + 1,
            task,
            binding: scratch.path().into(),
            limits: LEAD_LIMITS,
        };
        let groups = if lane == Lane::Review {
            vec![Some(1), Some(2)]
        } else {
            vec![None]
        };
        for group in groups {
            let mut report = crate::sidekick::lanes::TaskReport::default();
            assert_eq!(
                crate::sidekick::lanes::run_session(
                    &backend,
                    &context,
                    group,
                    "question".into(),
                    &mut report
                )
                .await
                .unwrap(),
                "{\"flags\":[]}"
            );
            assert_eq!(report.sessions_opened, 3);
            assert_eq!(report.failures.len(), 2);
            let selections = backend.selections.lock().unwrap();
            for (attempt, (slot, excluded)) in selections[selections.len() - 3..].iter().enumerate()
            {
                assert_eq!(
                    *slot,
                    Slot {
                        task: position + 1,
                        lane,
                        group
                    }
                );
                assert_eq!(excluded.len(), attempt);
                let input = route_input(
                    "request-1",
                    Path::new("/project"),
                    slot.lane,
                    excluded.clone(),
                );
                assert_eq!(
                    input.consumer.as_deref(),
                    Some(
                        format!("{}.sidekick.{}", prefrontal_core::MODULE_ID, lane.as_str())
                            .as_str()
                    )
                );
                assert_eq!(input.workload.as_deref(), Some(lane.workload()));
                assert_eq!(input.requirements["iq"], lane.iq());
            }
        }
    }
}

#[test]
fn trace_has_one_lane_entry_per_position_including_setup_failures() {
    use crate::sidekick::lanes::{LaneReport, TaskResult};
    let tasks: Vec<Task> = serde_json::from_value(json!([
        {"map": "map"}, {"review": "staged"}, {"explore": "explore"}
    ]))
    .unwrap();
    let result = LeadOutcome::Partial {
        text: "combined".into(),
        report: LaneReport {
            full_map_answer: None,
            lanes: vec![
                TaskResult::answered("map"),
                TaskResult::refused("review_target_unresolved", "missing"),
                TaskResult::failed("routes_exhausted", "none"),
            ],
        },
    };
    let trace = trace_lanes(
        &tasks,
        &result,
        &json!([
            {"taskPosition": 3, "session": "three"}, {"taskPosition": 1, "session": "one"}
        ]),
    );
    assert_eq!(trace.as_array().unwrap().len(), 3);
    assert_eq!(trace[0]["kind"], "map");
    assert_eq!(trace[1]["kind"], "review");
    assert_eq!(trace[2]["kind"], "explore");
    assert_eq!(
        trace[0]["sessions"],
        json!([{"taskPosition": 1, "session": "one"}])
    );
    assert_eq!(trace[1]["sessions"], json!([]));
    assert_eq!(
        trace[2]["sessions"],
        json!([{"taskPosition": 3, "session": "three"}])
    );
    let setup = LeadOutcome::Error {
        cause: "not ready".into(),
        report: LaneReport::default(),
    };
    let trace = trace_lanes(&tasks, &setup, &json!([]));
    assert_eq!(trace.as_array().unwrap().len(), 3);
    assert_eq!(trace[2]["taskPosition"], 3);
    assert_eq!(trace[2]["answered"], false);
}

struct LaneRepo(prefrontal_test_support::ScratchDir);

#[path = "sidekick_lanes_tests/allowed_modules.rs"]
mod allowed_module_tests;
#[path = "sidekick_lanes_tests/catalog_tests.rs"]
mod catalog_tests;
#[path = "sidekick_lanes_tests/module_caller.rs"]
mod module_caller;
#[path = "sidekick_lanes_tests/owner_end_tests.rs"]
mod owner_end_tests;
#[path = "sidekick_lanes_tests/preflight_recovery.rs"]
mod preflight_recovery;
#[path = "sidekick_lanes_tests/review_pins.rs"]
mod review_pins;
#[path = "sidekick_lanes_tests/worker_role_acceptance.rs"]
mod worker_role_acceptance;
#[path = "sidekick_lanes_tests/worker_roots.rs"]
mod worker_roots;

impl LaneRepo {
    fn new(subject: &str) -> Self {
        let repo = Self(prefrontal_test_support::ScratchDir::new(
            "sidekick-lane-backend",
        ));
        repo.git(&["init", "-q", "-b", "main"]);
        repo.git(&["config", "user.email", "test@example.invalid"]);
        repo.git(&["config", "user.name", "Lane Test"]);
        repo.write("a.rs", "/// original comment\nfn a() {}\n");
        repo.git(&["add", "."]);
        repo.git(&["commit", "-qm", subject]);
        repo
    }
    fn root(&self) -> PathBuf {
        self.0.path().canonicalize().unwrap()
    }
    fn worktree(&self, branch: &str) -> Self {
        let linked = Self(prefrontal_test_support::ScratchDir::new(
            "sidekick-lane-worktree",
        ));
        self.git(&[
            "worktree",
            "add",
            "-q",
            "-b",
            branch,
            &prefrontal_process::git_path(&linked.root()).to_string_lossy(),
        ]);
        linked
    }
    fn write(&self, path: &str, text: &str) {
        std::fs::write(self.root().join(path), text).unwrap();
    }
    fn git(&self, args: &[&str]) -> String {
        let mut command = prefrontal_process::native_git_command();
        command.current_dir(self.0.path()).args([
            "--no-optional-locks",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
        ]);
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("GIT_CONFIG") {
                command.env_remove(key);
            }
        }
        let output = command.args(args).output().unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().into()
    }
}

fn plain_reader_text(outcome: crate::tool_result_pages::ReaderOutcome) -> String {
    let crate::tool_result_pages::ReaderOutcome::Text(text) = outcome else {
        panic!("a small repository read must be text")
    };
    text
}

#[tokio::test]
async fn session_history_uses_its_binding_and_refuses_late_calls_after_revocation() {
    let caller = LaneRepo::new("caller-checkout-only");
    let alternate = LaneRepo::new("alternate-checkout-only");
    caller.write("facts.json", r#"{"checkout":"caller"}"#);
    alternate.write("facts.json", r#"{"checkout":"alternate"}"#);
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let manager = event.runtime();
    let (binding, _) = manager.sidekick_tools.bind(
        "sidekick-history".into(),
        alternate.root(),
        Lane::Explore,
        "sidekick-history-request".into(),
        1,
    );
    let text = manager
        .reader_tool_call(
            "alfonso:sidekick-history",
            &caller.root(),
            "git_history".into(),
            json!({"op":"log", "count":1}),
        )
        .await
        .unwrap();
    let text = plain_reader_text(text);
    assert!(text.contains("alternate-checkout-only"), "{text}");
    assert!(!text.contains("caller-checkout-only"), "{text}");
    let text = manager
        .reader_tool_call(
            "alfonso:sidekick-history",
            &caller.root(),
            "read_json".into(),
            json!({"path":"facts.json"}),
        )
        .await
        .unwrap();
    let text = plain_reader_text(text);
    assert!(text.contains("alternate"), "{text}");
    assert!(!text.contains("caller"), "{text}");
    drop(binding);
    let error = manager
        .reader_tool_call(
            "alfonso:sidekick-history",
            &caller.root(),
            "git_history".into(),
            json!({"op":"log", "count":1}),
        )
        .await
        .unwrap_err();
    let error = plain_reader_text(error);
    assert!(error.contains("read nothing"), "{error}");
}

#[tokio::test]
async fn ordinary_session_history_keeps_the_supplied_route_checkout() {
    let caller = LaneRepo::new("ordinary-route-checkout");
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let manager = event.runtime();
    let text = manager
        .reader_tool_call(
            "ordinary-history",
            &caller.root(),
            "git_history".into(),
            json!({"op":"log", "count":1}),
        )
        .await
        .unwrap();
    let text = plain_reader_text(text);
    assert!(text.contains("ordinary-route-checkout"), "{text}");
}

#[tokio::test]
async fn map_and_explore_history_refuse_other_checkouts_until_a_separate_task_binds_there() {
    let caller = LaneRepo::new("bound-checkout");
    let linked = caller.root().join("linked");
    caller.git(&[
        "worktree",
        "add",
        "-qb",
        "linked-reader",
        &prefrontal_process::git_path_str(linked.to_str().unwrap()),
    ]);
    std::fs::write(linked.join("a.rs"), "linked worktree bytes only\n").unwrap();
    let unrelated = LaneRepo::new("unrelated-checkout");
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let manager = event.runtime();
    for lane in [Lane::Map, Lane::Explore] {
        let session = format!("sidekick-{}-bound-history", lane.as_str());
        let (_binding, _) = manager.sidekick_tools.bind(
            session.clone(),
            caller.root(),
            lane,
            "sidekick-bound-history".into(),
            1,
        );
        for input in [
            json!({"op":"show", "rev":"WORKTREE", "path":linked.join("a.rs")}),
            json!({"op":"log", "paths":[linked.join("a.rs")]}),
            json!({"op":"log", "path":linked}),
            json!({"op":"show", "rev":"WORKTREE", "path":"linked/a.rs"}),
            json!({"op":"log", "paths":["a.rs", "linked/a.rs"]}),
            json!({"op":"show", "rev":"WORKTREE:linked/a.rs"}),
            json!({"op":"show", "rev":format!("WORKTREE:{}", linked.join("a.rs").display())}),
        ] {
            let error = manager
                .reader_tool_call(
                    &format!("alfonso:{session}"),
                    &caller.root(),
                    "git_history".into(),
                    input,
                )
                .await
                .unwrap_err();
            let error = plain_reader_text(error);
            assert!(
                error.contains("outside sidekick binding checkout"),
                "{error}"
            );
            assert!(error.contains("Read nothing"), "{error}");
            assert!(!error.contains("linked worktree bytes only"), "{error}");
        }
        let error = manager
            .reader_tool_call(
                &session,
                &caller.root(),
                "git_history".into(),
                json!({"op":"show", "rev":"WORKTREE", "path":unrelated.root().join("a.rs")}),
            )
            .await
            .unwrap_err();
        let error = plain_reader_text(error);
        assert!(error.contains("outside reader project"), "{error}");
    }
    let admission = Admission::new(
        &caller.root(),
        &[RosterEntry {
            name: "caller".into(),
            root: caller.root(),
        }],
        None,
    );
    let linked = admission.admit(linked.to_str()).unwrap();
    let (_binding, _) = manager.sidekick_tools.bind(
        "sidekick-linked-task".into(),
        linked.clone(),
        Lane::Explore,
        "sidekick-linked-task-request".into(),
        1,
    );
    let text = manager
        .reader_tool_call(
            "sidekick-linked-task",
            &caller.root(),
            "git_history".into(),
            json!({"op":"show", "rev":"WORKTREE", "path":"a.rs"}),
        )
        .await
        .unwrap();
    let text = plain_reader_text(text);
    assert!(text.contains("linked worktree bytes only"), "{text}");
    assert!(
        text.contains(&format!("Checkout: {}", linked.display())),
        "{text}"
    );
}

/// A session on a fetch plan submits through core's handler, and the run then
/// ends with empty text. The lane reads only a turn's reply text, so the
/// handler must leave the submit's arguments for the turn to hand over, or
/// every such task ends `no_submit`.
#[tokio::test]
async fn a_submit_through_core_is_handed_to_the_lane_once() {
    let repo = LaneRepo::new("submit-handoff");
    std::fs::write(repo.root().join("a.rs"), "one\ntwo\nthree\n").unwrap();
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let manager = event.runtime();
    for lane in [Lane::Map, Lane::Explore] {
        let session = format!("sidekick-{}-submit-handoff", lane.as_str());
        let (_binding, tools) = manager.sidekick_tools.bind(
            session.clone(),
            repo.root(),
            lane,
            "sidekick-submit-handoff".into(),
            1,
        );
        assert!(tools.take_submitted().is_none());
        let arguments =
            json!({"ranges":[{"path":"a.rs","start_line":1,"end_line":2,"why":"the lines"}]});
        let _ = manager
            .sidekick_map_submit_call(&format!("alfonso:{session}"), arguments.clone())
            .await;
        assert_eq!(tools.take_submitted(), Some(arguments), "{}", lane.as_str());
        assert!(tools.take_submitted().is_none(), "handed over once");
    }
}

#[tokio::test]
async fn unregistered_missing_and_subdirectory_roots_are_refused_before_sessions_start() {
    let caller = LaneRepo::new("caller");
    let unregistered = LaneRepo::new("unregistered");
    std::fs::create_dir(caller.root().join("sub")).unwrap();
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "must not run");
    *event.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}], "capabilities":["plans", "delivery_order"]});
    let manager = event.runtime();
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![(
            caller.root(),
            "caller",
            "workspace",
        )])));
    let tasks = [
        unregistered.root(),
        caller.root().join("sub"),
        caller.root().join("missing"),
    ]
    .into_iter()
    .flat_map(|root| {
        [
            Task::Map {
                map: "map".into(),
                root: Some(root.display().to_string()),
            },
            Task::Explore {
                explore: "explore".into(),
                root: Some(root.display().to_string()),
            },
        ]
    })
    .collect();
    let (call, stop) = backend_call(&manager, caller.root(), tasks);
    let backend = test_backend(manager.clone(), &call, stop);
    let outcome = run_lanes(&backend, call.request.clone(), LEAD_LIMITS).await;
    let LeadOutcome::Partial { text, report } = outcome else {
        panic!("expected root refusals: {}", outcome.text())
    };
    assert_eq!(
        text.matches("Refused (root_not_admitted):").count(),
        3,
        "{text}"
    );
    assert_eq!(report.lanes.len(), 6);
    assert!(report
        .lanes
        .iter()
        .all(|lane| lane.report.sessions_opened == 0));
    assert!(manager
        .store
        .agent_sidekick_sessions(&call.request_id)
        .unwrap()
        .is_empty());
    assert_eq!(event.count("session.open"), 0);
    assert_eq!(event.count("session.send"), 0);
}

#[test]
fn admission_preserves_worktree_bindings_and_distinguishes_permanent_root_refusals() {
    let caller = LaneRepo::new("caller");
    let linked = caller.worktree("linked");
    let unregistered = LaneRepo::new("unregistered");
    let subdirectory = caller.root().join("sub");
    std::fs::create_dir(&subdirectory).unwrap();
    let admission = Admission::new(
        &caller.root(),
        &[RosterEntry {
            name: "caller".into(),
            root: caller.root(),
        }],
        None,
    );
    assert_eq!(admission.admit(linked.root().to_str()), Ok(linked.root()));
    assert_eq!(
        admission.admit(Some("relative")),
        Err(AdmissionRefusal::InvalidDirectory)
    );
    assert_eq!(
        admission.admit(caller.root().join("missing").to_str()),
        Err(AdmissionRefusal::InvalidDirectory)
    );
    let reason = admission.admit(subdirectory.to_str()).unwrap_err();
    assert_eq!(
        reason,
        AdmissionRefusal::Subdirectory {
            checkout: caller.root()
        }
    );
    assert_eq!(reason.code(), "root_not_admitted");
    let text = root_refusal_text(&subdirectory, &caller.root(), &[], &reason);
    assert!(
        text.contains("is a folder inside a checkout, not a checkout root"),
        "{text}"
    );
    assert!(!text.contains("register"), "{text}");
    let reason = admission.admit(unregistered.root().to_str()).unwrap_err();
    let AdmissionRefusal::NotInRoster { checkout, primary } = &reason else {
        panic!("expected an out-of-roster refusal: {reason:?}");
    };
    assert!(prefrontal_process::paths_equal(
        checkout,
        &unregistered.root()
    ));
    assert!(prefrontal_process::paths_equal(
        primary,
        &unregistered.root()
    ));
    assert_eq!(reason.code(), "root_not_admitted");
    let text = root_refusal_text(&unregistered.root(), &caller.root(), &[], &reason);
    assert!(text.contains("ck projects register"), "{text}");
}

#[test]
fn admission_rechecks_directory_created_as_worktree_after_a_negative_lookup() {
    let caller = LaneRepo::new("caller");
    let linked = prefrontal_test_support::ScratchDir::new("sidekick-late-worktree");
    let path = linked.path().canonicalize().unwrap();
    let admission = Admission::new(
        &caller.root(),
        &[RosterEntry {
            name: "caller".into(),
            root: caller.root(),
        }],
        None,
    );
    assert_eq!(
        admission.admit(path.to_str()),
        Err(AdmissionRefusal::NotCheckout)
    );
    caller.git(&[
        "worktree",
        "add",
        "-q",
        "-b",
        "late-worktree",
        &prefrontal_process::git_path_str(path.to_str().unwrap()),
    ]);
    assert_eq!(admission.admit(path.to_str()), Ok(path));
}

#[tokio::test]
async fn checkout_timeout_refusal_is_retryable_and_never_registration_advice() {
    let caller = LaneRepo::new("caller");
    let linked = caller.worktree("linked");
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "must not run");
    let manager = event.runtime();
    let admission = Admission::with_resolver(
        &caller.root(),
        &[RosterEntry {
            name: "caller".into(),
            root: caller.root(),
        }],
        None,
        Arc::new(Mutex::new(CheckoutResolver::default())),
        std::time::Instant::now(),
    );
    let reason = admission.admit(linked.root().to_str()).unwrap_err();
    assert!(
        matches!(&reason, AdmissionRefusal::CheckoutLookupFailed(cause) if cause.contains("deadline")),
        "{reason:?}"
    );
    let refusal = manager
        .sidekick_root_refusal(&caller.root(), &linked.root(), reason)
        .await;
    assert!(
        refusal
            .text
            .starts_with("Refused (root_lookup_unavailable):"),
        "{}",
        refusal.text
    );
    assert!(refusal.text.contains("deadline"), "{}", refusal.text);
    assert!(
        refusal
            .text
            .contains("Nothing was read; try again in a moment."),
        "{}",
        refusal.text
    );
    assert!(!refusal.text.contains("register"), "{}", refusal.text);
    assert_eq!(event.count("session.open"), 0);
    assert_eq!(event.count("session.send"), 0);
}

#[tokio::test]
async fn linked_worktree_refusal_diagnostics_use_the_registered_primary() {
    let caller = LaneRepo::new("caller");
    let linked = caller.worktree("linked");
    let outsider = LaneRepo::new("outsider");
    let outside_linked = outsider.worktree("outside-linked");
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "must not run");
    let manager = event.runtime();
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![
            (caller.root(), "caller", "workspace"),
            (outsider.root(), "outsider", "elsewhere"),
        ])));
    // A stale roster can miss a registered checkout, but that does not mean
    // that its linked worktree needs to be registered again.
    let admission = Admission::new(&caller.root(), &[], None);
    for (root, expected) in [
        (linked.root(), "didn't include it just now"),
        (outside_linked.root(), "workspace elsewhere"),
    ] {
        let reason = admission.admit(root.to_str()).unwrap_err();
        let refusal = manager
            .sidekick_root_refusal(&caller.root(), &root, reason)
            .await;
        assert!(
            refusal.text.starts_with("Refused (root_not_admitted):"),
            "{}",
            refusal.text
        );
        assert!(refusal.text.contains(expected), "{}", refusal.text);
        assert!(
            !refusal.text.contains("ck projects register"),
            "{}",
            refusal.text
        );
        assert!(
            !refusal.text.contains("isn't a registered checkout"),
            "{}",
            refusal.text
        );
    }
}

#[tokio::test]
async fn registry_outage_is_retryable_before_sessions_start() {
    let caller = LaneRepo::new("caller");
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "must not run");
    let manager = event.runtime();
    let task = Task::Explore {
        explore: "read caller".into(),
        root: Some(caller.root().display().to_string()),
    };
    let (call, stop) = backend_call(&manager, caller.root(), vec![task.clone()]);
    let backend = test_backend(manager, &call, stop);
    let mut context = TaskContext {
        position: 1,
        task,
        binding: caller.root(),
        limits: LEAD_LIMITS,
    };
    let refusal = backend.admit_task(&mut context).await.unwrap_err();
    assert!(
        refusal
            .text
            .starts_with("Refused (root_lookup_unavailable):"),
        "{}",
        refusal.text
    );
    assert!(
        refusal.text.contains("project registry"),
        "{}",
        refusal.text
    );
    assert!(
        refusal
            .text
            .contains("Nothing was read; try again in a moment."),
        "{}",
        refusal.text
    );
    assert_eq!(event.count("session.send"), 0);
}

fn backend_call(
    manager: &Arc<ManagerRuntime>,
    root: PathBuf,
    tasks: Vec<Task>,
) -> (SidekickCall, Arc<tokio::sync::watch::Sender<bool>>) {
    if tasks.iter().any(|task| matches!(task, Task::Review { .. })) {
        bind_caller_scope(manager, "backend-caller");
    }
    let id = format!("sk_backend_{}", mint_uuid_like().replace('-', ""));
    manager
        .store
        .record_agent_sidekick_work(&id, "backend-agent", "backend test", now_ms())
        .unwrap();
    let (stop, cancellation) = tokio::sync::watch::channel(false);
    let call = SidekickCall {
        progress: SidekickProgress::new(&id, "backend-caller"),
        module: None,
        review_inputs: Default::default(),
        request_id: id,
        request: LaneRequest {
            tasks,
            caller_directory: root,
            today: "2026-10-25".into(),
        },
        caller_session: "backend-caller".into(),
        cancellation,
    };
    (call, Arc::new(stop))
}

fn test_backend(
    manager: Arc<ManagerRuntime>,
    call: &SidekickCall,
    stop: Arc<tokio::sync::watch::Sender<bool>>,
) -> BrocaLanesBackend {
    BrocaLanesBackend::new(
        manager,
        call,
        call.request_id.clone(),
        ToolModules::Fixed(Vec::new()),
        stop,
    )
}

struct LaneProjects(Vec<(PathBuf, &'static str, &'static str)>);
impl crate::projects_consumer::ProjectsConsumer for LaneProjects {
    fn is_connected(&self) -> bool {
        true
    }

    fn resolve<'a>(
        &'a self,
        _: &'a str,
    ) -> futures_util::future::BoxFuture<'a, Option<crate::projects_consumer::ProjectsResolveResult>>
    {
        Box::pin(async { None })
    }
    fn enumerate(
        &self,
    ) -> futures_util::future::BoxFuture<
        '_,
        Result<
            crate::projects_consumer::ProjectsEnumerateResult,
            crate::projects_consumer::UnavailableCause,
        >,
    > {
        use crate::projects_consumer::*;
        Box::pin(async move {
            let mut projects: Vec<EnumeratedProject> = Vec::new();
            for (root, name, workspace) in &self.0 {
                let root = root.display().to_string();
                let record = crate::task_lifecycle::launch_admission::tests::fixture_root_record(
                    root.clone(),
                    *name != "unapproved",
                );
                if let Some(project) = projects.iter_mut().find(|project| {
                    project.project_id == *name
                        && project.workspace_id.as_deref() == Some(*workspace)
                }) {
                    project.roots.push(root);
                    project.root_records.as_mut().unwrap().push(record);
                } else {
                    projects.push(EnumeratedProject {
                        rootless: false,
                        project_id: (*name).into(),
                        name: (*name).into(),
                        workspace_id: Some((*workspace).into()),
                        roots: vec![root],
                        root_records: Some(vec![record]),
                        implicit: false,
                        ref_kind: "registered".into(),
                        device_fingerprint: None,
                        last_route_activity_ms: None,
                    });
                }
            }
            Ok(ProjectsEnumerateResult {
                workspaces: Vec::new(),
                generation: 1,
                projects,
            })
        })
    }
}

#[tokio::test]
async fn registry_admission_binds_siblings_and_mason_worktrees_but_prose_never_rebinds() {
    let caller = LaneRepo::new("caller");
    let sibling = LaneRepo::new("registered-sibling");
    let outsider = LaneRepo::new("other-workspace");
    let scratch = prefrontal_test_support::ScratchDir::new("sidekick-registry-worktrees");
    let mason = scratch.path().join("mason");
    let linked = scratch.path().join("linked-sibling");
    caller.git(&[
        "worktree",
        "add",
        "-qb",
        "mason",
        &prefrontal_process::git_path_str(mason.to_str().unwrap()),
    ]);
    sibling.git(&[
        "worktree",
        "add",
        "-qb",
        "linked",
        &prefrontal_process::git_path_str(linked.to_str().unwrap()),
    ]);
    std::fs::create_dir(mason.join("sub")).unwrap();
    std::fs::create_dir(sibling.root().join("sub")).unwrap();
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "answer without citations");
    *event.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}], "capabilities":["plans", "delivery_order"]});
    let routing = Arc::new(BackendRouting::default());
    let manager = routed_manager(&event, routing);
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![
            (caller.root(), "caller", "workspace"),
            (sibling.root(), "sibling", "workspace"),
            (outsider.root(), "outsider", "elsewhere"),
        ])));
    let tasks = vec![
        Task::Explore {
            explore: "sibling".into(),
            root: Some(sibling.root().display().to_string()),
        },
        Task::Map {
            map: "linked sibling".into(),
            root: Some(linked.display().to_string()),
        },
        Task::Explore {
            explore: "mason checkout".into(),
            root: Some(mason.display().to_string()),
        },
        Task::Map {
            map: format!("Read {}", sibling.root().display()),
            root: None,
        },
        Task::Explore {
            explore: "outside workspace".into(),
            root: Some(outsider.root().display().to_string()),
        },
        Task::Map {
            map: "subdirectory".into(),
            root: Some(sibling.root().join("sub").display().to_string()),
        },
    ];
    let (call, stop) = backend_call(&manager, mason.join("sub"), tasks);
    let backend = test_backend(manager.clone(), &call, stop);
    let binding = CheckoutResolver::default()
        .binding(
            &call.request.caller_directory,
            std::time::Instant::now() + Duration::from_secs(20),
        )
        .unwrap();
    let mut bindings = Vec::new();
    let mut refusals = Vec::new();
    for (index, task) in call.request.tasks.iter().cloned().enumerate() {
        let mut context = TaskContext {
            position: index + 1,
            task,
            binding: binding.clone(),
            limits: LEAD_LIMITS,
        };
        match backend.admit_task(&mut context).await {
            Ok(()) => bindings.push((context.position, context.binding)),
            Err(refusal) => {
                assert!(
                    refusal.text.starts_with("Refused (root_not_admitted):"),
                    "{}",
                    refusal.text
                );
                refusals.push(context.position);
                let result = backend.run_task(context).await;
                assert!(
                    result.text.starts_with("Refused (root_not_admitted):"),
                    "{}",
                    result.text
                );
            }
        }
    }
    assert_eq!(refusals, vec![5, 6]);
    assert_eq!(
        bindings,
        vec![
            (1, sibling.root()),
            (2, linked.canonicalize().unwrap()),
            (3, mason.canonicalize().unwrap()),
            (4, mason.canonicalize().unwrap()),
        ]
    );
    assert_eq!(
        manager
            .store
            .agent_sidekick_sessions(&call.request_id)
            .unwrap()
            .len(),
        0
    );
    assert_eq!(event.count("session.send"), 0);
}

/// A task rooted at a sibling checkout of the caller's workspace reads that
/// checkout and its citations pass; a checkout of another workspace is refused
/// by name. A root-less task refused a path in the sibling is told to resend
/// with that root; a path in another workspace gets no such note.
#[tokio::test]
async fn a_sibling_checkout_root_reads_and_cites_while_another_workspace_is_refused_by_name() {
    let caller = LaneRepo::new("caller");
    let sibling = LaneRepo::new("sibling");
    let outsider = LaneRepo::new("other-workspace");
    sibling.write("facts.json", "{\n  \"checkout\": \"sibling\"\n}\n");
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![
            (caller.root(), "caller", "workspace"),
            (sibling.root(), "sibling", "workspace"),
            (outsider.root(), "outsider", "elsewhere"),
        ])));
    let tasks = vec![
        Task::Explore {
            explore: "What does the sibling's facts file name?".into(),
            root: Some(sibling.root().display().to_string()),
        },
        Task::Explore {
            explore: "outside the workspace".into(),
            root: Some(outsider.root().display().to_string()),
        },
    ];
    let (call, stop) = backend_call(&manager, caller.root(), tasks);
    let backend = test_backend(manager.clone(), &call, stop);
    let context = |position: usize| TaskContext {
        position,
        task: call.request.tasks[position - 1].clone(),
        binding: caller.root(),
        limits: LEAD_LIMITS,
    };

    let mut first = context(1);
    backend.admit_task(&mut first).await.unwrap();
    assert_eq!(first.binding, sibling.root());
    let (_binding, _) = manager.sidekick_tools.bind(
        "sidekick-sibling-reader".into(),
        first.binding.clone(),
        Lane::Explore,
        call.request_id.clone(),
        1,
    );
    let input = json!({"path":"facts.json"});
    let text = manager
        .reader_tool_call(
            "alfonso:sidekick-sibling-reader",
            &caller.root(),
            "read_json".into(),
            input.clone(),
        )
        .await
        .unwrap();
    let text = plain_reader_text(text);
    assert!(text.contains("\"checkout\": \"sibling\""), "{text}");
    let reads = crate::sidekick::lanes::reads::from_calls(
        &first.binding,
        [("read_json", &input, text.as_str())],
    );
    let answer = "The facts file names the sibling checkout at facts.json:2.";
    assert!(
        crate::sidekick::lanes::citations::check(answer, &first.binding, &reads).is_empty(),
        "{reads:?}"
    );
    // The same citation against the caller's checkout was never read.
    assert!(!crate::sidekick::lanes::citations::check(
        &format!("{}:2", caller.root().join("facts.json").display()),
        &first.binding,
        &reads
    )
    .is_empty());

    let mut second = context(2);
    let refusal = backend.admit_task(&mut second).await.unwrap_err();
    assert_eq!(
        refusal.text,
        format!(
            "Refused (root_not_admitted): {} is not a checkout this call may read: its project outsider is in workspace elsewhere, and a sidekick reads only checkouts in the caller's workspace.",
            outsider.root().display()
        )
    );

    let note = backend
        .root_hint(
            &caller.root(),
            &[
                sibling.root().join("facts.json"),
                outsider.root().join("a.rs"),
                caller.root().join("a.rs"),
            ],
        )
        .await
        .expect("a refused sibling path names its checkout");
    assert!(
        note.contains(&format!(
            "Resend the task with root: \"{}\"",
            sibling.root().display()
        )),
        "{note}"
    );
    assert!(note.contains("registered checkout"), "{note}");
    assert!(
        !note.contains(&outsider.root().display().to_string()),
        "{note}"
    );
    assert_eq!(note.lines().count(), 1, "{note}");
    assert_eq!(
        backend
            .root_hint(&caller.root(), &[outsider.root().join("a.rs")])
            .await,
        None
    );
}

#[cfg(unix)]
#[tokio::test]
async fn reader_uses_its_worktree_when_relative_path_starts_with_a_registered_root_name() {
    let caller = LaneRepo::new("caller");
    let sibling = LaneRepo::new("sibling");
    let container = prefrontal_test_support::ScratchDir::new("sidekick-worktree-container");
    let container_path = container.path().canonicalize().unwrap();
    let root = container_path.join("worker");
    caller.git(&["worktree", "add", "-qb", "worker", root.to_str().unwrap()]);
    let sibling_root = sibling.root();
    let sibling_name = sibling_root.file_name().unwrap().to_str().unwrap();
    std::os::unix::fs::symlink(&sibling_root, container_path.join(sibling_name)).unwrap();
    let relative = format!("{sibling_name}/facts.json");
    std::fs::create_dir(root.join(sibling_name)).unwrap();
    std::fs::write(root.join(&relative), r#"{"checkout":"worktree"}"#).unwrap();
    sibling.write("facts.json", r#"{"checkout":"sibling"}"#);
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![
            (caller.root(), "project", "workspace"),
            (sibling_root.clone(), "project", "workspace"),
        ])));
    let task = Task::Explore {
        explore: format!("Read {relative}"),
        root: None,
    };
    let (call, stop) = backend_call(&manager, root.clone(), vec![task.clone()]);
    let backend = test_backend(manager.clone(), &call, stop);
    let mut context = TaskContext {
        position: 1,
        task,
        binding: root.clone(),
        limits: LEAD_LIMITS,
    };
    backend.admit_task(&mut context).await.unwrap();
    assert_eq!(context.binding, root);
    let session = "sidekick-worktree-reader";
    let (_binding, _) = manager.sidekick_tools.bind(
        session.into(),
        context.binding,
        Lane::Explore,
        call.request_id.clone(),
        1,
    );
    let read = manager
        .reader_tool_call(
            session,
            &caller.root(),
            "read_json".into(),
            json!({"path": relative}),
        )
        .await
        .unwrap();
    let text = plain_reader_text(read);
    assert!(text.contains(r#"{"checkout":"worktree"}"#), "{text}");

    let outside = container_path.join(&relative);
    assert_eq!(
        outside.canonicalize().unwrap(),
        sibling_root.join("facts.json")
    );
    let sibling_hint = format!("Resend the task with root: \"{}\"", sibling_root.display());
    let local_hint = format!("This checkout also has `{relative}`");
    for path in [outside.display().to_string(), format!("../{relative}")] {
        let input = json!({"path": path});
        let outcome = manager
            .reader_tool_call(session, &caller.root(), "read_json".into(), input.clone())
            .await;
        assert!(outcome.is_err(), "{input}");
        let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({
            "history_version":1,"incarnation":"reader","lineage_state":{},"messages":[
                {"ordinal":1,"mid":"m1","message":{"role":"assistant","content":[
                    {"type":"tool_call","tool_call_id":"escape","tool_name":"read_json","input":input}
                ]}},
                {"ordinal":2,"mid":"m2","message":{"role":"tool","content":[
                    {"type":"tool_result","tool_call_id":"escape","is_error":true,"output":{"kind":"error"}}
                ]}}
            ]
        })).unwrap();
        let refused = crate::sidekick::lanes::reads::refused_paths(&root, &page);
        let note = backend.root_hint(&root, &refused).await.unwrap();
        assert!(note.contains(&sibling_hint), "{note}");
        assert!(note.contains(&local_hint), "{note}");
    }

    std::fs::remove_file(root.join(&relative)).unwrap();
    std::os::unix::fs::symlink(sibling_root.join("facts.json"), root.join(&relative)).unwrap();
    let note = backend.root_hint(&root, &[outside]).await.unwrap();
    assert!(note.contains(&sibling_hint), "{note}");
    assert!(!note.contains(&local_hint), "{note}");
}

#[tokio::test]
async fn a_sibling_checkout_map_excerpts_the_file_its_reader_sees() {
    let caller = LaneRepo::new("caller");
    let sibling = LaneRepo::new("sibling");
    caller.write("facts.json", "{\"checkout\": \"caller\"}\n");
    sibling.write(
        "facts.json",
        "{\n  \"kind\": \"fixture\",\n  \"checkout\": \"sibling\"\n}\n",
    );
    let event = sidekick_event_runner(Duration::ZERO, Duration::from_secs(1), "");
    *event.description.lock().unwrap() = plans_description();
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![
            (caller.root(), "caller", "workspace"),
            (sibling.root(), "sibling", "workspace"),
        ])));
    let (call, stop) = backend_call(
        &manager,
        caller.root(),
        vec![Task::Map {
            map: "Show the checkout identity".into(),
            root: Some(sibling.root().display().to_string()),
        }],
    );
    bind_caller_scope(&manager, &call.caller_session);
    let backend = BrocaLanesBackend::new(
        manager.clone(),
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(reader_modules(false, false)),
        stop,
    );
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let submit =
        async {
            while event.count("session.send") == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let sessions = manager
                .store
                .agent_sidekick_sessions(&call.request_id)
                .unwrap();
            let session = &sessions[0].session_id;
            let read = manager
                .reader_tool_call(
                    session,
                    &caller.root(),
                    "read_json".into(),
                    json!({"path":"facts.json"}),
                )
                .await
                .unwrap();
            let read = plain_reader_text(read);
            assert!(read.contains("3:   \"checkout\": \"sibling\""), "{read}");
            manager.sidekick_map_submit_call(session, json!({"ranges": [
            {"path":"facts.json", "start_line":3, "end_line":3, "why":"checkout identity"}
        ]})).await.unwrap()
        };
    let (outcome, direct) = tokio::join!(
        run_lanes(&backend, call.request.clone(), LEAD_LIMITS),
        tokio::time::timeout(Duration::from_secs(1), submit),
    );
    assert!(
        matches!(outcome, LeadOutcome::Completed { .. }),
        "{}",
        outcome.text()
    );
    let excerpt = "facts.json:3-3\n  \"checkout\": \"sibling\"\n";
    direct.expect("submit before the test runner finishes");
    assert!(outcome.text().contains(excerpt), "{}", outcome.text());
}

#[tokio::test]
async fn review_roots_resolve_sibling_commits_ranges_and_changed_text() {
    let caller = LaneRepo::new("caller");
    let sibling = LaneRepo::new("sibling");
    let base = sibling.git(&["rev-parse", "HEAD"]);
    sibling.write("a.rs", "// Sibling prose.\nfn a() {}\n");
    sibling.git(&["add", "a.rs"]);
    sibling.git(&["commit", "-qm", "sibling comment"]);
    let revision = sibling.git(&["rev-parse", "HEAD"]);
    assert!(crate::git_input::resolve_treeish(&caller.root(), &revision).is_err());
    sibling.write("other.rs", "// Outside the named files.\nfn other() {}\n");
    sibling.git(&["add", "other.rs"]);
    sibling.git(&["commit", "-qm", "unrelated comment"]);
    let range = format!("{base}..HEAD");
    sibling.write(
        "a.rs",
        "// Sibling prose. Staged.\nfn a() { let staged = 1; }\n",
    );
    sibling.git(&["add", "a.rs"]);
    sibling.write(
        "a.rs",
        "// Sibling prose. Unstaged.\nfn a() { let unstaged = 2; }\n",
    );
    caller.write("a.rs", "// Caller prose.\nfn a() {}\n");
    caller.git(&["add", "a.rs"]);
    let reply = json!({"flags": [
        {"path": "a.rs", "line": 1, "quote": "Sibling prose.", "reason": "Unclear."},
        {"path": "a.rs", "line": 1, "quote": "Caller prose.", "reason": "Unclear."}
    ]});
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, &reply.to_string());
    *event.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}], "capabilities":["plans", "delivery_order"]});
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![
            (caller.root(), "caller", "workspace"),
            (sibling.root(), "sibling", "workspace"),
        ])));
    let tasks = [revision.as_str(), range.as_str(), "staged", "uncommitted"]
        .into_iter()
        .map(|target| {
            serde_json::from_value(json!({
                "review": target,
                "files": ["a.rs"],
                "root": sibling.root()
            }))
            .unwrap()
        })
        .chain([review_task()])
        .collect();
    let (call, stop) = backend_call(&manager, caller.root(), tasks);
    let backend = test_backend(manager.clone(), &call, stop);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let outcome = run_lanes(&backend, call.request.clone(), LEAD_LIMITS).await;
    let LeadOutcome::Completed { report, .. } = &outcome else {
        panic!("{}", outcome.text())
    };
    assert_eq!(report.lanes.len(), 5);
    for (index, lane) in report.lanes.iter().enumerate() {
        let expected = if index == 4 {
            "Caller prose."
        } else {
            "Sibling prose."
        };
        assert_eq!(lane.report.flags.len(), 1, "{outcome:?}");
        assert_eq!(lane.report.flags[0].quote, expected);
        assert_eq!(lane.report.dropped_flags, 1);
        assert_eq!(lane.report.coverage.len(), 1);
        assert_eq!(lane.report.coverage[0].path, "a.rs");
        assert_eq!(lane.report.sessions_opened, 1);
    }
    for lane in &report.lanes[..2] {
        assert_eq!(lane.report.commits.len(), 1);
        assert_eq!(lane.report.commits[0].revision, revision);
        assert!(lane.report.commits[0].reviewed);
    }
    let sessions = backend.shared.opened.lock().unwrap();
    assert_eq!(sessions.len(), 5);
    for session in sessions.iter() {
        assert_eq!(
            session.root,
            if session.task == 5 {
                caller.root()
            } else {
                sibling.root()
            }
        );
    }
}

#[tokio::test]
async fn review_linked_worktree_head_unknown_ref_and_missing_root() {
    let primary = LaneRepo::new("base");
    let linked = primary.worktree("linked-topic");
    linked.write("a.rs", "// Linked change.\nfn a() {}\n");
    linked.git(&["add", "a.rs"]);
    linked.git(&["commit", "-qm", "linked change"]);
    let linked_head = linked.git(&["rev-parse", "HEAD"]);
    primary.write("a.rs", "// Primary change.\nfn a() {}\n");
    primary.git(&["add", "a.rs"]);
    primary.git(&["commit", "-qm", "primary change"]);
    assert_ne!(linked_head, primary.git(&["rev-parse", "HEAD"]));

    let event = sidekick_event_runner(
        Duration::ZERO,
        Duration::ZERO,
        &json!({"flags": []}).to_string(),
    );
    *event.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}], "capabilities":["plans", "delivery_order"]});
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![(
            primary.root(),
            "primary",
            "workspace",
        )])));
    let missing = linked.root().join("missing");
    let tasks = [
        json!({"review":"HEAD", "files":["a.rs"], "root":linked.root()}),
        json!({"review":"unknown-ref-for-review", "root":linked.root()}),
        json!({"review":"HEAD", "root":missing}),
    ]
    .into_iter()
    .map(|task| serde_json::from_value(task).unwrap())
    .collect();
    let (call, stop) = backend_call(&manager, primary.root(), tasks);
    let backend = test_backend(manager, &call, stop);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let outcome = run_lanes(&backend, call.request.clone(), LEAD_LIMITS).await;
    let lanes = &outcome.report().lanes;
    assert_eq!(lanes.len(), 3);
    assert!(lanes[0].answered, "{}", lanes[0].text);
    assert_eq!(lanes[0].report.commits.len(), 1);
    assert_eq!(lanes[0].report.commits[0].revision, linked_head);
    assert!(lanes[0].report.commits[0].reviewed);
    assert!(
        lanes[1]
            .text
            .starts_with("Refused (review_target_unresolved):"),
        "{}",
        lanes[1].text
    );
    assert!(
        lanes[1].text.contains("unknown-ref-for-review"),
        "{}",
        lanes[1].text
    );
    assert!(
        lanes[2].text.starts_with("Refused (root_not_admitted):"),
        "{}",
        lanes[2].text
    );
    assert!(
        lanes[2].text.contains(&missing.display().to_string()),
        "{}",
        lanes[2].text
    );
}

#[tokio::test]
async fn review_worktree_roots_pin_symbols_and_capture_own_index_and_files() {
    let primary = LaneRepo::new("shared base");
    let base = primary.git(&["rev-parse", "HEAD"]);
    let linked = primary.worktree("topic");
    linked.write("a.rs", "// Worktree committed prose.\nfn a() {}\n");
    linked.git(&["add", "a.rs"]);
    linked.git(&["commit", "-qm", "worktree comment"]);
    let revision = linked.git(&["rev-parse", "HEAD"]);
    primary.write("a.rs", "// Primary committed prose.\nfn a() {}\n");
    primary.git(&["add", "a.rs"]);
    primary.git(&["commit", "-qm", "primary comment"]);
    let primary_revision = primary.git(&["rev-parse", "HEAD"]);
    assert_ne!(revision, primary_revision);
    for (repo, staged, unstaged) in [
        (&primary, "Primary staged prose.", "Primary unstaged prose."),
        (
            &linked,
            "Worktree staged prose.",
            "Worktree unstaged prose.",
        ),
    ] {
        repo.write("a.rs", &format!("// {staged}\nfn a() {{}}\n"));
        repo.git(&["add", "a.rs"]);
        repo.write("a.rs", &format!("// {unstaged}\nfn a() {{}}\n"));
    }
    let quotes = [
        "Worktree committed prose.",
        "original comment",
        "Worktree staged prose.",
        "Worktree unstaged prose.",
        "Primary committed prose.",
        "Primary staged prose.",
        "Primary unstaged prose.",
    ];
    let flags: Vec<_> = quotes
        .iter()
        .map(|quote| json!({"path":"a.rs", "line":1, "quote":quote, "reason":"Unclear."}))
        .collect();
    let event = sidekick_event_runner(
        Duration::ZERO,
        Duration::ZERO,
        &json!({"flags":flags}).to_string(),
    );
    *event.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}], "capabilities":["plans", "delivery_order"]});
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![(
            primary.root(),
            "primary",
            "workspace",
        )])));
    let targets = [
        "HEAD",
        "HEAD~1",
        "main..HEAD",
        "topic",
        "staged",
        "uncommitted",
    ];
    let tasks = targets
        .iter()
        .map(|target| {
            serde_json::from_value(json!({
                "review":target, "files":["a.rs"], "root":linked.root()
            }))
            .unwrap()
        })
        .collect();
    let (call, stop) = backend_call(&manager, primary.root(), tasks);
    let backend = test_backend(manager.clone(), &call, stop);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let outcome = run_lanes(&backend, call.request.clone(), LEAD_LIMITS).await;
    let LeadOutcome::Completed { report, .. } = &outcome else {
        panic!("{}", outcome.text())
    };
    let expected_quotes = [
        quotes[0], quotes[1], quotes[0], quotes[0], quotes[2], quotes[3],
    ];
    assert_eq!(report.lanes.len(), targets.len());
    for (index, lane) in report.lanes.iter().enumerate() {
        assert_eq!(lane.report.flags.len(), 1, "{outcome:?}");
        assert_eq!(lane.report.flags[0].quote, expected_quotes[index]);
        assert_eq!(lane.report.dropped_flags, quotes.len() - 1);
        assert_eq!(lane.report.sessions_opened, 1);
        if index < 4 {
            let expected_revision = if index == 1 { &base } else { &revision };
            assert_eq!(lane.report.commits.len(), 1);
            assert_eq!(&lane.report.commits[0].revision, expected_revision);
            assert!(lane.report.commits[0].reviewed);
        }
    }
    let sessions = backend.shared.opened.lock().unwrap();
    assert_eq!(sessions.len(), targets.len());
    assert!(sessions.iter().all(|session| session.root == linked.root()));
    let short = |sha: &str| sha[..9].to_owned();
    let subjects = [
        format!("HEAD ({})", short(&revision)),
        format!("HEAD~1 ({})", short(&base)),
        format!(
            "main..HEAD ({}..{})",
            short(&primary_revision),
            short(&revision)
        ),
        format!("topic ({})", short(&revision)),
        "the staged changes".into(),
        "the uncommitted changes".into(),
    ];
    for (lane, subject) in report.lanes.iter().zip(subjects) {
        let prefix = format!(
            "Comment review of {subject} in {}:",
            linked.root().display()
        );
        assert!(lane.text.starts_with(&prefix), "{}", lane.text);
    }
}

#[tokio::test]
async fn head_review_range_resolves_in_linked_worktree_of_caller_repo() {
    use crate::manager_runtime::sidekick_tool::{
        SidekickCallerKind, SidekickToolCaller, SidekickToolReply,
    };

    let caller = LaneRepo::new("shared base");
    let linked = caller.worktree("topic");
    let mut ranges = Vec::new();
    for (repo, prose) in [(&linked, "Worktree"), (&caller, "Caller")] {
        repo.git(&["commit", "--allow-empty", "-qm", &format!("{prose} parent")]);
        let parent = repo.git(&["rev-parse", "HEAD"]);
        repo.write(
            "a.rs",
            &format!("// {prose} committed prose.\nfn a() {{}}\n"),
        );
        repo.git(&["commit", "-qam", &format!("{prose} tip")]);
        let tip = repo.git(&["rev-parse", "HEAD"]);
        ranges.push(format!("{}..{}", &parent[..9], &tip[..9]));
    }
    assert_ne!(ranges[0], ranges[1]);
    linked.write("a.rs", "// Worktree disk prose.\nfn a() {}\n");
    caller.write("a.rs", "// Caller disk prose.\nfn a() {}\n");

    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, r#"{"flags":[]}"#);
    *event.description.lock().unwrap() = plans_description();
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    let session = "head-review-worktree";
    manager
        .store
        .register_inbox_test_head("review-head", "broca", session)
        .unwrap();
    manager
        .store
        .register_head_session_scope("review-head", now_ms())
        .unwrap();
    manager
        .shared_projects_consumer()
        .store(Arc::new(LaneProjects(vec![(
            caller.root(),
            "caller",
            "workspace",
        )])));
    let reply = manager
        .serve_sidekick_tool(
            json!({"tasks":[
                {"review":"HEAD~1..HEAD", "root":linked.root()},
                {"review":"uncommitted", "root":linked.root()},
                {"review":"HEAD~1..HEAD"}
            ]}),
            SidekickToolCaller {
                attribution_project_id: None,
                kind: SidekickCallerKind::Head,
                session: session.into(),
                harness: "broca".into(),
                directory: caller.root(),
                checkout: Some(caller.root()),
                call_key: None,
                worker_call: None,
            },
            std::future::pending(),
        )
        .await;
    let SidekickToolReply::Completed(text) = reply else {
        panic!("{reply:?}");
    };
    let headers: Vec<_> = text
        .lines()
        .filter(|line| {
            line.starts_with("Comment review of HEAD~1..HEAD ")
                || line.starts_with("Comment review of the uncommitted changes ")
        })
        .collect();
    assert_eq!(headers.len(), 3, "{text}");
    assert_eq!(
        headers[0],
        format!(
            "Comment review of HEAD~1..HEAD ({}) in {}: Reviewed 1 of 1 commits, nothing flagged.",
            ranges[0],
            linked.root().display()
        )
    );
    assert!(
        headers[1].starts_with(&format!(
            "Comment review of the uncommitted changes in {}:",
            linked.root().display()
        )),
        "{text}"
    );
    assert_eq!(
        headers[2],
        format!(
            "Comment review of HEAD~1..HEAD ({}) in {}: Reviewed 1 of 1 commits, nothing flagged.",
            ranges[1],
            caller.root().display()
        )
    );
    let requests = event.requests.lock().unwrap();
    let sends: Vec<_> = requests
        .iter()
        .filter(|request| request["method"] == "session.send")
        .map(Value::to_string)
        .collect();
    assert_eq!(sends.len(), 3, "{sends:?}");
    for prose in [
        "Worktree committed prose.",
        "Worktree disk prose.",
        "Caller committed prose.",
    ] {
        assert!(sends.iter().any(|send| send.contains(prose)), "{sends:?}");
    }
    assert!(
        sends
            .iter()
            .all(|send| !send.contains("Caller disk prose.")),
        "{sends:?}"
    );
}

#[tokio::test]
async fn review_symbolic_range_in_external_worktree_of_registered_sibling() {
    let caller = LaneRepo::new("calling project");
    let caller_base = caller.git(&["rev-parse", "HEAD"]);
    caller.write("a.rs", "// Caller committed prose.\nfn a() {}\n");
    caller.git(&["add", "a.rs"]);
    caller.git(&["commit", "-qm", "caller change"]);
    let caller_tip = caller.git(&["rev-parse", "HEAD"]);
    caller.write("a.rs", "// Caller disk prose.\nfn a() {}\n");
    let primary = LaneRepo::new("shared repository base");
    let base = primary.git(&["rev-parse", "HEAD"]);
    let linked = primary.worktree("topic");
    assert!(!linked.root().starts_with(primary.root()));
    assert!(!linked.root().starts_with(caller.root()));
    assert_eq!(linked.git(&["rev-list", "--max-parents=0", "HEAD"]), base);
    linked.write("a.rs", "// Linked committed prose.\nfn a() {}\n");
    linked.git(&["add", "a.rs"]);
    linked.git(&["commit", "-qm", "linked change"]);
    let linked_tip = linked.git(&["rev-parse", "HEAD"]);
    primary.write("a.rs", "// Primary committed prose.\nfn a() {}\n");
    primary.git(&["add", "a.rs"]);
    primary.git(&["commit", "-qm", "primary change"]);
    let primary_tip = primary.git(&["rev-parse", "HEAD"]);
    assert_ne!(linked_tip, primary_tip);
    linked.write("a.rs", "// Linked staged prose.\nfn a() {}\n");
    linked.git(&["add", "a.rs"]);
    linked.write("a.rs", "// Linked disk prose.\nfn a() {}\n");
    linked.write("new.md", "Linked untracked prose.\n");
    primary.write("a.rs", "// Primary disk prose.\nfn a() {}\n");

    let quotes = [
        ("a.rs", "Linked committed prose."),
        ("a.rs", "Primary committed prose."),
        ("a.rs", "Linked staged prose."),
        ("a.rs", "Linked disk prose."),
        ("new.md", "Linked untracked prose."),
        ("a.rs", "Primary disk prose."),
        ("a.rs", "Caller committed prose."),
        ("a.rs", "Caller disk prose."),
    ];
    let flags: Vec<_> = quotes
        .iter()
        .map(|(path, quote)| json!({"path":path, "line":1, "quote":quote, "reason":"Unclear."}))
        .collect();
    let event = sidekick_event_runner(
        Duration::ZERO,
        Duration::ZERO,
        &json!({"flags":flags}).to_string(),
    );
    *event.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}], "capabilities":["plans", "delivery_order"]});
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![
            (caller.root(), "caller", "workspace"),
            (primary.root(), "primary", "workspace"),
        ])));
    let tasks = serde_json::from_value(json!([
        {"review":"HEAD~1..HEAD", "root":linked.root()},
        {"review":"HEAD~1..HEAD", "root":primary.root()},
        {"review":"staged", "root":linked.root()},
        {"review":"uncommitted", "root":linked.root()},
        {"review":"uncommitted"},
        {"review":"HEAD~1..HEAD"}
    ]))
    .unwrap();
    let (call, stop) = backend_call(&manager, caller.root(), tasks);
    let backend = test_backend(manager.clone(), &call, stop);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let outcome = run_lanes(&backend, call.request.clone(), LEAD_LIMITS).await;
    let LeadOutcome::Completed { report, .. } = &outcome else {
        panic!("{}", outcome.text());
    };
    for (lane, tip, root, quote) in [
        (&report.lanes[0], &linked_tip, linked.root(), quotes[0].1),
        (&report.lanes[1], &primary_tip, primary.root(), quotes[1].1),
    ] {
        assert_eq!(lane.report.commits.len(), 1);
        assert_eq!(&lane.report.commits[0].revision, tip);
        assert!(lane.report.commits[0].reviewed);
        assert_eq!(lane.report.flags.len(), 1);
        assert_eq!(lane.report.flags[0].quote, quote);
        assert!(
            lane.text.starts_with(&format!(
                "Comment review of HEAD~1..HEAD ({}..{}) in {}:",
                &base[..9],
                &tip[..9],
                root.display()
            )),
            "{}",
            lane.text
        );
    }
    assert_eq!(report.lanes[2].report.flags.len(), 1);
    assert_eq!(report.lanes[2].report.flags[0].quote, quotes[2].1);
    let uncommitted = &report.lanes[3].report.flags;
    assert_eq!(uncommitted.len(), 2);
    assert!(uncommitted.iter().any(|flag| flag.quote == quotes[3].1));
    assert!(uncommitted.iter().any(|flag| flag.quote == quotes[4].1));
    assert_eq!(report.lanes[4].report.flags.len(), 1);
    assert_eq!(report.lanes[4].report.flags[0].quote, quotes[7].1);
    assert_eq!(report.lanes[5].report.flags.len(), 1);
    assert_eq!(report.lanes[5].report.flags[0].quote, quotes[6].1);
    assert_eq!(report.lanes[5].report.commits[0].revision, caller_tip);
    assert!(
        report.lanes[5].text.starts_with(&format!(
            "Comment review of HEAD~1..HEAD ({}..{}) in {}:",
            &caller_base[..9],
            &caller_tip[..9],
            caller.root().display()
        )),
        "{}",
        report.lanes[5].text
    );
    let sessions = backend.shared.opened.lock().unwrap();
    assert!(sessions.iter().all(|session| session.root
        == match session.task {
            2 => primary.root(),
            5 | 6 => caller.root(),
            _ => linked.root(),
        }));
}

#[tokio::test]
async fn explicit_review_root_refuses_non_git_directory_even_when_registered() {
    let caller = LaneRepo::new("calling project");
    let plain = prefrontal_test_support::ScratchDir::new("sidekick-non-git-root");
    let plain = plain.path().canonicalize().unwrap();
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "must not run");
    *event.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}], "capabilities":["plans", "delivery_order"]});
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![
            (caller.root(), "caller", "workspace"),
            (plain.clone(), "plain", "workspace"),
        ])));
    let tasks = serde_json::from_value(json!([
        {"review":"HEAD~1..HEAD", "root":plain},
        {"review":"staged", "root":plain},
        {"review":"uncommitted", "root":plain}
    ]))
    .unwrap();
    let (call, stop) = backend_call(&manager, caller.root(), tasks);
    let backend = test_backend(manager, &call, stop);
    let outcome = run_lanes(&backend, call.request.clone(), LEAD_LIMITS).await;
    assert_eq!(outcome.report().lanes.len(), 3);
    for lane in &outcome.report().lanes {
        assert_eq!(
            lane.text,
            format!(
                "Refused (root_not_checkout): {} isn't a git checkout. Every sidekick task, explore and map included, reads only a registered checkout in your workspace, so files outside one (such as a crate in the Cargo registry) can't be read here. Pass the root of the checkout that holds them, or read the file yourself.",
                plain.display()
            )
        );
        assert!(!lane.answered);
        assert_eq!(lane.report.sessions_opened, 0);
    }
    assert!(backend.shared.opened.lock().unwrap().is_empty());
    assert_eq!(event.count("session.send"), 0);
}

#[tokio::test]
async fn map_and_explore_worktree_roots_read_and_cite_the_linked_checkout() {
    use crate::sidekick::lanes::{citations, map, reads};

    let primary = LaneRepo::new("shared base");
    let linked = primary.worktree("topic");
    primary.write("facts.json", "{\n  \"checkout\": \"primary\"\n}\n");
    linked.write("facts.json", "{\n  \"checkout\": \"worktree\"\n}\n");
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![(
            primary.root(),
            "primary",
            "workspace",
        )])));
    let tasks = serde_json::from_value(json!([
        {"explore":"Read the facts file", "root":linked.root()},
        {"map":"Show the facts file", "root":linked.root()}
    ]))
    .unwrap();
    let (call, stop) = backend_call(&manager, primary.root(), tasks);
    let backend = test_backend(manager.clone(), &call, stop);
    for (index, task) in call.request.tasks.iter().enumerate() {
        let position = index + 1;
        let mut context = TaskContext {
            position,
            task: task.clone(),
            binding: primary.root(),
            limits: LEAD_LIMITS,
        };
        backend.admit_task(&mut context).await.unwrap();
        assert_eq!(context.binding, linked.root());
        let session = format!("worktree-reader-{position}");
        let (_binding, _) = manager.sidekick_tools.bind(
            session.clone(),
            context.binding.clone(),
            task.lane(),
            call.request_id.clone(),
            position,
        );
        let input = json!({"path":"facts.json"});
        let outcome = manager
            .reader_tool_call(
                &format!("alfonso:{session}"),
                &primary.root(),
                "read_json".into(),
                input.clone(),
            )
            .await
            .unwrap();
        let text = plain_reader_text(outcome);
        assert!(text.contains("\"checkout\": \"worktree\""), "{text}");
        assert!(!text.contains("\"checkout\": \"primary\""), "{text}");
        let evidence = reads::from_calls(&context.binding, [("read_json", &input, text.as_str())]);
        let answer = format!("{}:2", linked.root().join("facts.json").display());
        assert!(citations::check(&answer, &context.binding, &evidence).is_empty());
        let foreign = format!("{}:2", primary.root().join("facts.json").display());
        assert!(!citations::check(&foreign, &context.binding, &evidence).is_empty());
        if task.lane() == Lane::Map {
            let submitted = map::handle_first_submit(
                &context.binding,
                &[map::SubmitItem {
                    path: "facts.json".into(),
                    start_line: 2,
                    end_line: 2,
                    why: "Checkout identity".into(),
                }],
                1_000,
            );
            let map::SubmitOutcome::Accepted { answer, .. } = submitted else {
                panic!("map submit was not accepted")
            };
            assert!(answer.contains("\"checkout\": \"worktree\""), "{answer}");
            assert!(!answer.contains("\"checkout\": \"primary\""), "{answer}");
        }
    }
}

#[tokio::test]
async fn review_roots_outside_the_workspace_are_refused_like_explore() {
    let caller = LaneRepo::new("caller");
    let outsider = LaneRepo::new("other-workspace");
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "must not run");
    *event.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}], "capabilities":["plans", "delivery_order"]});
    let manager = event.runtime();
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![
            (caller.root(), "caller", "workspace"),
            (outsider.root(), "outsider", "elsewhere"),
        ])));
    let tasks = serde_json::from_value(json!([
        {"review": "HEAD", "root": outsider.root()},
        {"explore": "outside workspace", "root": outsider.root()}
    ]))
    .unwrap();
    let (call, stop) = backend_call(&manager, caller.root(), tasks);
    let backend = test_backend(manager.clone(), &call, stop);
    let outcome = run_lanes(&backend, call.request.clone(), LEAD_LIMITS).await;
    let LeadOutcome::Partial { text, report } = outcome else {
        panic!("{}", outcome.text())
    };
    assert_eq!(
        text.matches("Refused (root_not_admitted):").count(),
        1,
        "{text}"
    );
    assert_eq!(report.lanes.len(), 2);
    assert!(report
        .lanes
        .iter()
        .all(|lane| lane.report.sessions_opened == 0));
    assert!(manager
        .store
        .agent_sidekick_sessions(&call.request_id)
        .unwrap()
        .is_empty());
    assert_eq!(event.count("session.open"), 0);
    assert_eq!(event.count("session.send"), 0);
}

fn review_task() -> Task {
    Task::Review {
        review: "staged".into(),
        root: None,
        files: None,
    }
}
fn test_route(decision: Option<&str>) -> RouteChoice {
    RouteChoice {
        spend: Default::default(),
        decision_expires_at_ms: None,
        runner: None,
        account_route: None,
        service_tier: None,
        model: ResearchModel {
            provider: "openai".into(),
            model: "gpt-5".into(),
            variant: None,
        },
        family: None,
        decision_id: decision.map(str::to_owned),
    }
}

#[tokio::test(start_paused = true)]
async fn lane_turn_with_run_events_reads_only_after_its_run_ends() {
    event_completion(true).await;
}

#[tokio::test(start_paused = true)]
async fn actual_lane_sends_preserve_selected_auth_and_gate_account_ownership() {
    for (listed, declared) in [(false, false), (false, true), (true, false), (true, true)] {
        let broca = sidekick_event_runner(
            Duration::from_millis(1),
            Duration::from_millis(1),
            "lane answer",
        );
        *broca.description.lock().unwrap() = if listed {
            json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}],"capabilities":["plans", "routed_accounts","account_route"],"routed_accounts":["oauth","chatgpt","apikey"]})
        } else {
            json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}],"capabilities":["plans"]})
        };
        if declared {
            broca.description.lock().unwrap()["capabilities"]
                .as_array_mut()
                .unwrap()
                .push(json!("admission_reports"));
        }
        let manager = broca.runtime();
        let root = manager.core_ctx.project_root.clone();
        let (call, stop) = backend_call(&manager, root.clone(), vec![review_task()]);
        let backend = test_backend(manager.clone(), &call, stop);
        let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
        let mut route = test_route(Some("lane-selected-decision"));
        route.model = ResearchModel {
            provider: "anthropic".into(),
            model: "claude-opus-5-5".into(),
            variant: None,
        };
        route.runner = Some(
            crate::routing_wire::RunnerModel::pinned(
                "apikey:anthropic:work",
                "claude-opus-5-5",
                None,
            )
            .unwrap(),
        );
        route.account_route = Some(cortexkit_role_llm_runner::send::AccountRoute::new(
            "anthropic-platform",
            "claude-opus-5-5",
        ));
        let mut session = backend
            .open_session(SessionSpec {
                slot: Slot {
                    task: 1,
                    lane: Lane::Review,
                    group: Some(1),
                },
                attempt: 1,
                route,
                route_exclusions: Vec::new(),
                binding: root,
            })
            .await
            .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
        assert_eq!(
            session.send("first turn".into()).await.unwrap(),
            "lane answer"
        );
        assert_eq!(
            session.send("follow-up turn".into()).await.unwrap(),
            "lane answer"
        );
        let journals = manager
            .store
            .sidekick_lane_journals(&call.request_id)
            .unwrap();
        assert_eq!(journals.len(), 1);
        let journal: lane_resume::Journal = serde_json::from_str(&journals[0].1).unwrap();
        assert_eq!(journal.turns.len(), 2);
        for turn in &journal.turns {
            let send = turn
                .admission
                .as_ref()
                .expect("the holder is durable before dispatch");
            assert_eq!(send.recorded.send_id, turn.send_id);
            assert_eq!(send.reports_admissions(), listed && declared);
        }
        *broca.description.lock().unwrap() =
            json!({"capabilities":if declared {vec![]} else {vec!["admission_reports"]}});
        assert_eq!(
            sidekick_route_reports_admissions(
                &manager.store,
                &call.request_id,
                "lane-selected-decision"
            ),
            listed && declared
        );
        let requests = broca.requests.lock().unwrap();
        let sends: Vec<_> = requests
            .iter()
            .filter(|request| request["method"] == "session.send")
            .collect();
        assert_eq!(sends.len(), 2);
        for send in sends {
            let params = &send["params"];
            assert_eq!(params["model"]["provider"], "anthropic");
            assert_eq!(params["route_decision_id"], "lane-selected-decision");
            if listed {
                assert_eq!(params["auth"], json!({"method":"apikey"}));
                assert_eq!(
                    params["account_route"],
                    json!({"provider":"anthropic-platform","model":"claude-opus-5-5"})
                );
            } else {
                assert_eq!(params["auth"], json!({"method":"apikey","account":"work"}));
                assert!(params.get("account_route").is_none());
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn serves_reply_sidekick_lanes_decode_the_selected_broca_runner() {
    use crate::routing_cooldown::serves_reply_tests as fixture;

    for lane in [Lane::Review, Lane::Map, Lane::Explore] {
        let broca = sidekick_event_runner(
            Duration::from_millis(1),
            Duration::from_millis(1),
            "lane answer",
        );
        let mut manager = broca.runtime().as_ref().clone();
        manager.use_route_cooldown_recorder_for_test(Arc::new(fixture::recorder("mason-pick")));
        let manager = Arc::new(manager);
        let root = manager.core_ctx.project_root.clone();
        let (call, stop) = backend_call(&manager, root, vec![review_task()]);
        let backend = test_backend(manager, &call, stop);
        let route = backend.route(lane, vec![]).await.unwrap();
        assert_eq!(route.decision_id.as_deref(), Some("dec_000000000000"));
        assert_eq!(route.model.provider, "anthropic");
        assert_eq!(route.model.model, "claude-sample");
        assert_eq!(
            json!(route.account_route),
            json!({"provider":"anthropic-platform", "model":"claude-sample"})
        );
        let runner = route.runner.expect("sidekick needs the selected runner");
        assert_eq!(runner.placement().module, "broca");
        assert_eq!(runner.placement().harness, "broca");
        assert_eq!(runner.harness.as_deref(), Some("broca"));
        assert_eq!(runner.provider, "anthropic");
        assert_eq!(runner.pool.as_deref(), Some("anthropic-platform"));
        let auth = runner
            .auth
            .expect("routing named an API-key pool credential");
        assert_eq!(auth.method, "apikey");
        assert_eq!(auth.account.as_deref(), Some("sample"));
    }
}

#[tokio::test(start_paused = true)]
async fn declared_select_sidekick_lanes_and_followups_keep_the_same_launch_identity() {
    use crate::routing_cooldown::declared_select_tests as fixture;
    let mut identities = Vec::new();
    for name in fixture::BROCA_CASES {
        for lane in [Lane::Review, Lane::Map, Lane::Explore] {
            let broca = sidekick_event_runner(
                Duration::from_millis(1),
                Duration::from_millis(1),
                "lane answer",
            );
            let mut manager = broca.runtime().as_ref().clone();
            manager.use_route_cooldown_recorder_for_test(fixture::recorder(name));
            let manager = Arc::new(manager);
            let root = manager.core_ctx.project_root.clone();
            let (call, stop) = backend_call(&manager, root.clone(), vec![review_task()]);
            let backend = test_backend(manager.clone(), &call, stop);
            let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
            let route = backend.route(lane, vec![]).await.unwrap();
            assert_eq!(route.model.provider, "example-provider");
            assert_eq!(route.model.model, "model-a");
            assert_eq!(route.runner, Some(fixture::runner_for_case(name)));
            assert_eq!(route.decision_id.as_deref(), Some(fixture::DECISION));
            // Review needs no repository-tool plan. All lanes use the same
            // session/send builder after their own route has been chosen.
            let mut session = backend
                .open_session(SessionSpec {
                    slot: Slot {
                        task: 1,
                        lane: Lane::Review,
                        group: Some(1),
                    },
                    attempt: 1,
                    route,
                    route_exclusions: Vec::new(),
                    binding: root,
                })
                .await
                .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
            assert_eq!(
                session.send("first turn".into()).await.unwrap(),
                "lane answer"
            );
            assert_eq!(
                session.send("follow-up turn".into()).await.unwrap(),
                "lane answer"
            );
            let requests = broca.requests.lock().unwrap();
            let sends: Vec<_> = requests
                .iter()
                .filter(|request| request["method"] == "session.send")
                .collect();
            assert_eq!(sends.len(), 2);
            for send in sends {
                let params = &send["params"];
                assert_eq!(
                    params["model"],
                    json!({"provider":"example-provider", "model":"model-a"})
                );
                assert_eq!(params["route_decision_id"], fixture::DECISION);
                assert!(params.get("auth").is_none());
                assert!(params.get("harness").is_none());
                identities.push(json!({
                    "model":params["model"], "auth":params["auth"],
                    "account_route":params["account_route"],
                    "route_decision_id":params["route_decision_id"],
                    "service_tier":params["service_tier"]
                }));
            }
        }
    }
    assert_eq!(identities.len(), 18);
    assert!(identities.iter().all(|identity| identity == &identities[0]));
}

#[tokio::test(start_paused = true)]
async fn lane_turn_recovers_a_completed_answer_when_the_end_event_is_lost() {
    event_completion(false).await;
}

async fn event_completion(publish_end: bool) {
    let broca = sidekick_event_runner(Duration::from_secs(8), Duration::from_secs(20), "the plan");
    broca.publish_end.store(publish_end, Ordering::SeqCst);
    *broca.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}], "capabilities":["plans", "delivery_order"]});
    let manager = broca.runtime();
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(&manager, root.clone(), vec![review_task()]);
    let backend = test_backend(manager.clone(), &call, stop);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let mut session = backend
        .open_session(SessionSpec {
            slot: Slot {
                task: 1,
                lane: Lane::Review,
                group: Some(1),
            },
            attempt: 1,
            route: test_route(None),
            route_exclusions: Vec::new(),
            binding: root,
        })
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let started = tokio::time::Instant::now();
    assert_eq!(session.send("plan this".into()).await.unwrap(), "the plan");
    assert!(
        started.elapsed() < Duration::from_secs(60),
        "a completed answer must not wait for the 600-second deadline"
    );
    assert_eq!(
        broca.count("session.baseline"),
        0,
        "a first turn already knows it opens the session"
    );
    assert_eq!(
        (
            broca.count("session.send"),
            broca.count("run.status"),
            broca.count("session.read")
        ),
        (1, 1, 2),
        "sends, statuses, reads"
    );
    assert_eq!(
        manager.core_ctx.broca_run_events.health()["attached_polls"],
        if publish_end { 0 } else { 1 }
    );
    drop(session);
    backend.shared.routes.close().await;
}

#[tokio::test]
async fn stopping_the_call_revokes_bindings_before_lane_handlers_finish() {
    let registry = Arc::new(SidekickToolRegistry::default());
    let bindings = Arc::new(CallToolBindings::new(registry.clone()));
    let (session, _) = bindings
        .bind(
            "sidekick-session".into(),
            PathBuf::from("/bound"),
            Lane::Map,
            "sidekick-revocation".into(),
            1,
        )
        .unwrap();
    assert!(registry.get("sidekick-session").is_some());
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let guard = StopOnDrop {
        stop: Arc::new(stop),
        forward: tokio::spawn(std::future::pending()),
        tool_bindings: bindings.clone(),
    };
    // A handler may still be awaiting remote cancellation when its call ends.
    // Revocation must not wait for that handler to drop its session guard.
    drop(guard);
    assert!(*stopped.borrow());
    assert!(registry.sessions.lock().unwrap().is_empty());
    assert!(bindings
        .bind(
            "sidekick-late".into(),
            PathBuf::from("/bound"),
            Lane::Map,
            "sidekick-revocation".into(),
            2
        )
        .is_err());
    drop(session);
    bindings.close();
    assert!(registry.sessions.lock().unwrap().is_empty());
}

type RoutingReply<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<T, String>> + Send + 'a>>;
#[derive(Default)]
struct BackendRouting {
    inputs: Mutex<Vec<RouteSelectInput>>,
    outcomes: Mutex<Vec<(String, RouteOutcome, Option<String>)>>,
    providers: Mutex<Vec<(String, crate::routing_wire::ProviderOutcome)>>,
    changed: tokio::sync::Notify,
    placement: Option<prefrontal_core::manager::substrate::WorkerPlacement>,
    replacement: Option<prefrontal_core::manager::substrate::WorkerPlacement>,
    retry_workload: Option<&'static str>,
    /// Every pick names the same model, as when only one suits the lane.
    one_model: std::sync::atomic::AtomicBool,
}
impl crate::routing_cooldown::RouteCooldownRecorder for BackendRouting {
    fn record_cooldown<'a>(
        &'a self,
        _: crate::routing_cooldown::RouteCooldownUpdate,
    ) -> RoutingReply<'a, ()> {
        Box::pin(async { Ok(()) })
    }
    fn select_route<'a>(
        &'a self,
        input: RouteSelectInput,
    ) -> RoutingReply<'a, crate::routing_cooldown::RouteSelectResult> {
        Box::pin(async move {
            let mut inputs = self.inputs.lock().unwrap();
            let number = inputs.len() + 1;
            let retry = self
                .retry_workload
                .is_some_and(|workload| input.workload.as_deref() == Some(workload));
            inputs.push(input);
            if retry {
                return Err(crate::routing_cooldown::PinRejection {
                    cause: crate::routing_wait::CONCURRENCY_FULL.into(),
                    until_ms: Some(now_ms() + 2_000),
                }
                .capacity_selection_evidence()
                .unwrap());
            }
            let model = if number % 2 == 1 || self.one_model.load(Ordering::SeqCst) {
                "gpt-5"
            } else {
                "gpt-6-luna"
            };
            let placement = if number == 1 {
                self.placement.as_ref()
            } else {
                self.replacement.as_ref().or(self.placement.as_ref())
            };
            let prompt_params = placement.map_or_else(|| json!({}), |placement| {
                json!({"runner":{"provider":"openai","model":model,"module":placement.module,"harness":placement.harness}})
            });
            Ok(crate::routing_cooldown::RouteSelectResult {
                decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                decision_id: format!("decision-{number}"),
                selected: crate::routing_cooldown::SelectedRoute {
                    model: json!({"provider":"openai", "model":model}),
                    route_key: format!("openai/{model}"),
                    capacity_key: format!("openai/{model}"),
                    prompt_params,
                },
            })
        })
    }
    fn set_decision_outcome<'a>(
        &'a self,
        decision: &'a str,
        outcome: RouteOutcome,
        error: Option<String>,
    ) -> RoutingReply<'a, ()> {
        Box::pin(async move {
            self.outcomes
                .lock()
                .unwrap()
                .push((decision.into(), outcome, error));
            self.changed.notify_one();
            Ok(())
        })
    }
    fn set_decision_outcome_with_provider<'a>(
        &'a self,
        decision: &'a str,
        outcome: RouteOutcome,
        error: Option<String>,
        provider: crate::routing_wire::ProviderOutcome,
    ) -> RoutingReply<'a, ()> {
        Box::pin(async move {
            self.providers
                .lock()
                .unwrap()
                .push((decision.into(), provider));
            self.set_decision_outcome(decision, outcome, error).await
        })
    }
}
impl BackendRouting {
    async fn outcomes(&self, count: usize) -> Vec<(String, RouteOutcome, Option<String>)> {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let changed = self.changed.notified();
                if self.outcomes.lock().unwrap().len() >= count {
                    return self.outcomes.lock().unwrap().clone();
                }
                changed.await;
            }
        })
        .await
        .expect("routing must receive every settlement")
    }
}

fn routed_manager(
    event: &Arc<crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::EventBroca>,
    routing: Arc<dyn crate::routing_cooldown::RouteCooldownRecorder>,
) -> Arc<ManagerRuntime> {
    let mut manager = event.runtime().as_ref().clone();
    manager.use_route_cooldown_recorder_for_test(routing);
    Arc::new(manager)
}

#[tokio::test]
async fn two_sidekick_tasks_select_for_their_own_registered_projects() {
    let caller = LaneRepo::new("caller");
    let sibling = LaneRepo::new("sibling");
    for repo in [&caller, &sibling] {
        repo.write("a.rs", "// A new comment.\nfn a() {}\n");
        repo.git(&["add", "a.rs"]);
    }
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, r#"{"flags":[]}"#);
    let routing = Arc::new(BackendRouting::default());
    let manager = routed_manager(&event, routing.clone());
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![
            (caller.root(), "caller", "workspace"),
            (sibling.root(), "sibling", "workspace"),
        ])));
    let (call, stop) = backend_call(
        &manager,
        caller.root(),
        vec![
            review_task(),
            Task::Review {
                review: "staged".into(),
                root: Some(sibling.root().display().to_string()),
                files: None,
            },
        ],
    );
    bind_caller_scope(&manager, &call.caller_session);
    let backend = test_backend(manager, &call, stop);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let outcome = run_lanes(&backend, call.request.clone(), LEAD_LIMITS).await;
    let LeadOutcome::Completed { report, .. } = &outcome else {
        panic!("{}", outcome.text());
    };
    assert_eq!(report.lanes.len(), 2);
    for lane in &report.lanes {
        assert_eq!(lane.report.sessions_opened, 1, "{}", outcome.text());
    }
    let mut selected_folders: Vec<_> = routing
        .inputs
        .lock()
        .unwrap()
        .iter()
        .map(|input| PathBuf::from(input.project_root.as_deref().unwrap()))
        .collect();
    selected_folders.sort();
    let mut projects = [caller.root(), sibling.root()];
    projects.sort();
    assert_eq!(selected_folders, projects);
}

#[tokio::test]
async fn production_route_selection_preserves_lane_demands_exclusions_and_settlements() {
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let routing = Arc::new(BackendRouting::default());
    let manager = routed_manager(&event, routing.clone());
    let (call, stop) = backend_call(
        &manager,
        manager.core_ctx.project_root.clone(),
        vec![Task::Explore {
            explore: "question".into(),
            root: None,
        }],
    );
    let backend = test_backend(manager, &call, stop.clone());
    let slot = Slot {
        task: 1,
        lane: Lane::Explore,
        group: None,
    };
    let first = backend.select_route(slot, Vec::new()).await.unwrap();
    backend.settle_route(
        &first,
        RouteSettlement::ModelFailed(StageError {
            detail: None,
            code: "provider_failed".into(),
            message: "first attempt".into(),
            transient: None,
        }),
    );
    let second = backend
        .select_route(slot, vec![first.model.route_key()])
        .await
        .unwrap();
    backend.settle_route(&second, RouteSettlement::Answered);
    let mut outcomes = routing.outcomes(2).await;
    outcomes.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        outcomes
            .iter()
            .map(|(id, outcome, _)| (id.as_str(), *outcome))
            .collect::<Vec<_>>(),
        vec![
            ("decision-1", RouteOutcome::Error),
            ("decision-2", RouteOutcome::Completed)
        ]
    );
    let inputs = routing.inputs.lock().unwrap();
    assert_eq!(inputs.len(), 2);
    assert!(inputs[0].exclude_route_keys.is_empty());
    assert_eq!(inputs[1].exclude_route_keys, vec!["openai/gpt-5"]);
    for input in inputs.iter() {
        assert_eq!(
            input.consumer.as_deref(),
            Some(prefrontal_core::module_name!(".sidekick.explore"))
        );
        assert_eq!(input.workload.as_deref(), Some("sidekick.reader"));
        assert_eq!(input.requirements["iq"], Lane::Explore.iq());
    }
}

#[tokio::test]
async fn exhausted_lane_account_reports_its_reset_without_charging_model_health() {
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let routing = Arc::new(BackendRouting::default());
    let manager = routed_manager(&event, routing.clone());
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(&manager, root.clone(), vec![review_task()]);
    let backend = test_backend(manager, &call, stop.clone());
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let slot = Slot {
        task: 1,
        lane: Lane::Review,
        group: Some(1),
    };
    let route = backend.select_route(slot, Vec::new()).await.unwrap();
    let session = backend
        .open(SessionKind { slot, attempt: 1 }, &route, root)
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let reset = now_ms() + 3 * 24 * 60 * 60_000;
    let exhausted = json!({"class":"transient", "message":"429: subscription usage limit reached", "status":429, "provider_code":"account_limit_exhausted", "account_ref":"sidekick-account", "resets_at_ms":reset});
    session.remember_quota_wall(Some(&exhausted), None);
    backend.settle_route(
        &route,
        RouteSettlement::ModelFailed(StageError {
            detail: None,
            code: "run_failed".into(),
            message: "subscription exhausted".into(),
            transient: None,
        }),
    );
    assert_eq!(routing.outcomes(1).await[0].1, RouteOutcome::Interrupted);
    assert_eq!(
        *routing.providers.lock().unwrap(),
        vec![(
            "decision-1".into(),
            crate::routing_wire::ProviderOutcome {
                account_ref: "sidekick-account".into(),
                credential_id: None,
                resets_at_ms: Some(reset),
                credential_refusal: None,
                ..Default::default()
            }
        )]
    );
}

#[tokio::test]
async fn kimi_limit_sidekick_samples_settle_neutrally_for_each_lane_and_holder() {
    use crate::llm_runner_consumer::kimi_limit_tests::{error, status, CREDENTIAL, PAIRS};
    for lane in [Lane::Review, Lane::Map, Lane::Explore] {
        for runner_chose in [false, true] {
            for (before, after) in PAIRS {
                assert!(crate::llm_runner_consumer::broca_quota_exhaustion(
                    &error(before),
                    now_ms()
                )
                .is_none());
                let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
                *event.description.lock().unwrap() = plans_description();
                let routing = Arc::new(BackendRouting::default());
                let manager = routed_manager(&event, routing.clone());
                let root = manager.core_ctx.project_root.clone();
                let (call, stop) = backend_call(&manager, root.clone(), vec![review_task()]);
                bind_caller_scope(&manager, &call.caller_session);
                let backend = BrocaLanesBackend::new(
                    manager,
                    &call,
                    call.request_id.clone(),
                    ToolModules::Fixed(reader_modules(false, false)),
                    stop,
                );
                let _pin =
                    crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
                let slot = Slot {
                    task: 1,
                    lane,
                    group: Some(1),
                };
                let route = backend.select_route(slot, Vec::new()).await.unwrap();
                let mut session = backend
                    .open(SessionKind { slot, attempt: 1 }, &route, root)
                    .await
                    .unwrap_or_else(|e| panic!("{}: {}", e.code, e.message));
                session.journal.turns.push(lane_resume::Turn {
                    send_id: "send".into(),
                    run_id: "run".into(),
                    sent_at_ms: now_ms(),
                    reply: None,
                    runner_wait_receipt: None,
                    spending_status_missing_since_ms: None,
                    provider_retry_route: None,
                    silent_run_route: None,
                    spend: None,
                    catalog: None,
                    admission: Some(
                        crate::llm_runner_consumer::admission_reports_tests::admission(
                            runner_chose,
                            true,
                            "send",
                        ),
                    ),
                });
                session.save_journal(false).unwrap();
                let decoded = status(after);
                session
                    .remember_quota_wall(decoded.error.as_ref(), decoded.auth_selection.as_deref());
                let transient = transient_failure(decoded.error.as_ref().unwrap(), now_ms());
                assert!(
                    !transient.as_ref().unwrap().same_route,
                    "quota fails over instead of retrying the same route"
                );
                backend.settle_route(
                    &route,
                    RouteSettlement::ModelFailed(StageError {
                        detail: None,
                        code: "run_failed".into(),
                        message: decoded.error.unwrap().to_string(),
                        transient,
                    }),
                );
                assert_eq!(routing.outcomes(1).await[0].1, RouteOutcome::Interrupted);
                let providers = routing.providers.lock().unwrap();
                assert_eq!(providers.len(), usize::from(!runner_chose));
                if let Some((_, provider)) = providers.first() {
                    assert_eq!(provider.account_ref, CREDENTIAL);
                    assert_eq!(provider.credential_id.as_deref(), Some(CREDENTIAL));
                    assert_eq!(provider.resets_at_ms, None);
                    assert!(provider.credential_refusal.is_none());
                }
            }
        }
    }
}

#[tokio::test]
async fn billing_refused_lane_reports_the_frozen_credential_to_routing() {
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let routing = Arc::new(BackendRouting::default());
    let manager = routed_manager(&event, routing.clone());
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(&manager, root.clone(), vec![review_task()]);
    let backend = test_backend(manager, &call, stop);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let slot = Slot {
        task: 1,
        lane: Lane::Review,
        group: Some(1),
    };
    let route = backend.select_route(slot, Vec::new()).await.unwrap();
    let session = backend
        .open(SessionKind { slot, attempt: 1 }, &route, root)
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let error =
        json!({"class":"permanent", "provider_code":"billing_exhausted", "message":"no balance"});
    session.remember_quota_wall(Some(&error), Some("apikey:openai"));
    backend.settle_route(
        &route,
        RouteSettlement::ModelFailed(StageError {
            detail: None,
            code: "billing_exhausted".into(),
            message: "no balance".into(),
            transient: None,
        }),
    );
    routing.outcomes(1).await;
    let providers = routing.providers.lock().unwrap();
    assert_eq!(providers.len(), 1);
    let refusal = providers[0].1.credential_refusal.as_ref().unwrap();
    assert_eq!(refusal.code, "billing_exhausted");
    assert_eq!(refusal.credential_id, "apikey:openai");
    assert_eq!(refusal.provider_id, "openai");
}

#[tokio::test]
async fn admission_reports_sidekick_settlement_follows_the_durable_turn_holder() {
    check_admission_reports_sidekick_settlement(false).await;
}

#[tokio::test]
async fn sidekick_settlement_keeps_the_captured_admission_after_journal_compaction() {
    check_admission_reports_sidekick_settlement(true).await;
}

async fn check_admission_reports_sidekick_settlement(compact_before_report: bool) {
    for (runner_chose, declared, recorded) in [
        (false, true, true),
        (true, false, true),
        (true, true, true),
        (true, true, false),
    ] {
        let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
        *event.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}], "capabilities": if declared {vec!["plans"]} else {vec!["plans", "admission_reports"]}});
        let routing = Arc::new(BackendRouting::default());
        let manager = routed_manager(&event, routing.clone());
        let root = manager.core_ctx.project_root.clone();
        let (call, stop) = backend_call(&manager, root.clone(), vec![review_task()]);
        let backend = test_backend(manager.clone(), &call, stop);
        let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
        let slot = Slot {
            task: 1,
            lane: Lane::Review,
            group: Some(1),
        };
        let route = backend.select_route(slot, Vec::new()).await.unwrap();
        let mut session = backend
            .open(SessionKind { slot, attempt: 1 }, &route, root.clone())
            .await
            .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
        session.journal.turns.push(lane_resume::Turn {
            send_id: "send".into(),
            run_id: "run".into(),
            sent_at_ms: now_ms(),
            reply: None,
            runner_wait_receipt: None,
            spending_status_missing_since_ms: None,
            provider_retry_route: None,
            silent_run_route: None,
            spend: None,
            catalog: None,
            admission: recorded.then(|| {
                crate::llm_runner_consumer::admission_reports_tests::admission(
                    runner_chose,
                    declared,
                    "send",
                )
            }),
        });
        session.save_journal(false).unwrap();
        let error = json!({"class":"transient", "status":429, "provider_code":"account_limit_exhausted", "account_ref":"account", "resets_at_ms":now_ms()+60_000});
        session.remember_quota_wall(Some(&error), None);
        backend.settle_route(
            &route,
            RouteSettlement::ModelFailed(StageError {
                detail: None,
                code: "run_failed".into(),
                message: "account exhausted".into(),
                transient: None,
            }),
        );
        if compact_before_report {
            // This test uses one Tokio thread. The spawned report cannot run
            // until the next await, so it only sees the compacted row.
            let session_id = session.session_id.clone();
            drop(session);
            let now = now_ms();
            let store = &manager.store;
            let root = root.to_str().unwrap();
            store
                .finish_agent_sidekick_work(&call.request_id, "failed", now)
                .unwrap();
            store
                .record_runner_session_release(
                    root,
                    &session_id,
                    prefrontal_core_store::runner_session_release::reason::REQUEST_FINISHED,
                    now,
                )
                .unwrap();
            assert!(store
                .finish_runner_session_release(root, &session_id, "deleted", now)
                .unwrap());
            store.prepare_sidekick_journal_retention_indexes().unwrap();
            // The production pass can yield without compacting anything if the
            // test process loses its time slice. Finish this pass before reporting.
            assert_eq!(
                store
                    .compact_released_sidekick_journals_without_deadline_for_test()
                    .unwrap(),
                1
            );
            assert!(!sidekick_route_reports_admissions(
                store,
                &call.request_id,
                route.decision_id.as_deref().unwrap()
            ));
        }
        assert_eq!(routing.outcomes(1).await[0].1, RouteOutcome::Interrupted);
        assert_eq!(
            routing.providers.lock().unwrap().len(),
            usize::from(!(runner_chose && declared && recorded))
        );
    }
}

#[test]
fn send_account_refusals_bypass_waits_except_for_a_near_pool_reset() {
    use crate::llm_runner_consumer::LlmRunnerConsumerError;
    let module = |code: &str, detail| LlmRunnerConsumerError::Module {
        method: "session.send".into(),
        code: code.into(),
        message: "refused".into(),
        detail: Some(detail),
    };
    for reset in [None, Some(now_ms() + 61_000)] {
        assert!(send_account_refusal(&module(
            "account_selection_refused",
            json!({
                "routing_code":"account_pool_exhausted", "reset_at_ms":reset, "retry_after_s":300,
            })
        )));
    }
    assert!(!send_account_refusal(&module(
        "account_pool_exhausted",
        json!({
            "reset_at_ms":now_ms() + 30_000, "retry_after_s":30,
        })
    )));
    assert!(send_account_refusal(&module(
        "billing_exhausted",
        json!({"class":"permanent"})
    )));
    assert!(!send_account_refusal(&module(
        "request_invalid",
        json!({"class":"permanent"})
    )));
}

#[tokio::test]
async fn cancelled_lane_routes_keep_model_health_neutral() {
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let routing = Arc::new(BackendRouting::default());
    let manager = routed_manager(&event, routing.clone());
    let (call, stop) = backend_call(
        &manager,
        manager.core_ctx.project_root.clone(),
        vec![review_task()],
    );
    let backend = test_backend(manager, &call, stop.clone());
    let route = backend
        .select_route(
            Slot {
                task: 1,
                lane: Lane::Review,
                group: Some(1),
            },
            Vec::new(),
        )
        .await
        .unwrap();
    stop.send(true).unwrap();
    backend.settle_route(
        &route,
        RouteSettlement::ModelFailed(StageError {
            detail: None,
            code: "cancelled".into(),
            message: "stopped".into(),
            transient: None,
        }),
    );
    assert_eq!(routing.outcomes(1).await[0].1, RouteOutcome::Interrupted);
    assert!(routing.providers.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_runner_without_reply_bound_accepts_a_reader_lane() {
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let mut description = plans_description();
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|capability| capability != "send_tool_reply_bound");
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("structured_output"));
    *event.description.lock().unwrap() = description;
    let placement = prefrontal_core::manager::substrate::WorkerPlacement::new(
        "thalamus-harness",
        Some("opencode2"),
    );
    let manager = event.runtime();
    let consumer = event.placed_consumer(placement.clone());
    consumer
        .require_worker_fit(
            &placement,
            &manager.core_ctx.project_root,
            "sidekick-no-reply-bound",
            crate::llm_runner_consumer::WorkerNeeds::ReaderLane,
        )
        .await
        .unwrap();
    consumer
        .require_worker_fit(
            &placement,
            &manager.core_ctx.project_root,
            "sidekick-review",
            crate::llm_runner_consumer::WorkerNeeds::FinalText,
        )
        .await
        .unwrap();
    assert_eq!(event.count("session.send"), 0);
}

#[tokio::test(start_paused = true)]
async fn lane_readiness_waits_through_a_forty_second_broca_restart() {
    let (result, runner, routing, elapsed) = lane_admission_task(
        Task::Explore {
            explore: "read after the runner restarts".into(),
            root: None,
        },
        plans_description(),
        Duration::from_secs(40),
    )
    .await;
    assert!(result.answered, "{}", result.text);
    assert!(elapsed >= Duration::from_secs(40));
    assert!(elapsed < Duration::from_secs(90));
    assert!(runner.count("role.describe") > 1);
    assert_eq!(runner.count("session.send"), 1);
    assert_eq!(routing.inputs.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn lane_fails_over_when_the_runner_keeps_refusing_to_describe() {
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
    use prefrontal_core::manager::substrate::WorkerPlacement;

    let refused = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(
            async move { panic!("the refusing runner should only see role.describe: {request}") },
        )
    }));
    *refused.describe_error.lock().unwrap() = Some(json!({
        "code": "scope_bind_proof_mismatch", "message": "worker binding refused"
    }));
    let event = sidekick_event_runner(
        Duration::ZERO,
        Duration::ZERO,
        r#"{"answer":"replacement answered"}"#,
    );
    *event.description.lock().unwrap() = plans_description();
    let first = WorkerPlacement::new("thalamus-harness", Some("opencode2"));
    let routing = Arc::new(BackendRouting {
        placement: Some(first.clone()),
        replacement: Some(WorkerPlacement::default()),
        ..Default::default()
    });
    let manager = routed_manager(&event, routing.clone());
    manager
        .work
        .set_worker_runner_for_test(refused.placed_consumer(manager.store.clone(), first));
    let task = Task::Explore {
        explore: "read the repository".into(),
        root: None,
    };
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(&manager, root.clone(), vec![task.clone()]);
    bind_caller_scope(&manager, &call.caller_session);
    let backend = BrocaLanesBackend::new(
        manager,
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(reader_modules(false, false)),
        stop,
    );
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let started = tokio::time::Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(610),
        crate::sidekick::lanes::execute_task(
            &backend,
            TaskContext {
                position: 1,
                task,
                binding: root,
                limits: LEAD_LIMITS,
            },
        ),
    )
    .await
    .expect("a runner refusal must not keep the lane open indefinitely");
    assert!(started.elapsed() >= Duration::from_secs(600));
    assert!(result.answered, "{}", result.text);
    assert!(refused.calls.lock().unwrap().len() > 1);
    assert_eq!(routing.inputs.lock().unwrap().len(), 2);
    assert_eq!(event.count("session.send"), 1);
}

#[tokio::test]
async fn broca_turn_system_sidekick_lane_readiness() {
    use crate::broca_turn_system_samples as samples;
    for revision in samples::REVISIONS {
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new(|_, request| {
                    Box::pin(async move { panic!("unexpected call: {request}") })
                }),
            );
        broca
            .describe_replies
            .lock()
            .unwrap()
            .push_back(samples::bytes(revision, "role-describe").to_vec());
        check_lane_runner(
            &broca.consumer(),
            &Default::default(),
            Path::new("/"),
            "sidekick-reader-admission",
            crate::llm_runner_consumer::WorkerNeeds::ReaderLane,
        )
        .await
        .unwrap();
        let calls = broca.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert!(calls
            .iter()
            .all(|(_, _, request)| request["method"] == "role.describe"));
    }
}

#[tokio::test]
async fn broca_contract_0748_sidekick_lane_readiness() {
    use crate::broca_contract_0748_fixtures as samples;
    for &(_, bytes) in samples::DESCRIBES {
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new(|_, request| {
                    Box::pin(async move { panic!("unexpected call: {request}") })
                }),
            );
        broca
            .describe_replies
            .lock()
            .unwrap()
            .push_back(samples::envelope(bytes));
        check_lane_runner(
            &broca.consumer(),
            &Default::default(),
            Path::new("/"),
            "sidekick-reader-admission",
            crate::llm_runner_consumer::WorkerNeeds::ReaderLane,
        )
        .await
        .unwrap();
        let calls = broca.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert!(calls
            .iter()
            .all(|(_, _, request)| request["method"] == "role.describe"));
    }
}

#[tokio::test]
async fn every_session_of_a_completed_lane_call_cancels_a_leftover_run_before_release() {
    let repo = LaneRepo::new("seed");
    crate::core_config::applied::fixtures::publish_process_project(
        &repo.root(),
        json!({"session_retention":{"sidekicks":0}}),
    );
    repo.write("a.rs", "/// changed comment\nfn a() {}\n");
    repo.git(&["add", "a.rs"]);
    let event = sidekick_event_runner(
        Duration::ZERO,
        Duration::from_millis(5),
        r#"{"flags":[],"notes":[]}"#,
    );
    *event.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}], "capabilities":["plans", "delivery_order", "session_retention"]});
    let routing = Arc::new(BackendRouting::default());
    let manager = routed_manager(&event, routing);
    manager.work.run_runner_session_release_pass().await;
    let (call, _stop) = backend_call(&manager, repo.root(), vec![review_task(), review_task()]);
    let id = call.request_id.clone();
    let outcome = LanesEngine::for_test(manager.clone(), LEAD_LIMITS, Vec::new())
        .run(call)
        .await;
    assert!(
        matches!(outcome, LeadOutcome::Completed { .. }),
        "{outcome:?}"
    );
    let sessions = manager.store.agent_sidekick_sessions(&id).unwrap();
    assert_eq!(sessions.len(), 2);
    assert_eq!(
        sessions
            .iter()
            .map(|session| session.task_position)
            .collect::<Vec<_>>(),
        vec![Some(1), Some(2)]
    );
    for session in sessions {
        // Leave behind a run observation the lane's in-memory turn guard never saw.
        manager
            .store
            .observe_owned_runner(
                &session.session_id,
                "leftover-paused",
                "paused",
                None,
                now_ms(),
            )
            .unwrap();
        let release = manager
            .store
            .runner_session_release(repo.root().to_str().unwrap(), &session.session_id)
            .unwrap()
            .expect("every session must be released after the call");
        assert_eq!(release.project_root, repo.root().to_string_lossy());
        assert_eq!(
            release.reason,
            prefrontal_core_store::runner_session_release::reason::REQUEST_FINISHED
        );
    }
    assert_eq!(
        manager
            .work
            .run_runner_session_release_pass()
            .await
            .released,
        2
    );
    let methods = event.requests.lock().unwrap();
    let cleanup: Vec<_> = methods
        .iter()
        .filter_map(|request| {
            let method = request["method"].as_str().unwrap();
            matches!(method, "run.cancel" | "session.release").then_some(method)
        })
        .collect();
    assert_eq!(
        cleanup,
        [
            "run.cancel",
            "session.release",
            "run.cancel",
            "session.release"
        ]
    );
}

#[tokio::test]
async fn call_stop_cancels_every_active_lane_run_and_revokes_their_tools() {
    let event = sidekick_event_runner(
        Duration::ZERO,
        Duration::from_secs(1_000),
        "never delivered",
    );
    *event.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline", "session.send_status", "send.status", "run.cancel"]}], "capabilities":["plans", "delivery_order", "send_status", "run_cancel"]});
    let manager = event.runtime();
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(&manager, root.clone(), vec![review_task(), review_task()]);
    let backend = test_backend(manager.clone(), &call, stop.clone());
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let guard = StopOnDrop {
        stop,
        forward: tokio::spawn(std::future::pending()),
        tool_bindings: backend.shared.tool_bindings.clone(),
    };
    let mut first = backend
        .open_session(SessionSpec {
            slot: Slot {
                task: 1,
                lane: Lane::Review,
                group: Some(1),
            },
            attempt: 1,
            route: test_route(None),
            route_exclusions: Vec::new(),
            binding: root.clone(),
        })
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let mut second = backend
        .open_session(SessionSpec {
            slot: Slot {
                task: 2,
                lane: Lane::Review,
                group: Some(1),
            },
            attempt: 1,
            route: test_route(None),
            route_exclusions: Vec::new(),
            binding: root,
        })
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let mut turns =
        Box::pin(async { tokio::join!(first.send("first".into()), second.send("second".into())) });
    tokio::time::timeout(Duration::from_secs(5), async {
        while event.count("session.send") < 2 {
            tokio::select! {
                result = &mut turns => panic!("both runs must be active before stopping: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
        }
    }).await.expect("both lane sessions must start");
    assert_eq!(manager.sidekick_tools.sessions.lock().unwrap().len(), 2);
    drop(guard);
    assert!(manager.sidekick_tools.sessions.lock().unwrap().is_empty());
    let (first_result, second_result) = tokio::time::timeout(Duration::from_secs(5), &mut turns)
        .await
        .expect("stopping the call must stop both sends");
    assert!(first_result.is_err());
    assert!(second_result.is_err());
    drop(turns);
    drop(first);
    drop(second);
    tokio::time::timeout(Duration::from_secs(5), async {
        while event.count("run.cancel") < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("every active run must receive cancellation");
    assert_eq!(event.count("run.cancel"), 2);
    backend.shared.routes.close().await;
}

#[tokio::test]
async fn a_code_only_review_answers_without_routing_or_opening_model_sessions() {
    let repo = LaneRepo::new("seed");
    repo.write("a.rs", "/// original comment\nfn a() { let count = 1; }\n");
    repo.git(&["add", "a.rs"]);
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    *event.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}], "capabilities":["plans", "delivery_order"]});
    let routing = Arc::new(BackendRouting::default());
    let manager = routed_manager(&event, routing.clone());
    let (call, _stop) = backend_call(&manager, repo.root(), vec![review_task()]);
    let id = call.request_id.clone();
    let outcome = LanesEngine::for_test(manager.clone(), LEAD_LIMITS, Vec::new())
        .run(call)
        .await;
    assert!(
        matches!(outcome, LeadOutcome::Completed { .. }),
        "{outcome:?}"
    );
    assert!(outcome.text().contains("No findings."));
    assert!(routing.inputs.lock().unwrap().is_empty());
    assert_eq!(event.count("session.send"), 0);
    assert!(manager
        .store
        .agent_sidekick_sessions(&id)
        .unwrap()
        .is_empty());
}

/// Lines a task's codemode programs read through core's relay count for that
/// task's citation check, and only for that task.
#[tokio::test]
async fn relayed_program_reads_count_for_their_own_tasks_citation_check() {
    let repo = LaneRepo::new("relay-reads");
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let manager = event.runtime();
    let (call, stop) = backend_call(&manager, repo.root(), Vec::new());
    let backend = test_backend(manager.clone(), &call, stop);
    let read = crate::sidekick::lanes::reads::from_calls(
        &repo.root(),
        [(
            "read",
            &json!({"filePath":"a.rs"}),
            "1: /// original comment\n2: fn a() {}\n",
        )],
    );
    manager
        .store
        .record_sidekick_relay_read(
            &call.request_id,
            1,
            "program-run",
            &serde_json::to_string(&read).unwrap(),
        )
        .unwrap();
    let answer = "`a` is declared at a.rs:2.";
    let own = backend.reads(1).await;
    assert_eq!(own, read);
    assert!(
        crate::sidekick::lanes::citations::check(answer, &repo.root(), &own).is_empty(),
        "{own:?}"
    );
    let sibling = backend.reads(2).await;
    assert!(sibling.is_empty());
    assert!(!crate::sidekick::lanes::citations::check(answer, &repo.root(), &sibling).is_empty());
}

#[test]
fn codemode_is_declared_from_the_provider_that_serves_it() {
    assert_eq!(codemode_declaration(&[]), None);
    let modules = [
        json!({"module_id":"basal","roles":[{"role":"tool_provider","tools":[
            {"name":"model","schema":{"type":"object"}},
            {"name":"codemode","description":"Run a program","schema":{"type":"object","properties":{"code":{"type":"string"}}}}
        ]}]}),
    ];
    assert_eq!(
        codemode_declaration(&modules),
        Some(json!({
            "name":"codemode","module":"basal","description":"Run a program",
            "input_schema":{"type":"object","properties":{"code":{"type":"string"}}}
        }))
    );
}

#[tokio::test]
async fn map_session_tools_have_submit_without_web_or_code_search_and_no_web_binding() {
    use crate::sidekick::lanes::map as map_lane;
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    *event.description.lock().unwrap() = plans_description();
    let manager = event.runtime();
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(
        &manager,
        root.clone(),
        vec![Task::Map {
            map: "map".into(),
            root: None,
        }],
    );
    bind_caller_scope(&manager, &call.caller_session);
    let backend = BrocaLanesBackend::new(
        manager.clone(),
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(vec![json!({
            "module_id": "aft",
            "roles": [{"role": "tool_provider", "tools": READ_TOOLS.map(|name| json!({"name": name, "schema": {"type": "object"}}))}]
        })]),
        stop,
    );
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let tools = backend.tools().await.expect("map tools resolve");
    let names: Vec<&str> = tools
        .map
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    for required in [
        "read",
        "grep",
        "glob",
        "search",
        "outline",
        "zoom",
        "git_history",
        "read_json",
        "submit",
    ] {
        assert!(names.contains(&required), "{names:?} missing {required}");
    }
    assert!(!names.contains(&"web_search"), "{names:?}");
    assert!(!names.contains(&"code_search"), "{names:?}");
    assert_eq!(
        tools
            .map
            .iter()
            .find(|tool| tool["name"] == "submit")
            .unwrap(),
        &map_lane::submit_tool_declaration()
    );
    let network = declared_network(&tools.map, &tools.providers);
    assert_eq!(
        network,
        crate::entorhinal_sessions::Network::No,
        "a map session has no web-search binding"
    );
    let session = backend
        .open(
            SessionKind {
                slot: Slot {
                    task: 1,
                    lane: Lane::Map,
                    group: None,
                },
                attempt: 1,
            },
            &test_route(None),
            root,
        )
        .await
        .expect("map session opens");
    let declared: Vec<&str> = session
        .tools
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(!declared.contains(&"web_search"), "{declared:?}");
    assert!(!declared.contains(&"code_search"), "{declared:?}");
    assert!(declared.contains(&"submit"), "{declared:?}");
    drop(session);
}

#[tokio::test]
async fn explore_session_tools_have_submit_and_search() {
    use crate::sidekick::lanes::explore as explore_lane;
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    *event.description.lock().unwrap() = plans_description();
    let manager = event.runtime();
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(
        &manager,
        root.clone(),
        vec![Task::Explore {
            explore: "explore".into(),
            root: None,
        }],
    );
    let modules = vec![json!({
        "module_id": "aft",
        "roles": [{"role": "tool_provider", "tools": READ_TOOLS.map(|name| json!({"name": name, "schema": {"type": "object"}}))}]
    })];
    bind_caller_scope(&manager, &call.caller_session);
    let backend = BrocaLanesBackend::new(
        manager.clone(),
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(modules.clone()),
        stop,
    );
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let tools = backend.tools().await.expect("explore tools resolve");
    let names: Vec<&str> = tools
        .explore
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    // An explore session declares map's direct tools plus the research
    // answer submit. The shared web and code search declarations merge into
    // the same base when the daemon catalog provides them.
    for required in [
        "read",
        "grep",
        "glob",
        "search",
        "outline",
        "zoom",
        "git_history",
        "read_json",
        "submit",
    ] {
        assert!(names.contains(&required), "{names:?} missing {required}");
    }
    assert_eq!(
        tools
            .explore
            .iter()
            .find(|tool| tool["name"] == "submit")
            .unwrap(),
        &explore_lane::submit_tool_declaration()
    );
    let merged = tools_with_search(
        select_reader_tools(&modules).expect("reader tools resolve"),
        &[crate::fetch_plan::capability::search_fixture()],
    );
    let merged_names: Vec<&str> = merged
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(merged_names.contains(&"web_search"), "{merged_names:?}");
    assert!(merged_names.contains(&"code_search"), "{merged_names:?}");
    assert_eq!(
        declared_network(&merged, &[crate::fetch_plan::capability::search_fixture()]),
        crate::entorhinal_sessions::Network::Yes,
        "an explore session with the shared search declarations reaches the web"
    );
    let session = backend
        .open(
            SessionKind {
                slot: Slot {
                    task: 1,
                    lane: Lane::Explore,
                    group: None,
                },
                attempt: 1,
            },
            &test_route(None),
            root,
        )
        .await
        .expect("explore session opens");
    let declared: Vec<&str> = session
        .tools
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(declared.contains(&"submit"), "{declared:?}");
    drop(session);
}

#[tokio::test]
async fn two_map_tasks_in_one_call_each_inline_up_to_their_own_budget() {
    use crate::sidekick::lanes::map as map_lane;
    let scratch = prefrontal_test_support::ScratchDir::new("sidekick-two-map-budgets");
    let root = scratch.path().to_path_buf();
    let lines: Vec<String> = (1..=1500).map(|n| format!("line {n:04}")).collect();
    let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
    let write = |name: &str| {
        let mut bytes = Vec::new();
        for line in &refs {
            bytes.extend_from_slice(line.as_bytes());
            bytes.extend_from_slice(b"\n");
        }
        std::fs::write(root.join(name), bytes).unwrap();
    };
    write("a.txt");
    write("b.txt");
    let budget = 10_000;
    let first = map_lane::validate_ranges(
        &root,
        &[map_lane::SubmitItem {
            path: "a.txt".into(),
            start_line: 1,
            end_line: 1200,
            why: "first".into(),
        }],
    );
    let second = map_lane::validate_ranges(
        &root,
        &[map_lane::SubmitItem {
            path: "b.txt".into(),
            start_line: 1,
            end_line: 1200,
            why: "second".into(),
        }],
    );
    assert!(first.1.is_empty() && second.1.is_empty());
    let first_answer = map_lane::render_answer(&root, &map_lane::merge_ranges(&first.0), budget);
    let second_answer = map_lane::render_answer(&root, &map_lane::merge_ranges(&second.0), budget);
    assert!(first_answer.contains("a.txt:1-1200"), "{first_answer}");
    assert!(!first_answer.contains("a.txt:1-1200: "), "{first_answer}");
    assert!(second_answer.contains("b.txt:1-1200"), "{second_answer}");
}

fn sidekick_event_runner(
    start_after: Duration,
    end_after: Duration,
    reply: &str,
) -> Arc<crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::EventBroca> {
    let runner = crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::EventBroca::new(
        start_after,
        end_after,
        reply,
    );
    // Broca's role description advertises plans even for review sessions.
    *runner.description.lock().unwrap() = json!({
        "majors": [{"version":"llm-runner/v1", "ops":["session.baseline"]}],
        "capabilities": ["plans"]
    });
    runner
}

fn plans_description() -> Value {
    json!({
        "majors": [{
            "version": "llm-runner/v1",
            "ops": ["session.send", "session.baseline", "session.read", "run.status", "run.result"]
        }],
        "capabilities": [
            "plans",
            crate::fetch_plan::plan::OPTIONAL_TOOLS_CAPABILITY,
            "delivery_order",
        ]
    })
}

#[tokio::test]
async fn worker_placement_sidekick_opens_selected_harness() {
    let placement = prefrontal_core::manager::substrate::WorkerPlacement::new(
        "thalamus-harness",
        Some("opencode2"),
    );
    let routing = Arc::new(BackendRouting {
        placement: Some(placement.clone()),
        ..Default::default()
    });
    assert_sidekick_placement(routing, placement).await;
}

#[tokio::test]
async fn sidekick_non_broca_review_range_first_send_uses_its_live_worktree_scope() {
    let caller = LaneRepo::new("review-caller");
    let linked = caller.worktree("review-branch");
    let base = linked.git(&["rev-parse", "HEAD"]);
    linked.write("a.rs", "// A new comment.\nfn a() {}\n");
    linked.git(&["add", "a.rs"]);
    linked.git(&["commit", "-qm", "prose change"]);
    let placement = prefrontal_core::manager::substrate::WorkerPlacement::new(
        "thalamus-harness",
        Some("opencode2"),
    );
    let runner = sidekick_event_runner(Duration::ZERO, Duration::ZERO, r#"{"flags":[]}"#);
    let manager = routed_manager(
        &runner,
        Arc::new(BackendRouting {
            placement: Some(placement.clone()),
            ..Default::default()
        }),
    );
    manager
        .work
        .set_worker_runner_for_test(runner.placed_consumer(placement));
    *runner.require_send_workdir.lock().unwrap() = Some(manager.store.clone());
    manager
        .core_ctx
        .projects_consumer
        .store(Arc::new(LaneProjects(vec![(
            caller.root(),
            "review-caller",
            "workspace",
        )])));
    let (call, stop) = backend_call(
        &manager,
        caller.root(),
        vec![serde_json::from_value(json!({
            "review": format!("{base}..HEAD"), "root": linked.root(), "files": ["a.rs"],
        }))
        .unwrap()],
    );
    bind_caller_scope(&manager, &call.caller_session);
    let backend = test_backend(manager.clone(), &call, stop);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let outcome = run_lanes(&backend, call.request.clone(), LEAD_LIMITS).await;
    let LeadOutcome::Completed { report, .. } = &outcome else {
        panic!("{}", outcome.text())
    };
    assert!(report.lanes[0].report.commits[0].reviewed);
    let requests = runner.scoped_requests.lock().unwrap();
    let (_, scope) = requests
        .iter()
        .find(|(request, _)| request["method"] == "session.send")
        .unwrap();
    assert_eq!(
        manager
            .store
            .session_scope_workdir(&scope.scope_ref)
            .unwrap()
            .as_deref(),
        linked.root().to_str(),
    );
}

#[tokio::test]
async fn sidekick_thalamus_review_accepts_validated_empty_flags_without_text() {
    let repo = LaneRepo::new("structured-review");
    repo.write("a.rs", "// A new comment.\nfn a() {}\n");
    repo.git(&["add", "a.rs"]);
    let placement = prefrontal_core::manager::substrate::WorkerPlacement::new(
        "thalamus-harness",
        Some("opencode2"),
    );
    let runner = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "");
    let sample: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/structured-output-v1/final-text-passed.json"
    ))
    .unwrap();
    let mut report = sample["run_status"]["structured_output"].clone();
    report["value"] = json!({"flags": []});
    *runner.result_structured_output.lock().unwrap() = Some(report);
    runner.description.lock().unwrap()["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("structured_output"));
    let manager = routed_manager(
        &runner,
        Arc::new(BackendRouting {
            placement: Some(placement.clone()),
            ..Default::default()
        }),
    );
    manager
        .work
        .set_worker_runner_for_test(runner.placed_consumer(placement));
    let (call, stop) = backend_call(&manager, repo.root(), vec![review_task()]);
    bind_caller_scope(&manager, &call.caller_session);
    let backend = test_backend(manager.clone(), &call, stop);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());

    let result = run_lanes(&backend, call.request.clone(), LEAD_LIMITS).await;

    assert!(
        matches!(result, LeadOutcome::Completed { .. }),
        "{}",
        result.text()
    );
    assert!(result.text().contains("No findings."), "{}", result.text());
    assert_eq!(result.report().lanes[0].report.sessions_opened, 1);
    assert_eq!(runner.count("session.send"), 1);
}

#[tokio::test]
async fn sidekick_non_broca_run_end_wakes_the_lane_via_subscription_before_the_poll() {
    let runner = sidekick_event_runner(Duration::ZERO, Duration::from_millis(5), "the answer");
    runner.publish_end.store(false, Ordering::SeqCst);
    runner.subscribe_end.store(true, Ordering::SeqCst);
    *runner.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline", "session.subscribe"]}], "capabilities":["plans"]});
    let manager = runner.runtime();
    let mut route = test_route(None);
    route.runner = Some(serde_json::from_value(json!({"provider":"openai","model":"gpt-5","module":"thalamus-harness","harness":"opencode2"})).unwrap());
    manager.work.set_worker_runner_for_test(
        runner.placed_consumer(route.runner.as_ref().unwrap().placement()),
    );
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(&manager, root.clone(), vec![review_task()]);
    bind_caller_scope(&manager, &call.caller_session);
    let backend = test_backend(manager.clone(), &call, stop);
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let mut session = backend
        .open_session(SessionSpec {
            slot: Slot {
                task: 1,
                lane: Lane::Review,
                group: Some(1),
            },
            attempt: 1,
            route,
            route_exclusions: Vec::new(),
            binding: root,
        })
        .await
        .unwrap();
    let answer = tokio::time::timeout(Duration::from_secs(1), session.send("review this".into()))
        .await
        .expect("the subscribed run end must beat the fallback poll")
        .unwrap();
    assert_eq!(answer, "the answer");
    assert_eq!(runner.count("session.subscribe"), 1);
    assert_eq!(
        manager.core_ctx.broca_run_events.health()["attached_polls"],
        0
    );
}

#[tokio::test]
async fn worker_placement_sidekick_uses_broca_for_uncapped_route() {
    use prefrontal_core::manager::substrate::WorkerPlacement;
    let (recorder, link) =
        crate::routing_cooldown::declared_select_tests::recorded("broca-uncapped");
    assert_sidekick_placement(Arc::new(recorder), WorkerPlacement::default()).await;
    assert_eq!(link.select_params().len(), 1);
}

#[test]
fn sidekick_stage_error_logs_refusal_code_message_and_detail_on_one_bounded_line() {
    let detail = json!({"field":"scope", "problem":"workdir_missing", "extra":"other detail"});
    let refusal = crate::llm_runner_consumer::LlmRunnerConsumerError::Module {
        method: "session.send".into(),
        code: "invalid_params".into(),
        message: format!("no workdir\n{}", "é".repeat(1024)),
        detail: Some(detail),
    };
    let line = stage_failure(&consumer_stage_error("invalid_params", refusal));
    for text in [
        "invalid_params",
        "no workdir",
        "scope",
        "workdir_missing",
        "other detail",
    ] {
        assert!(line.contains(text), "missing {text}: {line}");
    }
    assert!(!line.contains('\n'));
    assert!(line.len() < 1024, "{} bytes", line.len());
}

async fn assert_sidekick_placement(
    routing: Arc<dyn crate::routing_cooldown::RouteCooldownRecorder>,
    placement: prefrontal_core::manager::substrate::WorkerPlacement,
) {
    use crate::sidekick::lanes::LaneSession;
    let runner = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "answer");
    let mut description = plans_description();
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("structured_output"));
    *runner.description.lock().unwrap() = description;
    let manager = routed_manager(&runner, routing);
    manager
        .work
        .set_worker_runner_for_test(runner.placed_consumer(placement.clone()));
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(
        &manager,
        root.clone(),
        vec![Task::Explore {
            explore: "read".into(),
            root: None,
        }],
    );
    bind_caller_scope(&manager, &call.caller_session);
    let store = manager.store.clone();
    let backend = BrocaLanesBackend::new(
        manager,
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(reader_modules(true, true)),
        stop,
    );
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let slot = Slot {
        task: 1,
        lane: Lane::Explore,
        group: None,
    };
    let route = backend.select_route(slot, Vec::new()).await.unwrap();
    let mut session = backend
        .open(SessionKind { slot, attempt: 1 }, &route, root)
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    assert_eq!(session.consumer.runner_name(), placement.module);
    assert!(session.uses_submit_tool());
    let task_session = store
        .agent_sidekick_sessions(&call.request_id)
        .unwrap()
        .into_iter()
        .find(|row| row.session_id == session.session_id)
        .unwrap();
    let stored: Value = serde_json::from_str(task_session.model_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        stored["route"],
        json!({
            "provider": route.model.provider,
            "model": route.model.model,
            "variant": route.model.variant,
        })
    );
    let row = store
        .session_scope_for_ref(&session.scope.as_ref().unwrap().selector.scope_ref)
        .unwrap()
        .unwrap();
    assert_eq!(row.harness.as_str(), placement.harness);
    let expected_tool_harness = if placement.module == "broca" {
        "runner"
    } else {
        "opencode2"
    };
    assert_eq!(
        provider_preflight_scope(&row).unwrap().harness,
        expected_tool_harness
    );
    let subject = json!({"kind":"session", "runner":placement.module, "harness":placement.harness,
        "session":format!("alfonso:{}", session.session_id)});
    let facts = store.attribution_read(0, 500).unwrap().facts;
    assert!(
        facts.iter().any(|fact| json!(fact.subject) == subject),
        "{facts:?}"
    );
    session
        .send("Read the repository".into())
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let facts = store.attribution_read(0, 500).unwrap().facts;
    assert!(
        facts.iter().any(|fact| json!(fact.parent) == subject
            && json!(fact.subject)["harness"] == placement.harness),
        "{facts:?}"
    );
    let bindings = runner.bindings.lock().unwrap();
    assert!(bindings
        .iter()
        .any(|(_, bind, method)| method == "role.describe"
            && bind.harness == placement.harness
            && bind.session.ends_with(&session.session_id)));
    assert!(bindings.iter().any(|(target, bind, method)| {
        matches!(target, subc_protocol::RouteTarget::ManagementSurface { module_id } if module_id == &placement.module)
            && method == "session.send" && bind.harness == placement.harness
    }));
}

async fn lane_admission_task(
    task: Task,
    description: Value,
    unreadable_for: Duration,
) -> (
    TaskResult,
    Arc<crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::EventBroca>,
    Arc<BackendRouting>,
    Duration,
) {
    let reply = match task.lane() {
        Lane::Map => r#"{"ranges":[]}"#,
        Lane::Explore => r#"{"answer":"runner recovered"}"#,
        Lane::Review => unreachable!(),
    };
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, reply);
    *event.description.lock().unwrap() = description;
    let routing = Arc::new(BackendRouting::default());
    let manager = routed_manager(&event, routing.clone());
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(&manager, root.clone(), vec![task.clone()]);
    bind_caller_scope(&manager, &call.caller_session);
    let backend = BrocaLanesBackend::new(
        manager,
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(reader_modules(false, false)),
        stop,
    );
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let started = tokio::time::Instant::now();
    *event.unreadable_describe_until.lock().unwrap() = Some(started + unreadable_for);
    let result = crate::sidekick::lanes::execute_task(
        &backend,
        TaskContext {
            position: 1,
            task,
            binding: root,
            limits: LEAD_LIMITS,
        },
    )
    .await;
    (result, event, routing, started.elapsed())
}

fn repository_lane_tasks() -> [Task; 2] {
    [
        Task::Map {
            map: "map retries".into(),
            root: None,
        },
        Task::Explore {
            explore: "where are retries handled?".into(),
            root: None,
        },
    ]
}

#[tokio::test(start_paused = true)]
async fn sidekick_cut_replies_are_incomplete_but_a_short_reply_is_whole() {
    let repo = LaneRepo::new("sidekick-cut-replies");
    let short = "The reader handles frames in dispatch.";
    let partial = "Frames arrive as `Frame::Tool(Box";
    for (source, reply, reason) in [
        ("status", partial, Some("output_limit")),
        ("result", partial, Some("output_limit")),
        ("stream", partial, Some("provider_stream_cut")),
        (
            "text",
            r#"{"answer":"Unfinished"#,
            Some("unterminated_submit"),
        ),
        ("stop", short, None),
    ] {
        let runner = sidekick_event_runner(Duration::ZERO, Duration::ZERO, reply);
        let mut description = plans_description();
        match source {
            "status" => *runner.terminal_finish.lock().unwrap() = Some("length".into()),
            "result" => {
                description["capabilities"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!("structured_output"));
                *runner.result_finish.lock().unwrap() = Some("length".into());
            }
            "stream" => {
                *runner.terminal_lineage_error.lock().unwrap() = Some(json!({
                    "class": "provider_error", "provider_code": "provider_error", "status": 200,
                    "message": "stream chunk: error decoding response body"
                }));
            }
            _ => {}
        }
        *runner.description.lock().unwrap() = description;
        let manager = routed_manager(&runner, Arc::new(BackendRouting::default()));
        let (call, stop) = backend_call(
            &manager,
            repo.root(),
            vec![repository_lane_tasks()[1].clone()],
        );
        bind_caller_scope(&manager, &call.caller_session);
        let backend = BrocaLanesBackend::new(
            manager,
            &call,
            call.request_id.clone(),
            ToolModules::Fixed(reader_modules(false, false)),
            stop,
        );
        let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
        let outcome = run_lanes(&backend, call.request.clone(), LEAD_LIMITS).await;
        assert!(
            outcome.text().contains(reply),
            "{source}: {}",
            outcome.text()
        );
        if let Some(reason) = reason {
            assert!(
                matches!(outcome, LeadOutcome::Partial { .. }),
                "{source}: {outcome:?}"
            );
            assert_eq!(
                outcome.report().incomplete_reply(),
                Some(reason),
                "{source}"
            );
            assert_eq!(outcome.report().status(), "failed", "{source}");
            assert!(!outcome.report().lanes[0].answered, "{source}");
        } else {
            assert!(
                matches!(outcome, LeadOutcome::Completed { .. }),
                "{outcome:?}"
            );
        }
        if source == "stream" {
            let routes = &outcome.report().lanes[0].report.routes;
            assert!(routes.len() >= 2);
            assert_eq!(
                routes[0].route, routes[1].route,
                "the cut stream retries the same route"
            );
        }
        if source == "result" {
            assert_eq!(runner.count("run.result"), 1);
        }
        let replayed = run_lanes(&backend, call.request.clone(), LEAD_LIMITS).await;
        assert_eq!(replayed.report().incomplete_reply(), reason, "{source}");
        assert_eq!(replayed.text(), outcome.text());
    }
}

#[tokio::test(start_paused = true)]
async fn sidekick_submit_tool_harvests_the_run_result_without_a_closing_step() {
    for task in repository_lane_tasks() {
        submit_lane_task(task, true, false).await;
    }
}

#[tokio::test(start_paused = true)]
async fn sidekick_submit_tool_rechecks_ranges_and_citations_on_one_correction() {
    for task in repository_lane_tasks() {
        submit_lane_task(task, true, true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn sidekick_without_submit_tool_still_harvests_the_core_tool_call() {
    submit_lane_task(repository_lane_tasks()[0].clone(), false, false).await;
}

#[tokio::test(start_paused = true)]
async fn sidekick_explore_completion_reads_only_the_suffix_after_legacy_submit() {
    submit_lane_task(repository_lane_tasks()[1].clone(), false, false).await;
}

async fn submit_lane_task(task: Task, structured: bool, rejected: bool) {
    let lane = task.lane();
    let legacy_explore = lane == Lane::Explore && !structured;
    let mut value = match lane {
        Lane::Map => json!({"ranges": [
            {"path": "answer.rs", "start_line": 1, "end_line": 1, "why": "found here"}
        ]}),
        Lane::Explore => json!({"answer": "The marker is at answer.rs:1."}),
        Lane::Review => unreachable!(),
    };
    if lane == Lane::Map && rejected {
        value["ranges"].as_array_mut().unwrap().push(json!({
            "path": "missing.rs", "start_line": 20, "end_line": 21, "why": "missing file"
        }));
    }
    // The runner never returns assistant prose. Only the per-run report (or
    // the core tool call on a legacy runner) can supply this turn's answer.
    let event = sidekick_event_runner(Duration::ZERO, Duration::from_secs(1), "");
    event
        .honor_read_cursor
        .store(legacy_explore, Ordering::SeqCst);
    let mut description = plans_description();
    if structured {
        description["capabilities"]
            .as_array_mut()
            .unwrap()
            .push(json!("structured_output"));
        *event.result_structured_output.lock().unwrap() = Some(json!({
            "mode": "submit_tool", "enforcement": "enforced", "validation": "passed", "value": value
        }));
    }
    *event.description.lock().unwrap() = description;
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    let root = manager.core_ctx.project_root.clone();
    std::fs::write(root.join("answer.rs"), "const MARKER: u32 = 42;\n").unwrap();
    let (call, stop) = backend_call(&manager, root.clone(), vec![task.clone()]);
    bind_caller_scope(&manager, &call.caller_session);
    let backend = BrocaLanesBackend::new(
        manager.clone(),
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(reader_modules(false, false)),
        stop,
    );
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    if lane == Lane::Explore {
        let reads = crate::sidekick::lanes::reads::from_calls(
            &root,
            [(
                "read",
                &json!({"filePath":"answer.rs"}),
                "1: const MARKER: u32 = 42;\n",
            )],
        );
        manager
            .store
            .record_sidekick_relay_read(
                &call.request_id,
                if rejected { 2 } else { 1 },
                "evidence",
                &serde_json::to_string(&reads).unwrap(),
            )
            .unwrap();
    }
    let legacy_submit = async {
        if structured {
            return;
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while event.count("session.send") == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let sessions = manager
                .store
                .agent_sidekick_sessions(&call.request_id)
                .unwrap();
            manager
                .sidekick_map_submit_call(&sessions[0].session_id, value.clone())
                .await
                .unwrap();
        })
        .await
        .expect("call the core tool before the runner ends");
    };
    let (result, ()) = tokio::join!(
        crate::sidekick::lanes::execute_task(
            &backend,
            TaskContext {
                position: 1,
                task,
                binding: root.clone(),
                limits: LEAD_LIMITS,
            },
        ),
        legacy_submit
    );
    assert!(result.answered, "{}", result.text);
    if legacy_explore {
        assert_eq!(backend.sibling_root_hint(1, &root).await, None);
    }
    assert_eq!(result.report.sessions_opened, 1);
    let count = if rejected { 2 } else { 1 };
    let journals = manager
        .store
        .sidekick_lane_journals(&call.request_id)
        .unwrap();
    assert_eq!(
        journals.len(),
        1,
        "the correction stays in the same session"
    );
    let journal: lane_resume::Journal = serde_json::from_str(&journals[0].1).unwrap();
    assert_eq!(journal.submit_count, count);
    assert_eq!(journal.turns.len(), count);
    for turn in journal.turns {
        assert_eq!(turn.reply.unwrap().unwrap(), value.to_string());
    }
    let requests = event.requests.lock().unwrap();
    if legacy_explore {
        let evidence_cursors: Vec<_> = requests
            .iter()
            .filter(|request| request["method"] == "session.read")
            .filter_map(|request| request["params"]["from_ordinal"].as_u64())
            .collect();
        assert_eq!(
            evidence_cursors,
            [0, 2, 2],
            "neither completion nor the root note may reread ordinal zero"
        );
    }
    let sends: Vec<_> = requests
        .iter()
        .filter(|request| request["method"] == "session.send")
        .collect();
    assert_eq!(sends.len(), count);
    assert_eq!(
        event.count("run.result"),
        if structured { count } else { 0 }
    );
    let first = &sends[0]["params"];
    assert_eq!(
        first["plan"]["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| {
                item["provider"] == prefrontal_core::MODULE_ID
                    && item["params"]["submit"] == lane.as_str()
            }),
        !structured,
    );
    if structured {
        let declaration = match lane {
            Lane::Map => crate::sidekick::lanes::map::submit_tool_declaration(),
            Lane::Explore => crate::sidekick::lanes::explore::submit_tool_declaration(),
            Lane::Review => unreachable!(),
        };
        for send in &sends {
            let output = &send["params"]["structured_output"];
            assert_eq!(output["mode"], "submit_tool");
            assert_eq!(output["schema"], declaration["input_schema"]);
        }
    } else {
        assert!(first.get("structured_output").is_none());
    }
    if lane == Lane::Map {
        assert!(
            result.text.contains("const MARKER: u32 = 42;"),
            "{}",
            result.text
        );
        assert_eq!(
            result.text.contains("dropped: missing.rs:"),
            rejected,
            "{}",
            result.text
        );
    } else {
        assert!(result.text.contains(value["answer"].as_str().unwrap()));
        assert_eq!(result.text.contains("Citation check:"), rejected);
        assert_eq!(
            result.report.citation_failures.len(),
            if rejected { 2 } else { 0 }
        );
    }
    if rejected {
        let feedback = sends[1]["params"]["prompt"].as_str().unwrap();
        let path = if lane == Lane::Map {
            "missing.rs:"
        } else {
            "answer.rs:"
        };
        assert!(feedback.contains(path), "{feedback}");
    }
}

#[tokio::test(start_paused = true)]
async fn lane_tasks_wait_out_an_unreadable_runner_then_complete_on_the_same_route() {
    for task in repository_lane_tasks() {
        // The outage outlasts a single launch admission attempt.
        let (result, event, routing, elapsed) =
            lane_admission_task(task, plans_description(), Duration::from_secs(46)).await;
        assert!(result.answered, "{}", result.text);
        assert_eq!(routing.inputs.lock().unwrap().len(), 1);
        assert_eq!(result.report.routes.len(), 1);
        assert_eq!(result.report.sessions_opened, 1);
        assert_eq!(event.count("session.send"), 1);
        assert!(event.count("role.describe") >= 6);
        assert!(elapsed >= Duration::from_secs(53), "{elapsed:?}");
        assert!(elapsed < Duration::from_secs(60), "{elapsed:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn lane_tasks_fail_at_once_when_the_runner_answers_without_plans() {
    for task in repository_lane_tasks() {
        let mut description = plans_description();
        description["capabilities"] = json!([]);
        let (result, event, routing, elapsed) =
            lane_admission_task(task, description, Duration::ZERO).await;
        assert!(!result.answered);
        assert_eq!(result.text, "Failed (lane_plan_unavailable): The runner doesn't accept tool plans, which a sidekick reader needs for its repository tools, so the reader didn't start.");
        assert_eq!(routing.inputs.lock().unwrap().len(), 1);
        assert_eq!(event.count("role.describe"), 1);
        assert_eq!(event.count("session.send"), 0);
        assert_eq!(result.report.sessions_opened, 0);
        assert_eq!(elapsed, Duration::ZERO);
    }
}

fn reader_modules(codemode: bool, search: bool) -> Vec<Value> {
    let mut modules = vec![json!({
        "module_id": "aft",
        "roles": [{"role": "tool_provider", "tools": READ_TOOLS.map(|name| json!({
            "name": name,
            "description": format!("{name} a file"),
            "schema": {"type": "object"},
            "capabilities": if name == "read" { vec!["code.read/v1"] } else { vec![] }
        }))}]
    })];
    if codemode {
        modules.push(json!({
            "module_id": "basal",
            "capabilities": {"provides": ["tool-provider/v1"]},
            "roles": [{"role": "tool_provider", "tools": [
                {"name": "codemode", "description": "Run a program", "schema": {"type": "object", "properties": {"code": {"type": "string"}}}, "capabilities": ["basal:codemode/v1"]},
                {"name": "model", "schema": {"type": "object"}}
            ]}]
        }));
    }
    if search {
        modules.push(json!({
            "module_id": "plexus",
            "capabilities": {"provides": ["tool-provider/v1"]},
            "roles": [{"role": "tool_provider", "tools": [
                {"name": "web_search", "description": "Search the public web.", "schema": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}, "capabilities": ["web.search/v1"]},
                {"name": "code_search", "description": "Search public code.", "schema": {"type": "object"}, "capabilities": ["code.search.public/v1"]}
            ]}]
        }));
    }
    modules
}

#[tokio::test]
async fn lane_provider_items_never_preflight_unrelated_providers() {
    use crate::fetch_plan::preflight::{ManifestCache, Preflighter};
    for search in [false, true] {
        let port = Arc::new(LaneCatalogPort {
            malformed_describe: vec!["cerebellum".into()],
            ..Default::default()
        });
        let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "fixture");
        let mut modules = reader_modules(true, true);
        modules.push(json!({
            "module_id": "cerebellum",
            "capabilities": {"provides": ["tool-provider/v1"]},
            "roles": [{"role": "tool_provider", "tools": [
                {"name":"browser_use", "capabilities":["browser.use/v1"]},
                {"name":"computer_use", "capabilities":["computer.use/v1"]}
            ]}]
        }));
        let (items, codemode) = lane_plan::provider_items(
            &preflighter,
            &modules,
            Path::new("/repo"),
            search,
            codemode_declaration(&modules).as_ref(),
            true,
        )
        .await
        .unwrap();
        assert_eq!(items.len(), usize::from(search));
        assert_eq!(codemode.unwrap().item.provider, "basal");
        assert_eq!(
            *port.describes.lock().unwrap(),
            if search {
                vec!["plexus", "basal"]
            } else {
                vec!["basal"]
            }
        );
        assert!(port
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|(module, _)| module == "plexus" || module == "basal"));
    }
}

/// The daemon's catalog lists Plexus's tools without capability tags.
#[tokio::test]
async fn an_untagged_catalog_still_gives_a_lookup_the_code_search() {
    use crate::fetch_plan::preflight::{ManifestCache, Preflighter};
    let port = Arc::new(LaneCatalogPort::default());
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "fixture");
    let mut modules = reader_modules(false, true);
    let plexus = modules
        .iter_mut()
        .find(|module| module["module_id"] == "plexus")
        .unwrap();
    for tool in plexus["roles"][0]["tools"].as_array_mut().unwrap() {
        tool.as_object_mut().unwrap().remove("capabilities");
    }
    let (items, _) =
        lane_plan::provider_items(&preflighter, &modules, Path::new("/repo"), true, None, true)
            .await
            .unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].item.provider, "plexus");
    assert_eq!(items[0].tools[0].name, "code_search");
}

#[tokio::test]
async fn lane_provider_items_skip_failed_search_discovery_but_require_selected_codemode() {
    use crate::fetch_plan::preflight::{ManifestCache, Preflighter};
    let port = Arc::new(LaneCatalogPort {
        malformed_describe: vec!["broken-search".into(), "basal".into()],
        ..Default::default()
    });
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "fixture");
    let mut modules = reader_modules(true, true);
    let mut broken = modules
        .iter()
        .find(|module| module["module_id"] == "plexus")
        .unwrap()
        .clone();
    broken["module_id"] = json!("broken-search");
    modules.insert(0, broken);
    let (items, codemode) =
        lane_plan::provider_items(&preflighter, &modules, Path::new("/repo"), true, None, true)
            .await
            .unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].item.provider, "plexus");
    assert!(codemode.is_none());
    let error = lane_plan::provider_items(
        &preflighter,
        &modules,
        Path::new("/repo"),
        false,
        codemode_declaration(&modules).as_ref(),
        true,
    )
    .await
    .unwrap_err();
    assert!(error.contains("role.describe decode failed"), "{error}");
    assert_eq!(
        *port.describes.lock().unwrap(),
        ["broken-search", "plexus", "basal"]
    );
}

#[tokio::test]
async fn lane_provider_items_use_live_presets_even_when_daemon_tools_differ() {
    use crate::fetch_plan::preflight::{ManifestCache, Preflighter};
    let port = Arc::new(LaneCatalogPort::default());
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        port.clone(),
        "fixture-machine",
    );
    let mut modules = reader_modules(true, true);
    let plexus = modules
        .iter_mut()
        .find(|module| module["module_id"] == "plexus")
        .unwrap();
    plexus["roles"][0]["tools"][1]["name"] = json!("daemon_code_search");
    let (search, codemode) = lane_plan::provider_items(
        &preflighter,
        &modules,
        Path::new("/repo"),
        true,
        codemode_declaration(&modules).as_ref(),
        true,
    )
    .await
    .unwrap();
    assert_eq!(search.len(), 1);
    assert_eq!(search[0].item.preset.as_deref(), Some("reader"));
    assert_eq!(
        search[0]
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["code_search"]
    );
    assert_eq!(
        search[0].tools[0].capabilities,
        ["code.search.public/v1", "plexus:code.search/v1"]
    );
    let codemode = codemode.unwrap();
    assert_eq!(codemode.item.preset.as_deref(), Some("reader"));
    assert_eq!(
        codemode
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["codemode"]
    );
    assert_eq!(
        *port.requests.lock().unwrap(),
        [
            ("plexus".into(), json!({"params": {}})),
            ("plexus".into(), json!({"preset":"reader", "params": {}})),
            ("basal".into(), json!({"params": {}})),
            ("basal".into(), json!({"preset":"reader", "params": {}})),
        ]
    );
}

fn bind_caller_scope(manager: &ManagerRuntime, caller: &str) {
    let path = manager.core_ctx.project_root.join("store.db");
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            "INSERT OR IGNORE INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
             VALUES ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',1,'opencode','agent',?1,1,1)",
            [format!("opencode:{caller}")],
        )
        .unwrap();
}

fn plan_provider<'a>(plan: &'a Value, provider: &str) -> &'a Value {
    plan["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == provider)
        .unwrap_or_else(|| panic!("{provider} missing from {plan}"))
}

fn composed_names<'a>(plan: &'a Value, provider: &str) -> Vec<&'a str> {
    plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == provider)
        .unwrap_or_else(|| panic!("{provider} missing from composition {plan}"))["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect()
}

fn lane_catalog_names(catalog: &Value) -> std::collections::BTreeSet<&str> {
    catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect()
}

fn assert_lane_catalog_names(plan: &Value, provider: &str, catalog: &Value) {
    let planned: std::collections::BTreeSet<_> =
        composed_names(plan, provider).into_iter().collect();
    assert_eq!(
        planned,
        lane_catalog_names(catalog),
        "{provider}: {}",
        plan["tool_items"]
    );
    let planned_tools = plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == provider)
        .unwrap()["tools"]
        .as_array()
        .unwrap();
    for served in catalog["tools"].as_array().unwrap() {
        let planned = planned_tools
            .iter()
            .find(|tool| tool["name"] == served["name"])
            .unwrap();
        let tags = |tool: &Value| -> std::collections::BTreeSet<String> {
            tool["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tag| tag.as_str().unwrap().to_owned())
                .collect()
        };
        assert_eq!(
            tags(planned),
            tags(served),
            "{provider}: {}",
            served["name"]
        );
    }
}

#[tokio::test]
async fn lane_plan_catalogs_match_composed_tool_names_for_each_lane_and_relay() {
    use crate::fetch_plan::plan::RunnerCapabilities;
    let modules = reader_modules(true, true);
    for lane in [Lane::Map, Lane::Explore] {
        for relay_web_search in [false, true] {
            let (aft, aft_tools) = lane_plan::aft_tools_from_modules(&modules).unwrap();
            let (search, codemode) = lane_plan::provider_items(
                &lane_catalog_preflighter(),
                &modules,
                Path::new("/repo"),
                lane == Lane::Explore,
                codemode_declaration(&modules).as_ref(),
                true,
            )
            .await
            .unwrap();
            let composed = lane_plan::compose(
                lane,
                &aft,
                aft_tools,
                &[],
                &modules,
                search,
                codemode,
                RunnerCapabilities {
                    declares_optional_tools: true,
                    ..RunnerCapabilities::default()
                },
                relay_web_search,
                true,
            )
            .unwrap()
            .build()
            .unwrap();
            let plan = &composed.plan.value;
            for item in plan["tool_items"].as_array().unwrap() {
                let provider = item["provider"].as_str().unwrap();
                let catalog = if provider == prefrontal_core::MODULE_ID {
                    lane_plan::answer_catalog(
                        &json!({"preset": item["preset"], "params": item["params"]}),
                        &composed.fetch,
                    )
                    .unwrap()
                } else if provider == "aft" {
                    assert_eq!(item["preset"], "reader");
                    let module = modules
                        .iter()
                        .find(|module| module["module_id"] == provider)
                        .unwrap();
                    json!({"tools": module["roles"][0]["tools"]})
                } else {
                    let mut request = json!({"params": item["params"]});
                    if let Some(preset) = item.get("preset") {
                        request["preset"] = preset.clone();
                    }
                    if provider == "basal" || provider == "plexus" {
                        assert_eq!(item["preset"], "reader", "{item}");
                        assert_eq!(item["params"], json!({}));
                    }
                    lane_fixture_catalog(provider, &request).unwrap()
                };
                assert_lane_catalog_names(plan, provider, &catalog);
            }
            assert_eq!(plan["system_text_items"].as_array().unwrap().len(), 1);
            for item in plan["system_text_items"].as_array().unwrap() {
                assert_eq!(item["provider"], prefrontal_core::MODULE_ID);
                let text_only = lane_plan::answer_catalog(
                    &json!({
                        "params": {},
                        "system_text": {"preset": item["preset"], "params": item["params"]},
                        "composition": plan["composition"],
                    }),
                    &composed.fetch,
                )
                .unwrap();
                assert_eq!(
                    lane_catalog_names(&text_only),
                    std::collections::BTreeSet::new(),
                    "{lane:?}, relay={relay_web_search}"
                );
                assert_eq!(text_only["system_text"]["tool_names"], json!([]));
                let core = plan_provider(plan, prefrontal_core::MODULE_ID);
                let combined = lane_plan::answer_catalog(
                    &json!({
                        "preset": core["preset"],
                        "params": core["params"],
                        "system_text": {"preset": item["preset"], "params": item["params"]},
                        "composition": plan["composition"],
                    }),
                    &composed.fetch,
                )
                .unwrap();
                assert_lane_catalog_names(plan, prefrontal_core::MODULE_ID, &combined);
            }
        }
    }
}

#[tokio::test]
async fn session_notices_cover_all_tool_providers_in_a_fresh_sidekick_plan() {
    use crate::fetch_plan::plan::RunnerCapabilities;
    let mut modules = reader_modules(true, true);
    for module in &mut modules {
        module["capabilities"] = json!({"provides":["tool-provider/v1", "session-notices/v1"]});
    }
    let (aft, aft_tools) = lane_plan::aft_tools_from_modules(&modules).unwrap();
    let (search, codemode) = lane_plan::provider_items(
        &lane_catalog_preflighter(),
        &modules,
        Path::new("/repo"),
        true,
        codemode_declaration(&modules).as_ref(),
        true,
    )
    .await
    .unwrap();
    let composed = lane_plan::compose(
        Lane::Explore,
        &aft,
        aft_tools,
        &[],
        &modules,
        search,
        codemode,
        RunnerCapabilities {
            declares_optional_tools: true,
            declares_delivery_order: true,
            ..Default::default()
        },
        true,
        true,
    )
    .unwrap()
    .build()
    .unwrap();
    assert_eq!(
        composed.plan.value["senders"],
        json!([
            {"module":"aft"},
            {"module":"plexus", "idle_start":true},
            {"module":"basal", "idle_start":true},
        ])
    );
}

#[tokio::test]
async fn an_explore_lane_plan_names_reader_tools_submit_search_and_codemode() {
    use crate::fetch_plan::plan::RunnerCapabilities;
    let modules = reader_modules(true, true);
    let (aft, aft_tools) = lane_plan::aft_tools_from_modules(&modules).unwrap();
    let (search, codemode) = lane_plan::provider_items(
        &lane_catalog_preflighter(),
        &modules,
        Path::new("/repo"),
        true,
        codemode_declaration(&modules).as_ref(),
        true,
    )
    .await
    .unwrap();
    let composed = lane_plan::compose(
        Lane::Explore,
        &aft,
        aft_tools,
        &[],
        &modules,
        search,
        codemode,
        RunnerCapabilities {
            declares_optional_tools: true,
            ..RunnerCapabilities::default()
        },
        true,
        true,
    )
    .unwrap()
    .build()
    .unwrap();
    let plan = &composed.plan.value;
    assert_eq!(plan["tool_items"].as_array().unwrap().len(), 4, "{plan}");
    let aft = plan_provider(plan, "aft");
    assert_eq!(aft["preset"], "reader");
    assert_eq!(aft["params"], json!({}));
    let mut aft_names = composed_names(plan, "aft");
    aft_names.sort_unstable();
    let mut expected = vec!["glob", "grep", "outline", "read", "search", "zoom"];
    expected.sort_unstable();
    assert_eq!(aft_names, expected);
    let core = plan_provider(plan, prefrontal_core::MODULE_ID);
    assert_eq!(core["preset"], "reader");
    assert_eq!(core["params"]["submit"], "explore");
    assert_eq!(core["params"]["relay_web_search"], true);
    assert_eq!(core["params"]["exclude"], json!([]));
    let core_names = composed_names(plan, prefrontal_core::MODULE_ID);
    for name in ["git_history", "read_json", "submit", "web_search"] {
        assert!(core_names.contains(&name), "{core_names:?} missing {name}");
    }
    assert!(!core_names.contains(&"code_search"), "{core_names:?}");
    let search = plan_provider(plan, "plexus");
    assert_eq!(search["preset"], "reader");
    assert_eq!(search["params"], json!({}));
    assert_eq!(search["optional"], true);
    assert_eq!(composed_names(plan, "plexus"), vec!["code_search"]);
    let basal = plan_provider(plan, "basal");
    assert_eq!(basal["preset"], "reader");
    assert_eq!(basal["params"], json!({}));
    assert_eq!(basal["optional"], true);
    assert_eq!(composed_names(plan, "basal"), vec!["codemode"]);
    let texts: Vec<&str> = plan["system_text_items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["provider"].as_str().unwrap())
        .collect();
    // Only core's role text: AFT refuses a `reader` system-text request, which
    // would fail the runner's whole plan fetch.
    assert_eq!(texts, vec![prefrontal_core::MODULE_ID]);
    assert_eq!(plan["system_text_items"][0]["preset"], "reader");
    assert_eq!(
        plan["system_text_items"][0]["params"],
        json!({"role": "sidekick.explore"})
    );
    assert!(plan.get("tools").is_none());
}

#[tokio::test]
async fn lane_search_discovery_uses_lane_scope() {
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "the plan");
    *event.description.lock().unwrap() = plans_description();
    let manager = event.runtime();
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(
        &manager,
        root.clone(),
        vec![Task::Explore {
            explore: "where is retry handled?".into(),
            root: None,
        }],
    );
    bind_caller_scope(&manager, &call.caller_session);
    let modules = reader_modules(true, true);
    let backend = BrocaLanesBackend::new(
        manager,
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(modules.clone()),
        stop,
    );
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let session = backend
        .open(
            SessionKind {
                slot: Slot {
                    task: 1,
                    lane: Lane::Explore,
                    group: None,
                },
                attempt: 1,
            },
            &test_route(None),
            root.clone(),
        )
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let scope = session.scope.as_ref().unwrap();
    let expected_ref = scope.selector.scope_ref.clone();
    let expected_epoch = scope.selector.scope_epoch;
    let expected_session = session.session_id.clone();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let mut preflighter = backend.lane_preflighter(scope, None).await.unwrap();
    preflighter.port_mut_for_tests().test_scoped_call =
        Some(Box::new(move |identity, selector, name, request| {
            assert_ne!(identity.session, "preflight");
            assert_eq!(identity.session, expected_session);
            let selector = selector.expect("lane discovery must carry the lane scope");
            assert_eq!(selector.scope_ref, expected_ref);
            assert_eq!(selector.scope_epoch, expected_epoch);
            recorded.lock().unwrap().push(name.to_owned());
            if name == "role.describe" {
                use cortexkit_role_tool_provider::describe::{Major, RoleDescribe};
                serde_json::to_value(
                    RoleDescribe::new(
                        vec![Major {
                            version: "tool-provider/v1".into(),
                            ops: vec!["tool.catalog".into(), "role.describe".into()],
                            stability: "alpha".into(),
                        }],
                        "test",
                    )
                    .with_capabilities(vec![RETIRED_CATALOG_CAPABILITY_FILTER.into()])
                    .with_tool_capabilities(["code.search.public/v1"]),
                )
                .unwrap()
            } else {
                lane_fixture_catalog("plexus", request).unwrap()
            }
        }));
    let search_modules = modules
        .iter()
        .filter(|module| module["module_id"] == "plexus")
        .cloned()
        .collect::<Vec<_>>();
    let (search, _) =
        lane_plan::provider_items(&preflighter, &search_modules, &root, true, None, true)
            .await
            .unwrap();
    assert_eq!(search.len(), 1);
    let calls = calls.lock().unwrap();
    assert!(calls.iter().any(|name| name == "role.describe"));
    assert!(calls.iter().any(|name| name == "tool.catalog"));
}

#[tokio::test]
async fn sidekick_first_send_names_the_app_server_as_a_reader_only() {
    let runner = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "answer");
    let mut description = plans_description();
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("app_readers"));
    *runner.description.lock().unwrap() = description;
    let manager = runner.runtime();
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(
        &manager,
        root.clone(),
        vec![Task::Explore {
            explore: "read".into(),
            root: None,
        }],
    );
    bind_caller_scope(&manager, &call.caller_session);
    let mut modules = reader_modules(true, true);
    let app = "test-chat-views";
    modules.push(json!({"module_id": app, "capabilities": {"provides": ["app-server/v1"]}}));
    let backend = BrocaLanesBackend::new(
        manager,
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(modules),
        stop,
    );
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let mut session = backend
        .open(
            SessionKind {
                slot: Slot {
                    task: 1,
                    lane: Lane::Explore,
                    group: None,
                },
                attempt: 1,
            },
            &test_route(None),
            root,
        )
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    session
        .send("Read the repository".into())
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let requests = runner.requests.lock().unwrap();
    let first = requests
        .iter()
        .find(|request| request["method"] == "session.send")
        .expect("the lane sent a first turn");
    let plan = &first["params"]["plan"];
    assert_eq!(plan["readers"], json!([app]));
    assert!(!plan["senders"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|sender| sender["module"] == app));
}

#[tokio::test]
async fn sidekick_review_readers_preserve_the_inline_prompt_and_fall_back_on_plan_refusal() {
    for (module, harness) in [("broca", "broca"), ("thalamus-harness", "opencode2")] {
        assert_sidekick_review_reader_fallback(
            prefrontal_core::manager::substrate::WorkerPlacement::new(module, Some(harness)),
        )
        .await;
    }
}

async fn assert_sidekick_review_reader_fallback(
    placement: prefrontal_core::manager::substrate::WorkerPlacement,
) {
    let runner = sidekick_event_runner(Duration::ZERO, Duration::ZERO, r#"{"flags":[]}"#);
    let mut description = plans_description();
    description["capabilities"].as_array_mut().unwrap().extend([
        json!("app_readers"),
        json!("structured_output"),
        json!("no_tools"),
    ]);
    *runner.description.lock().unwrap() = description;
    runner.refuse_plan_readers.store(true, Ordering::SeqCst);
    let third_party = placement.module != crate::llm_runner_consumer::MODULE_ID;
    let manager = routed_manager(
        &runner,
        Arc::new(BackendRouting {
            placement: Some(placement.clone()),
            ..Default::default()
        }),
    );
    manager
        .work
        .set_worker_runner_for_test(runner.placed_consumer(placement));
    if third_party {
        *runner.require_send_workdir.lock().unwrap() = Some(manager.store.clone());
    }
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(
        &manager,
        root.clone(),
        vec![serde_json::from_value(json!({"review": "HEAD"})).unwrap()],
    );
    bind_caller_scope(&manager, &call.caller_session);
    let app = "test-chat-views";
    let backend = BrocaLanesBackend::new(
        manager.clone(),
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(vec![
            json!({"module_id": app, "capabilities": {"provides": ["app-server/v1"]}}),
        ]),
        stop,
    );
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let slot = Slot {
        task: 1,
        lane: Lane::Review,
        group: Some(1),
    };
    let route = backend.select_route(slot, Vec::new()).await.unwrap();
    let mut review = backend
        .open(SessionKind { slot, attempt: 1 }, &route, root)
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    assert!(review.scope.is_some());
    let plan = &review.plan.as_ref().expect("review read grant").value;
    let text_item = &plan["system_text_items"][0];
    let catalog = manager
        .sidekick_lane_catalog(
            &review.session_id,
            &json!({
                "params": {},
                "system_text": {"preset": text_item["preset"], "params": text_item["params"]},
                "composition": plan["composition"],
            }),
        )
        .expect("review serves its frozen system text")
        .unwrap();
    assert_eq!(catalog["tools"], json!([]));
    review
        .send("Review this".into())
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let requests = runner.requests.lock().unwrap();
    let sends: Vec<_> = requests
        .iter()
        .filter(|request| request["method"] == "session.send")
        .map(|request| &request["params"])
        .collect();
    let [planned, fallback] = sends.as_slice() else {
        panic!("expected one planned send and one fallback: {sends:?}");
    };
    assert_eq!(planned["plan"]["readers"], json!([app]));
    assert_eq!(planned["plan"]["tool_items"], json!([]));
    assert!(planned["plan"].get("senders").is_none());
    assert!(planned.get("system").is_none());
    assert!(fallback.get("plan").is_none());
    assert_eq!(fallback["tools"], json!([]));
    assert_eq!(planned["send_id"], fallback["send_id"]);
    let recorded = review.journal.turns[0]
        .admission
        .as_ref()
        .unwrap()
        .recorded
        .request
        .as_ref();
    assert!(recorded.get("plan").is_none());
    let inline = recorded["system"]
        .as_str()
        .expect("fallback prepares the inline review prompt");
    assert!(!inline.is_empty());
    assert_eq!(catalog["system_text"]["text"], inline);
    if third_party {
        assert!(fallback.get("system").is_none());
    } else {
        assert_eq!(fallback["system"], inline);
    }
}

#[tokio::test]
async fn a_scoped_explore_lane_sends_a_plan_and_no_inline_tools() {
    use crate::sidekick::lanes::LaneSession;
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "the plan");
    *event.description.lock().unwrap() = plans_description();
    let manager = event.runtime();
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(
        &manager,
        root.clone(),
        vec![Task::Explore {
            explore: "where is retry handled?".into(),
            root: None,
        }],
    );
    bind_caller_scope(&manager, &call.caller_session);
    let mut modules = reader_modules(true, true);
    modules.push(
        json!({"module_id": "test-chat-views", "capabilities": {"provides": ["app-server/v1"]}}),
    );
    let backend = BrocaLanesBackend::new(
        manager.clone(),
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(modules),
        stop,
    );
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let mut session = backend
        .open(
            SessionKind {
                slot: Slot {
                    task: 1,
                    lane: Lane::Explore,
                    group: None,
                },
                attempt: 1,
            },
            &test_route(None),
            root,
        )
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    assert!(session.scope.is_some(), "codemode lane should run scoped");
    assert!(session.plan.is_some(), "scoped lane should carry a plan");
    let program = manager
        .frozen_sidekick_program_tools(&session.session_id)
        .unwrap();
    assert_eq!(
        program
            .iter()
            .map(|tool| tool.entry.tool.as_str())
            .collect::<Vec<_>>(),
        [
            "git_history",
            "glob",
            "grep",
            "outline",
            "read",
            "read_json",
            "search",
            "zoom"
        ]
    );
    let grep = program
        .iter()
        .find(|tool| tool.entry.tool == "grep")
        .unwrap();
    assert_eq!(
        (&*grep.provider, &*grep.entry.op),
        ("aft", "sidekick.reader.grep")
    );
    let plan = &session.plan.as_ref().unwrap().value;
    let core_item = plan_provider(plan, prefrontal_core::MODULE_ID);
    let catalog = manager
        .sidekick_lane_catalog(
            &session.session_id,
            &json!({"preset": core_item["preset"], "params": core_item["params"]}),
        )
        .expect("a planned session answers its own catalog")
        .expect("catalog");
    assert_lane_catalog_names(plan, prefrontal_core::MODULE_ID, &catalog);
    let text_item = &plan["system_text_items"][0];
    let text_catalog = manager
        .sidekick_lane_catalog(
            &session.session_id,
            &json!({
                "params": {},
                "system_text": {"preset": text_item["preset"], "params": text_item["params"]},
                "composition": plan["composition"],
            }),
        )
        .expect("a planned session answers its own system text")
        .expect("text catalog");
    assert_eq!(
        lane_catalog_names(&text_catalog),
        std::collections::BTreeSet::new()
    );
    session
        .send("where is retry handled?".into())
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let sends: Vec<Value> = event
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["method"] == "session.send")
        .cloned()
        .collect();
    assert!(!sends.is_empty(), "the lane never sent");
    let scoped = event.scoped_requests.lock().unwrap();
    let (_, sent_scope) = scoped
        .iter()
        .find(|(request, _)| request["method"] == "session.send")
        .expect("explore send must carry its scope");
    let row = manager
        .store
        .session_scope_for_ref(&sent_scope.scope_ref)
        .unwrap()
        .unwrap();
    assert_eq!(
        row.parent.as_ref().unwrap().scope_ref,
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    );
    assert_eq!(sent_scope.scope_epoch, row.scope_epoch);
    let first = &sends[0]["params"];
    assert!(first.get("plan").is_some_and(Value::is_object), "{first}");
    assert!(
        first["plan"].get("readers").is_none(),
        "this runner does not declare app_readers"
    );
    assert_lane_catalog_names(&first["plan"], prefrontal_core::MODULE_ID, &catalog);
    assert!(first.get("on_restart").is_none(), "{first}");
    assert!(
        first.get("tools").is_none(),
        "a scoped first send must not declare inline tools: {first}"
    );
    assert!(
        first.get("system").is_none(),
        "a plan replaces the inline system prompt: {first}"
    );
    let providers: Vec<&str> = first["plan"]["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["provider"].as_str().unwrap())
        .collect();
    assert_eq!(
        providers,
        vec!["aft", prefrontal_core::MODULE_ID, "plexus", "basal"]
    );
    drop(session);
}

#[tokio::test]
async fn a_map_lane_without_codemode_still_sends_a_scoped_plan() {
    use crate::sidekick::lanes::LaneSession;
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "mapped");
    *event.description.lock().unwrap() = plans_description();
    let manager = event.runtime();
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(
        &manager,
        root.clone(),
        vec![Task::Map {
            map: "map the retries".into(),
            root: None,
        }],
    );
    bind_caller_scope(&manager, &call.caller_session);
    let backend = BrocaLanesBackend::new(
        manager.clone(),
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(reader_modules(false, false)),
        stop,
    );
    let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone());
    let mut session = backend
        .open(
            SessionKind {
                slot: Slot {
                    task: 1,
                    lane: Lane::Map,
                    group: None,
                },
                attempt: 1,
            },
            &test_route(None),
            root,
        )
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    assert!(session.scope.is_some());
    assert!(session.plan.is_some());
    let row = manager
        .store
        .list_live_session_scopes()
        .unwrap()
        .into_iter()
        .find(|row| row.bound_session.as_deref() == Some(session.session_id.as_str()))
        .unwrap();
    let parent = manager
        .store
        .session_scope_for_ref(&row.parent.as_ref().unwrap().scope_ref)
        .unwrap()
        .unwrap();
    assert_eq!(
        parent.bound_session.as_deref(),
        Some("opencode:backend-caller")
    );
    assert!(session.tools.iter().any(|tool| tool["name"] == "submit"));
    session
        .send("map the retries".into())
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let first = event
        .requests
        .lock()
        .unwrap()
        .iter()
        .find(|request| request["method"] == "session.send")
        .cloned()
        .expect("the lane never sent");
    let params = &first["params"];
    assert!(event
        .scoped_requests
        .lock()
        .unwrap()
        .iter()
        .any(|(request, scope)| request["method"] == "session.send"
            && scope.scope_ref == row.scope_ref
            && scope.scope_epoch == row.scope_epoch));
    assert!(params.get("plan").is_some(), "{params}");
    assert!(params.get("system").is_none(), "{params}");
    assert!(params.get("tools").is_none(), "{params}");
    drop(session);
}

#[tokio::test(start_paused = true)]
async fn a_map_lane_without_a_scope_never_sends_repository_tools_unscoped() {
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "mapped");
    *event.description.lock().unwrap() = plans_description();
    let manager = event.runtime();
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(
        &manager,
        root.clone(),
        vec![Task::Map {
            map: "map retries".into(),
            root: None,
        }],
    );
    let backend = BrocaLanesBackend::new(
        manager,
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(reader_modules(false, false)),
        stop,
    );
    let error = backend
        .open(
            SessionKind {
                slot: Slot {
                    task: 1,
                    lane: Lane::Map,
                    group: None,
                },
                attempt: 1,
            },
            &test_route(None),
            root,
        )
        .await
        .err()
        .expect("a missing scope must fail setup");
    assert_eq!(error.code, "session_scope_timeout");
    assert_eq!(event.count("session.send"), 0);
}

#[test]
fn a_scoped_session_that_sends_inline_tools_is_refused() {
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::refuse_scoped_inline_tools;
    let scope = subc_client_rs::ScopeSelector::new(
        subc_protocol::Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        "sidekick-scope",
        Some(1),
    );
    let inline = serde_json::to_vec(&json!({
        "method": "session.send",
        "params": {"prompt": "look", "tools": [{"name": "read"}]}
    }))
    .unwrap();
    let error = refuse_scoped_inline_tools(Some(&scope), &inline).unwrap_err();
    let subc_client_rs::CallError::Module(body) = error else {
        panic!("expected a module refusal, got {error}");
    };
    assert_eq!(body.code, "scoped_tools_require_plan");
    let planned = serde_json::to_vec(&json!({
        "method": "session.send",
        "params": {"prompt": "look", "plan": {"tool_items": []}}
    }))
    .unwrap();
    assert!(refuse_scoped_inline_tools(Some(&scope), &planned).is_ok());
    assert!(refuse_scoped_inline_tools(None, &inline).is_ok());
}

#[tokio::test]
async fn concurrency_full_sidekick_lane_selects_return_the_typed_refusal_once() {
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let (routing, link) = crate::routing_cooldown::concurrency_full_tests::recorder();
    let mut manager = event.runtime().as_ref().clone();
    manager.use_route_cooldown_recorder_for_test(routing);
    let manager = Arc::new(manager);
    let (call, stop) = backend_call(
        &manager,
        manager.core_ctx.project_root.clone(),
        vec![Task::Explore {
            explore: "question".into(),
            root: None,
        }],
    );
    let backend = test_backend(manager, &call, stop);
    for lane in [Lane::Explore, Lane::Map, Lane::Review] {
        let error = backend
            .select_route(
                Slot {
                    task: 1,
                    lane,
                    group: None,
                },
                Vec::new(),
            )
            .await
            .unwrap_err();
        let refusal = crate::routing_cooldown::v1_select_refusal(&error).unwrap();
        assert_eq!(
            refusal,
            crate::routing_cooldown::concurrency_full_tests::refusal("select")
        );
    }
    assert_eq!(
        link.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "route.select")
            .count(),
        3
    );
}
