use super::super::super::sidekick_tool::module_call::Keepalive;
use super::*;
use crate::manager_runtime::sidekick_tool::{SidekickCallerKind, SidekickToolCaller};
use crate::sidekick::lanes::LaneReport;
use std::future::pending;

#[path = "module_caller/stop.rs"]
mod stop;

fn caller(directory: &Path, project: Option<&str>) -> SidekickToolCaller {
    SidekickToolCaller {
        attribution_project_id: None,
        kind: SidekickCallerKind::Module {
            module_id: "fixture-module".into(),
            project_id: project.map(str::to_owned),
            placement: Default::default(),
            default_root: None,
        },
        session: "module-sidekick-session".into(),
        harness: "broca".into(),
        directory: directory.to_owned(),
        checkout: None,
        call_key: None,
        worker_call: None,
    }
}

fn vector(name: &str, value: &Value, paths: &[(&Path, &str)]) {
    let mut bytes = serde_json::to_string_pretty(value).unwrap() + "\n";
    for (path, marker) in paths {
        let quoted = serde_json::to_string(path.to_str().unwrap()).unwrap();
        bytes = bytes.replace(&quoted[1..quoted.len() - 1], marker);
    }
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/sidekick-module-caller-v1")
        .join(name);
    if std::env::var_os("SIDEKICK_UPDATE_VECTORS").is_some() {
        std::fs::write(path, bytes).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(path).unwrap(), bytes, "{name}");
    }
}

#[tokio::test]
async fn module_sidekick_refuses_an_unapproved_project_root() {
    let repo = LaneRepo::new("unapproved");
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "answer");
    *event.description.lock().unwrap() = plans_description();
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    manager
        .shared_projects_consumer()
        .store(Arc::new(LaneProjects(vec![(
            repo.root(),
            "unapproved",
            "workspace",
        )])));
    let result = manager
        .serve_sidekick_tool(
            json!({"tasks":[{"explore":"Read the project", "root":repo.root()}]}),
            caller(&repo.root(), Some("unapproved")),
            pending(),
        )
        .await
        .to_tool_result();
    assert!(result.to_string().contains("root_not_approved"), "{result}");
    assert_eq!(result["isError"], true, "{result}");
    assert_eq!(event.count("session.send"), 0);
}

#[tokio::test(start_paused = true)]
async fn module_sidekick_catalog_gate_refuses_before_routing_then_admits_the_next_call() {
    use crate::catalog_blob::{BlobCache, CatalogWire};
    use crate::catalog_consumer::CatalogConsumer;
    use crate::catalog_generation::CatalogRefusal;

    struct EmptyInstall;

    #[async_trait]
    impl CatalogWire for EmptyInstall {
        async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, CatalogRefusal> {
            assert_eq!(
                method,
                prefrontal_base::catalog_install::INSTALL_GENERATION_OP
            );
            tokio::time::sleep(Duration::from_secs(3)).await;
            Ok(serde_json::to_vec(
                &json!({"result":{"generation":1,"locked":[],"active":null,"ready":[]}}),
            )
            .unwrap())
        }
    }

    let repo = LaneRepo::new("catalog-gate");
    repo.write("a.rs", "/// Updated comment\nfn a() {}\n");
    repo.git(&["add", "a.rs"]);
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, r#"{"flags":[]}"#);
    *event.description.lock().unwrap() = plans_description();
    let router = Arc::new(BackendRouting::default());
    let manager = routed_manager(&event, router.clone());
    manager
        .shared_projects_consumer()
        .store(Arc::new(LaneProjects(vec![(
            repo.root(),
            "catalog-gate",
            "workspace",
        )])));
    let blobs = prefrontal_test_support::ScratchDir::new("sidekick-role-gate");
    let consumer = manager
        .persona
        .attach_catalog_consumer(Arc::new(CatalogConsumer::new(
            Arc::new(EmptyInstall),
            BlobCache::new(blobs.path().to_path_buf()),
        )));
    let caller = caller(&repo.root(), Some("catalog-gate"));
    let args = json!({"tasks":[{"review":"staged"},{"review":"staged"}]});

    let began = tokio::time::Instant::now();
    let refused = manager
        .serve_sidekick_tool(args.clone(), caller.clone(), pending())
        .await
        .to_tool_result();
    assert_eq!(
        refused["errorCode"], "catalog_roles_unavailable",
        "{refused}"
    );
    assert_eq!(refused["structuredContent"]["retryable"], true);
    assert_eq!(refused["structuredContent"]["retry_after_ms"], 5000);
    assert!(began.elapsed() >= Duration::from_secs(10));
    assert!(router.inputs.lock().unwrap().is_empty());
    assert_eq!(event.count("session.send"), 0);

    let watch =
        tokio::spawn(async move { consumer.follow_install_roles(&Default::default()).await });
    let ready = manager
        .serve_sidekick_tool(args, caller, pending())
        .await
        .to_tool_result();
    watch.abort();
    assert!(watch.await.unwrap_err().is_cancelled());
    assert_eq!(ready["isError"], false, "{ready}");
    assert_eq!(event.count("session.send"), 2);
}

#[tokio::test]
async fn module_sidekick_rootless_task_uses_default_root_but_an_explicit_root_overrides_it() {
    let primary = LaneRepo::new("default-root");
    let alternate = primary.worktree("override-root");
    let primary_prose = "A comment from the default checkout.";
    let alternate_prose = "A comment from the explicit checkout.";
    for (repo, prose) in [(&primary, primary_prose), (&alternate, alternate_prose)] {
        repo.write("a.rs", &format!("/// {prose}\nfn a() {{}}\n"));
        repo.git(&["add", "a.rs"]);
    }
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, r#"{"flags":[]}"#);
    *event.description.lock().unwrap() = plans_description();
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    manager
        .shared_projects_consumer()
        .store(Arc::new(LaneProjects(vec![(
            primary.root(),
            "primary",
            "workspace",
        )])));

    let scratch = prefrontal_test_support::ScratchDir::new("module-default-root-caller");
    let mut caller = caller(scratch.path(), Some("primary"));
    let SidekickCallerKind::Module { default_root, .. } = &mut caller.kind else {
        unreachable!();
    };
    *default_root = Some(primary.root());
    for task in [
        json!({"review":"staged"}),
        json!({"review":"staged", "root":alternate.root()}),
    ] {
        let reply = manager
            .serve_sidekick_tool(json!({"tasks":[task]}), caller.clone(), pending())
            .await
            .to_tool_result();
        assert_eq!(reply["isError"], false, "{reply}");
    }

    let requests = event.requests.lock().unwrap();
    let sends: Vec<_> = requests
        .iter()
        .filter(|request| request["method"] == "session.send")
        .map(Value::to_string)
        .collect();
    assert_eq!(sends.len(), 2, "{sends:?}");
    assert!(sends[0].contains(primary_prose), "{}", sends[0]);
    assert!(sends[1].contains(alternate_prose), "{}", sends[1]);
}

#[tokio::test]
async fn module_sidekick_vectors_admit_only_stamped_project_roots_and_report_paid_runs() {
    let primary = LaneRepo::new("primary");
    let linked = primary.worktree("experiment");
    let foreign = LaneRepo::new("foreign");
    let workdir = prefrontal_test_support::ScratchDir::new("module-sidekick-workdir");
    linked.write("a.rs", "/// Reworded comment\nfn a() {}\n");
    linked.git(&["add", "a.rs"]);
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, r#"{"flags":[]}"#);
    *event.description.lock().unwrap() = plans_description();
    *event.terminal_usage.lock().unwrap() = Some(json!({
        "input_tokens":13,"cached_input_tokens":7,"cache_write_tokens":2,"output_tokens":5,
        "by_model":[{"provider":"fixture-provider","model":"fixture-reader","steps":1,
            "unreported_steps":0,"input_tokens":13,"cached_input_tokens":7,"cache_write_tokens":2,"output_tokens":5}],
        "generation":[{"model":"fixture-reader","output_tokens":5,"sent_to_last_content_ms":50}],
    }));
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    manager
        .shared_projects_consumer()
        .store(Arc::new(LaneProjects(vec![
            (primary.root(), "primary", "same-workspace"),
            (foreign.root(), "foreign", "same-workspace"),
        ])));
    let root = linked.root();
    let outside = foreign.root();
    let paths = [
        (root.as_path(), "<linked-worktree>"),
        (outside.as_path(), "<other-project>"),
    ];
    let task = |root: &Path| json!({"review":"staged","root":root});
    let call = |arguments, project| {
        manager.serve_sidekick_tool(arguments, caller(workdir.path(), project), pending())
    };
    let expected_usage = json!({"models":[{"provider":"fixture-provider","model":"fixture-reader","runs":1,
        "fresh_input":13,"cache_read":7,"cache_write":2,"output":5,"unreported":false}]});

    let complete = call(json!({"tasks":[task(&root)]}), Some("primary"))
        .await
        .to_tool_result();
    assert_eq!(complete["isError"], false, "{complete}");
    assert_eq!(
        complete["structuredContent"]["usage"], expected_usage,
        "{complete}"
    );
    vector("completed.json", &complete, &paths);

    use prefrontal_core_store::attribution::Subject;
    let facts: Vec<_> = manager
        .store
        .attribution_read(0, 100)
        .unwrap()
        .facts
        .into_iter()
        .filter(|fact| fact.workload == "sidekick")
        .collect();
    assert_eq!(
        facts
            .iter()
            .filter(|fact| matches!(fact.subject, Subject::Session { .. }))
            .count(),
        1,
        "one lane session: {facts:?}"
    );
    assert!(
        facts.iter().any(|fact| {
            fact.subject
                == Subject::Run {
                    harness: "broca".into(),
                    run_id: "run-1".into(),
                }
        }),
        "the runner's paid run: {facts:?}"
    );
    for fact in facts {
        assert_eq!(fact.alfonso, None);
        assert_eq!(fact.task.as_deref(), Some("fixture-module.sidekick"));
        assert_eq!(fact.project_id.as_deref(), Some("primary"));
        assert_eq!(
            fact.parent,
            Some(Subject::Session {
                runner: "broca".into(),
                harness: "broca".into(),
                session: "module-sidekick-session".into(),
            })
        );
    }

    let mixed = call(
        json!({"tasks":[task(&root), task(&outside)]}),
        Some("primary"),
    )
    .await
    .to_tool_result();
    assert_eq!(mixed["isError"], true, "{mixed}");
    assert_eq!(mixed["errorCode"], "root_not_admitted");
    assert!(mixed["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("This root isn't a registered checkout"));
    assert_eq!(mixed["structuredContent"]["usage"], json!({"models":[]}));
    vector("mixed-root-refused.json", &mixed, &paths);

    let background = call(
        json!({"tasks":[task(&root)],"background":true}),
        Some("primary"),
    )
    .await
    .to_tool_result();
    assert_eq!(
        background["errorCode"],
        "sidekick_module_background_unsupported"
    );
    assert_eq!(
        background["structuredContent"]["usage"],
        json!({"models":[]})
    );
    vector("background-refused.json", &background, &paths);

    let foreign = call(json!({"tasks":[task(&outside)]}), Some("primary"))
        .await
        .to_tool_result();
    assert_eq!(foreign["isError"], true, "{foreign}");
    assert_eq!(foreign["errorCode"], "root_not_admitted");
    assert!(foreign["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("This root isn't a registered checkout"));
    assert_eq!(foreign["structuredContent"]["usage"], json!({"models":[]}));
    vector("root-refused.json", &foreign, &paths);

    let unstamped = call(json!({"tasks":[task(&root)]}), None)
        .await
        .to_tool_result();
    assert_eq!(unstamped["errorCode"], "sidekick_project_required");
    let no_root = call(json!({"tasks":[{"review":"staged"}]}), Some("primary"))
        .await
        .to_tool_result();
    assert_eq!(no_root["isError"], true, "{no_root}");
    assert!(no_root["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("The session's folder isn't inside a registered checkout"));
    assert_eq!(event.count("session.send"), 1);
}

#[tokio::test]
async fn module_sidekick_reader_uses_request_parent_and_omits_codemode_only_for_module_calls() {
    let repo = LaneRepo::new("primary");
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "answer");
    *event.description.lock().unwrap() = plans_description();
    let manager = event.runtime();
    let (mut call, stop) = backend_call(
        &manager,
        repo.root(),
        vec![Task::Explore {
            explore: "Where is the code?".into(),
            root: None,
        }],
    );
    // Use a fresh request with no head/task or registered caller scope.
    call.request_id = "sk_module_reader".into();
    call.module = Some(ModuleResearch {
        project_id: "primary".into(),
        usage: Default::default(),
        default_root: None,
        request: None,
    });
    manager
        .store
        .record_module_sidekick_request(
            &call.request_id,
            prefrontal_core_store::agent_details::ModuleSidekickCaller {
                module_id: "fixture-module",
                session: &call.caller_session,
                placement: &Default::default(),
                project_id: Some("primary"),
            },
            "reader",
            None,
            "[]",
            now_ms(),
        )
        .unwrap();
    let backend = BrocaLanesBackend::new(
        manager.clone(),
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(reader_modules(true, false)),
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
            repo.root(),
        )
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let scope = session.scope.as_ref().unwrap();
    let row = manager
        .store
        .session_scope_for_ref(&scope.selector.scope_ref)
        .unwrap()
        .unwrap();
    assert!(row.parent.is_none());
    assert!(row.task_id.is_none());
    let wire = crate::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID);
    assert!(wire.parent.is_none());
    assert!(wire.attributes.agent_id.is_none());
    let binding = manager
        .store
        .sidekick_scope_binding(&row.scope_ref)
        .unwrap()
        .unwrap();
    assert_eq!(binding.request_id, call.request_id);
    assert_eq!(binding.expires_at_ms, None);
    let plan = &session.plan.as_ref().unwrap().value;
    assert_eq!(plan_provider(plan, "aft")["provider"], "aft");
    assert!(plan["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["provider"] != "basal"));

    let (head_call, head_stop) = backend_call(&manager, repo.root(), call.request.tasks.clone());
    bind_caller_scope(&manager, &head_call.caller_session);
    let head_backend = BrocaLanesBackend::new(
        manager,
        &head_call,
        head_call.request_id.clone(),
        ToolModules::Fixed(reader_modules(true, false)),
        head_stop,
    );
    let _head_pin = crate::sidekick::task_role_pin::CallPinGuard::new(head_call.request_id.clone());
    let head = head_backend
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
            repo.root(),
        )
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let plan = &head.plan.as_ref().unwrap().value;
    assert_eq!(plan_provider(plan, "basal")["provider"], "basal");

    // Only a head's or worker's answer can carry the note about another checkout, so only
    // theirs may read a transcript for it.
    let reads = event.count("session.read");
    assert_eq!(backend.sibling_root_hint(1, &repo.root()).await, None);
    assert_eq!(event.count("session.read"), reads);
    assert_eq!(head_backend.sibling_root_hint(1, &repo.root()).await, None);
    assert_eq!(event.count("session.read"), reads + 1);
}

struct BlockingFirst {
    starts: AtomicU64,
    first_entered: tokio::sync::Notify,
    first_dropped: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl SidekickEngine for BlockingFirst {
    async fn run(&self, call: SidekickCall) -> LeadOutcome {
        if self.starts.fetch_add(1, Ordering::SeqCst) == 0 {
            struct Stop(Arc<std::sync::atomic::AtomicBool>);
            impl Drop for Stop {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let _stop = Stop(self.first_dropped.clone());
            self.first_entered.notify_one();
            return pending().await;
        }
        assert!(self.first_dropped.load(Ordering::SeqCst));
        let module = call.module.unwrap();
        module.usage.observe(
            1,
            ("lane", "run"),
            "fixture-provider",
            "fixture-reader",
            None,
        );
        LeadOutcome::Completed {
            text: "answer".into(),
            report: LaneReport::default(),
        }
    }
}

struct Pulses(tokio::time::Instant, Mutex<Vec<Value>>);

#[async_trait]
impl Keepalive for Pulses {
    async fn push(&self, body: &[u8]) -> Result<(), crate::call_keepalive::RequestEnded> {
        self.1.lock().unwrap().push(json!({"type":"PUSH","at_ms":self.0.elapsed().as_millis(),"body":serde_json::from_slice::<Value>(body).unwrap()}));
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn module_sidekick_queues_by_session_and_supervises_keepalives_through_cancel() {
    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
    let manager = event.runtime();
    let caller = caller(&manager.core_ctx.project_root, Some("primary"));
    let wire = Arc::new(Pulses(tokio::time::Instant::now(), Mutex::default()));
    let engine = Arc::new(BlockingFirst {
        starts: AtomicU64::new(0),
        first_entered: Default::default(),
        first_dropped: Default::default(),
    });
    let arguments = json!({"tasks":[{"explore":"Find something"}]});
    let (cancel, cancelled) = tokio::sync::oneshot::channel();
    let first = {
        let (manager, engine, caller, arguments, wire) = (
            manager.clone(),
            engine.clone(),
            caller.clone(),
            arguments.clone(),
            wire.clone(),
        );
        tokio::spawn(async move {
            manager
                .serve_sidekick_with_keepalive(
                    engine,
                    Duration::from_secs(1),
                    arguments,
                    caller,
                    async {
                        let _ = cancelled.await;
                    },
                    pending(),
                    Some(wire.as_ref()),
                )
                .await
        })
    };
    engine.first_entered.notified().await;
    let second = {
        let engine = engine.clone();
        tokio::spawn(async move {
            manager
                .serve_sidekick_with_keepalive(
                    engine,
                    Duration::from_secs(1),
                    arguments,
                    caller,
                    pending(),
                    pending(),
                    None,
                )
                .await
        })
    };
    for _ in 0..2 {
        tokio::time::advance(Duration::from_secs(30)).await;
        tokio::task::yield_now().await;
        assert_eq!(engine.starts.load(Ordering::SeqCst), 1);
        assert!(!first.is_finished());
        assert!(!second.is_finished());
    }
    cancel.send(()).unwrap();
    assert_eq!(
        first.await.unwrap().to_tool_result()["errorCode"],
        "sidekick_cancelled"
    );
    let reply = second.await.unwrap().to_tool_result();
    assert_eq!(reply["isError"], false, "{reply}");
    assert_eq!(
        reply["structuredContent"]["usage"]["models"][0],
        json!({
            "provider":"fixture-provider","model":"fixture-reader","runs":1,"fresh_input":null,
            "cache_read":null,"cache_write":null,"output":null,"unreported":true,
        })
    );
    tokio::time::advance(Duration::from_secs(30)).await;
    let frames = &*wire.1.lock().unwrap();
    assert_eq!(frames.len(), 2, "{frames:?}");
    assert_eq!(frames[0]["at_ms"], 30_000);
    assert_eq!(frames[1]["at_ms"], 60_000);
    vector("keepalive-sequence.json", &json!(frames), &[]);
}

#[tokio::test(start_paused = true)]
async fn module_sidekick_answers_after_thirty_minutes_queued_and_thirty_minutes_generating() {
    let repo = LaneRepo::new("primary");
    repo.write("a.rs", "/// An answer to review.\nfn a() {}\n");
    let long = Duration::from_secs(31 * 60);
    let event = sidekick_event_runner(Duration::ZERO, long, r#"{"flags":[]}"#);
    *event.description.lock().unwrap() = plans_description();
    let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
    manager
        .shared_projects_consumer()
        .store(Arc::new(LaneProjects(vec![(
            repo.root(),
            "primary",
            "workspace",
        )])));
    let caller = caller(&repo.root(), Some("primary"));
    let gate = manager
        .sidekick_inflight
        .module_session_gate(&caller.session);
    let prior = gate.lock().await;
    let wire = Arc::new(Pulses(tokio::time::Instant::now(), Mutex::default()));
    let answer = {
        let wire = wire.clone();
        tokio::spawn(async move {
            manager
                .serve_sidekick_with_keepalive(
                    Arc::new(LanesEngine::new(manager.clone())),
                    Duration::from_secs(1),
                    json!({"tasks":[{"review":"uncommitted"}]}),
                    caller,
                    pending(),
                    pending(),
                    Some(wire.as_ref()),
                )
                .await
                .to_tool_result()
        })
    };
    tokio::task::yield_now().await;
    for _ in 0..62 {
        tokio::time::advance(Duration::from_secs(30)).await;
        tokio::task::yield_now().await;
    }
    assert_eq!(event.count("session.send"), 0);
    assert!(
        !answer.is_finished(),
        "the request is still queued past 30 minutes"
    );
    assert!(
        wire.1.lock().unwrap().len() >= 60,
        "keepalives continue while queued"
    );
    *event.report_generation_progress_since.lock().unwrap() = Some(tokio::time::Instant::now());
    drop(prior);
    let reply = answer.await.unwrap();
    assert_eq!(reply["isError"], false, "{reply}");
    assert_eq!(event.count("session.send"), 1);
    assert!(wire.0.elapsed() >= long * 2);
    assert!(
        wire.1.lock().unwrap().len() >= 120,
        "keepalives continue through model work"
    );
}
