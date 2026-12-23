use super::*;
use crate::manager_runtime::sidekick_tool::{
    SidekickCallerKind, SidekickToolCaller, SidekickToolReply,
};
use prefrontal_core::manager::ManagerTaskStore;

const WORKER: &str = "worker-with-launch-grant";

struct Fixture {
    manager: Arc<ManagerRuntime>,
    caller: LaneRepo,
    approved: LaneRepo,
}

impl Fixture {
    fn new() -> Self {
        let caller = LaneRepo::new("caller's checkout");
        let approved = LaneRepo::new("unregistered checkout");
        let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused");
        let manager = routed_manager(&event, Arc::new(BackendRouting::default()));
        manager
            .core_ctx
            .projects_consumer
            .store(Arc::new(LaneProjects(vec![(
                caller.root(),
                "caller",
                "workspace",
            )])));
        Self {
            manager,
            caller,
            approved,
        }
    }

    fn record_launch(&self, session: &str, grants: Value) {
        let id = format!("bg_{session}");
        let store = &self.manager.store;
        store
            .record_task(
                &prefrontal_core::manager::RecordTaskInput {
                    background_task_id: id.clone(),
                    substrate: Some("broca".into()),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    initial_prompt_json: Some(
                        json!({"parts": [], "allowPaths": grants}).to_string(),
                    ),
                    ..Default::default()
                },
                now_ms(),
            )
            .unwrap();
        let version = store.get_task(&id).unwrap().unwrap().row_version;
        store
            .set_task_session(&id, session, version, now_ms())
            .unwrap();
    }

    async fn request(
        &self,
        kind: SidekickCallerKind,
        session: &str,
        task: Value,
    ) -> SidekickToolReply {
        self.request_with_reader(
            kind,
            session,
            task,
            "read_json",
            json!({"path": "facts.json"}),
        )
        .await
    }

    async fn request_with_reader(
        &self,
        kind: SidekickCallerKind,
        session: &str,
        task: Value,
        tool: &'static str,
        arguments: Value,
    ) -> SidekickToolReply {
        self.manager
            .serve_sidekick_tool_with(
                Arc::new(AdmissionReader {
                    manager: self.manager.clone(),
                    tool,
                    arguments,
                }),
                crate::sidekick::FOREGROUND_WAIT,
                json!({"tasks": [task]}),
                SidekickToolCaller {
                    attribution_project_id: None,
                    kind,
                    session: session.into(),
                    harness: "broca".into(),
                    directory: self.caller.root(),
                    checkout: Some(self.caller.root()),
                    call_key: None,
                    worker_call: None,
                },
                std::future::pending(),
            )
            .await
    }

    async fn explore(
        &self,
        kind: SidekickCallerKind,
        session: &str,
        root: &Path,
    ) -> SidekickToolReply {
        self.request(
            kind,
            session,
            json!({"explore": "Read facts.json", "root": root}),
        )
        .await
    }
}

// Use the real caller and lane admission, then a reader tool instead of a model session.
struct AdmissionReader {
    manager: Arc<ManagerRuntime>,
    tool: &'static str,
    arguments: Value,
}

#[async_trait]
impl SidekickEngine for AdmissionReader {
    async fn run(&self, call: SidekickCall) -> LeadOutcome {
        let (stop, _) = tokio::sync::watch::channel(false);
        let backend = test_backend(self.manager.clone(), &call, Arc::new(stop));
        let mut context = TaskContext {
            position: 1,
            task: call.request.tasks[0].clone(),
            binding: call.request.caller_directory.clone(),
            limits: LEAD_LIMITS,
        };
        let answer = match backend.admit_task(&mut context).await {
            Err(refusal) => refusal,
            Ok(()) if context.task.lane() == Lane::Review => {
                TaskResult::answered("Review admitted")
            }
            Ok(()) => {
                let session = format!("{}-reader", call.request_id);
                let (_binding, _) = backend
                    .shared
                    .tool_bindings
                    .bind(
                        session.clone(),
                        context.binding,
                        None,
                        context.task.lane(),
                        call.request_id,
                        1,
                    )
                    .unwrap();
                let read = self
                    .manager
                    .reader_tool_call(
                        &session,
                        &call.request.caller_directory,
                        self.tool.into(),
                        self.arguments.clone(),
                    )
                    .await;
                match read {
                    Ok(read) => TaskResult::answered(plain_reader_text(read)),
                    Err(refusal) => {
                        TaskResult::refused("reader_tool_failed", plain_reader_text(refusal))
                    }
                }
            }
        };
        LeadOutcome::Completed {
            text: answer.text.clone(),
            report: crate::sidekick::lanes::LaneReport {
                lanes: vec![answer],
                full_map_answer: None,
            },
        }
    }
}

fn completed_text(reply: SidekickToolReply) -> String {
    let SidekickToolReply::Completed(text) = reply else {
        panic!("{reply:?}")
    };
    text
}

fn refusal_text(reply: SidekickToolReply) -> String {
    let SidekickToolReply::Error(text) = reply else {
        panic!("{reply:?}")
    };
    assert!(text.starts_with("root_not_"), "{text}");
    text
}

fn assert_worker_root_refusal(reply: SidekickToolReply, grant: &Path) {
    let text = refusal_text(reply);
    let hint = text
        .split_once("approved at this worker's launch")
        .expect(&text)
        .1;
    assert!(hint.contains(&format!("{grant:?}")), "{text}");
}

#[tokio::test]
async fn unapproved_registered_root_refuses_new_explicit_reads_but_keeps_existing_bindings() {
    let fixture = Fixture::new();
    let root = fixture.caller.root();
    fixture
        .caller
        .write("facts.json", r#"{"fact":"existing binding"}"#);
    fixture
        .manager
        .shared_projects_consumer()
        .store(Arc::new(LaneProjects(vec![(
            root.clone(),
            "unapproved",
            "workspace",
        )])));
    let default = fixture
        .request(
            SidekickCallerKind::Head,
            "head",
            json!({"explore":"Read facts.json"}),
        )
        .await;
    let default = completed_text(default);
    assert!(default.contains("existing binding"), "{default}");
    let explicit = fixture
        .explore(SidekickCallerKind::Head, "head", &root)
        .await;
    let explicit = refusal_text(explicit);
    assert!(explicit.starts_with("root_not_approved:"), "{explicit}");
    fixture.record_launch(WORKER, json!([{"path": root, "mode": "read"}]));
    let granted = fixture
        .explore(SidekickCallerKind::Worker, WORKER, &root)
        .await;
    let granted = completed_text(granted);
    assert!(granted.contains("existing binding"), "{granted}");
}

#[tokio::test]
async fn worker_can_read_an_unregistered_checkout_approved_at_launch() {
    let fixture = Fixture::new();
    let root = fixture.approved.root();
    fixture.approved.write(
        "facts.json",
        r#"{"fact": "from the launch-approved checkout"}"#,
    );
    fixture.record_launch(WORKER, json!([{"path": root, "mode": "read"}]));
    let text = fixture
        .explore(SidekickCallerKind::Worker, WORKER, &root)
        .await;
    let text = completed_text(text);
    assert!(text.contains("from the launch-approved checkout"), "{text}");
}

#[tokio::test]
async fn worker_can_bind_a_subfolder_of_its_write_grant() {
    let fixture = Fixture::new();
    let root = fixture.approved.root();
    let docs = root.join("docs");
    std::fs::create_dir(&docs).unwrap();
    fixture
        .approved
        .write("facts.json", r#"{"fact": "wrong directory"}"#);
    fixture.approved.write(
        "docs/facts.json",
        r#"{"fact": "from the granted subfolder"}"#,
    );
    fixture.record_launch(WORKER, json!([{"path": root, "mode": "write"}]));
    let text = fixture
        .request(
            SidekickCallerKind::Worker,
            WORKER,
            json!({"map": "Read facts.json", "root": docs}),
        )
        .await;
    let text = completed_text(text);
    assert!(text.contains("from the granted subfolder"), "{text}");
}

#[tokio::test]
async fn worker_cannot_read_a_path_beside_its_grant_and_gets_a_root_hint() {
    let fixture = Fixture::new();
    let approved = fixture.approved.root().join("allowed");
    let beside = fixture.approved.root().join("allowed-beside");
    std::fs::create_dir(&approved).unwrap();
    std::fs::create_dir(&beside).unwrap();
    fixture
        .approved
        .write("allowed-beside/facts.json", r#"{"fact": "not granted"}"#);
    fixture.record_launch(WORKER, json!([{"path": approved, "mode": "read"}]));
    let text = fixture
        .explore(SidekickCallerKind::Worker, WORKER, &beside)
        .await;
    assert_worker_root_refusal(text, &approved);
}

// A Unix child symlink resolves beyond the directory granted to the worker.
#[cfg(unix)]
#[tokio::test]
async fn worker_cannot_use_a_child_symlink_to_escape_its_grant() {
    let fixture = Fixture::new();
    let outside = LaneRepo::new("unapproved checkout");
    outside.write("facts.json", r#"{"fact": "not granted"}"#);
    let approved = fixture.approved.root();
    let link = approved.join("outside");
    std::os::unix::fs::symlink(outside.root(), &link).unwrap();
    fixture.record_launch(WORKER, json!([{"path": approved, "mode": "read"}]));
    let text = fixture
        .explore(SidekickCallerKind::Worker, WORKER, &link)
        .await;
    assert_worker_root_refusal(text, &approved);
}

// The grant names the launch directory through a Unix symlink.
#[cfg(unix)]
#[tokio::test]
async fn worker_can_use_a_launch_grant_spelled_through_a_symlink() {
    let fixture = Fixture::new();
    let approved = fixture.approved.root();
    let alias = fixture.caller.root().join("approved-link");
    std::os::unix::fs::symlink(&approved, &alias).unwrap();
    fixture
        .approved
        .write("facts.json", r#"{"fact": "from the linked grant"}"#);
    fixture.record_launch(WORKER, json!([{"path": alias, "mode": "read"}]));
    let text = fixture
        .explore(SidekickCallerKind::Worker, WORKER, &alias)
        .await;
    let text = completed_text(text);
    assert!(text.contains("from the linked grant"), "{text}");
}

#[tokio::test]
async fn head_and_other_worker_cannot_use_this_workers_launch_grant() {
    let fixture = Fixture::new();
    let approved = fixture.approved.root();
    fixture
        .approved
        .write("facts.json", r#"{"fact": "execution-specific grant"}"#);
    fixture.record_launch(WORKER, json!([{"path": approved, "mode": "read"}]));
    fixture.record_launch("another-worker", json!([]));
    let text = fixture
        .explore(SidekickCallerKind::Worker, WORKER, &approved)
        .await;
    let text = completed_text(text);
    assert!(text.contains("execution-specific grant"), "{text}");
    // Even a head sharing the session string would not acquire the worker's grant.
    for (kind, session) in [
        (SidekickCallerKind::Head, WORKER),
        (SidekickCallerKind::Worker, "another-worker"),
    ] {
        let text = fixture.explore(kind, session, &approved).await;
        let text = refusal_text(text);
        assert!(text.starts_with("root_not_admitted:"), "{text}");
        assert!(!text.contains("approved at this worker's launch"), "{text}");
    }
}

#[tokio::test]
async fn a_worker_approval_for_docs_does_not_admit_a_review_of_the_checkout() {
    let fixture = Fixture::new();
    let checkout = fixture.approved.root();
    let docs = checkout.join("docs");
    std::fs::create_dir(&docs).unwrap();
    fixture.record_launch(WORKER, json!([{"path": docs, "mode": "read"}]));
    for root in [&checkout, &docs] {
        let text = fixture
            .request(
                SidekickCallerKind::Worker,
                WORKER,
                json!({"review": "HEAD", "root": root}),
            )
            .await;
        assert_worker_root_refusal(text, &docs);
    }
    fixture.record_launch(
        "checkout-worker",
        json!([{"path": checkout, "mode": "read"}]),
    );
    let text = fixture
        .request(
            SidekickCallerKind::Worker,
            "checkout-worker",
            json!({"review": "HEAD", "root": checkout}),
        )
        .await;
    let text = completed_text(text);
    assert!(text.starts_with("Review admitted"), "{text}");
}

#[tokio::test]
async fn grant_bound_git_history_does_not_escape_a_subfolder() {
    let fixture = Fixture::new();
    let root = fixture.approved.root();
    let docs = root.join("docs");
    std::fs::create_dir(&docs).unwrap();
    fixture.record_launch(WORKER, json!([{"path": docs, "mode": "read"}]));
    fixture.record_launch("checkout-worker", json!([{"path": root, "mode": "read"}]));
    let history = |session, path: PathBuf| {
        fixture.request_with_reader(
            SidekickCallerKind::Worker,
            session,
            json!({"explore": "Read the last commit", "root": path}),
            "git_history",
            json!({"op": "show", "rev": "HEAD"}),
        )
    };

    let refusal = completed_text(history(WORKER, docs).await);
    assert!(
        refusal.contains("Git history needs this task's root to be the top of the checkout"),
        "{refusal}"
    );
    let text = completed_text(history("checkout-worker", root).await);
    assert!(text.contains("unregistered checkout"), "{text}");
}

#[tokio::test]
async fn bound_git_history_still_works_in_a_registered_checkout_subfolder() {
    let fixture = Fixture::new();
    let root = fixture.caller.root();
    let docs = root.join("docs");
    std::fs::create_dir(&docs).unwrap();
    let (call, stop) = backend_call(&fixture.manager, root.clone(), vec![]);
    let backend = test_backend(fixture.manager.clone(), &call, stop);
    for lane in [Lane::Map, Lane::Explore] {
        let session = format!("sidekick-registered-{}", lane.as_str());
        let (_binding, _) = backend
            .shared
            .tool_bindings
            .bind(
                session.clone(),
                docs.clone(),
                None,
                lane,
                call.request_id.clone(),
                1,
            )
            .unwrap();
        let text = fixture
            .manager
            .reader_tool_call(
                &session,
                &root,
                "git_history".into(),
                json!({"op": "show", "rev": "HEAD"}),
            )
            .await
            .unwrap();
        let text = plain_reader_text(text);
        assert!(text.contains("caller's checkout"), "{text}");
    }
}
