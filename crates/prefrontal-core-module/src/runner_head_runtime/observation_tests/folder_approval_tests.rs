use super::catalog_turn_tests::{post_input, sending_item};
use super::*;
use crate::inbox::runner_head::{RunnerHeadAdapter, RunnerHeadSender};
use crate::projects_consumer::{
    decode_admission_fixture, refresh_agent_placement, ExecutionBinding, ProjectAdmission,
    ProjectsConsumer, ProjectsEnumerateResult, ProjectsResolveResult, UnavailableCause,
};
use crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon;
use prefrontal_core_store::inbox::{InboxTarget, FOLDER_NOT_APPROVED};
use std::future::{pending, Future};
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering};

struct Projects {
    answer: Mutex<Option<ProjectAdmission>>,
    queries: Mutex<Vec<String>>,
    generation: AtomicI64,
}

type Reply<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

struct FixtureSender(RuntimeRunnerHeadSender);

#[async_trait::async_trait]
impl RunnerHeadSender for FixtureSender {
    async fn send(&self, agent: &str, request: Value) -> Result<Value, ErrorBody> {
        let reply = self.0.send(agent, request).await;
        if let Err(error) = &reply {
            assert_eq!(error.code, FOLDER_NOT_APPROVED, "{error:?}");
        }
        reply
    }
}

impl ProjectsConsumer for Projects {
    fn resolve_admission<'a>(
        &'a self,
        root: &'a str,
        _: Option<&'a ExecutionBinding>,
    ) -> Reply<'a, ProjectAdmission> {
        self.queries.lock().unwrap().push(root.to_owned());
        match self.answer.lock().unwrap().clone() {
            Some(answer) => Box::pin(async move { answer }),
            None => Box::pin(pending()),
        }
    }

    fn resolve<'a>(&'a self, _: &'a str) -> Reply<'a, Option<ProjectsResolveResult>> {
        Box::pin(async { panic!("head delivery must read live root records") })
    }

    fn enumerate(&self) -> Reply<'_, Result<ProjectsEnumerateResult, UnavailableCause>> {
        Box::pin(async {
            Ok(ProjectsEnumerateResult {
                workspaces: vec![],
                projects: vec![],
                generation: self.generation.fetch_add(1, Ordering::Relaxed),
            })
        })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

fn root_reply(binding: &RunnerHeadBinding, identity: &str, approval: &str) -> Value {
    json!({"result": {
        "projectId": format!("project-{}", binding.agent_id),
        "via": "root", "gone": false, "generation": 1, "incarnation": "fixture",
        "canonicalRoot": binding.project_root, "matchedRoot": binding.project_root,
        "rootRecords": [{
            "root": binding.project_root, "remotes": [], "identity": identity,
            "incarnation": null, "registrationEpoch": null,
            "approval": {"state": approval, "journalSeq": null}
        }]
    }})
}

#[test]
fn folder_approval_waits_and_resumes_at_replica_ticks() {
    // The test process stands in for a launched module, with its own launch nonce.
    install_isolated_fixture_nonce("folder-approval-check");
    let daemon = FakeSubcDaemon::for_refused_send_tests("folder-approval");
    use prefrontal_base::broca_plan_notes_samples as notes;
    daemon.set_describe_result(notes::result(notes::DESCRIBE));
    daemon.set_send_reply(json!({"state":"finished"}));
    let (scratch, store, binding) = fixture_on_runner_with_plan(
        "broca",
        "broca",
        json!({
            "model":{"provider":"anthropic","model":"claude-test"},
            "system_text_items":[{"provider":prefrontal_core::MODULE_ID,"params":{"options":{}}}]
        }),
        "plan-one".into(),
    );
    let manager = Arc::new(ManagerRuntime::new_for_tests(
        store.clone(),
        daemon.connection_file().to_owned(),
        scratch.path().join("core.sqlite"),
        scratch.path().to_owned(),
    ));
    let projects = Arc::new(Projects {
        answer: Mutex::new(None),
        queries: Mutex::default(),
        generation: AtomicI64::new(1),
    });
    let shared = manager.shared_projects_consumer();
    shared.store(projects.clone());
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(check_folder_deliveries(manager, &daemon, binding, projects));
}

async fn check_folder_deliveries(
    manager: Arc<ManagerRuntime>,
    daemon: &FakeSubcDaemon,
    binding: RunnerHeadBinding,
    projects: Arc<Projects>,
) {
    use crate::scope_owner::test_daemon::{scope_owner, ScopeDaemon};
    use crate::scope_owner::{clear_current_scope_owner, set_current_scope_owner, RunScopeOwner};
    use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};

    let store = &manager.store;
    let shared = manager.shared_projects_consumer();
    store
        .register_head_session_scope(&binding.agent_id, 1)
        .unwrap();
    let scope_owner = scope_owner(store, Arc::new(ScopeDaemon::default())).await;
    let owner: Arc<dyn RunScopeOwner> = scope_owner.clone();
    set_current_scope_owner(owner.clone());

    let target = InboxTarget::Head(binding.agent_id.clone());
    let now = crate::clock::now_ms;
    let item = post_input(store, &target, "waiting-for-folder", now());
    let adapter = RunnerHeadAdapter::new(
        store.clone(),
        Arc::new(FixtureSender(RuntimeRunnerHeadSender(manager.clone()))),
    );
    let next_attempt = || {
        let claim = sending_item(store, target.clone(), item.clone(), now());
        store.inbox_attempt(&claim.attempt_id).unwrap().unwrap()
    };
    let notice = || {
        store
            .get_user_notice_by_key(
                "system",
                "system",
                &format!("head-delivery-refusals:{}", binding.agent_id),
            )
            .unwrap()
            .expect("approval refusal should notify immediately")
    };
    let item_state = || -> String {
        store
            .with_board_write_for_test(|c| {
                c.query_row(
                    "SELECT state FROM inbox_item WHERE item_id=?1",
                    [&item],
                    |row| row.get(0),
                )
            })
            .unwrap()
    };
    let retry_times = || {
        store
            .with_board_write_for_test(|c| {
                c.query_row(
                    "SELECT r.retry_at_ms,b.retry_at_ms FROM runner_head_delivery_refusals r
         CROSS JOIN inbox_claim_block b WHERE r.agent_id=?1 AND b.item_id=?2",
                    [&binding.agent_id, &item],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
                )
            })
            .unwrap()
    };
    let set = |reply| *projects.answer.lock().unwrap() = Some(decode_admission_fixture(reply));
    let mut implicit = root_reply(&binding, "bound", "approved");
    implicit["result"]["via"] = json!("implicit");
    implicit["result"]["rootRecords"] = json!([]);
    let mut foreign = root_reply(&binding, "bound", "approved");
    foreign["result"]["projectId"] = json!("another-project");

    for (index, reply) in [
        root_reply(&binding, "bound", "unapproved"),
        root_reply(&binding, "replaced", "approved"),
        root_reply(&binding, "unbound", "approved"),
        implicit.clone(),
        foreign,
    ]
    .into_iter()
    .enumerate()
    {
        set(reply);
        if index != 0 {
            // Unrelated changes do wake the inbox, but the live answer still refuses this item.
            refresh_agent_placement(store, &shared).await.unwrap();
            let (agent_retry, item_retry) = retry_times();
            assert!(agent_retry <= now() && item_retry <= now());
        }
        adapter.deliver(next_attempt()).await;
        assert!(
            daemon.sends().is_empty(),
            "denied reply {index} reached the runner"
        );
        assert_eq!(item_state(), "pending");
        let (agent_retry, item_retry) = retry_times();
        assert!(agent_retry > now() && item_retry > now());
        assert_eq!(notice().update_count, index as i64 + 1);
    }
    let agent = store.get_agent_row(&binding.agent_id).unwrap().unwrap();
    let shown = notice();
    assert_eq!(
        shown.title,
        format!("{} waits until you approve its folder.", agent.name)
    );
    let body = shown.body.as_deref().unwrap();
    assert!(
        body.ends_with(". As soon as you approve the folder in its project, everything goes out."),
        "{body}"
    );
    assert!(shown.resolved_at.is_none());
    let code: String = store
        .with_board_write_for_test(|c| {
            c.query_row(
                "SELECT code FROM inbox_target_refusal WHERE item_id=?1",
                [&item],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(code, FOLDER_NOT_APPROVED);

    set(root_reply(&binding, "bound", "approved"));
    refresh_agent_placement(store, &shared).await.unwrap();
    let (agent_retry, item_retry) = retry_times();
    assert!(agent_retry <= now() && item_retry <= now());
    adapter.deliver(next_attempt()).await;
    assert_eq!(
        daemon.sends().len(),
        1,
        "after approval: {:?}",
        notice().body
    );
    assert_eq!(item_state(), "landed");
    assert_eq!(notice().id, shown.id);
    assert!(notice().resolved_at.is_some());

    let send =
        |id| manager.runner_head_send(&binding.agent_id, json!({"send_id":id,"prompt":"hello"}));
    implicit["result"]["gone"] = json!(true);
    for (id, reply) in [
        (
            "unverifiable",
            root_reply(&binding, "unverifiable", "unapproved"),
        ),
        ("gone", implicit),
        (
            "unreachable",
            json!({"error":{"code":"target_unavailable"}}),
        ),
        ("unreadable", json!({"result":{"gone":"not-readable"}})),
    ] {
        set(reply);
        refresh_agent_placement(store, &shared).await.unwrap();
        let calls = projects.queries.lock().unwrap().len();
        send(id).await.unwrap();
        assert_eq!(projects.queries.lock().unwrap().len(), calls + 1);
    }
    *projects.answer.lock().unwrap() = None;
    refresh_agent_placement(store, &shared).await.unwrap();
    let calls = projects.queries.lock().unwrap().len();
    let started = std::time::Instant::now();
    tokio::time::timeout(std::time::Duration::from_secs(3), send("timeout"))
        .await
        .expect("the two-second resolve budget should let delivery proceed")
        .unwrap();
    eprintln!(
        "folder resolve timeout through inbox send rig: {:?}",
        started.elapsed()
    );
    assert_eq!(projects.queries.lock().unwrap().len(), calls + 1);
    send("during-outage").await.unwrap();
    assert_eq!(projects.queries.lock().unwrap().len(), calls + 1);
    set(root_reply(&binding, "bound", "unapproved"));
    refresh_agent_placement(store, &shared).await.unwrap();
    for id in ["after-change", "still-unapproved"] {
        assert_eq!(send(id).await.unwrap_err().code, FOLDER_NOT_APPROVED);
    }
    assert_eq!(projects.queries.lock().unwrap().len(), calls + 3);
    assert_eq!(daemon.sends().len(), 7);
    assert!(projects
        .queries
        .lock()
        .unwrap()
        .iter()
        .all(|path| path == &binding.project_root));

    let mut private = binding.clone();
    private.agent_id = "private-fonso".into();
    private.native_session = "ses_private".into();
    store
        .register_inbox_test_head(&private.agent_id, &private.harness, &private.native_session)
        .unwrap();
    let private_agent = store.get_agent_row(&private.agent_id).unwrap().unwrap();
    store
        .replace_agent_placement(&PlacementSnapshot {
            watermark: "private-project".into(),
            last_success_ms: now(),
            lag_ms: 0,
            projects: vec![Placement {
                project_id: private_agent.project_id.clone().unwrap(),
                workspace_id: None,
                roots: vec![],
                rootless: true,
            }],
        })
        .unwrap();
    private.project_root =
        prefrontal_base::head_workspace::for_rootless_fonso(store, &private_agent)
            .unwrap()
            .unwrap()
            .path;
    adopt_fixture_head(store, &private);
    store
        .register_head_session_scope(&private.agent_id, 1)
        .unwrap();
    scope_owner.sync_once(now()).await;
    let calls = projects.queries.lock().unwrap().len();
    manager
        .runner_head_send(
            &private.agent_id,
            json!({"send_id":"private","prompt":"hello"}),
        )
        .await
        .unwrap();
    assert_eq!(daemon.sends().len(), 8);
    assert_eq!(projects.queries.lock().unwrap().len(), calls);
    assert!(clear_current_scope_owner(&owner));
}

#[test]
fn project_folder_follow_delivers_a_waiting_message_only_in_the_new_folder() {
    use crate::scope_owner::test_daemon::{scope_owner, ScopeDaemon};
    use crate::scope_owner::{clear_current_scope_owner, set_current_scope_owner, RunScopeOwner};
    use prefrontal_core_store::folder_change::HoldProjectFolder;

    install_isolated_fixture_nonce("folder-follow-delivery");
    let daemon = FakeSubcDaemon::for_refused_send_tests("folder-follow-delivery");
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
    use prefrontal_base::broca_plan_notes_samples as notes;
    daemon.set_describe_result(notes::result(notes::DESCRIBE));
    daemon.set_send_reply(json!({"state":"finished"}));
    let (scratch, store, binding) = fixture_on_runner_with_plan(
        "broca",
        "broca",
        json!({
            "model":{"provider":"anthropic","model":"claude-test"},
            "system_text_items":[{"provider":prefrontal_core::MODULE_ID,"params":{"options":{}}}]
        }),
        "plan-before-move".into(),
    );
    let manager = Arc::new(ManagerRuntime::new_for_tests(
        store.clone(),
        daemon.connection_file().to_owned(),
        scratch.path().join("core.sqlite"),
        scratch.path().to_owned(),
    ));
    let projects = Arc::new(Projects {
        answer: Mutex::new(Some(decode_admission_fixture(root_reply(
            &binding, "bound", "approved",
        )))),
        queries: Mutex::default(),
        generation: AtomicI64::new(1),
    });
    manager.shared_projects_consumer().store(projects.clone());
    store
        .register_head_session_scope(&binding.agent_id, 1)
        .unwrap();
    let scope_owner = scope_owner(&store, Arc::new(ScopeDaemon::default())).await;
    let owner: Arc<dyn RunScopeOwner> = scope_owner.clone();
    set_current_scope_owner(owner.clone());
    let now = crate::clock::now_ms;
    let project = store
        .get_agent_row(&binding.agent_id)
        .unwrap()
        .unwrap()
        .project_id
        .unwrap();
    let HoldProjectFolder::Held(change) = store
        .hold_project_folder(&project, &binding.project_root, "moving", now())
        .unwrap()
    else {
        panic!("expected a hold");
    };
    assert_eq!(change.chat_count, 1);
    store.confirm_project_folder(change.id, now()).unwrap();
    let target = InboxTarget::Head(binding.agent_id.clone());
    let item = post_input(&store, &target, "during-folder-follow", now());
    let adapter = RunnerHeadAdapter::new(
        store.clone(),
        Arc::new(RuntimeRunnerHeadSender(manager.clone())),
    );
    let attempt = |at| {
        let claim = sending_item(&store, target.clone(), item.clone(), at);
        store.inbox_attempt(&claim.attempt_id).unwrap().unwrap()
    };
    adapter.deliver(attempt(now())).await;
    assert!(daemon.sends().is_empty());
    assert!(projects.queries.lock().unwrap().is_empty());
    assert!(store.get_user_notice_by_key("system", "system", &format!("head-delivery-refusals:{}", binding.agent_id)).unwrap().is_none());

    let new_root = scratch.path().join("after-move");
    std::fs::create_dir(&new_root).unwrap();
    let new_root = new_root.to_str().unwrap();
    store
        .follow_project_folder(change.id, new_root, now())
        .unwrap();
    let current = store
        .runner_head_binding(&binding.agent_id)
        .unwrap()
        .unwrap();
    *projects.answer.lock().unwrap() = Some(decode_admission_fixture(root_reply(
        &current, "bound", "approved",
    )));
    scope_owner.sync_once(now()).await;
    store.inbox_project_placement_changed(now()).unwrap();
    adapter.deliver(attempt(now() + 1_000)).await;
    assert_eq!(current.project_root, new_root);
    assert_eq!(projects.queries.lock().unwrap().as_slice(), [new_root]);
    assert_eq!(daemon.sends().len(), 1);
    assert_eq!(
        store
            .with_board_write_for_test(|c| c.query_row(
                "SELECT state FROM inbox_item WHERE item_id=?1",
                [&item],
                |row| row.get::<_, String>(0),
            ))
            .unwrap(),
        "landed"
    );
    assert!(clear_current_scope_owner(&owner));
    });
}
