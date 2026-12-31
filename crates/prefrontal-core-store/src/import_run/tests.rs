use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use serde_json::json;

use super::*;

const ROOT: &str = if cfg!(windows) { r"C:\root" } else { "/root" };

fn store() -> AlfonsoCoreStore {
    let dir = crate::ScratchDir::new("import-run-store");
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "import-run-store",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir)
}

fn pick(row_id: &str, session: &str) -> FrozenPick {
    FrozenPick {
        row_id: row_id.into(),
        chat: ImportChat {
            harness: "opencode2".into(),
            session: session.into(),
        },
        name: row_id.into(),
        tag: "TAG".into(),
        model: json!({"provider":"p", "model":"m"}),
        persona: "alfonso".into(),
        avatar: Some(FrozenAvatar {
            avatar_type: "v1".into(),
            genome: "1234".into(),
            version: Some(1),
        }),
        folder: std::path::Path::new(ROOT)
            .join("nested")
            .to_string_lossy()
            .into_owned(),
        project_root: ROOT.into(),
    }
}

fn request(id: &str, project: &str, chat: &str) -> NewImportRun {
    NewImportRun {
        import_id: id.into(),
        request_key: format!("key-{id}"),
        body_digest: format!("digest-{id}"),
        started_at_ms: 10,
        projects: vec![FrozenProject {
            row_id: "knowledge".into(),
            project_id: project.into(),
            workspace_id: "workspace-1".into(),
            roots: vec![
                ROOT.into(),
                if cfg!(windows) {
                    r"C:\other-root"
                } else {
                    "/other-root"
                }
                .into(),
            ],
            old_projects: Vec::new(),
            head: Some(pick("head", chat)),
            hires: Vec::new(),
        }],
    }
}

fn row(s: &AlfonsoCoreStore, import_id: &str, row_id: &str) -> ImportRow {
    s.import_row(import_id, row_id).unwrap().unwrap()
}

fn update(
    s: &AlfonsoCoreStore,
    import_id: &str,
    row_id: &str,
    change: impl FnOnce(&mut ImportRow),
) {
    let old = row(s, import_id, row_id);
    let mut next = old.clone();
    change(&mut next);
    assert_eq!(
        s.advance_import_row(&old, &next, 20).unwrap(),
        ImportAdvance::Applied
    );
}

fn fail(row: &mut ImportRow, retryable: bool) {
    row.state = ImportRowState::Failed;
    row.waiting_on = None;
    row.failure = Some(ImportFailure {
        code: "fixture_refusal".into(),
        message: "fixture message".into(),
        detail: json!({"owner":true}),
        retryable,
        failed_call: None,
        retry_keeps_attempt: false,
    });
}

fn created(row: &mut ImportRow, agent_id: &str) {
    row.calls.insert(
        "agent.create".into(),
        ImportCall {
            request_key: None,
            install_claimed: false,
            attempted_at_ms: 20,
            reply: Some(json!({"agent_id":agent_id})),
        },
    );
    row.agent_id = Some(agent_id.into());
    row.waiting_on = None;
    row.state = ImportRowState::Running;
    row.step = ImportStep::Scope;
}

fn finish(s: &AlfonsoCoreStore, import_id: &str) {
    let snapshot = s.import_run(import_id).unwrap().unwrap();
    assert!(s.finish_import_run(&snapshot, false, 30).unwrap());
    assert!(!s.finish_import_run(&snapshot, false, 31).unwrap());
}

#[test]
fn loads_a_frozen_request_with_the_previous_head_object_shape() {
    let s = store();
    let req = request("first", "project-1", "session-1");
    let head = req.projects[0].head.as_ref().unwrap();
    let legacy = json!([{
        "row_id": "knowledge", "project_id": "project-1", "workspace_id": "workspace-1",
        "roots": req.projects[0].roots, "head": head, "hires": [],
    }]);
    s.with_conn(|c| {
        c.execute(
            "INSERT INTO import_run (import_id, request_key, body_digest, frozen_projects_json, state, started_at_ms)
              VALUES ('first', 'legacy-key', 'legacy-digest', ?1, 'running', 10)",
            [legacy.to_string()],
        )?;
        Ok(())
    }).unwrap();
    let run = s.import_run("first").unwrap().unwrap();
    assert_eq!(run.projects, req.projects);
    assert_eq!(serde_json::to_value(&run.projects).unwrap(), legacy);
}

#[test]
fn frozen_project_without_old_projects_loads_and_keeps_them_when_stored() {
    let s = store();
    let req = request("first", "project-1", "session-1");
    let legacy = json!([{
        "row_id": "knowledge", "project_id": "project-1", "workspace_id": "workspace-1",
        "roots": req.projects[0].roots, "head": req.projects[0].head, "hires": [],
    }]);
    s.with_conn(|c| {
        c.execute(
            "INSERT INTO import_run (import_id, request_key, body_digest, frozen_projects_json, state, started_at_ms)
              VALUES ('first', 'before-old-projects', 'before-old-projects', ?1, 'running', 10)",
            [legacy.to_string()],
        )?;
        Ok(())
    }).unwrap();
    let loaded = s.import_run("first").unwrap().unwrap();
    assert_eq!(loaded.projects, req.projects);
    assert!(loaded.projects[0].old_projects.is_empty());
    assert_eq!(serde_json::to_value(&loaded.projects).unwrap(), legacy);

    let other = store();
    let mut with_ids = request("second", "project-2", "session-2");
    with_ids.projects[0].old_projects = vec!["old-b".into(), " old-a ".into()];
    other.start_import_run(&with_ids).unwrap().unwrap();
    let loaded = other.import_run("second").unwrap().unwrap();
    assert_eq!(loaded.projects, with_ids.projects);
    assert_eq!(loaded.projects[0].old_projects, ["old-b", " old-a "]);
}

#[test]
fn knowledge_only_project_does_not_need_a_free_head_claim() {
    let s = store();
    let claimed = request("first", "project-1", "session-1");
    s.start_import_run(&claimed).unwrap().unwrap();
    update(&s, "first", "knowledge", |r| r.state = ImportRowState::Done);
    update(&s, "first", "head", |r| {
        r.step = ImportStep::Create;
        fail(r, true);
    });
    finish(&s, "first");

    let mut second = request("second", "project-1", "session-2");
    assert_eq!(
        s.start_import_run(&second).unwrap().unwrap_err().code,
        "project_head_pending"
    );
    second.projects[0].head = None;
    assert_eq!(s.start_import_run(&second).unwrap(), Ok("second".into()));
    let run = s.import_run("second").unwrap().unwrap();
    assert_eq!(run.rows.len(), 1);
    let row = &run.rows[0];
    assert_eq!(row.step, ImportStep::Knowledge);
    assert_eq!(row.role, None);
    assert_eq!(row.chat, None);
    assert_eq!(row.supervisor_agent_id, None);
}

#[test]
fn start_rechecks_request_key_and_running_guard_after_preflight() {
    let s = store();
    let request_a = request("first", "project-1", "session-1");
    let request_b = request("second", "project-2", "session-2");
    assert_eq!(
        s.preflight_import_start(
            &request_b.request_key,
            &request_b.body_digest,
            &["project-2"],
            &[&request_b.projects[0].head.as_ref().unwrap().chat]
        )
        .unwrap(),
        Ok(None)
    );
    assert_eq!(s.start_import_run(&request_a).unwrap(), Ok("first".into()));
    assert_eq!(
        s.start_import_run(&request_b).unwrap(),
        Err(ImportRefusal {
            code: "import_in_progress",
            detail: json!({"importId":"first"})
        })
    );
    let mut replay = request_a.clone();
    replay.import_id = "not-inserted".into();
    replay.projects[0]
        .head
        .as_mut()
        .unwrap()
        .avatar
        .as_mut()
        .unwrap()
        .genome = "different-mint".into();
    assert_eq!(s.start_import_run(&replay).unwrap(), Ok("first".into()));
    replay.body_digest = "different-digest".into();
    assert_eq!(
        s.start_import_run(&replay).unwrap().unwrap_err().code,
        "request_key_conflict"
    );
    let runs = s.list_import_runs().unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].projects, request_a.projects);
    assert_eq!(runs[0].rows[1].waiting_on.as_deref(), Some("knowledge"));
}

#[test]
fn final_dependency_releases_both_pending_head_and_transitively_waiting_chats() {
    let s = store();
    let mut first = request("first", "project-1", "old-head");
    first.projects[0].hires.push(pick("hire", "old-hire"));
    s.start_import_run(&first).unwrap().unwrap();
    update(&s, "first", "hire", |r| r.waiting_on = Some("head".into()));
    update(&s, "first", "knowledge", |r| fail(r, false));
    finish(&s, "first");
    let mut second = request("second", "project-1", "old-head");
    second.projects[0].hires.push(pick("hire", "old-hire"));
    assert_eq!(s.start_import_run(&second).unwrap(), Ok("second".into()));
}

#[test]
fn stopped_preparation_releases_the_chat_but_cannot_retry_after_it_is_imported() {
    let s = store();
    let first = request("first", "project-1", "old-head");
    s.start_import_run(&first).unwrap().unwrap();
    update(&s, "first", "knowledge", |row| {
        row.state = ImportRowState::Done
    });
    update(&s, "first", "head", |row| {
        row.step = ImportStep::Prepare;
        fail(row, true);
    });
    finish(&s, "first");

    let second = request("second", "project-1", "old-head");
    assert_eq!(s.start_import_run(&second).unwrap(), Ok("second".into()));
    update(&s, "second", "knowledge", |row| {
        row.state = ImportRowState::Done
    });
    update(&s, "second", "head", |row| {
        created(row, "agent-made");
        row.state = ImportRowState::Done;
    });
    finish(&s, "second");
    let old = row(&s, "first", "head");
    let mut retry = old.clone();
    retry.state = ImportRowState::Pending;
    retry.failure = None;
    let ImportAdvance::Refused(error) = s.advance_import_row(&old, &retry, 40).unwrap() else {
        panic!("a new import already holds the chat");
    };
    assert_eq!(error.code, "chat_already_imported");
    assert_eq!(error.detail["agentId"], "agent-made");
}

/// A first import whose head couldn't be prepared, so that a hire waits for it.
fn import_with_a_hire_waiting_on_an_unprepared_head(s: &AlfonsoCoreStore) {
    let mut first = request("first", "project-1", "old-head");
    first.projects[0].hires.push(pick("hire", "old-hire"));
    s.start_import_run(&first).unwrap().unwrap();
    update(s, "first", "knowledge", |r| r.state = ImportRowState::Done);
    update(s, "first", "hire", |r| r.waiting_on = Some("head".into()));
    update(s, "first", "head", |r| {
        r.step = ImportStep::Prepare;
        fail(r, true);
    });
    finish(s, "first");
}

#[test]
fn app_import_batch_probes_only_the_selected_run_rows() {
    let s = store();
    let plan = s
        .with_read(|conn| {
            conn.prepare(&format!("EXPLAIN QUERY PLAN {}", watch::APP_ROWS))?
                .query_map([r#"["first","second"]"#], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert!(
        plan.iter()
            .any(|line| line.starts_with("SEARCH r USING INDEX") && line.contains("(import_id=?)")),
        "{plan:?}"
    );
}

#[test]
fn import_watch_reports_a_commit_racing_registration_once() {
    let s = store();
    s.start_import_run(&request("first", "project-1", "old-head"))
        .unwrap()
        .unwrap();
    let gate = std::sync::Barrier::new(2);
    let (initial, mut watch) = std::thread::scope(|scope| {
        scope.spawn(|| {
            gate.wait();
            update(&s, "first", "knowledge", |r| r.state = ImportRowState::Done);
        });
        gate.wait();
        s.watch_import_run("first").unwrap().unwrap()
    });
    let first = &initial.rows[0];
    assert_eq!(first.row_id, "knowledge");
    let mut context = Context::from_waker(Waker::noop());
    let heard = pin!(watch.recv()).poll(&mut context);
    if first.state == ImportRowState::Done {
        assert!(
            heard.is_pending(),
            "the initial snapshot already names the committed state"
        );
    } else {
        let Poll::Ready(Some(change)) = heard else {
            panic!("the commit must be in the stream")
        };
        assert!(
            matches!(change.as_ref(), ImportChange::Row(row) if row.row_id == "knowledge" && row.state == ImportRowState::Done)
        );
    }
}

#[test]
fn taking_over_a_failed_head_frees_the_chat_that_waits_for_it() {
    let s = store();
    import_with_a_hire_waiting_on_an_unprepared_head(&s);
    let hire = request("third", "project-2", "old-hire");
    assert_eq!(
        s.start_import_run(&hire).unwrap().unwrap_err().code,
        "chat_already_imported",
        "a retry of its head still brings it over"
    );
    let (_, mut watch) = s.watch_import_run("first").unwrap().unwrap();

    let second = request("second", "project-1", "old-head");
    assert_eq!(s.start_import_run(&second).unwrap(), Ok("second".into()));
    let released = row(&s, "first", "hire");
    assert_eq!(released.state, ImportRowState::Failed);
    let failure = released.failure.as_ref().unwrap();
    assert_eq!(failure.code, WAITED_CHAT_TAKEN_OVER);
    assert!(!failure.retryable);
    let mut context = Context::from_waker(Waker::noop());
    let Poll::Ready(Some(shown)) = pin!(watch.recv()).poll(&mut context) else {
        panic!("a watch of the old import hears of the released row");
    };
    let ImportChange::Row(shown) = shown.as_ref() else {
        panic!("only a row changed");
    };
    assert_eq!(*shown, ImportRowSnapshot::from(&released));

    update(&s, "second", "knowledge", |r| {
        r.state = ImportRowState::Done
    });
    update(&s, "second", "head", |r| {
        created(r, "agent-head");
        r.state = ImportRowState::Done;
    });
    finish(&s, "second");
    assert_eq!(s.start_import_run(&hire).unwrap(), Ok("third".into()));
}

#[test]
fn one_new_import_takes_over_a_failed_head_together_with_its_waiting_chat() {
    let s = store();
    import_with_a_hire_waiting_on_an_unprepared_head(&s);
    let mut again = request("second", "project-1", "old-head");
    again.projects[0].hires.push(pick("hire", "old-hire"));
    let project = &again.projects[0];
    assert_eq!(
        s.preflight_import_start(
            &again.request_key,
            &again.body_digest,
            &["project-1"],
            &[&project.head.as_ref().unwrap().chat, &project.hires[0].chat],
        )
        .unwrap(),
        Ok(None)
    );
    assert_eq!(s.start_import_run(&again).unwrap(), Ok("second".into()));
    assert_eq!(row(&s, "first", "hire").state, ImportRowState::Failed);
    assert_eq!(row(&s, "second", "hire").state, ImportRowState::Waiting);

    // The new import's head fails, too, and the old one is retried. The new
    // import's hire is then the one that nothing would ever run.
    update(&s, "second", "knowledge", |r| {
        r.state = ImportRowState::Done
    });
    update(&s, "second", "hire", |r| r.waiting_on = Some("head".into()));
    update(&s, "second", "head", |r| fail(r, true));
    finish(&s, "second");
    update(&s, "first", "head", |r| {
        r.state = ImportRowState::Pending;
        r.failure = None;
    });
    assert_eq!(row(&s, "second", "hire").state, ImportRowState::Failed);
    assert_eq!(row(&s, "first", "hire").state, ImportRowState::Failed);
}

#[test]
fn retryable_head_refusal_holds_project_and_chats_waiting_on_it() {
    let s = store();
    let mut first = request("first", "project-1", "old-head");
    first.projects[0].hires.push(pick("hire", "old-hire"));
    s.start_import_run(&first).unwrap().unwrap();
    update(&s, "first", "knowledge", |r| r.state = ImportRowState::Done);
    update(&s, "first", "hire", |r| r.waiting_on = Some("head".into()));
    update(&s, "first", "head", |r| {
        r.step = ImportStep::Create;
        fail(r, true);
    });
    finish(&s, "first");
    assert_eq!(
        s.start_import_run(&request("second", "project-1", "different"))
            .unwrap(),
        Err(ImportRefusal {
            code: "project_head_pending",
            detail: json!({"projectId":"project-1","importId":"first","rowId":"head"})
        })
    );
    let second = request("second", "project-2", "old-hire");
    assert_eq!(
        s.start_import_run(&second).unwrap(),
        Err(ImportRefusal {
            code: "chat_already_imported",
            detail: json!({"chat":second.projects[0].head.as_ref().unwrap().chat,"agentId":null,"importId":"first","rowId":"hire"})
        })
    );
    assert_eq!(s.list_import_runs().unwrap().len(), 1);
}

#[test]
fn final_failure_only_holds_chat_after_create_reply() {
    for created_first in [false, true] {
        let s = store();
        s.start_import_run(&request("first", "project-1", "old-head"))
            .unwrap()
            .unwrap();
        update(&s, "first", "knowledge", |r| r.state = ImportRowState::Done);
        if created_first {
            update(&s, "first", "head", |r| {
                created(r, "agent-made");
                r.step = ImportStep::History;
            });
        }
        update(&s, "first", "head", |r| fail(r, false));
        finish(&s, "first");
        let retry = request("second", "project-1", "old-head");
        let start = s.start_import_run(&retry).unwrap();
        if created_first {
            assert_eq!(
                start,
                Err(ImportRefusal {
                    code: "chat_already_imported",
                    detail: json!({"chat":retry.projects[0].head.as_ref().unwrap().chat,"agentId":"agent-made","importId":"first","rowId":"head"})
                })
            );
        } else {
            assert_eq!(start, Ok("second".into()));
        }
    }
}

#[test]
fn compare_and_set_fences_same_step_reply_and_terminal_notice_tracks_retries() {
    let s = store();
    s.start_import_run(&request("first", "project-1", "old-head"))
        .unwrap()
        .unwrap();
    let old = row(&s, "first", "knowledge");
    update(&s, "first", "knowledge", |r| {
        r.state = ImportRowState::Running;
        r.calls.insert(
            "knowledge".into(),
            ImportCall {
                request_key: None,
                install_claimed: false,
                attempted_at_ms: 20,
                reply: Some(Value::Null),
            },
        );
    });
    assert_eq!(
        s.advance_import_row(&old, &old, 21).unwrap(),
        ImportAdvance::Stale
    );
    assert_eq!(
        row(&s, "first", "knowledge").calls["knowledge"].reply,
        Some(Value::Null)
    );
    update(&s, "first", "knowledge", |r| fail(r, true));
    finish(&s, "first");
    s.start_import_run(&request("second", "project-2", "another-chat"))
        .unwrap()
        .unwrap();
    let failed = row(&s, "first", "knowledge");
    let mut pending = failed.clone();
    pending.state = ImportRowState::Pending;
    pending.attempt += 1;
    pending.failure = None;
    assert_eq!(
        s.advance_import_row(&failed, &pending, 31).unwrap(),
        ImportAdvance::Refused(ImportRefusal {
            code: "import_in_progress",
            detail: json!({"importId":"second"}),
        })
    );
    update(&s, "second", "knowledge", |r| fail(r, false));
    finish(&s, "second");
    assert_eq!(
        s.advance_import_row(&failed, &pending, 32).unwrap(),
        ImportAdvance::Applied
    );
    let run = s.import_run("first").unwrap().unwrap();
    assert_eq!(run.state, ImportRunState::Running);
    assert_eq!(run.ended_at_ms, None);
    update(&s, "first", "knowledge", |r| fail(r, true));
    finish(&s, "first");
    assert_eq!(s.import_run("first").unwrap().unwrap().terminal_count, 2);
    for n in 1..=2 {
        let notice = s
            .get_user_notice_by_key("system", "system", &format!("import:first:end:{n}"))
            .unwrap()
            .unwrap();
        assert_eq!(notice.subject_agent_id, None);
        assert_eq!(notice.delivered_severity, "attention");
        assert_eq!(notice.prefix_label(), Some("chat imports"));
        assert_eq!(notice.update_count, 1);
    }
}

#[test]
fn start_plans_only_hires_when_a_head_appears_after_preflight() {
    let dir = crate::ScratchDir::new("import-run-replica");
    let s = crate::open_cut_migrated_for_tests(&crate::dev_descriptor(
        "import-run-replica",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    let mut req = request("first", "project-1", "old-head");
    req.projects[0].hires.push(pick("hire", "old-hire"));
    assert_eq!(
        s.preflight_import_start(
            &req.request_key,
            &req.body_digest,
            &["project-1"],
            &[&req.projects[0].head.as_ref().unwrap().chat]
        )
        .unwrap(),
        Ok(None)
    );
    s.with_board_write_for_test(|c| c.execute("INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,
        tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json)
        VALUES ('agent_head','Head',1,1,'HEAD','[]','head','project-1',1,1,1,'{}')", [])).unwrap();
    assert_eq!(s.start_import_run(&req).unwrap(), Ok("first".into()));
    let run = s.import_run("first").unwrap().unwrap();
    assert_eq!(run.rows.len(), 3);
    for row in &run.rows[1..] {
        assert_eq!(row.role, Some(ImportRole::Hire));
        assert_eq!(row.supervisor_agent_id.as_deref(), Some("agent_head"));
        assert_eq!(row.waiting_on.as_deref(), Some("knowledge"));
    }
}

fn add_agent(s: &AlfonsoCoreStore, id: &str, address: Value) {
    add_agent_on(s, id, "pi", address);
}

fn add_agent_on(s: &AlfonsoCoreStore, id: &str, harness: &str, address: Value) {
    s.with_board_write_for_test(|c| {
        c.execute(
            "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
            VALUES ('machine-test','local','local')",
            [],
        )?;
        c.execute(
            "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,
            residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
            VALUES (?1,?1,'TAG','head',?1,'machine-test',?3,?2,0,'live',10,10)",
            params![id, address.to_string(), harness],
        )?;
        Ok(())
    })
    .unwrap();
}

fn binding(session: Option<&str>) -> ImportBinding {
    ImportBinding {
        route_projection: None,
        catalog_guard: None,
        runner_module: "thalamus-harness".into(),
        harness: "pi".into(),
        native_session: session.map(str::to_owned),
        project_root: ROOT.into(),
        model: json!({"provider":"p","model":"m"}),
        plan: json!({"senders":[]}),
        plan_identity: "import-plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
        broca_session_name: None,
    }
}

#[test]
fn scope_only_uses_native_stage_and_retryable_failure_keeps_it() {
    let s = store();
    s.start_import_run(&request("first", "project-1", "old-head"))
        .unwrap()
        .unwrap();
    add_agent(&s, "agent_test_import", json!({"project_root":ROOT}));
    s.register_head_session_scope("agent_test_import", 10)
        .unwrap();
    update(&s, "first", "head", |r| {
        created(r, "agent_test_import");
        r.binding = Some(binding(None));
    });
    assert!(s
        .session_scope_for_agent("agent_test_import")
        .unwrap()
        .is_none());
    update(&s, "first", "head", |r| {
        r.step = ImportStep::Install;
        r.binding = Some(binding(Some("imported")));
    });
    let scope = || {
        s.live_session_scope_for_bound_session("pi:imported")
            .unwrap()
    };
    assert!(scope().is_some());
    update(&s, "first", "head", |r| fail(r, true));
    s.register_head_session_scope("agent_test_import", 25)
        .unwrap();
    assert!(scope().is_some());
    update(&s, "first", "head", |r| {
        r.state = ImportRowState::Pending;
        r.failure = None;
    });
    update(&s, "first", "head", |r| fail(r, false));
    assert!(scope().is_none());
}

#[test]
fn conflicting_native_session_leaves_incumbent_scope_and_import_row_untouched() {
    let s = store();
    s.start_import_run(&request("first", "project-1", "old-head"))
        .unwrap()
        .unwrap();
    add_agent(&s, "agent_test_import", json!({"project_root":ROOT}));
    add_agent(&s, "agent_incumbent", json!({"session":"occupied"}));
    s.register_head_session_scope("agent_incumbent", 10)
        .unwrap();
    update(&s, "first", "head", |r| created(r, "agent_test_import"));
    let old = row(&s, "first", "head");
    let mut next = old.clone();
    next.binding = Some(binding(Some("occupied")));
    let incumbent = s
        .live_session_scope_for_bound_session("pi:occupied")
        .unwrap()
        .unwrap();
    assert_eq!(
        s.advance_import_row(&old, &next, 20).unwrap(),
        ImportAdvance::Refused(ImportRefusal {
            code: "session_conflict",
            detail: Value::Null,
        })
    );
    assert_eq!(row(&s, "first", "head"), old);
    assert_eq!(
        s.live_session_scope_for_bound_session("pi:occupied")
            .unwrap(),
        Some(incumbent)
    );
}

#[test]
fn record_replaces_staging_with_live_binding_in_the_reply_transaction() {
    let s = store();
    s.start_import_run(&request("first", "project-1", "old-head"))
        .unwrap()
        .unwrap();
    add_agent(&s, "agent_test_import", json!({"project_root":ROOT}));
    update(&s, "first", "head", |r| created(r, "agent_test_import"));
    update(&s, "first", "head", |r| {
        r.step = ImportStep::Adopt;
        r.binding = Some(binding(Some("imported")));
    });
    assert!(s
        .runner_head_binding("agent_test_import")
        .unwrap()
        .is_none());
    let before = s
        .live_session_scope_for_bound_session("pi:imported")
        .unwrap();
    assert!(before.is_some());
    update(&s, "first", "head", |r| {
        r.calls.insert(
            "record".into(),
            ImportCall {
                request_key: None,
                install_claimed: false,
                attempted_at_ms: 20,
                reply: Some(Value::Null),
            },
        );
    });
    assert!(row(&s, "first", "head").record_committed);
    let live = s.runner_head_binding("agent_test_import").unwrap().unwrap();
    assert_eq!(live.native_session, "imported");
    assert_eq!(live.plan_identity, "import-plan");
    assert_eq!(live.host_started_at_ms, None);
    assert_eq!(live.adopted_at_ms, None);
    assert_eq!(
        s.live_session_scope_for_bound_session("pi:imported")
            .unwrap(),
        before
    );
    update(&s, "first", "head", |r| {
        r.binding.as_mut().unwrap().host_started_at_ms = Some(21);
    });
    assert_eq!(
        s.runner_head_binding("agent_test_import")
            .unwrap()
            .unwrap()
            .host_started_at_ms,
        Some(21)
    );
    update(&s, "first", "head", |r| fail(r, true));
    update(&s, "first", "head", |r| {
        r.state = ImportRowState::Pending;
        r.failure = None;
        r.attempt += 1;
        r.calls.remove("record");
    });
    update(&s, "first", "head", |r| {
        r.state = ImportRowState::Running;
        r.binding.as_mut().unwrap().plan_identity = "recomposed-plan".into();
        r.calls.insert(
            "record".into(),
            ImportCall {
                request_key: None,
                install_claimed: false,
                attempted_at_ms: 25,
                reply: Some(Value::Null),
            },
        );
    });
    let live = s.runner_head_binding("agent_test_import").unwrap().unwrap();
    assert_eq!(live.plan_identity, "recomposed-plan");
    assert_eq!(live.host_started_at_ms, None);
    assert_eq!(
        row(&s, "first", "head").binding.unwrap().host_started_at_ms,
        None
    );
    update(&s, "first", "head", |r| fail(r, false));
    s.register_head_session_scope("agent_test_import", 30)
        .unwrap();
    assert_eq!(
        s.live_session_scope_for_bound_session("pi:imported")
            .unwrap(),
        before
    );
    assert_eq!(
        s.runner_head_binding("agent_test_import").unwrap(),
        Some(live)
    );
}

#[test]
fn record_will_not_overwrite_a_binding_from_outside_the_import() {
    let s = store();
    s.start_import_run(&request("first", "project-1", "old-head"))
        .unwrap()
        .unwrap();
    add_agent(&s, "agent_test_import", json!({"project_root":ROOT}));
    update(&s, "first", "head", |r| created(r, "agent_test_import"));
    update(&s, "first", "head", |r| {
        r.step = ImportStep::Adopt;
        r.binding = Some(binding(Some("imported")));
    });
    let incumbent = binding(Some("incumbent"))
        .runner_binding("agent_test_import")
        .unwrap();
    let live = s.record_runner_head_plan(&incumbent, 19).unwrap();
    let old = row(&s, "first", "head");
    let mut next = old.clone();
    next.calls.insert(
        "record".into(),
        ImportCall {
            request_key: None,
            install_claimed: false,
            attempted_at_ms: 20,
            reply: Some(Value::Null),
        },
    );
    assert_eq!(
        s.advance_import_row(&old, &next, 20).unwrap(),
        ImportAdvance::Refused(ImportRefusal {
            code: "runner_head_binding_conflict",
            detail: Value::Null,
        })
    );
    assert_eq!(row(&s, "first", "head"), old);
    assert_eq!(
        s.runner_head_binding("agent_test_import").unwrap(),
        Some(live)
    );
}

/// The stored residence columns of one agent row: harness, address, epoch, state.
fn residence_row(s: &AlfonsoCoreStore, agent_id: &str) -> (String, Value, i64, String) {
    s.with_board_write_for_test(|c| {
        c.query_row(
            "SELECT residence_harness, residence_address_json, residence_epoch, residence_state
               FROM agent WHERE agent_id=?1",
            [agent_id],
            |r| {
                let address: String = r.get(1)?;
                Ok((
                    r.get(0)?,
                    serde_json::from_str(&address).unwrap(),
                    r.get(2)?,
                    r.get(3)?,
                ))
            },
        )
    })
    .unwrap()
}

fn set_residence_address(s: &AlfonsoCoreStore, agent_id: &str, address: Value, epoch: i64) {
    s.with_board_write_for_test(|c| {
        c.execute(
            "UPDATE agent SET residence_address_json=?2, residence_epoch=?3 WHERE agent_id=?1",
            params![agent_id, address.to_string(), epoch],
        )
    })
    .unwrap();
}

fn opencode_binding(session: &str) -> ImportBinding {
    ImportBinding {
        harness: "opencode2".into(),
        ..binding(Some(session))
    }
}

fn record(s: &AlfonsoCoreStore, import_id: &str, row_id: &str) {
    update(s, import_id, row_id, |r| {
        r.calls.insert(
            "record".into(),
            ImportCall {
                request_key: None,
                install_claimed: false,
                attempted_at_ms: 20,
                reply: Some(Value::Null),
            },
        );
    });
}

/// An OpenCode 2 head imported up to its recorded binding, its residence still
/// naming only the folder it was created with.
fn recorded_opencode_head(s: &AlfonsoCoreStore) {
    s.start_import_run(&request("first", "project-1", "old-head"))
        .unwrap()
        .unwrap();
    add_agent_on(
        s,
        "agent_test_import",
        "opencode2",
        json!({"project_root":ROOT}),
    );
    update(s, "first", "head", |r| created(r, "agent_test_import"));
    update(s, "first", "head", |r| {
        r.step = ImportStep::Adopt;
        r.binding = Some(opencode_binding("ses_imported"));
    });
    record(s, "first", "head");
}

#[test]
fn record_names_the_imported_session_in_the_head_residence() {
    let s = store();
    s.start_import_run(&request("first", "project-1", "old-head"))
        .unwrap()
        .unwrap();
    add_agent_on(
        &s,
        "agent_test_import",
        "opencode2",
        json!({"project_root":ROOT}),
    );
    update(&s, "first", "head", |r| created(r, "agent_test_import"));
    update(&s, "first", "head", |r| {
        r.step = ImportStep::Adopt;
        r.binding = Some(opencode_binding("ses_imported"));
    });
    let staged = s
        .live_session_scope_for_bound_session("opencode2:ses_imported")
        .unwrap();
    assert!(staged.is_some());
    record(&s, "first", "head");
    assert!(row(&s, "first", "head").record_committed);
    assert_eq!(
        residence_row(&s, "agent_test_import"),
        (
            "opencode2".into(),
            json!({"session":"ses_imported","project_root":ROOT}),
            1,
            "live".into()
        )
    );
    let residence = s
        .get_agent_row("agent_test_import")
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    assert_eq!(residence.epoch, 1);
    assert_eq!(
        serde_json::from_str::<Value>(&residence.address_json).unwrap()["session"],
        "ses_imported"
    );
    // The scope now follows the residence and still names the same session.
    assert_eq!(
        s.live_session_scope_for_bound_session("opencode2:ses_imported")
            .unwrap(),
        staged
    );
    // Nothing left for the start-up repair to do.
    assert_eq!(
        s.repair_imported_head_residences(40).unwrap(),
        ImportResidenceRepair::default()
    );
}

#[test]
fn finished_import_without_a_residence_session_is_repaired_once() {
    let s = store();
    recorded_opencode_head(&s);
    update(&s, "first", "head", |r| r.state = ImportRowState::Done);
    // An import that finished before the record step wrote the residence.
    set_residence_address(&s, "agent_test_import", json!({"project_root":ROOT}), 0);
    assert_eq!(
        s.repair_imported_head_residences(40).unwrap(),
        ImportResidenceRepair {
            repaired: vec!["agent_test_import".into()],
            left_alone: Vec::new(),
        }
    );
    let repaired = (
        "opencode2".to_owned(),
        json!({"session":"ses_imported","project_root":ROOT}),
        1,
        "live".to_owned(),
    );
    assert_eq!(residence_row(&s, "agent_test_import"), repaired);
    assert_eq!(
        s.repair_imported_head_residences(41).unwrap(),
        ImportResidenceRepair::default()
    );
    assert_eq!(residence_row(&s, "agent_test_import"), repaired);
}

/// Until 0.1.16 the residence of a head imported from Pi named only its folder. One
/// whose import then failed at a later step has the same fault.
#[test]
fn a_head_imported_from_pi_gets_its_runner_session_also_after_a_failed_step() {
    let s = store();
    s.start_import_run(&request("first", "project-1", "old-head"))
        .unwrap()
        .unwrap();
    add_agent_on(&s, "agent_test_import", "pi", json!({"project_root":ROOT}));
    update(&s, "first", "head", |r| created(r, "agent_test_import"));
    update(&s, "first", "head", |r| {
        r.step = ImportStep::Adopt;
        r.binding = Some(ImportBinding {
            harness: "pi".into(),
            ..opencode_binding("ses_imported")
        });
    });
    record(&s, "first", "head");
    let module = row(&s, "first", "head").binding.unwrap().runner_module;
    let expected = json!({
        "v":1, "route":"runner", "session":"ses_imported",
        "registration_id":format!("runner:{module}:ses_imported"),
        "project_root":ROOT, "connection_epoch":1, "generation":1,
    });
    let named = ("pi".to_owned(), expected, 1, "live".to_owned());
    assert_eq!(residence_row(&s, "agent_test_import"), named);

    set_residence_address(&s, "agent_test_import", json!({"project_root":ROOT}), 0);
    update(&s, "first", "head", |r| r.state = ImportRowState::Failed);
    assert_eq!(
        s.repair_imported_head_residences(40).unwrap().repaired,
        ["agent_test_import"]
    );
    assert_eq!(residence_row(&s, "agent_test_import"), named);
}

#[test]
fn repair_leaves_a_residence_naming_another_session() {
    let s = store();
    recorded_opencode_head(&s);
    update(&s, "first", "head", |r| r.state = ImportRowState::Done);
    let other = json!({"project_root":ROOT,"session":"ses_other"});
    set_residence_address(&s, "agent_test_import", other.clone(), 3);
    let repair = s.repair_imported_head_residences(40).unwrap();
    assert!(repair.repaired.is_empty());
    assert_eq!(
        repair
            .left_alone
            .iter()
            .map(|(agent, _)| agent.as_str())
            .collect::<Vec<_>>(),
        ["agent_test_import"]
    );
    assert_eq!(
        residence_row(&s, "agent_test_import"),
        ("opencode2".into(), other, 3, "live".into())
    );
}

#[test]
fn import_row_converting_persists_with_the_row_and_clears() {
    let s = store();
    s.start_import_run(&request("first", "project-1", "session-1"))
        .unwrap()
        .unwrap();
    assert_eq!(row(&s, "first", "head").converting, None);

    let numbers = ImportConverting {
        recorded_at_ms: 19,
        progress: Some(ImportMessageProgress {
            done_messages: 12_400,
            all_messages: 88_000,
        }),
    };
    update(&s, "first", "head", |r| {
        r.state = ImportRowState::Running;
        r.step = ImportStep::Prepare;
        r.waiting_on = None;
        r.converting = Some(numbers);
    });
    assert_eq!(row(&s, "first", "head").converting, Some(numbers));
    let run = s.import_run("first").unwrap().unwrap();
    let from_run = run.rows.iter().find(|r| r.row_id == "head").unwrap();
    assert_eq!(from_run.converting, Some(numbers));
    assert_eq!(ImportRowSnapshot::from(from_run).converting, Some(numbers));

    let waiting = ImportConverting {
        recorded_at_ms: 24,
        progress: None,
    };
    update(&s, "first", "head", |r| r.converting = Some(waiting));
    assert_eq!(row(&s, "first", "head").converting, Some(waiting));

    update(&s, "first", "head", |r| r.converting = None);
    assert_eq!(row(&s, "first", "head").converting, None);
    s.with_read(|c| {
        let stored: Option<String> = c.query_row(
            "SELECT converting_json FROM import_run_row WHERE import_id='first' AND row_id='head'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(stored, None);
        Ok(())
    })
    .unwrap();
}

#[test]
fn a_chat_is_claimed_until_its_imported_agent_ends_and_its_old_row_is_not_retried() {
    let s = store();
    let mut first = request("first", "project-1", "retired-chat");
    first.projects[0].hires = vec![
        pick("live", "live-chat"),
        pick("archived", "archived-chat"),
        pick("moved", "moved-chat"),
    ];
    s.start_import_run(&first).unwrap().unwrap();

    add_agent_on(&s, "agent_retired", "pi", json!({"session":"folder-res"}));
    add_agent_on(&s, "agent_live", "pi", json!({"session":"live-res"}));
    add_agent_on(
        &s,
        "agent_archived",
        "pi",
        json!({"session":"archived-res"}),
    );
    add_agent_on(&s, "agent_moved", "pi", json!({"session":"moved-res"}));

    update(&s, "first", "knowledge", |r| r.state = ImportRowState::Done);
    update(&s, "first", "head", |r| {
        created(r, "agent_retired");
        r.step = ImportStep::Install;
        fail(r, true);
    });
    for (row_id, agent_id) in [
        ("live", "agent_live"),
        ("archived", "agent_archived"),
        ("moved", "agent_moved"),
    ] {
        update(&s, "first", row_id, |r| {
            created(r, agent_id);
            r.state = ImportRowState::Done;
        });
    }
    finish(&s, "first");

    let preflight = |session: &str| {
        let chat = ImportChat {
            harness: "opencode2".into(),
            session: session.into(),
        };
        s.preflight_import_start(&format!("key-{session}"), "digest", &[], &[&chat])
            .unwrap()
    };
    // While the Fonso lives, even a row that failed after creation holds the chat.
    assert_eq!(
        preflight("retired-chat").unwrap_err().code,
        "chat_already_imported"
    );

    s.with_board_write_for_test(|c| {
        // Ended (retired): terminal_reason set and local residence cleared, as at end.
        c.execute(
            "UPDATE agent SET terminal_reason='deleted', terminal_at_ms=30, residence_machine_id=NULL
             WHERE agent_id='agent_retired'",
            [],
        )?;
        // Archived: still live, without a local residence.
        c.execute(
            "UPDATE agent SET residence_machine_id=NULL WHERE agent_id='agent_archived'",
            [],
        )?;
        // Moved away: still live, residing on another computer.
        c.execute(
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
             VALUES ('machine-away','remote','paired')",
            [],
        )?;
        c.execute(
            "UPDATE agent SET residence_machine_id='machine-away' WHERE agent_id='agent_moved'",
            [],
        )?;
        Ok(())
    })
    .unwrap();

    assert_eq!(preflight("retired-chat"), Ok(None));
    for (session, agent_id) in [
        ("live-chat", "agent_live"),
        ("archived-chat", "agent_archived"),
        ("moved-chat", "agent_moved"),
    ] {
        let refusal = preflight(session).unwrap_err();
        assert_eq!(refusal.code, "chat_already_imported");
        assert_eq!(refusal.detail["agentId"], agent_id);
    }

    // Try again on the ended Fonso's own row is still refused, even though its
    // stored failure is retryable and no other import holds the chat now.
    let old = row(&s, "first", "head");
    let mut next = old.clone();
    next.state = ImportRowState::Pending;
    next.failure = None;
    assert_eq!(
        s.retry_import_row(&old, &next, 40).unwrap(),
        ImportAdvance::Refused(ImportRefusal {
            code: "row_not_retryable",
            detail: json!(null),
        })
    );
    assert_eq!(row(&s, "first", "head").state, ImportRowState::Failed);

    assert_eq!(
        s.start_import_run(&request("second", "project-2", "retired-chat"))
            .unwrap(),
        Ok("second".into())
    );
}
