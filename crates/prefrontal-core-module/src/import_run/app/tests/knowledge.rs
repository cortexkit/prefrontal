use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::Mutex;

use prefrontal_base::import_run::{OwnerOutcome, OwnerRequest};

use super::*;

const NOTES: &str = "pj-maple-notes";

/// The same after a project's first import and after a later one.
fn brought() -> Value {
    json!({"memories": 812, "notes": 14})
}

fn start_params(project_id: &str) -> Value {
    json!({"requestKey": "start-maple-notes", "projects": [{"projectId": project_id}]})
}

pub(super) async fn capture(samples: &mut Samples) {
    capture_knowledge_only(samples).await;
    capture_mixed(samples).await;
    capture_stopped(samples).await;
    capture_chat_after_knowledge(samples).await;
    capture_hires_without_head(samples).await;
    capture_old_projects(samples).await;
}

async fn capture_knowledge_only(samples: &mut Samples) {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let f = Fixture::with_store(
        ScratchDir::new("knowledge-only-samples"),
        handler.state().unwrap().store.clone(),
    );
    let start = start_params(NOTES);
    let reply = f
        .ops()
        .start(start.clone(), future::ready(f.census(NOTES)))
        .await
        .unwrap();
    let id = text(&reply, "importId");
    let params = json!({"importId": id});
    samples.add("start-knowledge-only", START, start, vec![reply], &f.root);

    let mut module = ModuleHarness::start(|_| handler, std::iter::empty()).await;
    let route = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            206,
            "desktop",
            "knowledge-only-samples",
        ))
        .await;
    let running = management_result(&mut module, route, STATUS, params.clone()).await;
    assert_eq!(running["import"]["state"], "running");
    assert_eq!(running["import"]["rows"].as_array().unwrap().len(), 1);
    assert_eq!(running["import"]["rows"][0]["kind"], "project");
    assert_eq!(running["import"]["rows"][0]["step"], "knowledge");

    let corr = request(&mut module, route, WATCH, params.clone()).await;
    assert_eq!(
        frame(&mut module, route, corr).await,
        (
            FrameType::StreamData,
            json!({"kind": "resync", "import": running["import"]}),
        )
    );
    f.driver(false).run(&id).await.unwrap();
    for state in ["running", "done"] {
        let (ty, body) = frame(&mut module, route, corr).await;
        assert_eq!(ty, FrameType::StreamData);
        assert_eq!(body["kind"], "row");
        assert_eq!(body["row"]["kind"], "project");
        assert_eq!(body["row"]["state"], state);
    }
    let (ty, terminal) = frame(&mut module, route, corr).await;
    assert_eq!(ty, FrameType::StreamData);
    assert_eq!(terminal["kind"], "import");
    assert_eq!(
        frame(&mut module, route, corr).await.0,
        FrameType::StreamEnd
    );
    let done = management_result(&mut module, route, STATUS, params.clone()).await;
    assert_eq!(terminal["import"], done["import"]);
    assert_eq!(done["import"]["state"], "done");
    assert_eq!(done["import"]["rows"].as_array().unwrap().len(), 1);
    assert_eq!(done["import"]["rows"][0]["state"], "done");
    assert!(running["import"]["rows"][0].get("brought").is_none());
    assert_eq!(done["import"]["rows"][0]["brought"], brought());
    for (name, status) in [("running", running), ("done", done)] {
        samples.add(
            &format!("status-knowledge-only-{name}"),
            STATUS,
            params.clone(),
            vec![status],
            &f.root,
        );
    }

    let run = f.store.import_run(&id).unwrap().unwrap();
    assert_eq!(run.rows[0].calls.keys().collect::<Vec<_>>(), &["knowledge"]);
    assert_eq!(f.store.import_live_project_head(NOTES).unwrap(), None);
    let notice = f
        .store
        .get_user_notice_by_key("system", "system", &format!("import:{id}:end:1"))
        .unwrap()
        .unwrap();
    assert_eq!(
        notice.title,
        "Import finished. The project's memories and notes came over."
    );
}

async fn capture_hires_without_head(samples: &mut Samples) {
    let f = Fixture::new();
    let mut start = start_params(NOTES);
    start["projects"][0]["hires"] = json!([f.params()["projects"][0]["head"]]);
    let error = samples.refusal(
        "start-hires-without-head",
        START,
        start.clone(),
        f.ops().start(start, future::ready(f.census(NOTES))).await,
        "invalid_params",
        &f.root,
    );
    assert_eq!(error["detail"], json!({"field": "hires"}));
    assert!(f.store.list_import_runs().unwrap().is_empty());
}

async fn capture_mixed(samples: &mut Samples) {
    let f = Fixture::new();
    let mut start = f.params();
    start["projects"]
        .as_array_mut()
        .unwrap()
        .push(json!({"projectId": NOTES, "hires": []}));
    let mut census = f.census(PROJECT).unwrap();
    census.projects.push(f.project(NOTES));
    let reply = f
        .ops()
        .start(start.clone(), future::ready(Ok::<_, ()>(census)))
        .await
        .unwrap();
    let id = text(&reply, "importId");
    samples.add(
        "start-knowledge-and-chat",
        START,
        start,
        vec![reply],
        &f.root,
    );
    let params = json!({"importId": id});
    let running = f.ops().status(params.clone()).unwrap();
    assert_eq!(running["import"]["state"], "running");
    f.driver(false).run(&id).await.unwrap();
    let run = f.store.import_run(&id).unwrap().unwrap();
    assert_eq!(run.state.as_str(), "done");
    assert_eq!(run.rows.len(), 3);
    let notes = run.rows.iter().find(|row| row.project_id == NOTES).unwrap();
    assert_eq!(notes.step, ImportStep::Knowledge);
    assert_eq!(notes.state, ImportRowState::Done);
    assert_eq!(f.store.import_live_project_head(NOTES).unwrap(), None);
    assert_eq!(
        f.store
            .import_live_project_head(PROJECT)
            .unwrap()
            .as_deref(),
        Some(HEAD)
    );
    let done = f.ops().status(params.clone()).unwrap();
    assert_eq!(done["import"]["state"], "done");
    for (name, status) in [("running", running), ("done", done)] {
        samples.add(
            &format!("status-knowledge-and-chat-{name}"),
            STATUS,
            params.clone(),
            vec![status],
            &f.root,
        );
    }
}

async fn capture_stopped(samples: &mut Samples) {
    let f = Fixture::new();
    let start = f
        .ops()
        .start(start_params(NOTES), future::ready(f.census(NOTES)))
        .await
        .unwrap();
    let id = text(&start, "importId");
    let owner = RefuseOnce::new(OwnerCall::Knowledge, "not_found");
    f.driver_with(Arc::new(owner)).run(&id).await.unwrap();

    let params = json!({"importId": id});
    let stopped = f.ops().status(params.clone()).unwrap();
    assert_eq!(stopped["import"]["state"], "stopped");
    let rows = stopped["import"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["stopped"]["retryable"], false);
    assert!(rows[0].get("brought").is_none());
    assert_eq!(
        rows[0]["stopped"]["message"],
        "The project's memories and notes couldn't be brought over (not_found)."
    );
    samples.add(
        "status-knowledge-only-stopped",
        STATUS,
        params,
        vec![stopped],
        &f.root,
    );
}

struct RepeatKnowledge {
    roots: Vec<String>,
    calls: AtomicUsize,
    chats: Owner,
}

#[async_trait::async_trait]
impl Owners for RepeatKnowledge {
    async fn call(&self, req: OwnerRequest<'_>) -> OwnerOutcome {
        if req.call != OwnerCall::Knowledge {
            return self.chats.call(req).await;
        }
        assert_eq!(req.project.roots, self.roots);
        assert_eq!(req.project.workspace_id, "workspace-1");
        assert!(req.pick.is_none());
        let again = self.calls.fetch_add(1, Ordering::SeqCst) != 0;
        OwnerOutcome::Done {
            reply: project_reply(again),
            binding: None,
        }
    }

    async fn discard(&self, prepare_id: &str) -> OwnerOutcome {
        self.chats.discard(prepare_id).await
    }
}

async fn capture_chat_after_knowledge(samples: &mut Samples) {
    let f = Fixture::new();
    let second_root = f.root.join("nested");
    let mut census = f.census(NOTES).unwrap();
    census.projects[0]
        .roots
        .push(second_root.to_str().unwrap().into());
    let owner = Arc::new(RepeatKnowledge {
        roots: census.projects[0].roots.clone(),
        calls: AtomicUsize::new(0),
        chats: Owner::new(false),
    });
    let driver = f.driver_with(owner.clone());
    let id = text(
        &f.ops()
            .start(
                start_params(NOTES),
                future::ready(Ok::<_, ()>(census.clone())),
            )
            .await
            .unwrap(),
        "importId",
    );
    driver.run(&id).await.unwrap();
    let knowledge = f.store.import_run(&id).unwrap().unwrap();
    assert_eq!(knowledge.state.as_str(), "done");
    assert_eq!(knowledge.rows.len(), 1);
    assert!(knowledge.projects[0].head.is_none());
    assert_eq!(f.store.import_live_project_head(NOTES).unwrap(), None);

    let mut start = f.params();
    start["projects"][0]["projectId"] = json!(NOTES);
    start["projects"][0]["head"]
        .as_object_mut()
        .unwrap()
        .remove("avatar");
    let reply = f
        .ops()
        .start(start.clone(), future::ready(Ok::<_, ()>(census)))
        .await
        .unwrap();
    let id = text(&reply, "importId");
    samples.add(
        "start-chat-after-knowledge",
        START,
        start,
        vec![reply],
        &f.root,
    );
    driver.run(&id).await.unwrap();
    let with_chat = f.store.import_run(&id).unwrap().unwrap();
    assert_eq!(with_chat.state.as_str(), "done");
    assert_eq!(with_chat.rows.len(), 2);
    assert_eq!(owner.calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        with_chat.rows[0].calls["knowledge"].reply,
        Some(project_reply(true))
    );
    assert_eq!(with_chat.rows[1].role.unwrap().as_str(), "head");
    assert_eq!(
        f.store.import_live_project_head(NOTES).unwrap().as_deref(),
        Some(HEAD)
    );
    let params = json!({"importId": id});
    let done = f.ops().status(params.clone()).unwrap();
    assert_eq!(done["import"]["rows"][0]["brought"], brought());
    assert!(done["import"]["rows"][1].get("brought").is_none());
    samples.add(
        "status-chat-after-knowledge-done",
        STATUS,
        params,
        vec![done],
        &f.root,
    );
}

/// What Magic Context answers to the first import of a project, and to a later
/// one, which finds everything there already.
pub(super) fn project_reply(again: bool) -> Value {
    let all =
        json!({"memories": 812, "notes": 14, "primers": 3, "commits": 2210, "user_memories": 40});
    let none = json!({"memories": 0, "notes": 0, "primers": 0, "commits": 0, "user_memories": 0});
    let (mut done, present) = if again { (none, all) } else { (all, none) };
    done["already_present"] = present;
    json!({ "done": done })
}

async fn capture_old_projects(samples: &mut Samples) {
    let f = Fixture::new();
    let mut start = f.params();
    start["projects"][0]["oldProjects"] = json!(["mc-old-b", "mc-old-a"]);
    let reply = f.start(start.clone()).await.unwrap();
    let id = text(&reply, "importId");
    assert_eq!(
        f.store.import_run(&id).unwrap().unwrap().projects[0].old_projects,
        ["mc-old-b", "mc-old-a"]
    );
    samples.add("start-old-projects", START, start, vec![reply], &f.root);

    let f = Fixture::new();
    let mut start = start_params(NOTES);
    start["projects"][0]["oldProjects"] = json!(["mc-old-notes-2", "mc-old-notes-1"]);
    let reply = f
        .ops()
        .start(start.clone(), future::ready(f.census(NOTES)))
        .await
        .unwrap();
    let id = text(&reply, "importId");
    let frozen = &f.store.import_run(&id).unwrap().unwrap().projects[0];
    assert!(frozen.head.is_none());
    assert_eq!(frozen.old_projects, ["mc-old-notes-2", "mc-old-notes-1"]);
    samples.add(
        "start-knowledge-only-old-projects",
        START,
        start,
        vec![reply],
        &f.root,
    );

    let f = Fixture::new();
    let mut start = start_params(NOTES);
    start["projects"][0]["oldProjects"] = json!(["mc-old-dup", "mc-old-dup"]);
    let error = samples.refusal(
        "start-duplicate-old-project",
        START,
        start.clone(),
        f.ops().start(start, future::ready(f.census(NOTES))).await,
        "invalid_params",
        &f.root,
    );
    assert_eq!(error["detail"], json!({"field": "oldProjects"}));
    assert!(f.store.list_import_runs().unwrap().is_empty());
}

#[tokio::test]
async fn old_projects_refusals() {
    let f = Fixture::new();
    let before = f.store.writer_access_call_count();
    let base = f.params();
    let too_many: Vec<String> = (0..201).map(|i| format!("old-{i}")).collect();
    for value in [
        json!(too_many),
        json!([""]),
        json!([" \t\n "]),
        json!(["a".repeat(201)]),
        json!(["é".repeat(101)]),
        json!(["dup", "dup"]),
    ] {
        let mut p = base.clone();
        p["projects"][0]["oldProjects"] = value;
        let body = error_body(f.start(p).await.unwrap_err().outcome());
        assert_eq!(body["code"], "invalid_params", "{body}");
        assert_eq!(body["detail"], json!({"field": "oldProjects"}), "{body}");
    }

    let mut p = base.clone();
    p["projects"][0]["oldProjects"] = json!(["shared-old", "unique-a"]);
    p["projects"]
        .as_array_mut()
        .unwrap()
        .push(json!({"projectId": NOTES, "oldProjects": ["unique-b", "shared-old"]}));
    let mut census = f.census(PROJECT).unwrap();
    census.projects.push(f.project(NOTES));
    let reply = f
        .ops()
        .start(p.clone(), future::ready(Ok::<_, ()>(census)))
        .await;
    let body = error_body(reply.unwrap_err().outcome());
    assert_eq!(body["code"], "invalid_params", "{body}");
    assert_eq!(body["detail"], json!({"field": "oldProjects"}), "{body}");

    let mut notes = start_params(NOTES);
    notes["projects"][0]["oldProjects"] = json!(["ok-id", "  "]);
    let body = error_body(
        f.ops()
            .start(notes, future::ready(f.census(NOTES)))
            .await
            .unwrap_err()
            .outcome(),
    );
    assert_eq!(body["code"], "invalid_params", "{body}");
    assert_eq!(body["detail"], json!({"field": "oldProjects"}), "{body}");

    for value in [json!("not-a-list"), json!([7])] {
        let mut p = base.clone();
        p["projects"][0]["oldProjects"] = value;
        let body = error_body(f.start(p).await.unwrap_err().outcome());
        assert_eq!(body["code"], "invalid_params", "{body}");
    }

    assert!(f.store.list_import_runs().unwrap().is_empty());
    assert_eq!(f.store.writer_access_call_count(), before);
}

#[tokio::test]
async fn old_projects_limits_empty_list_and_unchanged_storage() {
    let f = Fixture::new();
    let mut empty = f.params();
    empty["projects"][0]["oldProjects"] = json!([]);
    let id = text(&f.start(empty).await.unwrap(), "importId");
    let frozen = &f.store.import_run(&id).unwrap().unwrap().projects[0];
    assert!(frozen.old_projects.is_empty());
    assert!(serde_json::to_value(frozen)
        .unwrap()
        .get("old_projects")
        .is_none());

    let f = Fixture::new();
    let mut ids: Vec<String> = (0..199).map(|i| format!("mc-old-{i}")).collect();
    ids.push("é".repeat(100));
    assert_eq!(ids.len(), 200);
    let mut start = f.params();
    start["projects"][0]["oldProjects"] = json!(ids);
    start["projects"]
        .as_array_mut()
        .unwrap()
        .push(json!({"projectId": NOTES, "oldProjects": [" padded-old "]}));
    let mut census = f.census(PROJECT).unwrap();
    census.projects.push(f.project(NOTES));
    let reply = f
        .ops()
        .start(start, future::ready(Ok::<_, ()>(census)))
        .await
        .unwrap();
    let id = text(&reply, "importId");
    let run = f.store.import_run(&id).unwrap().unwrap();
    let with_chat = run
        .projects
        .iter()
        .find(|p| p.project_id == PROJECT)
        .unwrap();
    let knowledge_only = run.projects.iter().find(|p| p.project_id == NOTES).unwrap();
    assert_eq!(with_chat.old_projects, ids);
    assert_eq!(knowledge_only.old_projects, [" padded-old "]);
    assert!(knowledge_only.head.is_none());
    assert_eq!(
        serde_json::to_value(knowledge_only).unwrap()["old_projects"],
        json!([" padded-old "])
    );
}

struct FlakyKnowledge {
    ids: Vec<String>,
    seen: Mutex<Vec<Vec<String>>>,
    fail_next: AtomicBool,
    chats: Owner,
}

#[async_trait::async_trait]
impl Owners for FlakyKnowledge {
    async fn call(&self, req: OwnerRequest<'_>) -> OwnerOutcome {
        if req.call != OwnerCall::Knowledge {
            return self.chats.call(req).await;
        }
        self.seen
            .lock()
            .unwrap()
            .push(req.project.old_projects.clone());
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return OwnerOutcome::Stop {
                code: "store_unavailable".into(),
                detail: json!({"owner_message": "temporary store outage"}),
            };
        }
        assert_eq!(req.project.old_projects, self.ids);
        OwnerOutcome::Done {
            reply: project_reply(false),
            binding: None,
        }
    }

    async fn discard(&self, prepare_id: &str) -> OwnerOutcome {
        self.chats.discard(prepare_id).await
    }
}

#[tokio::test]
async fn old_projects_retry_sends_the_same_ids() {
    let f = Fixture::new();
    let ids = vec!["old-z".to_owned(), "old-a".to_owned()];
    let mut start = start_params(NOTES);
    start["projects"][0]["oldProjects"] = json!(ids);
    let id = text(
        &f.ops()
            .start(start, future::ready(f.census(NOTES)))
            .await
            .unwrap(),
        "importId",
    );
    let owner = Arc::new(FlakyKnowledge {
        ids: ids.clone(),
        seen: Mutex::new(Vec::new()),
        fail_next: AtomicBool::new(true),
        chats: Owner::new(false),
    });
    let driver = f.driver_with(owner.clone());
    driver.run(&id).await.unwrap();

    let stopped = f.store.import_run(&id).unwrap().unwrap();
    let row = &stopped.rows[0];
    assert_eq!(row.state, ImportRowState::Failed);
    assert_eq!(row.role, None);
    assert!(row.failure.as_ref().unwrap().retryable);
    let row_id = row.row_id.clone();

    let retried = f
        .ops()
        .retry(json!({"importId": id, "rowId": row_id}))
        .unwrap();
    assert_eq!(retried["row"]["state"], "pending");
    driver.run(&id).await.unwrap();

    let done = f.store.import_run(&id).unwrap().unwrap();
    assert_eq!(done.state.as_str(), "done");
    assert_eq!(done.rows[0].state, ImportRowState::Done);
    assert_eq!(done.projects[0].old_projects, ids);
    assert_eq!(*owner.seen.lock().unwrap(), vec![ids.clone(), ids]);
}

struct RefuseKnowledge {
    code: &'static str,
    detail: Value,
    chats: Owner,
}

#[async_trait::async_trait]
impl Owners for RefuseKnowledge {
    async fn call(&self, req: OwnerRequest<'_>) -> OwnerOutcome {
        if req.call == OwnerCall::Knowledge {
            return OwnerOutcome::Stop {
                code: self.code.into(),
                detail: self.detail.clone(),
            };
        }
        self.chats.call(req).await
    }

    async fn discard(&self, prepare_id: &str) -> OwnerOutcome {
        self.chats.discard(prepare_id).await
    }
}

#[tokio::test]
async fn old_projects_unknown_member_refusal_fails_row_like_other_refusals() {
    let refusal_detail = json!({
        "field": "old_projects",
        "owner_message": "Unknown parameter: old_projects",
    });

    for with_chat in [false, true] {
        let mut observed = Vec::new();
        for include_old in [true, false] {
            let f = Fixture::new();
            let mut start = if with_chat {
                f.params()
            } else {
                start_params(NOTES)
            };
            if include_old {
                start["projects"][0]["oldProjects"] = json!(["mc-old-1"]);
            }
            let id = text(
                &f.ops()
                    .start(
                        start,
                        future::ready(f.census(if with_chat { PROJECT } else { NOTES })),
                    )
                    .await
                    .unwrap(),
                "importId",
            );
            // An older Magic Context's refusal of `old_projects` reaches the
            // driver as the same stop as any other refusal of `import.project`.
            f.driver_with(Arc::new(RefuseKnowledge {
                code: "invalid_params",
                detail: refusal_detail.clone(),
                chats: Owner::new(false),
            }))
            .run(&id)
            .await
            .unwrap();
            let status = f.ops().status(json!({"importId": id})).unwrap();
            let row = &status["import"]["rows"][0];
            assert_eq!(row["kind"], "project");
            assert_eq!(row["state"], "failed");
            assert_eq!(row["stopped"]["code"], "invalid_params");
            assert_eq!(row["stopped"]["detail"], refusal_detail);
            assert_eq!(row["stopped"]["retryable"], false);
            let stored = f.store.import_run(&id).unwrap().unwrap();
            let failure = stored.rows[0].failure.clone().unwrap();
            assert_eq!(failure.code, "invalid_params");
            assert_eq!(failure.failed_call.as_deref(), Some("knowledge"));
            assert!(!failure.retryable);
            let retry_err = f
                .ops()
                .retry(json!({"importId": id, "rowId": stored.rows[0].row_id}))
                .unwrap_err();
            assert_eq!(retry_err.0, "row_not_retryable");
            observed.push((
                failure,
                row["stopped"].clone(),
                status["import"]["state"].clone(),
            ));
        }
        assert_eq!(observed[0], observed[1]);
    }
}
