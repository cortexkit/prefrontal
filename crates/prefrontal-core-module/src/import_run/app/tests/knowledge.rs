use std::sync::atomic::AtomicUsize;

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
