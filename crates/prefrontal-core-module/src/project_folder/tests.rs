use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use prefrontal_core::manager::{store::ManagerTaskStore, RecordTaskInput};

use super::*;

const PROJECT: &str = "pj-0123456789abcdef";
const ROOT: &str = "/work/orchard";

struct Runner {
    describes: AtomicUsize,
    capability: AtomicUsize,
    running_epoch: AtomicU64,
    unavailable_epoch: AtomicU64,
}

#[async_trait::async_trait]
impl FolderRunner for Runner {
    fn now_ms(&self) -> i64 {
        1_700_000_000_000
    }

    async fn describe(&self, _: &Chat) -> Option<bool> {
        self.describes.fetch_add(1, Ordering::Relaxed);
        Some(self.capability.load(Ordering::Relaxed) != 0)
    }

    async fn head(&self, chat: &Chat) -> Head {
        let scope = chat.scope.as_ref().unwrap();
        if scope.scope_epoch.is_multiple_of(2) {
            assert_eq!(scope.workdir, None);
        }
        if scope.scope_epoch == self.unavailable_epoch.load(Ordering::Relaxed) {
            std::future::pending::<()>().await;
        }
        if scope.scope_epoch == self.running_epoch.load(Ordering::Relaxed) {
            Head::Running
        } else {
            Head::Clear
        }
    }
}

fn reply(outcome: HandlerOutcome) -> Value {
    match outcome {
        HandlerOutcome::Response(body) => serde_json::from_slice(&body).unwrap(),
        HandlerOutcome::Error { code, message } => json!({"code":code,"message":message}),
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => json!({"code":code,"message":message,"detail":detail}),
        _ => panic!("folder operations answer a single request"),
    }
}

async fn record(
    state: &CoreState,
    route: Option<&RouteContext>,
    runner: &Runner,
    name: &str,
    method: &str,
    request: Value,
) -> Value {
    let response = reply(serve_with(state, route, method, request.clone(), runner).await);
    let vector = json!({"method":method,"request":request,"reply":response});
    if let Some(output) = std::env::var_os("PREFRONTAL_FOLDER_FOLLOW_VECTORS_OUTPUT") {
        let output = Path::new(&output);
        std::fs::create_dir_all(output).unwrap();
        std::fs::write(
            output.join(format!("{name}.json")),
            format!("{}\n", serde_json::to_string_pretty(&vector).unwrap()),
        )
        .unwrap();
    } else {
        let file = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/project-folder-follow-v1")
            .join(format!("{name}.json"));
        assert_eq!(
            serde_json::from_slice::<Value>(&std::fs::read(file).unwrap()).unwrap(),
            vector,
            "{name}"
        );
    }
    vector["reply"].clone()
}

async fn entorhinal_fixture(enabled: bool) -> (crate::CoreHandler, RouteContext) {
    let (handler, mut route, _) = crate::bind_identity_tests::worker_session_gate_fixture().await;
    handler
        .state()
        .unwrap()
        .manager
        .projects_registry_config
        .lock()
        .unwrap()
        .enabled = enabled;
    route.scope = None;
    route.principal = Some("reserved:entorhinal".into());
    route.harness = "entorhinal".into();
    route.carrier = Some(subc_protocol::Principal::Reserved {
        module_id: "entorhinal".into(),
    });
    route.surface = RouteSurface::Management;
    (handler, route)
}

#[tokio::test]
async fn refuses_a_hold_when_the_project_registry_is_disabled() {
    let (handler, route) = entorhinal_fixture(false).await;
    let state = handler.state().unwrap();
    let response = reply(
        serve(
            &state,
            Some(&route),
            HOLD,
            json!({"project_id":PROJECT,"root":ROOT,"request_key":"disabled"}),
        )
        .await,
    );
    assert_eq!(response["code"], "projects_unavailable");
    assert!(state.store.pending_folder_changes().unwrap().is_empty());
}

#[tokio::test]
async fn operations_record_folder_follow_replies_and_replay_the_same_hold() {
    let (handler, route) = entorhinal_fixture(true).await;
    let state = handler.state().unwrap();
    state.store.with_board_write_for_test(|conn| {
        for id in ["qs_orchard", "qs_orchard_two"] {
            conn.execute("INSERT INTO quick_session_names(id,session) VALUES(?1,?1)", [id])?;
            conn.execute("INSERT INTO quick_sessions(id,session,title,project_id,folder,persona,persona_version,persona_incarnation,
                 persona_revision_json,persona_templates_json,model_provider,model_id,runner,harness,scope,created_at_ms,open_request_key,opened)
                 VALUES(?1,?1,?1,?2,?3,'persona','1','inc','{}','{}','provider','model','broca','broca','scope-'||?1,1,'open-'||?1,1)", rusqlite::params![id,PROJECT,ROOT])?;
        }
        Ok(())
    }).unwrap();
    let runner = Runner {
        describes: AtomicUsize::new(0),
        capability: AtomicUsize::new(1),
        running_epoch: AtomicU64::new(0),
        unavailable_epoch: AtomicU64::new(0),
    };
    let check = json!({"project_id":PROJECT,"root":ROOT});
    let hold = json!({"project_id":PROJECT,"root":ROOT,"request_key":"orchard-move"});
    let ready = record(&state, Some(&route), &runner, "ready", CHECK, check.clone()).await;
    assert_eq!(
        ready["result"],
        json!({"ready":true,"chats":2,"blocked":[]})
    );
    assert_eq!(runner.describes.load(Ordering::Relaxed), 1);
    runner.capability.store(0, Ordering::Relaxed);
    let old = record(
        &state,
        Some(&route),
        &runner,
        "runner-too-old",
        CHECK,
        check.clone(),
    )
    .await;
    assert_eq!(
        old["result"]["blocked"][0]["causes"][0]["code"],
        "chat_program_too_old"
    );
    runner.capability.store(1, Ordering::Relaxed);
    state
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_orchard".into(),
                parent_directory: Some(ROOT.into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            runner.now_ms(),
        )
        .unwrap();
    let work = record(&state, Some(&route), &runner, "work-running", CHECK, check).await;
    assert_eq!(
        work["result"]["blocked"][0]["causes"][0]["code"],
        "work_running"
    );
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "DELETE FROM manager_task WHERE background_task_id='bg_orchard'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();

    let first = record(&state, Some(&route), &runner, "held", HOLD, hold.clone()).await;
    assert_eq!(
        first["result"],
        json!({"held":true,"chats":2,"held_until_ms":runner.now_ms()+60_000})
    );
    assert_eq!(
        record(&state, Some(&route), &runner, "repeat", HOLD, hold.clone()).await,
        first
    );
    let change = state
        .store
        .folder_change_for_request(PROJECT, ROOT, "orchard-move")
        .unwrap()
        .unwrap();
    state
        .store
        .expire_project_folder(change.id, runner.now_ms() + 60_000)
        .unwrap();
    assert_eq!(
        state
            .store
            .quick_session("qs_orchard")
            .unwrap()
            .unwrap()
            .folder,
        ROOT
    );
    assert_eq!(
        state
            .store
            .quick_session("qs_orchard_two")
            .unwrap()
            .unwrap()
            .scope_epoch,
        3
    );

    runner.running_epoch.store(4, Ordering::Relaxed);
    let blocked = json!({"project_id":PROJECT,"root":ROOT,"request_key":"orchard-blocked"});
    let first = record(
        &state,
        Some(&route),
        &runner,
        "turn-running",
        HOLD,
        blocked.clone(),
    )
    .await;
    assert_eq!(
        first["result"]["blocked"][0]["causes"][0]["code"],
        "turn_running"
    );
    let replayed = reply(serve_with(&state, Some(&route), HOLD, blocked, &runner).await);
    assert_eq!(first, replayed);
    assert_eq!(
        state
            .store
            .quick_session("qs_orchard")
            .unwrap()
            .unwrap()
            .scope_epoch,
        5
    );
    assert_eq!(
        record(&state, None, &runner, "caller-forbidden", HOLD, hold).await["code"],
        "caller_forbidden"
    );

    // Let the real five-second per-chat fence expire. The two unanswered routes
    // must not make a hold successful or leave either chat without a folder.
    runner.unavailable_epoch.store(6, Ordering::Relaxed);
    let timed_out = reply(
        serve_with(
            &state,
            Some(&route),
            HOLD,
            json!({"project_id":PROJECT,"root":ROOT,"request_key":"orchard-timeout"}),
            &runner,
        )
        .await,
    );
    assert_eq!(timed_out["result"]["blocked"].as_array().unwrap().len(), 2);
    assert_eq!(
        timed_out["result"]["blocked"][0]["causes"][0]["code"],
        "chat_program_not_running"
    );
    assert_eq!(
        state
            .store
            .quick_session("qs_orchard")
            .unwrap()
            .unwrap()
            .scope_epoch,
        7
    );
}
