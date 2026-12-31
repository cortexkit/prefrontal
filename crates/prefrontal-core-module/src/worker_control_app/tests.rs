use super::*;
use crate::desktop_operator_vectors::{bind, exchange};
use crate::{CoreState, ProjectStampOutcome, RouteHandle};
use prefrontal_base::test_support::worker_pause::SafeStopProbe;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::manager::{task_record::RecordTaskInput, ManagerTaskStore};
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core_store::inbox::InboxTarget;
use std::collections::BTreeMap;
use std::path::Path;
use subc_client_rs::test_support::ModuleHarness;
use subc_protocol::Principal;

const HEAD: &str = "control-head";
const SESSION: &str = "control-head-session";
const WORKER: &str = "bg_worker_control";

fn seed(
    state: &CoreState,
    id: &str,
    substrate: &str,
    status: &str,
    run: bool,
    worktree: Option<Value>,
) {
    let at = crate::now_ms() as i64;
    let task = state
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                parent_session_id: Some(SESSION.into()),
                parent_directory: Some(
                    state.manager.core_ctx.project_root.to_string_lossy().into(),
                ),
                parent_provider_id: Some("fixture".into()),
                owner_provider_id: Some("substrate:broca".into()),
                agent: Some("mason".into()),
                description: Some("Worker control fixture".into()),
                substrate: Some(substrate.into()),
                task_state: Some(status.into()),
                status_snapshot: status.into(),
                worktree_json: worktree.map(|tree| tree.to_string()),
                ..Default::default()
            },
            at - 1000,
        )
        .unwrap();
    state
        .store
        .set_task_session(id, &format!("session-{id}"), task.row_version, at)
        .unwrap();
    if run {
        state
            .store
            .set_task_substrate_run_json(
                id,
                Some(r#"{"active_run_id":"run-control","latest_run_id":"run-control"}"#),
                at,
            )
            .unwrap();
    }
}

fn fixture(state: &CoreState) -> Arc<SafeStopProbe> {
    state
        .store
        .register_inbox_test_head(HEAD, "opencode", SESSION)
        .unwrap();
    let stop = Arc::new(SafeStopProbe {
        person_stopped: Default::default(),
        entered: Default::default(),
        release: Default::default(),
        block: false,
        unknown: false,
    });
    *state.manager.work.pause_safe_stop_probe.lock().unwrap() = Some(stop.clone());
    *state
        .manager
        .work
        .llm_runner_status_override
        .lock()
        .unwrap() = Some(
        prefrontal_core_module::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"active","run_id":"run-control"}),
        ),
    );
    stop
}

fn notices(state: &CoreState) -> Vec<prefrontal_core_store::inbox::InboxItem> {
    state
        .store
        .inbox_pending_items(&InboxTarget::Head(HEAD.into()))
        .unwrap()
        .into_iter()
        .filter(|item| item.source["actor"] == "operator")
        .collect()
}

struct Recorder<'a> {
    module: &'a mut ModuleHarness,
    route: RouteHandle,
    vectors: BTreeMap<&'static str, Value>,
}

impl Recorder<'_> {
    async fn call(&mut self, file: Option<&'static str>, method: &str, params: Value) -> Value {
        let sample = exchange(
            self.module,
            self.route,
            &json!("local_desktop"),
            method,
            params,
        )
        .await;
        if let Some(file) = file {
            self.vectors.insert(file, sample.clone());
        }
        if sample["frame"] == "response" {
            sample["reply"]["result"].clone()
        } else {
            sample["reply"].clone()
        }
    }

    async fn control(&mut self, file: Option<&'static str>, id: &str, action: &str) -> Value {
        self.call(file, CONTROL, json!({"worker":id,"action":action}))
            .await
    }

    async fn read(&mut self, file: Option<&'static str>, id: &str) -> Value {
        self.call(file, CONTROL_STATE, json!({"worker":id})).await
    }
}

#[tokio::test]
async fn worker_control_vectors_match_serving_handler() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let stop = fixture(&state);
    seed(&state, WORKER, "broca", "running", true, None);
    seed(&state, "bg_unsupported", "opencode", "running", true, None);
    seed(&state, "bg_no_run", "broca", "running", false, None);
    seed(&state, "bg_finished", "broca", "completed", true, None);
    seed(&state, "bg_campaign_slice", "broca", "running", true, None);
    state.store.with_board_write_for_test(|conn| {
        conn.execute("INSERT INTO work_items(id,type,title,status,campaign_id,campaign_role,created_at,updated_at)
                      VALUES('wi_control_slice','task','Campaign fixture','in_progress','ct_control','s1',1,1)", [])?;
        Ok(())
    }).unwrap();
    state
        .store
        .link_execution("wi_control_slice", "bg_campaign_slice")
        .unwrap();
    state.store.create_item(&serde_json::from_value(json!({
        "id":"wi_worker_control","type":"task","title":"Repair the fixture","createdBy":SESSION,
    })).unwrap()).unwrap();
    state
        .store
        .link_execution("wi_worker_control", WORKER)
        .unwrap();

    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = bind(&mut module, 941, Principal::Direct).await;
    let plain = module
        .bind_route(
            crate::RouteBindRequest::new(
                RouteHandle::detached(942, 1),
                crate::RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("ck-desktop", "plain-control-fixture"),
            )
            .with_principal(Principal::Direct),
        )
        .await;
    let refused = exchange(
        &mut module,
        plain,
        &json!("plain"),
        CONTROL,
        json!({"worker":WORKER,"action":"pause"}),
    )
    .await;
    assert_eq!(refused["reply"]["code"], "operator_carrier_required");
    let mut recorder = Recorder {
        module: &mut module,
        route,
        vectors: BTreeMap::new(),
    };
    recorder.vectors.insert("operator-required.json", refused);

    assert_eq!(
        recorder.control(Some("pause.json"), WORKER, "pause").await,
        json!({"worker":WORKER,"state":"paused"})
    );
    tokio::time::timeout(Duration::from_secs(1), stop.entered.notified())
        .await
        .unwrap();
    assert!(stop
        .person_stopped
        .load(std::sync::atomic::Ordering::Acquire));
    assert_eq!(
        recorder.control(None, WORKER, "pause").await["state"],
        "paused"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(10), stop.entered.notified())
            .await
            .is_err(),
        "repeat did not stop again"
    );
    let items = notices(&state);
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].source["action"], "paused");
    assert_eq!(items[0].source["title"], "Repair the fixture");
    assert!(items[0].passes_dnd(prefrontal_core_store::inbox::DndHold::Person { started_at_ms: 0 }));
    assert_eq!(
        recorder.read(Some("paused.json"), WORKER).await,
        json!({"worker":WORKER,"state":"paused","actions":["resume","cancel"],
            "paused_by":"person"})
    );
    assert_shown_as_operator_paused(&state).await;

    *state.manager.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    assert_eq!(
        recorder
            .control(Some("resume.json"), WORKER, "resume")
            .await,
        json!({"worker":WORKER,"state":"running"})
    );
    assert_eq!(
        recorder.control(None, WORKER, "resume").await["state"],
        "running"
    );
    let items = notices(&state);
    assert_eq!(items.len(), 2);
    assert_eq!(items[1].source["action"], "resumed");
    assert!(items[1].passes_dnd(prefrontal_core_store::inbox::DndHold::Person { started_at_ms: 0 }));

    assert_eq!(
        recorder
            .control(Some("cancel.json"), WORKER, "cancel")
            .await,
        json!({"worker":WORKER,"state":"cancelled"})
    );
    let stopped = state
        .store
        .with_board_write_for_test(|conn| {
            conn.query_row(
                "SELECT json_extract(payload_json,'$.reason') FROM effect_intent
                 WHERE task_id=?1 AND effect_type='abort_session'",
                [WORKER],
                |row| row.get::<_, Option<String>>(0),
            )
        })
        .unwrap();
    assert_eq!(stopped.as_deref(), Some("person_stopped"));
    assert_eq!(
        recorder.control(None, WORKER, "cancel").await["state"],
        "cancelled"
    );
    assert_eq!(
        recorder.read(None, WORKER).await,
        json!({"worker":WORKER,"state":"cancelled","actions":[]})
    );
    let items = notices(&state);
    assert_eq!(items.len(), 3);
    assert_eq!(items[2].family, "worker_completion");
    assert!(items[2].passes_dnd(prefrontal_core_store::inbox::DndHold::Person { started_at_ms: 0 }));
    let item = state.store.get_item("wi_worker_control").unwrap().unwrap();
    assert_eq!(serde_json::to_value(item.status).unwrap(), "cancelled");

    for (name, id, action, code) in [
        (
            "worker-not-found.json",
            "bg_missing",
            "pause",
            "worker_not_found",
        ),
        (
            "worker-finished.json",
            "bg_finished",
            "cancel",
            "worker_finished",
        ),
        (
            "pause-unsupported.json",
            "bg_unsupported",
            "pause",
            "pause_unsupported",
        ),
        ("worker-busy.json", "bg_no_run", "pause", "worker_busy"),
    ] {
        let reply = recorder.control(Some(name), id, action).await;
        assert_eq!(reply["code"], code, "{reply}");
        if code == "worker_busy" {
            assert!(reply["detail"]["retry_after_ms"].as_u64().unwrap() > 0);
        }
    }
    let reply = recorder
        .call(
            Some("invalid-params.json"),
            CONTROL,
            json!({"worker":WORKER,"action":"pause","extra":true}),
        )
        .await;
    assert_eq!(reply["code"], "invalid_params");
    assert_eq!(
        recorder
            .call(
                None,
                CONTROL_STATE,
                json!({"worker":WORKER,"action":"pause"})
            )
            .await["code"],
        "invalid_params"
    );
    assert_eq!(
        recorder.read(None, "bg_missing").await["code"],
        "worker_not_found"
    );
    assert_eq!(
        recorder.read(Some("finished.json"), "bg_finished").await,
        json!({"worker":"bg_finished","state":"finished","actions":[]})
    );

    let slice = "bg_campaign_slice";
    assert_eq!(
        recorder
            .control(Some("campaign-worker.json"), slice, "pause")
            .await["code"],
        "campaign_worker"
    );
    assert_eq!(
        recorder.control(None, slice, "cancel").await["code"],
        "campaign_worker"
    );
    assert_eq!(
        recorder.read(Some("campaign-slice.json"), slice).await,
        json!({"worker":slice,"state":"running","actions":[], "refusal":{"code":"campaign_worker",
            "message":"This worker is one step of a larger plan. Its Fonso can pause or stop the whole plan."}})
    );

    record_resuming(&state, &mut recorder).await;
    record_checkouts(&state, &root, &mut recorder).await;
    write_or_compare(recorder.vectors);
}

/// A crash of its host leaves a worker parked. The Work page shows it as paused, so its
/// controls have to say the same, and a resume must not ask the app to try again.
#[tokio::test]
async fn a_parked_worker_is_paused_and_only_its_fonso_can_resume_it() {
    let (handler, _root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    fixture(&state);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = bind(&mut module, 943, Principal::Direct).await;
    let mut recorder = Recorder {
        module: &mut module,
        route,
        vectors: BTreeMap::new(),
    };
    for status in ["detached_running", "detached_pending"] {
        let id = format!("bg_{status}");
        seed(&state, &id, "broca", status, true, None);
        assert_eq!(
            recorder.read(None, &id).await,
            json!({"worker":id,"state":"paused","actions":["cancel"]})
        );
        let refused = recorder.control(None, &id, "resume").await;
        assert_eq!(refused["code"], "worker_busy", "{refused}");
        assert_eq!(
            refused["message"],
            "Only its Fonso can start this worker again. Ask it in its chat."
        );
        assert_eq!(
            refused["detail"],
            json!({"causes":[{"code":"worker_waits_for_fonso","group":"permission","started":"no"}]})
        );
    }
}

async fn assert_shown_as_operator_paused(state: &Arc<CoreState>) {
    let head = crate::RouteContext::from_project_stamp(
        state.manager.core_ctx.project_root.clone(),
        "opencode".into(),
        SESSION.into(),
        RouteSurface::Management,
        1,
        ProjectStampOutcome::Disabled {
            project_id: "worker-control-fixture".into(),
        },
        crate::now_ms() as i64,
        false,
    );
    let shown = crate::work_tool_runtime::execute(
        state,
        &head,
        &json!({"action":"show","id":WORKER}),
        "worker-control-show",
        crate::now_ms() as i64,
    )
    .await
    .unwrap();
    assert!(
        shown.text.contains("paused by the user at "),
        "{}",
        shown.text
    );
}

async fn record_resuming(state: &CoreState, recorder: &mut Recorder<'_>) {
    let id = "bg_resuming";
    seed(state, id, "broca", "running", true, None);
    assert_eq!(recorder.control(None, id, "pause").await["state"], "paused");
    *state.manager.work.dispatch_outcome_override.lock().unwrap() =
        Some(DispatchOutcome::OutcomeUnknown);
    assert_eq!(
        recorder
            .control(Some("resume-pending.json"), id, "resume")
            .await,
        json!({"worker":id,"state":"resuming"})
    );
    assert_eq!(
        recorder.read(Some("resuming.json"), id).await,
        json!({"worker":id,"state":"resuming","actions":["cancel"]})
    );
    let calls = &state.manager.work.scripted_dispatch_calls;
    let before = calls.load(std::sync::atomic::Ordering::SeqCst);
    let before_notices = notices(state).len();
    assert_eq!(
        recorder.control(None, id, "resume").await["state"],
        "resuming"
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), before);
    assert_eq!(notices(state).len(), before_notices);
    for _ in 0..2 {
        state
            .store
            .complete_task_resume(id, crate::now_ms() as i64)
            .unwrap();
    }
    assert_eq!(recorder.read(None, id).await["state"], "running");
    assert_eq!(notices(state).len(), before_notices + 1);
}

fn git(path: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .current_dir(path)
        .args([
            "-c",
            "user.name=Worker Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().into()
}

async fn record_checkouts(state: &CoreState, root: &Path, recorder: &mut Recorder<'_>) {
    let repo = root.join("loss-repo");
    let worker_path = root.join("loss-checkout");
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-b", "main"]);
    git(&repo, &["commit", "--allow-empty", "-m", "base"]);
    let base = git(&repo, &["rev-parse", "HEAD"]);
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-b",
            "worker/loss",
            worker_path.to_str().unwrap(),
        ],
    );
    let id = "bg_checkout";
    seed(
        state,
        id,
        "broca",
        "running",
        true,
        Some(json!({
            "path":worker_path,"repoRoot":repo,"branch":"worker/loss","baseSha":base,
        })),
    );
    assert_eq!(
        recorder.read(Some("running-clean.json"), id).await,
        json!({"worker":id,"state":"running","actions":["pause","cancel"],"cancel_loses":{"commits":0,"uncommitted":false}})
    );
    git(
        &worker_path,
        &["commit", "--allow-empty", "-m", "worker commit"],
    );
    std::fs::write(worker_path.join("new-file"), "not yet committed").unwrap();
    assert_eq!(
        recorder.read(Some("running-with-loss.json"), id).await,
        json!({"worker":id,"state":"running","actions":["pause","cancel"],"cancel_loses":{"commits":1,"uncommitted":true}})
    );
    git(&repo, &["checkout", "--detach", "worker/loss"]);
    assert_eq!(recorder.read(None, id).await["cancel_loses"]["commits"], 0);
    git(&repo, &["checkout", "main"]);
    git(&repo, &["branch", "integrated-elsewhere", "worker/loss"]);
    assert_eq!(recorder.read(None, id).await["cancel_loses"]["commits"], 0);
}

fn write_or_compare(samples: BTreeMap<&str, Value>) {
    use sha2::{Digest, Sha256};
    use std::fmt::Write;

    let out = std::env::var_os("WORKER_CONTROL_VECTOR_OUT").map(std::path::PathBuf::from);
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/worker-control-v1");
    let mut sums = String::new();
    if let Some(out) = &out {
        std::fs::create_dir_all(out).unwrap();
    }
    for (name, sample) in samples {
        let captured = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        if let Some(out) = &out {
            std::fs::write(out.join(name), &captured).unwrap();
            writeln!(sums, "{:x}  {name}", Sha256::digest(captured.as_bytes())).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(root.join(name)).unwrap(),
                captured,
                "{name}"
            );
        }
    }
    if let Some(out) = out {
        std::fs::write(out.join("SHA256SUMS"), sums).unwrap();
    }
}
