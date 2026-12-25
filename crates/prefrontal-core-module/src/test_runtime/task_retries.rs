//! Tasks that are retried, or moved to another route after an error.

use std::path::Path;
use std::sync::{Arc, Mutex};

use prefrontal_base::clock::now_ms;
use prefrontal_base::routing_cooldown::SelectedRoute;
use prefrontal_base::task_lifecycle::work_recovery_items::BROCA_QUOTA_EXHAUSTED_KEY;
use prefrontal_core::manager::store::{ManagerTaskStore, TaskStateUpdate};
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::WorkItemType;
use prefrontal_process::Command;
use serde_json::{json, Value};

use crate::manager_runtime::ManagerRuntime;
use crate::test_runtime::git::init_git_repo;
use crate::test_runtime::head_notices::register_parent_heads;
use crate::test_runtime::route_cooldowns::FakeRouteCooldownRecorder;
use crate::test_runtime::runtime::runtime_with_cooldown_recorder;
use crate::test_runtime::tasks::seed_recorded_send;

pub fn retry_fixture_git(directory: &str, args: &[&str]) -> String {
    let output =
        crate::git_policy::internal_command(Path::new(directory), std::ffi::OsStr::new("git"))
            .args(args)
            .output()
            .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().into()
}

pub fn seed_standalone_retry(
    rt: &Arc<ManagerRuntime>,
    directory: &str,
    state: &str,
    terminal_reason: &str,
) -> (String, crate::worktree::TaskWorktree, String) {
    seed_standalone_retry_with_defaults(rt, directory, state, terminal_reason, None)
}

pub fn seed_standalone_retry_with_defaults(
    rt: &Arc<ManagerRuntime>,
    directory: &str,
    state: &str,
    terminal_reason: &str,
    run_defaults: Option<Value>,
) -> (String, crate::worktree::TaskWorktree, String) {
    seed_standalone_retry_shaped(rt, directory, state, terminal_reason, run_defaults, true)
}

/// `commit: false` seeds an attempt that made no commit of its own: its branch still sits at
/// the dispatch base and only uncommitted edits exist (the returned tip is then that base).
pub fn seed_standalone_retry_shaped(
    rt: &Arc<ManagerRuntime>,
    directory: &str,
    state: &str,
    terminal_reason: &str,
    run_defaults: Option<Value>,
    commit: bool,
) -> (String, crate::worktree::TaskWorktree, String) {
    register_parent_heads(rt);
    // Launch-admission fixtures initialize fresh scratch repositories. Set
    // LF before the first linked checkout so Git commands with and without
    // the system config read the same bytes from it.
    let repo = Path::new(directory).canonicalize().unwrap();
    let scratch = prefrontal_test_support::scratch_root()
        .canonicalize()
        .unwrap();
    assert!(repo.starts_with(&scratch));
    assert_eq!(repo.join(".git").canonicalize().unwrap(), repo.join(".git"));
    retry_fixture_git(directory, &["config", "--local", "core.autocrlf", "false"]);
    retry_fixture_git(directory, &["config", "user.name", "Test"]);
    retry_fixture_git(directory, &["config", "user.email", "test@example.test"]);
    let cfg = crate::worktree::WorktreesConfig {
        root: Some(
            Path::new(directory)
                .parent()
                .unwrap()
                .join("retry-trees")
                .to_string_lossy()
                .into_owned(),
        ),
        hydrate_enabled: false,
        ..Default::default()
    };
    *rt.core_ctx.worktrees.lock().unwrap() = cfg.clone();
    let base_ref = run_defaults
        .as_ref()
        .and_then(|defaults| defaults.get("base"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let planned = crate::worktree::plan_task_worktree_from_ref(
        &cfg,
        "bg_failed_retry",
        "failed retry",
        directory,
        base_ref,
    )
    .unwrap()
    .unwrap();
    let worktree = crate::worktree::materialize_task_worktree(&cfg, planned).unwrap();
    if commit {
        std::fs::write(
            Path::new(&worktree.path).join("committed.txt"),
            "previous committed work\n",
        )
        .unwrap();
        retry_fixture_git(&worktree.path, &["add", "committed.txt"]);
        retry_fixture_git(
            &worktree.path,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.test",
                "commit",
                "-m",
                "previous work",
            ],
        );
    }
    let tip = retry_fixture_git(&worktree.path, &["rev-parse", "HEAD"]);
    // Include both edits to a tracked file and an untracked file.
    std::fs::write(
        Path::new(&worktree.path).join("committed.txt"),
        "previous committed work plus dirty edit\n",
    )
    .unwrap();
    std::fs::write(
        Path::new(&worktree.path).join("dirty.txt"),
        "previous uncommitted work\n",
    )
    .unwrap();
    let mut input =
        prefrontal_core::work_graph::types::CreateWorkItemInput::new(WorkItemType::Task, "retry");
    input.run_defaults = run_defaults;
    let item = rt.store.create_item(&input).unwrap();
    rt.store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: "bg_failed_retry".into(),
                task_state: Some(state.into()),
                status_snapshot: state.into(),
                parent_session_id: Some("parent".into()),
                parent_directory: Some(directory.into()),
                worktree_json: Some(serde_json::to_string(&worktree).unwrap()),
                ..Default::default()
            },
            &item.id,
            1_000,
        )
        .unwrap();
    let task = rt.store.get_task("bg_failed_retry").unwrap().unwrap();
    rt.store
        .update_task_state(
            "bg_failed_retry",
            &TaskStateUpdate {
                terminal_reason: Some(terminal_reason.into()),
                completed_at: Some(1_000),
                ..Default::default()
            },
            task.row_version,
            1_000,
        )
        .unwrap();
    (item.id, worktree, tip)
}

pub async fn launch_standalone_retry(
    rt: &Arc<ManagerRuntime>,
    item_id: &str,
    directory: &str,
) -> Value {
    // Preserving the previous attempt runs git inside the launch's reply budget. These
    // tests are about what the retry carries, so slow git on a loaded machine must not
    // turn the launch into a "preservation is still running" refusal.
    rt.launch_reply_budget_ms
        .store(120_000, std::sync::atomic::Ordering::Relaxed);
    let held = crate::test_runtime::runtime::hold_fixture_project_pools(&rt);
    let reply = rt.launch(json!({"backgroundTaskId":"bg_retry_proposal", "providerId":"prov", "parentSessionId":"parent", "agent":"mason", "directory":directory, "model":"mock/model", "prompt":"Continue previous work", "workItemId":item_id, "workExecutionGeneration":2})).await.unwrap();
    drop(held);
    assert_eq!(reply["state"], "queued", "{reply}");
    reply
}

pub fn quota_move_broca_route(route: &str) -> crate::routing_cooldown::RouteSelectResult {
    let (provider, model) = route.split_once('/').unwrap();
    serde_json::from_value(json!({"selected":{"routeKey":route,
            "promptParams":{"providerID":provider,"modelID":model}},"decisionID":format!("quota-{model}"),
            "runner":{"provider":provider,"model":model}})).unwrap()
}

pub fn seed_quota_move_evidence(
    rt: &ManagerRuntime,
    id: &str,
    directory: &str,
    refusal: &str,
    pin: bool,
) -> Value {
    seed_quota_move_evidence_on(rt, id, directory, refusal, pin, "xai/grok-4.7")
}

pub fn seed_quota_move_evidence_on(
    rt: &ManagerRuntime,
    id: &str,
    directory: &str,
    refusal: &str,
    pin: bool,
    route: &str,
) -> Value {
    let now = now_ms();
    let retry = now + 8 * 24 * 60 * 60_000;
    let mut routing = json!({"targetAgent":"mason","consumer":"mason", "project_root":directory,
            "requirements":{"iq":83,"eq":27},"routeKey":route, "decisionID":"quota-old",
            "excludedRouteKeys":["owner-excluded-provider"]});
    if pin {
        routing["modelPin"] = json!(route);
    }
    let (provider, model) = route.split_once('/').unwrap();
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE manager_task SET agent='mason',task_state='running',status_snapshot='running',
             terminal_reason=NULL,completed_at=NULL,finalized_at=NULL,recovery_state='live',
             parent_provider_id='prov',owner_provider_id=?4,substrate='broca',
             session_id=COALESCE(session_id,?5),prompt='Original quota move brief',
             model_json=?2,routing_json=?3,row_version=row_version+1 WHERE background_task_id=?1",
            rusqlite::params![
                id,
                json!({"providerID":provider,"modelID":model}).to_string(),
                routing.to_string(),
                BROCA_SUBSTRATE_OWNER,
                format!("ses-quota-{id}")
            ],
        )
        .unwrap();
    let recorded = seed_recorded_send(rt, id);
    rt.work.persist_progress_key(
        id,
        BROCA_QUOTA_EXHAUSTED_KEY,
        Some(json!({"run":"run-sid-paused",
            "accountScoped":true,"accountRef":"empty-credit-account","limitWindow":"credit",
            "routingWait":{"reason":"account_limit_exhausted","retryAt":now,"deadline":i64::MAX}})),
        now,
    );
    let task = rt.store.get_task(id).unwrap().unwrap();
    let queue = crate::llm_runner_consumer::refused_send::SlotPrompt {
        text: String::new(),
        effect_id: format!("account-reprobe-{id}-run-sid-paused"),
        queued_at: now,
        run_started_at: task.started_at,
        refusal_notified: false,
        refused_sends: vec![crate::llm_runner_consumer::refused_send::RefusedSend {
            effect_id: format!("account-reprobe-{id}-run-sid-paused"),
            session_id: task.session_id.clone().unwrap(),
            recorded,
            first_refused_at: now,
            retry_at: retry,
            attempts: 0,
            release_retry_scheduled: false,
            catalog: None,
            refusal: json!({"code":"account_selection_refused","detail":{"routing_code":refusal,"class":"transient","reset_at_ms":retry}}),
        }],
    };
    rt.store
        .update_slot_prompt(
            id,
            Some(&serde_json::to_string(&queue).unwrap()),
            task.row_version,
            now,
        )
        .unwrap();
    routing
}

pub fn provider_retry_error(class: &str) -> Value {
    json!({"class":class, "status":429, "provider_code":"rate_limited",
            "retry_after_secs":168.0, "credential_id":"chatgpt:openai:gmail",
            "message":"Responses websocket attempt failed (HttpError 429); code=turn_rate_limit_exceeded type=rate_limit_error"})
}

pub fn provider_retry_fixture(
    class: &str,
    always_error: bool,
) -> (
    Arc<ManagerRuntime>,
    Arc<FakeRouteCooldownRecorder>,
    Arc<Mutex<Vec<Value>>>,
) {
    provider_retry_fixture_with_committed_work(class, always_error, false)
}

pub fn provider_retry_fixture_with_committed_work(
    class: &str,
    always_error: bool,
    committed_work: bool,
) -> (
    Arc<ManagerRuntime>,
    Arc<FakeRouteCooldownRecorder>,
    Arc<Mutex<Vec<Value>>>,
) {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let worktree_json = committed_work.then(|| {
        let repo = rt.core_ctx.project_root.join("provider-retry-worktree");
        let base = init_git_repo(&repo);
        std::fs::write(repo.join("README.md"), "already committed progress\n").unwrap();
        let commit = Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["commit", "-am", "worker progress"])
            .output()
            .unwrap();
        assert!(
            commit.status.success(),
            "{}",
            String::from_utf8_lossy(&commit.stderr)
        );
        json!({"path":repo,"branch":"provider-retry","baseSha":base,"repoRoot":repo}).to_string()
    });
    let model = json!({"providerID":"openai","modelID":"gpt-6.1-sol","variant":"xhigh",
            "runner":{"provider":"openai","model":"gpt-6.1-sol","auth":{"method":"chatgpt","account":"other"}}});
    let mut failed_model = model.clone();
    failed_model["runner"]["auth"]["account"] = json!("gmail");
    *recorder.select_result.lock().unwrap() =
        Some(Ok(crate::routing_cooldown::RouteSelectResult {
            decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
            decision_id: "retry-decision".into(),
            selected: SelectedRoute {
                model: model.clone(),
                prompt_params: model.clone(),
                route_key: "openai/gpt-6.1-sol/xhigh".into(),
                capacity_key: "openai/gpt-6.1-sol".into(),
            },
        }));
    let task = rt.store.record_task(&RecordTaskInput {
            background_task_id:"bg_provider_retry".into(), agent:Some("mason".into()),
            substrate:Some("broca".into()), owner_provider_id:Some(BROCA_SUBSTRATE_OWNER.into()),
            task_state:Some("running".into()), status_snapshot:"running".into(),
            worktree_json,
            model_json:Some(failed_model.to_string()), parent_directory:Some(rt.core_ctx.project_root.to_string_lossy().into_owned()),
            routing_json:Some(json!({"targetAgent":"mason","consumer":"mason","requirements":{},"routeKey":"openai/gpt-6.1-sol/xhigh","availableModels":["openai/gpt-6.1-sol/xhigh"]}).to_string()),
            ..Default::default()
        }, now_ms()).unwrap();
    rt.store
        .set_task_session(
            &task.background_task_id,
            "ses_provider_retry",
            task.row_version,
            now_ms(),
        )
        .unwrap();
    let recorded = json!({"send_id":"initial-prompt-bg_provider_retry","request":{
        "send_id":"initial-prompt-bg_provider_retry", "prompt":"implement the exact original turn", "model":{"provider":"openai","model":"gpt-6.1-sol"}, "auth":{"method":"chatgpt","account":"gmail"}, "session_class":"mason", "work_class":"mason"
    }});
    rt.store.set_task_substrate_run_json("bg_provider_retry", Some(&json!({
            "latest_run_id":"run-provider-1", "last_send":recorded,
            "run_sends":{"run-provider-1":recorded},
            "plan":{"identity":"fixture-plan","composition_digest":"fixture-digest","send_id":"initial-prompt-bg_provider_retry","baseline":{}},
            "mason_initial_started_at":now_ms(),
        }).to_string()), now_ms()).unwrap();
    let sends = Arc::new(Mutex::new(Vec::<Value>::new()));
    install_provider_retry_runner(
        &rt,
        sends.clone(),
        provider_retry_error(class),
        always_error,
        0,
    );
    (rt, recorder, sends)
}

pub fn install_provider_retry_runner(
    rt: &ManagerRuntime,
    held: Arc<Mutex<Vec<Value>>>,
    error: Value,
    always_error: bool,
    steps_after_first_retry: u64,
) {
    use prefrontal_base::test_support::runner::ScriptedBroca;
    let broca = ScriptedBroca::new(Arc::new(move |_, request| {
        let held = held.clone();
        let error = error.clone();
        Box::pin(async move {
            let report = json!({"mode":"submit_tool","enforcement":"enforced","validation":"passed","value":{
                "status":"completed","changed_files":[],"commit_sha":"","verified":["fixture passed"],"notes":[],"confidence":99,"least_confident":[],"mutation_evidence":[]
            }});
            let count = held.lock().unwrap().len();
            let run = format!("run-provider-{}", count + 1);
            match request["method"].as_str().unwrap() {
                // Deliberately omit the error body from status. Only run.result
                // has the provider's failure; a bare session head can also
                // omit the error body.
                "run.status" if count == 0 || always_error => {
                    Ok(json!({"state":"error","run_id":run}))
                }
                "run.status" => {
                    Ok(json!({"state":"completed","run_id":run,"structured_output":report}))
                }
                "run.result" if count == 0 || always_error => {
                    let steps = if count == 0 {
                        0
                    } else {
                        steps_after_first_retry
                    };
                    Ok(
                        json!({"state":"error","run_id":run,"error":error,"final_message":null,
                            "usage":{"steps":steps,"unreported_steps":steps}}),
                    )
                }
                "run.result" => Ok(
                    json!({"state":"completed","run_id":run,"structured_output":report,"final_message":{"ordinal":1,"mid":"answer","text":"done"}}),
                ),
                "session.send" => {
                    held.lock().unwrap().push(request["params"].clone());
                    Ok(json!({"state":"active","run_id":format!("run-provider-{}", count+2)}))
                }
                "session.read" => Ok(
                    json!({"history_version":1,"incarnation":"lifecycle-record","messages":[],"lineage_state":{"state":"completed"}}),
                ),
                "run.cancel" => Ok(json!({})),
                method => panic!("unexpected Broca method {method}: {request}"),
            }
        })
    }));
    *broca.description.lock().unwrap() = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-role-describe-v1/role_describe.json"
    )))
    .unwrap();
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert("ses_provider_retry".into(), vec![]);
}
