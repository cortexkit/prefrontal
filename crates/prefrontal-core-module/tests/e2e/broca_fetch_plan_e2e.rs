#![forbid(unsafe_code)]

//! A Broca worker launched from a fetch plan, against a real subc daemon, a fake Broca
//! declaring the `plans` group and a fake AFT serving `tool-provider/v1`:
//! - the mason's first send carries the plan (no tools, no system prompt), on a route under
//!   the worker's own scope, and Broca's admission freezes that scope and the plan;
//! - core stores the baseline Broca froze, equal to what `session.baseline` answers;
//! - a send waits for its scope's sync, and a scope the daemon refuses is never sent to,
//!   scoped or unscoped;
//! - a `plan_stale` refusal re-preflights once and retries, then fails by name.

use std::sync::{Arc, Mutex};

use crate::common;

use rusqlite::Connection;
use serde_json::{json, Value};
use tokio::time::{Duration, Instant};

use common::host_rig::{
    spawn_llm_runner_provider_with_nonce, spawn_routing_provider_with_variant,
    spawn_tool_role_provider_with_routes, HostState, LlmRunnerState, Rig, RoutedCatalogRequest,
};
use common::{unique_temp_dir, wait_for_catalog};

#[path = "broca_fetch_plan_e2e/codemode_worker.rs"]
mod codemode_worker;

const AFT_TOOLS: &[(&str, &[&str])] = &[
    ("bash", &["shell.exec/v1"]),
    ("edit", &["code.edit/v1"]),
    ("read", &["code.read/v1"]),
];

/// The session-preset preflights in the fake AFT's `tool.catalog` log. Core
/// first asks every tool provider for its default catalog, with no preset;
/// only a provider whose default catalog serves `code.read/v1` then gets a
/// second request carrying the session's preset, so each preflight logs two
/// requests and only the second names a preset.
///
/// A worker's shell schema is also read with the session's preset, but on a
/// route stamped with the worker's own scope (see [`worker_schema_reads`]);
/// those reads are not preflights.
fn session_preflights(log: &Mutex<Vec<RoutedCatalogRequest>>) -> Vec<Value> {
    log.lock()
        .unwrap()
        .iter()
        .filter(|request| request.arguments.get("preset").is_some())
        .filter(|request| !on_worker_scope(request))
        .map(|request| request.arguments.clone())
        .collect()
}

/// The catalog reads core makes under a worker's own scope after admitting it,
/// to learn whether the shell tool Broca will serve that worker accepts a `runon`
/// argument (which sends a command to the remote build server).
fn worker_schema_reads(log: &Mutex<Vec<RoutedCatalogRequest>>) -> Vec<RoutedCatalogRequest> {
    log.lock()
        .unwrap()
        .iter()
        .filter(|request| request.arguments.get("preset").is_some())
        .filter(|request| on_worker_scope(request))
        .cloned()
        .collect()
}

fn on_worker_scope(request: &RoutedCatalogRequest) -> bool {
    request
        .scope
        .as_ref()
        .is_some_and(|scope| scope["kind"] == json!("worker"))
}

fn init_git_project_at(project_root: &std::path::Path) {
    std::fs::create_dir_all(project_root.join("src")).unwrap();
    std::fs::write(project_root.join("src/lib.rs"), "pub fn demo() {}\n").unwrap();
    let run = |args: &[&str]| {
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(project_root)
            .args(args)
            .status()
            .expect("run git");
        assert!(status.success(), "git {args:?} failed");
    };
    run(&["init"]);
    run(&["config", "user.email", "alfonso-test@example.com"]);
    run(&["config", "user.name", "Alfonso Test"]);
    run(&["add", "src/lib.rs"]);
    run(&["commit", "-m", "init"]);
}

struct PlanRig {
    rig: Rig,
    llm: Arc<Mutex<LlmRunnerState>>,
    aft_preflights: Arc<Mutex<Vec<RoutedCatalogRequest>>>,
    _stops: Vec<tokio::sync::oneshot::Sender<()>>,
    _entorhinal: Box<dyn std::any::Any>,
}

async fn start(label: &str, llm: LlmRunnerState) -> PlanRig {
    let wt_root = unique_temp_dir(&format!("{label}-wt-root"));
    let mut rig = Rig::start_with_projects_registry_and_broca_identity(
        label,
        "op-parent",
        HostState::default(),
        |root| {
            init_git_project_at(root);
        },
        Some("approve\napprove"),
        Some(&wt_root),
    )
    .await;
    let llm = Arc::new(Mutex::new(llm));
    let llm_stop = spawn_llm_runner_provider_with_nonce(
        &rig.daemon.connection_file,
        Arc::clone(&llm),
        rig.broca_nonce.clone(),
    )
    .await;
    let routing_stop =
        spawn_routing_provider_with_variant(&rig.daemon.connection_file, Some("xhigh")).await;
    let (aft_stop, _aft_arguments, aft_preflights) =
        spawn_tool_role_provider_with_routes(&rig.daemon.connection_file, "aft", AFT_TOOLS).await;
    wait_for_catalog(&mut rig.consumer, "aft", Duration::from_secs(5)).await;
    let (entorhinal_stop, _requests) = rig.register_single_root_project().await;
    PlanRig {
        rig,
        llm,
        aft_preflights,
        _stops: vec![llm_stop, aft_stop, routing_stop],
        _entorhinal: Box::new(entorhinal_stop),
    }
}

async fn launch_mason(rig: &mut Rig, title: &str) -> String {
    let launched = request_mason_launch(rig, title).await;
    common::head_runner::WorkLaunch::from_tool_reply(launched).task_id
}

async fn request_mason_launch(rig: &mut Rig, title: &str) -> Value {
    rig.head_tool(
        "parent-opencode",
        "work",
        json!({
            "action": "run", "title": title, "iq": 50, "eq": 50,
            "prompt": "implement the brief",
            "model": "mock/m-test:xhigh",
        }),
    )
    .await
}

/// The task's worker scope row: (ref, epoch).
fn worker_scope(rig: &Rig, task_id: &str) -> (String, i64) {
    let db = Connection::open(rig.core_store_path()).unwrap();
    db.query_row(
        "SELECT scope_ref, scope_epoch FROM session_scope WHERE task_id = ?1",
        [task_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .unwrap()
}

fn run_state(rig: &Rig, task_id: &str) -> Value {
    let db = Connection::open(rig.core_store_path()).unwrap();
    let raw: Option<String> = db
        .query_row(
            "SELECT substrate_run_json FROM manager_task WHERE background_task_id = ?1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    raw.map(|raw| serde_json::from_str(&raw).unwrap())
        .unwrap_or(Value::Null)
}

async fn wait_for<T>(what: &str, limit: Duration, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(found) = probe() {
            return found;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A fake Broca declaring the `plans` group.
fn planned() -> LlmRunnerState {
    let mut llm = LlmRunnerState::default();
    llm.plans_capability = true;
    llm
}

fn scope_of_send(llm: &Arc<Mutex<LlmRunnerState>>, send_id: &str) -> Option<Option<Value>> {
    llm.lock()
        .unwrap()
        .send_scopes
        .iter()
        .find(|(id, _)| id == send_id)
        .map(|(_, scope)| scope.clone())
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_auth_replay_keeps_admitting_plan_scope_and_variant_after_tier_change() {
    let mut harness = start("broca-plan-auth-replay", planned()).await;
    let task_id = launch_mason(&mut harness.rig, "Plan auth replay").await;
    let task_id = task_id.as_str();
    harness.rig.launch_wait_running(task_id).await;
    let original = harness.llm.lock().unwrap().sends[0].clone();
    let run = harness.llm.lock().unwrap().active_run_id.clone().unwrap();
    let first_scope = scope_of_send(&harness.llm, original["send_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let original_plan = run_state(&harness.rig, task_id)["plan"].clone();
    let db = Connection::open(harness.rig.core_store_path()).unwrap();
    db.execute(
        "UPDATE manager_task SET model_json=?1 WHERE background_task_id=?2",
        rusqlite::params![
            json!({"providerID":"mock", "modelID":"m-test", "variant":"low"}).to_string(),
            task_id
        ],
    )
    .unwrap();
    {
        let mut llm = harness.llm.lock().unwrap();
        llm.auth_paused_send = Some(original.clone());
        llm.status_response = json!({"state":"paused", "reason":"auth_required", "run_id":run});
    }
    harness.rig.sweep().await;
    db.execute("UPDATE manager_task SET progress_json=json_set(progress_json, '$.substrateWait.since', ?1) WHERE background_task_id=?2", rusqlite::params![chrono::Utc::now().timestamp_millis() - 61_000, task_id]).unwrap();
    let before = harness.llm.lock().unwrap().send_attempts.len();
    harness.rig.sweep().await;
    let llm = harness.llm.lock().unwrap();
    assert_eq!(
        llm.send_attempts.len(),
        before + 1,
        "one admitting-send replay reaches the scoped wire"
    );
    assert_eq!(
        serde_json::to_vec(llm.send_attempts.last().unwrap()).unwrap(),
        serde_json::to_vec(&original).unwrap(),
        "plan and frozen xhigh variant are byte-identical, not rebuilt from the low pin"
    );
    assert_eq!(
        llm.send_scopes.last().unwrap().1.as_ref(),
        Some(&first_scope)
    );
    drop(llm);
    let state = run_state(&harness.rig, task_id);
    assert_eq!(state["plan"], original_plan);
    // Core's record of the send keeps core-only fields (message-mark alternates, the
    // model's module) that it strips before the wire; the recorded send must put the
    // original bytes on the wire.
    let recorded = prefrontal_base::message_marks::wire_body(
        prefrontal_base::llm_runner_consumer::OP_SESSION_SEND,
        state["run_sends"][&run]["request"].clone(),
    )
    .unwrap();
    let recorded: Value = serde_json::from_slice(&recorded).unwrap();
    assert_eq!(recorded["params"], original);
    assert_eq!(
        state["run_sends"][&run]["scope"]["scope_ref"],
        first_scope["ref"]
    );
    assert_eq!(
        state["run_sends"][&run]["scope"]["scope_epoch"],
        first_scope["scope_epoch"]
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_legacy_auth_interrupt_uses_session_frozen_scope_with_a_plan() {
    let mut harness = start("broca-plan-legacy-auth", planned()).await;
    let task_id = launch_mason(&mut harness.rig, "Legacy plan auth replay").await;
    let task_id = task_id.as_str();
    harness.rig.launch_wait_running(task_id).await;
    let original = harness.llm.lock().unwrap().sends[0].clone();
    let run = harness.llm.lock().unwrap().active_run_id.clone().unwrap();
    let first_scope = scope_of_send(&harness.llm, original["send_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let original_plan = run_state(&harness.rig, task_id)["plan"].clone();
    let db = Connection::open(harness.rig.core_store_path()).unwrap();
    db.execute("UPDATE manager_task SET substrate_run_json=json_remove(json_set(substrate_run_json, '$.last_send.send_id', 'legacy-joined-steer', '$.last_send.request.send_id', 'legacy-joined-steer'), '$.run_sends'), model_json=?1 WHERE background_task_id=?2", rusqlite::params![json!({"providerID":"mock", "modelID":"m-test", "variant":"low"}).to_string(), task_id]).unwrap();
    {
        let mut llm = harness.llm.lock().unwrap();
        llm.auth_paused_send = Some(original);
        llm.status_response = json!({"state":"paused", "reason":"auth_required", "run_id":run});
    }
    let before = harness.llm.lock().unwrap().send_attempts.len();
    harness.rig.sweep().await;
    let llm = harness.llm.lock().unwrap();
    assert_eq!(llm.send_attempts.len(), before + 1);
    let continuation = llm.send_attempts.last().unwrap();
    assert_eq!(continuation["delivery"], "interrupt");
    assert_eq!(continuation["model"]["variant"], "xhigh");
    assert!(
        continuation.get("plan").is_none(),
        "a new continuation inherits the session's already admitted plan"
    );
    assert_eq!(
        llm.send_scopes.last().unwrap().1.as_ref(),
        Some(&first_scope),
        "never interrupt the scoped session on an unscoped route"
    );
    drop(llm);
    let state = run_state(&harness.rig, task_id);
    assert_eq!(state["plan"], original_plan);
    assert_eq!(
        state["auth_pause_recoveries"][&run]["scope"],
        state["session_send_scope"]
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn a_broca_mason_launches_with_a_plan_under_its_scope_and_stores_the_baseline() {
    let mut harness = start("broca-plan", planned()).await;
    let task_id = launch_mason(&mut harness.rig, "Scoped plan baseline").await;
    let task_id = task_id.as_str();
    let task = harness.rig.launch_wait_running(task_id).await;
    assert_eq!(task["substrate"], json!("broca"), "{task}");
    let session = format!("alfonso:{task_id}");
    let first_id = format!("initial-prompt-{task_id}");

    let send = {
        let llm = harness.llm.lock().unwrap();
        llm.sends
            .iter()
            .find(|send| send["send_id"] == json!(first_id))
            .cloned()
            .expect("the mason's first send reached Broca")
    };
    for absent in ["tools", "system", "context_management"] {
        assert!(
            send.get(absent).is_none(),
            "{absent} rides beside the plan: {send}"
        );
    }
    let plan = &send["plan"];
    assert_eq!(
        plan["tool_items"],
        json!([
            {"provider": "aft", "preset": "worker",
             "params": {"behavior": "autonomous", "scope": "all", "siblings": [], "tool_descs": "full"}},
            {"provider": prefrontal_core::MODULE_ID, "preset": "worker",
             "params": {"exclude": ["web_search"]}},
        ])
    );
    assert_eq!(
        plan["system_text_items"],
        json!([
            {"provider": prefrontal_core::MODULE_ID, "preset": "worker", "params": {"role": "mason"}},
            {"provider": "aft", "preset": "worker", "params": {}},
        ])
    );
    assert_eq!(plan["step_transform_items"], json!([]));
    assert_eq!(plan["composition"]["step_transform_items"], json!([]));
    assert!(plan.get("compaction_item").is_none());
    let composed: Vec<&str> = plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["tools"].as_array().unwrap().iter())
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    // The composition lists each provider's tools by name.
    assert_eq!(
        composed,
        vec!["bash", "edit", "read", "ask", "knowhow", "notify", "sidekick"],
        "{plan}"
    );

    // AFT was preflighted with no composition, at the worker preset. A head's
    // work(run) publishes the worker's scope first, so the preflight runs under it.
    let preflight = worker_schema_reads(&harness.aft_preflights)[0]
        .arguments
        .clone();
    assert_eq!(preflight["preset"], json!("worker"), "{preflight}");
    assert!(preflight.get("composition").is_none(), "{preflight}");

    // Admission froze the worker's own scope, opened by core, with the plan.
    let (scope_ref, scope_epoch) = worker_scope(&harness.rig, task_id);
    let admission = harness
        .llm
        .lock()
        .unwrap()
        .admissions
        .get(&session)
        .cloned()
        .expect("Broca admitted the session from its plan");
    assert_eq!(admission["scope"]["ref"], json!(scope_ref), "{admission}");
    assert_eq!(admission["scope"]["scope_epoch"], json!(scope_epoch));
    assert_eq!(admission["scope"]["kind"], json!("worker"));
    assert_eq!(
        admission["scope"]["owner"],
        json!({"kind": "reserved", "module_id": prefrontal_core::MODULE_ID})
    );
    assert_eq!(
        admission["principal"],
        json!({"kind": "reserved", "module_id": prefrontal_core::MODULE_ID})
    );

    // The stored baseline is what Broca froze, which `session.baseline` answers.
    let state = wait_for("the stored baseline", Duration::from_secs(5), || {
        let state = run_state(&harness.rig, task_id);
        state["plan"]["baseline"].is_object().then_some(state)
    })
    .await;
    assert_eq!(state["plan"]["baseline"], admission["baseline"], "{state}");
    assert_eq!(
        state["plan"]["identity"], admission["plan_identity"],
        "{state}"
    );
    assert_eq!(state["scoped_sends"], json!(true));

    // A later send of the session goes under the same scope and carries no plan.
    let followed = harness
        .rig
        .op(
            "manager.prompt",
            json!({ "backgroundTaskId": task_id, "prompt": "continue", "idempotencyKey": "planned-follow" }),
        )
        .await;
    assert_eq!(followed["ok"], json!(true), "{followed}");
    let later_scope = wait_for("the follow-up send", Duration::from_secs(10), || {
        scope_of_send(&harness.llm, "planned-follow")
    })
    .await
    .expect("the follow-up went under the scope");
    assert_eq!(later_scope["ref"], json!(scope_ref));
    let later = harness
        .llm
        .lock()
        .unwrap()
        .send_attempts
        .iter()
        .find(|send| send["send_id"] == json!("planned-follow"))
        .cloned()
        .unwrap();
    assert!(
        later.get("plan").is_none(),
        "plan only on the first send: {later}"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_role_describe_transport_errors_then_plan_launches() {
    let mut harness = start("broca-plan-restart", planned()).await;
    {
        let mut llm = harness.llm.lock().unwrap();
        llm.role_describe_errors = std::collections::VecDeque::from([
            json!({"code": "target_unavailable", "message": "Broca is restarting"}),
            json!({"code": "module_draining", "message": "Broca is draining"}),
            json!({"code": "target_unavailable", "message": "Broca is restarting"}),
            json!({"code": "module_draining", "message": "Broca is draining"}),
        ]);
    }

    let task_id = launch_mason(&mut harness.rig, "Runner restart preflight").await;
    let task_id = task_id.as_str();
    // A runner that refuses the plan while staying listed is retried on core's
    // recovery pass (every 30 s in production). Drive that pass with the test
    // sweep until the scripted refusals are spent and the worker runs.
    let deadline = Instant::now() + Duration::from_secs(60);
    let task = loop {
        harness.rig.sweep().await;
        let task = harness
            .rig
            .op("manager.get_task", json!({ "backgroundTaskId": task_id }))
            .await;
        match task["taskState"].as_str() {
            Some("running") => break task,
            Some("starting" | "pending" | "queued") => {}
            _ => panic!("the worker left starting without running: {task}"),
        }
        assert!(
            Instant::now() < deadline,
            "task {task_id} did not reach running in 60s: {task}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(task["substrate"], json!("broca"), "{task}");

    let session = format!("alfonso:{task_id}");
    let first_send_id = format!("initial-prompt-{task_id}");
    let llm = harness.llm.lock().unwrap();
    assert!(
        llm.role_describe_errors.is_empty(),
        "the scripted restart replies were consumed"
    );
    assert!(
        llm.session_calls
            .iter()
            .filter(|(_, method)| method == "role.describe")
            .count()
            >= 5,
        "role.describe was retried and eventually answered"
    );
    assert!(
        llm.admissions.contains_key(&session),
        "Broca admitted the launch with its fetch plan"
    );
    assert!(
        llm.sends
            .iter()
            .any(|send| send["send_id"] == json!(first_send_id) && send.get("plan").is_some()),
        "the successful launch sent its plan to Broca"
    );
}

/// A send waits for its scope's sync: after the worker's epoch moves, the next send goes
/// under the new epoch once the daemon applied it. A record the daemon refuses is never
/// sent to: the send is refused by name, and nothing reaches Broca unscoped.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn a_send_waits_for_its_scope_sync_and_a_refused_scope_is_never_sent_unscoped() {
    let mut harness = start("broca-scope-wait", planned()).await;
    let task_id = launch_mason(&mut harness.rig, "Scope epoch wait").await;
    let task_id = task_id.as_str();
    harness.rig.launch_wait_running(task_id).await;
    let (scope_ref, _) = worker_scope(&harness.rig, task_id);
    let first = scope_of_send(&harness.llm, &format!("initial-prompt-{task_id}"))
        .expect("the first send reached Broca")
        .expect("the planned first send is scoped");
    assert_eq!(first["ref"], json!(scope_ref));
    assert_eq!(first["scope_epoch"], json!(1));

    // The epoch moves in core's store. The next send waits until the daemon holds epoch 2.
    let db = Connection::open(harness.rig.core_store_path()).unwrap();
    db.execute(
        "UPDATE session_scope SET scope_epoch = 2 WHERE scope_ref = ?1",
        [&scope_ref],
    )
    .unwrap();
    harness
        .rig
        .op(
            "manager.prompt",
            json!({ "backgroundTaskId": task_id, "prompt": "after the raise", "idempotencyKey": "after-raise" }),
        )
        .await;
    let raised = wait_for("the send after the raise", Duration::from_secs(10), || {
        scope_of_send(&harness.llm, "after-raise")
    })
    .await
    .expect("scoped");
    assert_eq!(raised["scope_epoch"], json!(2), "{raised}");

    // Lower it again behind the store's guard: the daemon ended epoch 1 when the ref moved to
    // epoch 2, so it refuses the record (`scope_epoch_ended`), and the next send is refused by
    // name instead of going out unscoped.
    db.execute_batch("DROP TRIGGER session_scope_epoch_never_decreases")
        .unwrap();
    db.execute(
        "UPDATE session_scope SET scope_epoch = 1 WHERE scope_ref = ?1",
        [&scope_ref],
    )
    .unwrap();
    harness
        .rig
        .op(
            "manager.prompt",
            json!({ "backgroundTaskId": task_id, "prompt": "after the regress", "idempotencyKey": "after-regress" }),
        )
        .await;
    let refusal = wait_for("the scope refusal", Duration::from_secs(15), || {
        let state = run_state(&harness.rig, task_id);
        let reason = state["last_send_refusal"]["reason"].as_str()?.to_owned();
        (state["last_send_refusal"]["send_id"] == json!("after-regress")).then_some(reason)
    })
    .await;
    assert!(
        refusal.starts_with("send_scope_not_synced"),
        "refused by name: {refusal}"
    );
    assert!(
        refusal.contains("scope_epoch_ended"),
        "names the daemon's refusal: {refusal}"
    );
    assert!(
        scope_of_send(&harness.llm, "after-regress").is_none(),
        "nothing reached Broca"
    );
}

/// `plan_stale` once: core preflights again and retries under a new send id. `plan_stale`
/// twice: the launch fails by name, after exactly two attempts.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn plan_stale_re_preflights_once_and_then_fails_by_name() {
    let stale = || {
        serde_json::to_vec(&json!({
            "code": "plan_stale",
            "message": "the fetched tools differ from the composition",
            "detail": {"differences": [{"kind": "tools", "provider": "aft", "missing": ["read"], "unexpected": []}]}
        }))
        .unwrap()
    };

    let mut once = planned();
    once.send_refusals.push_back(stale());
    let mut harness = start("broca-plan-stale-once", once).await;
    let task_id = launch_mason(&mut harness.rig, "One stale plan").await;
    let task_id = task_id.as_str();
    harness.rig.launch_wait_running(task_id).await;
    let replan = format!("initial-prompt-{task_id}-replan");
    let admitted = wait_for("the retried send", Duration::from_secs(10), || {
        harness
            .llm
            .lock()
            .unwrap()
            .sends
            .iter()
            .find(|send| send["send_id"] == json!(replan))
            .cloned()
    })
    .await;
    assert!(admitted.get("plan").is_some());
    let routed = harness.aft_preflights.lock().unwrap().clone();
    // A head's work(run) publishes the worker's scope before core composes its plan,
    // so both the launch preflights and the shell-schema reads run under that scope:
    // one preflight and one schema read for each plan core composed (the refused one
    // and its replacement), so one fresh preflight after the stale refusal.
    let (scope_ref, scope_epoch) = worker_scope(&harness.rig, task_id);
    let worker_reads = worker_schema_reads(&harness.aft_preflights);
    assert_eq!(
        (
            session_preflights(&harness.aft_preflights).len(),
            worker_reads.len()
        ),
        (0, 4),
        "a preflight and a schema read per composed plan, all on the worker's scope: {routed:?}"
    );
    for read in &worker_reads {
        let scope = read.scope.as_ref().unwrap();
        assert_eq!(scope["ref"], json!(scope_ref), "{read:?}");
        assert_eq!(scope["scope_epoch"], json!(scope_epoch), "{read:?}");
    }

    let mut twice = planned();
    twice.send_refusals.extend([stale(), stale(), stale()]);
    let mut harness = start("broca-plan-stale-twice", twice).await;
    let rejected = request_mason_launch(&mut harness.rig, "Two stale plans").await;
    let text = rejected["content"][0]["text"]
        .as_str()
        .expect("named launch refusal in the head's receipt");
    assert!(
        text.contains("initial_prompt_failed: plan_stale_after_retry: "),
        "the launch returns the named refusal: {rejected}"
    );
    let db = Connection::open(harness.rig.core_store_path()).unwrap();
    let task_id: String = db.query_row("SELECT e.background_task_id FROM work_item_executions e JOIN work_items w ON w.id=e.work_item_id WHERE w.title='Two stale plans'", [], |row| row.get(0)).unwrap();
    let state = wait_for("the named failure", Duration::from_secs(20), || {
        let state = run_state(&harness.rig, &task_id);
        let named = state["last_send_refusal"]["reason"]
            .as_str()
            .is_some_and(|reason| reason.starts_with("plan_stale_after_retry: "));
        named.then_some(state)
    })
    .await;
    let attempts = harness.llm.lock().unwrap().send_attempts.len();
    assert_eq!(attempts, 2, "two attempts, never a loop: {state}");
    // Give a looping retry the chance to show itself.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(harness.llm.lock().unwrap().send_attempts.len(), 2);
}
