#![forbid(unsafe_code)]

//! llm-runner worker-substrate seam proof. These tests use a real subc daemon plus a fake
//! `llm-runner` provider, so the module-side consumer and durable manager ledger are exercised over
//! the production unary route without depending on the engine team's real llm-runner ops.

use crate::common;

use std::{
    path::Path,
    process::Command,
    sync::{Arc, Mutex},
};

use prefrontal_core::ask::store::AskStore;
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use subc_client_rs::{ConsumerOptions, SubcConsumer, SubscribeOptions, Subscription};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::{Duration, Instant};

use common::host_rig::{
    spawn_routing_provider, spawn_tool_role_provider, HostState, LlmRunnerState,
    LlmRunnerStreamEvent, Rig, ROUTING_PROVIDER_MODULE_ID,
};
use common::{
    catalog_list, connect_consumer, route_open, tool_call, tool_route_open, unique_temp_dir,
    wait_for_catalog, work_op, MODULE_ID, SETUP_TIMEOUT,
};

// Parent answers use the management route's authenticated bind session.
const MANAGEMENT_ROUTE_SESSION: &str = "session-1";

fn completed_llm_read(text: &str) -> Value {
    json!({
        "history_version": 1,
        "incarnation": "fixture-lineage",
        "messages": [
            {
                "ordinal": 0,
                "mid": "m0",
                "message": {
                    "role": "system",
                    "content": [{ "type": "text", "text": "system" }]
                }
            },
            {
                "ordinal": 1,
                "mid": "m1",
                "message": {
                    "role": "assistant",
                    "content": [
                        { "type": "text", "text": text },
                        { "type": "turn_end", "stop_reason": "stop" }
                    ]
                }
            }
        ],
        "lineage_state": { "last_run_id": "run-initial", "state": "completed", "reason": "Completed", "error": null }
    })
}

// The rig's scripted provider approves routine llm.oneshot requests from
// the plain consumer as well as operator prompts from the worker fixtures.
const SUBSTRATE_OPERATOR_SCRIPT: &str =
    "approve\napprove\napprove\napprove\napprove\napprove\napprove\napprove";

pub(super) async fn start_llm_rig(
    label: &str,
) -> (
    Rig,
    Arc<Mutex<LlmRunnerState>>,
    tokio::sync::oneshot::Sender<()>,
) {
    // Scoped routing resolves the launch folder through Entorhinal before any
    // worker exists; a project-identity-only rig cannot answer that lookup.
    let mut rig = Rig::start_with_projects_registry_and_broca_identity(
        label,
        "op-parent",
        HostState::default(),
        |root| {
            init_git_project_at(root);
        },
        Some(SUBSTRATE_OPERATOR_SCRIPT),
        None,
    )
    .await;
    register_substrate_routing(&mut rig).await;
    let llm = Arc::new(Mutex::new(LlmRunnerState::default()));
    let stop = common::host_rig::spawn_llm_runner_provider_with_nonce(
        &rig.daemon.connection_file,
        Arc::clone(&llm),
        rig.broca_nonce.clone(),
    )
    .await;
    (rig, llm, stop)
}

async fn start_llm_mason_rig(
    label: &str,
    send_delivery_capability: bool,
) -> (
    Rig,
    Arc<Mutex<LlmRunnerState>>,
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    start_mason_rig(label, send_delivery_capability, None, |root| {
        init_git_project_at(root);
    })
    .await
}

pub(super) async fn start_mason_rig(
    label: &str,
    send_delivery_capability: bool,
    worktree_root: Option<&Path>,
    initialize_project: impl FnOnce(&Path),
) -> (
    Rig,
    Arc<Mutex<LlmRunnerState>>,
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    start_mason_rig_with_env(
        label,
        send_delivery_capability,
        worktree_root,
        initialize_project,
        json!({}),
    )
    .await
}

pub(super) async fn start_mason_rig_with_env(
    label: &str,
    send_delivery_capability: bool,
    worktree_root: Option<&Path>,
    initialize_project: impl FnOnce(&Path),
    module_env: Value,
) -> (
    Rig,
    Arc<Mutex<LlmRunnerState>>,
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    // Broca runs supervised, as in production: core reads its availability from the
    // daemon's supervisor, and an unsupervised Broca reads as a runner outage.
    let mut rig = Rig::start_with_projects_registry_and_broca_identity_env(
        label,
        "op-parent",
        HostState::default(),
        initialize_project,
        Some(SUBSTRATE_OPERATOR_SCRIPT),
        worktree_root,
        module_env,
    )
    .await;
    register_substrate_routing(&mut rig).await;
    let mut fake = LlmRunnerState::default();
    fake.plans_capability = true;
    fake.send_delivery_capability = send_delivery_capability;
    let llm = Arc::new(Mutex::new(fake));
    let stop = common::host_rig::spawn_llm_runner_provider_with_nonce(
        &rig.daemon.connection_file,
        Arc::clone(&llm),
        rig.broca_nonce.clone(),
    )
    .await;
    let aft_tools: Vec<(&str, &[&str])> = LIVE_AFT_TOOLS
        .iter()
        .map(|name| {
            let tags: &[&str] = match *name {
                "bash" => &["shell.exec/v1"],
                "edit" => &["code.edit/v1"],
                "read" => &["code.read/v1"],
                _ => &[],
            };
            (*name, tags)
        })
        .collect();
    let (aft_stop, _) =
        spawn_tool_role_provider(&rig.daemon.connection_file, "aft", &aft_tools).await;
    wait_for_catalog(&mut rig.consumer, "aft", SETUP_TIMEOUT).await;
    wait_for_llm_runner(&rig).await;
    (rig, llm, stop, aft_stop)
}

async fn register_substrate_routing(rig: &mut Rig) {
    let stop = spawn_routing_provider(&rig.daemon.connection_file).await;
    rig.auxiliary_providers.push(stop);
    wait_for_catalog(&mut rig.consumer, ROUTING_PROVIDER_MODULE_ID, SETUP_TIMEOUT).await;
}

async fn wait_for_llm_runner(rig: &Rig) {
    let mut stream = connect_consumer(&rig.daemon.connection_file).await;
    wait_for_catalog(&mut stream, "broca", SETUP_TIMEOUT).await;
}

async fn open_llm_oneshot(
    rig: &Rig,
    prompt: &str,
    provider: &str,
    model: &str,
) -> (SubcConsumer, Subscription) {
    open_llm_oneshot_with_directory(rig, prompt, provider, model, None).await
}

async fn open_llm_oneshot_with_directory(
    rig: &Rig,
    prompt: &str,
    provider: &str,
    model: &str,
    directory: Option<&str>,
) -> (SubcConsumer, Subscription) {
    let consumer = SubcConsumer::connect(&rig.daemon.connection_file, ConsumerOptions::default())
        .await
        .expect("connect llm.oneshot consumer");
    let target = RouteTarget::ManagementSurface {
        module_id: MODULE_ID.to_string(),
    };
    let identity = BindIdentity::new(
        "prefrontal-core-e2e".to_string(),
        format!("llm-oneshot-{}", prompt.replace(' ', "-")),
    );
    let mut params = json!({
        "prompt": prompt,
        "model": { "provider": provider, "model": model },
    });
    if let Some(directory) = directory {
        params["directory"] = json!(directory);
    }
    let body = serde_json::to_vec(&json!({ "method": "llm.oneshot", "params": params }))
        .expect("encode llm.oneshot body");
    let subscription = consumer
        .subscribe(target, identity, body, SubscribeOptions::default())
        .await
        .expect("open llm.oneshot subscription");
    (consumer, subscription)
}

async fn recv_oneshot(subscription: &mut Subscription) -> Value {
    // The fake runner emits no bus completion event; the real consumer's
    // periodic run-status check runs every 30 seconds when the event bus is connected.
    let bytes = tokio::time::timeout(Duration::from_secs(45), subscription.events().recv())
        .await
        .expect("llm.oneshot did not emit before timeout")
        .expect("llm.oneshot stream ended without emitting");
    serde_json::from_slice(&bytes).expect("llm.oneshot event should be json")
}

pub(super) fn init_git_project_at(project_root: &Path) -> String {
    std::fs::create_dir_all(project_root.join("src")).unwrap();
    std::fs::write(
        project_root.join("src/lib.rs"),
        "pub fn demo() {}\npub fn helper() {}\n",
    )
    .unwrap();
    let run = |args: &[&str]| {
        let status = Command::new("git")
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
    let output = Command::new("git")
        .arg("-C")
        .arg(project_root)
        .args(["rev-parse", "HEAD"])
        .output()
        .expect("git rev-parse");
    assert!(output.status.success());
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

async fn request_lifecycle_worker(rig: &mut Rig, parent: &str, title: &str) -> Value {
    rig.head_tool(
        parent,
        "work",
        json!({
            "action":"run", "title":title, "prompt":"work", "iq":50, "eq":50, "model":"mock/m-test",
        }),
    )
    .await
}

async fn launch_lifecycle_worker(rig: &mut Rig, parent: &str, title: &str) -> (String, Value) {
    let reply = request_lifecycle_worker(rig, parent, title).await;
    let launch = common::head_runner::WorkLaunch::from_tool_reply(reply);
    let running = rig.launch_wait_running(&launch.task_id).await;
    (launch.task_id, running)
}

fn recorded_launch_id(rig: &Rig, title: &str) -> String {
    let db = Connection::open(rig.core_store_path()).unwrap();
    db.query_row("SELECT e.background_task_id FROM work_item_executions e JOIN work_items w ON w.id=e.work_item_id WHERE w.title=?1", [title], |row| row.get(0))
        .unwrap_or_else(|error| panic!("work launch {title:?} did not record an execution: {error}"))
}

fn assert_named_launch_refusal(reply: &Value, code: &str) {
    let text = reply["content"][0]["text"]
        .as_str()
        .expect("head launch receipt");
    assert!(text.contains(&format!("{code}:")), "{reply}");
    assert!(
        reply["isError"] == true || text.to_lowercase().contains("launch refused"),
        "{reply}"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn llm_oneshot_emits_fake_final_text_and_declares_no_tools() {
    let (rig, llm, _stop) = start_llm_rig("llm-oneshot-success").await;
    wait_for_llm_runner(&rig).await;
    {
        let mut s = llm.lock().unwrap();
        s.read_response = completed_llm_read("cold reader final");
        s.status_response = json!({ "state": "completed" });
    }

    let (_consumer, mut subscription) =
        open_llm_oneshot(&rig, "read comments", "mock", "m-test").await;
    let event = recv_oneshot(&mut subscription).await;

    assert_eq!(event, json!({ "text": "cold reader final" }));
    let captured = llm.lock().unwrap();
    assert_eq!(captured.sends.len(), 1);
    assert_eq!(captured.sends[0]["tools"], json!([]));
    assert_eq!(captured.sends[0]["one_shot"], json!(true));
    assert_eq!(
        captured.sends[0]["model"],
        json!({ "provider": "mock", "model": "m-test", "variant": "low" })
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn llm_oneshot_open_failed_error_names_provider() {
    let (rig, llm, _stop) = start_llm_rig("llm-oneshot-no-credential").await;
    wait_for_llm_runner(&rig).await;
    llm.lock().unwrap().send_errors_by_provider.insert(
        "anthropic".to_string(),
        (
            "open_failed".to_string(),
            "run resolution failed: no oauth credential for provider 'anthropic'".to_string(),
        ),
    );

    let (_consumer, mut subscription) =
        open_llm_oneshot(&rig, "auth comments", "anthropic", "claude").await;
    let event = recv_oneshot(&mut subscription).await;

    assert_eq!(event["error"]["code"], json!("open_failed"));
    assert!(event["error"]["message"]
        .as_str()
        .unwrap()
        .contains("anthropic"));
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn llm_oneshot_paused_read_fails_fast_and_names_provider() {
    let (rig, llm, _stop) = start_llm_rig("llm-oneshot-needs-reauth").await;
    wait_for_llm_runner(&rig).await;
    llm.lock().unwrap().read_response = json!({
        "history_version": 1,
        "incarnation": "fixture-lineage",
        "messages": [],
        "lineage_state": {
            "last_run_id": "run-auth",
            "state": "paused",
            "reason": "auth_required",
            "error": {
                "class": "auth",
                "message": "credential needs re-authentication",
                "provider_code": "needs_reauth"
            }
        }
    });

    llm.lock().unwrap().status_response = json!({"state": "paused", "reason": "auth_required"});

    let (_consumer, mut subscription) =
        open_llm_oneshot(&rig, "reauth comments", "openai", "gpt").await;
    let event = recv_oneshot(&mut subscription).await;

    assert_eq!(event["error"]["code"], json!("oneshot_paused"));
    assert!(event["error"]["message"]
        .as_str()
        .unwrap()
        .contains("AuthRequired"));
    assert!(event["error"]["message"]
        .as_str()
        .unwrap()
        .contains("openai"));
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn llm_oneshot_paused_status_fails_fast_and_names_provider() {
    let (rig, llm, _stop) = start_llm_rig("llm-oneshot-paused-status").await;
    wait_for_llm_runner(&rig).await;
    {
        let mut state = llm.lock().unwrap();
        state.read_response = json!({
            "history_version": 1,
            "incarnation": "fixture-lineage",
            "messages": [],
            "lineage_state": {
                "last_run_id": "run-auth",
                "state": "active",
                "reason": null,
                "error": null
            }
        });
        state.status_response = json!({
            "state": "paused",
            "reason": "auth_required",
            "error": {
                "class": "auth",
                "message": "credential needs re-authentication",
                "provider_code": "needs_reauth"
            }
        });
    }

    let (_consumer, mut subscription) =
        open_llm_oneshot(&rig, "reauth status comments", "openai", "gpt").await;
    let event = recv_oneshot(&mut subscription).await;

    assert_eq!(event["error"]["code"], json!("oneshot_paused"));
    assert!(event["error"]["message"]
        .as_str()
        .unwrap()
        .contains("AuthRequired"));
    assert!(event["error"]["message"]
        .as_str()
        .unwrap()
        .contains("openai"));
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn llm_oneshot_concurrent_sessions_return_their_own_texts() {
    let (rig, llm, _stop) = start_llm_rig("llm-oneshot-concurrent").await;
    wait_for_llm_runner(&rig).await;
    {
        let mut s = llm.lock().unwrap();
        s.oneshot_text_by_prompt
            .insert("first comments".to_string(), "first text".to_string());
        s.oneshot_text_by_prompt
            .insert("second comments".to_string(), "second text".to_string());
    }

    let (_consumer_a, mut sub_a) = open_llm_oneshot(&rig, "first comments", "mock", "m-test").await;
    let (_consumer_b, mut sub_b) =
        open_llm_oneshot(&rig, "second comments", "mock", "m-test").await;
    let first = recv_oneshot(&mut sub_a).await;
    let second = recv_oneshot(&mut sub_b).await;

    assert_eq!(first, json!({ "text": "first text" }));
    assert_eq!(second, json!({ "text": "second text" }));
    let captured = llm.lock().unwrap();
    assert_eq!(captured.sends.len(), 2);
    assert_ne!(captured.sends[0]["send_id"], captured.sends[1]["send_id"]);
    assert!(captured.sends.iter().all(|send| send["tools"] == json!([])));
}

// The directory PARAM is accepted for wire compatibility, but the bind root is
// ALWAYS the daemon's stable root. Binding to a reclaimed worktree would make
// a paused run unreachable by every management op, cancel included, because
// this binding is the paused run's only address.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn llm_oneshot_directory_param_never_becomes_the_bind_root() {
    let (rig, llm, _stop) = start_llm_rig("llm-oneshot-dir").await;
    wait_for_llm_runner(&rig).await;
    {
        let mut s = llm.lock().unwrap();
        s.read_response = completed_llm_read("cold reader final");
        s.status_response = json!({ "state": "completed" });
    }

    let temp_dir = unique_temp_dir("oneshot-custom-dir");
    std::fs::create_dir_all(&temp_dir).unwrap();
    let canonical_temp_dir = std::fs::canonicalize(&temp_dir).unwrap();

    let (_consumer, mut subscription) = open_llm_oneshot_with_directory(
        &rig,
        "read comments",
        "mock",
        "m-test",
        Some(canonical_temp_dir.to_str().unwrap()),
    )
    .await;
    let event = recv_oneshot(&mut subscription).await;

    assert_eq!(event, json!({ "text": "cold reader final" }));
    let captured = llm.lock().unwrap();
    assert_eq!(captured.sends.len(), 1);

    let mut found = false;
    for (channel, session) in &captured.route_sessions {
        if session.starts_with("alfonso:oneshot-") {
            let bound_root = captured
                .route_project_roots
                .get(channel)
                .expect("bound project root");
            assert_ne!(
                bound_root, &canonical_temp_dir,
                "directory param must not become the bind root (strands paused runs when the path dies)"
            );
            // A folderless Broca route uses a sentinel instead of a real directory.
            assert_eq!(
                bound_root,
                Path::new("broca-unscoped-v1"),
                "the oneshot uses Broca's folderless route"
            );
            found = true;
        }
    }
    assert!(
        found,
        "should have found the route session for the oneshot call"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn llm_oneshot_without_directory_param_uses_placeholder() {
    let (rig, llm, _stop) = start_llm_rig("llm-oneshot-no-dir").await;
    wait_for_llm_runner(&rig).await;
    {
        let mut s = llm.lock().unwrap();
        s.read_response = completed_llm_read("cold reader final");
        s.status_response = json!({ "state": "completed" });
    }

    let (_consumer, mut subscription) =
        open_llm_oneshot(&rig, "read comments", "mock", "m-test").await;
    let event = recv_oneshot(&mut subscription).await;

    assert_eq!(event, json!({ "text": "cold reader final" }));
    let captured = llm.lock().unwrap();
    assert_eq!(captured.sends.len(), 1);

    let mut found = false;
    for (channel, session) in &captured.route_sessions {
        if session.starts_with("alfonso:oneshot-") {
            let bound_root = captured
                .route_project_roots
                .get(channel)
                .expect("bound project root");
            assert_eq!(bound_root, Path::new("broca-unscoped-v1"));
            found = true;
        }
    }
    assert!(
        found,
        "should have found the route session for the oneshot call"
    );
}

pub(super) fn llm_control(wal_seq: u64, sub_index: u32, unit: Value) -> LlmRunnerStreamEvent {
    LlmRunnerStreamEvent::Data(json!({
        "kind": "control",
        "cursor": { "wal_seq": wal_seq, "sub_index": sub_index },
        "unit": unit,
    }))
}

pub(super) async fn wait_for_llm_subscription(
    llm: &Arc<Mutex<LlmRunnerState>>,
    count: usize,
) -> tokio::sync::mpsc::UnboundedSender<LlmRunnerStreamEvent> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(sender) = llm.lock().unwrap().stream_senders.get(count - 1).cloned() {
            return sender;
        }
        assert!(
            Instant::now() < deadline,
            "llm-runner subscription {count} did not attach"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_for_subscribe_request_count(llm: &Arc<Mutex<LlmRunnerState>>, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if llm.lock().unwrap().subscribe_requests.len() >= count {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "llm-runner subscribe request {count} did not arrive"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_for_retract_count(llm: &Arc<Mutex<LlmRunnerState>>, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if llm.lock().unwrap().retract_params.len() >= count {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "llm-runner retract {count} did not arrive"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_for_cancel_count(llm: &Arc<Mutex<LlmRunnerState>>, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if llm.lock().unwrap().cancels.len() >= count {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "llm-runner cancel {count} did not arrive"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

pub(super) async fn wait_for_task_state(rig: &mut Rig, task_id: &str, expected: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(12);
    loop {
        let state = rig.task_state(task_id).await;
        if state["taskState"] == json!(expected) {
            return state;
        }
        assert!(
            Instant::now() < deadline,
            "task {task_id} did not reach {expected}: {state}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_llm_send(llm: &Arc<Mutex<LlmRunnerState>>, send_id: &str) -> Value {
    wait_for_llm_send_count(llm, send_id, 1)
        .await
        .pop()
        .unwrap()
}

async fn wait_for_llm_send_count(
    llm: &Arc<Mutex<LlmRunnerState>>,
    send_id: &str,
    count: usize,
) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let matching = llm
            .lock()
            .unwrap()
            .sends
            .iter()
            .filter(|send| send["send_id"] == json!(send_id))
            .cloned()
            .collect::<Vec<_>>();
        if matching.len() >= count {
            return matching;
        }
        assert!(
            Instant::now() < deadline,
            "llm-runner send {send_id} did not arrive {count} time(s)"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Worker completion must not dispatch a legacy host notification.
async fn assert_no_legacy_parent_notice(rig: &mut Rig, _parent: &str, _task_id: &str) {
    assert_eq!(
        rig.host.lock().unwrap().notify,
        0,
        "no legacy notify_parent effect ran"
    );
}

async fn wait_for_no_active_subscriptions(llm: &Arc<Mutex<LlmRunnerState>>) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if llm.lock().unwrap().active_subscriptions == 0 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "llm-runner subscription stayed active"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn tool_text(result: &Value) -> &str {
    result["content"][0]["text"].as_str().unwrap_or("")
}

fn tool_json(result: &Value) -> Value {
    result
        .get("structuredContent")
        .cloned()
        .unwrap_or_else(|| serde_json::from_str(tool_text(result)).expect("tool result JSON text"))
}

fn read_store(rig: &Rig) -> AlfonsoCoreStore {
    AlfonsoCoreStore::open_read_only(&dev_descriptor(
        MODULE_ID,
        rig.core_store_path().to_string_lossy(),
    ))
    .unwrap()
}

/// Use a separate worker connection so the parent can answer while the tool
/// call is held. The request id comes from the durable pending question, not
/// from an immediate tool receipt (a held ask has no such receipt).
async fn start_held_ask(
    rig: &mut Rig,
    session: &str,
    task_id: &str,
    tool_call_id: &str,
    arguments: Value,
) -> (tokio::task::JoinHandle<Value>, String) {
    let mut worker = connect_consumer(&rig.daemon.connection_file).await;
    let route = common::broca_tool_route_open(
        &mut worker,
        &rig.core_store_path(),
        rig.broca_nonce.as_deref().unwrap(),
        session,
        9_800,
    )
    .await;
    let tool_call_id = tool_call_id.to_string();
    let held = tokio::spawn(async move {
        tool_call(&mut worker, route, 9_801, "ask", &tool_call_id, arguments).await
    });
    let store = read_store(rig);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(ask) = store
            .list_pending_parent_asks_for_task(task_id)
            .unwrap()
            .into_iter()
            .next()
        {
            return (held, ask.request_id);
        }
        assert!(
            Instant::now() < deadline,
            "held ask for {task_id} was not recorded"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Lose the real worker's tool connection after the question is recorded.
/// Its owner can still answer the pending row even though no reply route survives.
async fn record_unheld_ask(
    rig: &mut Rig,
    task_id: &str,
    tool_call_id: &str,
    question: &str,
) -> String {
    let (held, ask) = start_held_ask(
        rig,
        task_id,
        task_id,
        tool_call_id,
        json!({"question":question}),
    )
    .await;
    held.abort();
    assert!(held.await.unwrap_err().is_cancelled());
    let deadline = Instant::now() + common::READ_TIMEOUT;
    loop {
        let status = rig.status().await;
        if status["requests"]["oldestInFlight"]["method"] != "tool_call.ask" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "worker ask still holds its closed route: {status}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let stored = read_store(rig).get(&ask).unwrap().unwrap();
    assert!(
        stored.canceled_at.is_none() && stored.answered_at.is_none(),
        "{stored:?}"
    );
    ask
}

async fn assert_effect_completed(rig: &mut Rig, effect_id: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let intent = rig
            .op("manager.get_intent", json!({ "effectId": effect_id }))
            .await;
        if intent["status"] == json!("completed") {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "effect intent {effect_id} should settle completed: {intent}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_for_ask_consumed(rig: &Rig, request_id: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    let store = read_store(rig);
    loop {
        let ask = store.get(request_id).unwrap().unwrap();
        if ask.consumed_at.is_some() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "answered ask was not consumed: {ask:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// The sends whose prompt carries `text`, waiting up to 5 s for `count` of
/// them. Inbox sends are named by their attempt, so a test finds a notice by
/// what it says rather than by a legacy effect id.
/// A Mason finishes through its run's submitted result. The sweep before a gate can
/// already capture that result and complete the task, leaving the gate nothing to run;
/// otherwise the gate itself completes it. Callers then require the task completed.
fn assert_gate_completed_or_already_done(gated: &Value) {
    assert!(
        gated["completed"] == json!(true) || gated["ran"] == json!(false),
        "the gate neither completed the Mason nor found it already done: {gated}"
    );
}

/// The head `session` prompts its worker `task_id` with its `work` tool, as a
/// production head does, and returns the send that prompt reached the runner as.
async fn head_prompts_its_worker(
    rig: &mut Rig,
    llm: &Arc<Mutex<LlmRunnerState>>,
    session: &str,
    task_id: &str,
    prompt: &str,
) -> Value {
    let reply = rig
        .head_tool(
            session,
            "work",
            json!({"action": "prompt", "id": task_id, "prompt": prompt}),
        )
        .await;
    common::head_runner::tool_text(&reply);
    wait_for_llm_sends_containing(llm, prompt, 1)
        .await
        .pop()
        .unwrap_or_else(|| panic!("the head's prompt {prompt:?} never reached the runner: {reply}"))
}

async fn wait_for_llm_sends_containing(
    llm: &Arc<Mutex<LlmRunnerState>>,
    text: &str,
    count: usize,
) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let sends: Vec<Value> = llm
            .lock()
            .unwrap()
            .sends
            .iter()
            .filter(|send| send["prompt"].to_string().contains(text))
            .cloned()
            .collect();
        if sends.len() >= count || Instant::now() >= deadline {
            return sends;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn seed_answered_ask_without_delivery(rig: &Rig, request_id: &str, answer: &str, answered_at: i64) {
    let db = rig.core_store_path();
    let conn = rusqlite::Connection::open(&db)
        .unwrap_or_else(|e| panic!("open ask store sqlite {}: {e}", db.display()));
    // `ask.persist_answer` spawns background delivery on the shared Tokio test scheduler. Seed the
    // answered row directly in this test's per-rig SQLite store so the replay observes the precise
    // answered-but-unconsumed lifecycle instead of racing that shared scheduler state.
    let changed = conn
        .execute(
            "UPDATE ask_requests SET answer = ?1, answered_at = ?2, consumed_at = NULL WHERE request_id = ?3",
            rusqlite::params![answer, answered_at, request_id],
        )
        .unwrap_or_else(|e| panic!("seed answered ask {} in sqlite {}: {e}", request_id, db.display()));
    assert_eq!(changed, 1, "seeded exactly one ask row for replay");
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn tool_provider_catalog_advertises_ask_tool() {
    let (mut rig, _llm, _llm_stop) = start_llm_rig("llm-runner-ask-catalog").await;

    let modules = catalog_list(&mut rig.consumer, 9_000).await;
    let entry = modules
        .into_iter()
        .find(|module| module["module_id"] == MODULE_ID)
        .expect("prefrontal-core catalog entry");
    let tools = entry["roles"]
        .as_array()
        .unwrap()
        .iter()
        .find(|role| role["role"] == "tool_provider")
        .and_then(|role| role["tools"].as_array())
        .cloned()
        .expect("ToolProvider tools advertised");
    let ask_tool = tools
        .iter()
        .find(|tool| tool["name"] == "ask")
        .expect("ask tool advertised on ToolProvider role");
    let record_tool = tools
        .iter()
        .find(|tool| tool["name"] == "record_evidence")
        .expect("record_evidence tool advertised on ToolProvider role");

    assert_eq!(ask_tool["execution_mode"], json!("mutating"));
    let schemas = ask_tool["schema"]["anyOf"]
        .as_array()
        .expect("head and worker schemas in HELLO");
    assert_eq!(schemas.len(), 2);
    let worker_schema = schemas
        .iter()
        .find(|schema| schema["properties"]["request_id"].is_object())
        .expect("worker ask schema");
    // Since the append action (Ask-UX), `question` is required only for
    // create, so the schema carries no top-level required array; the
    // handler enforces per-action requirements.
    assert_eq!(worker_schema["required"], Value::Null);
    assert_eq!(
        worker_schema["properties"]["action"]["enum"],
        json!(["create", "append"])
    );
    assert_eq!(
        worker_schema["properties"]["question"]["type"],
        json!("string")
    );
    assert_eq!(
        worker_schema["properties"]["options"]["type"],
        json!("array")
    );
    assert_eq!(record_tool["execution_mode"], json!("mutating"));
    assert!(record_tool["description"]
        .as_str()
        .unwrap()
        .contains("Anything not recorded"));
    assert!(record_tool["schema"]["description"]
        .as_str()
        .unwrap()
        .contains("conclusions or hypotheses"));
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn tool_call_record_evidence_records_into_active_gather() {
    let (mut rig, _llm, _llm_stop) = start_llm_rig("llm-runner-record-evidence").await;
    let session = "gather-session-1";
    let opened = rig
        .op(
            "evidence.open_gather",
            json!({
                "sessionId": session,
                "gatherId": "gather-e2e",
                "gitHead": "head-e2e",
                "allowedSourceTools": ["read", "gather.context"],
            }),
        )
        .await;
    assert_eq!(opened["ok"], json!(true));

    let route = tool_route_open(&mut rig.consumer, session, 9_120).await;
    let recorded = tool_call(
        &mut rig.consumer,
        route,
        9_121,
        "record_evidence",
        "tc-evidence-1",
        json!({
            "kind": "snippet",
            "path": "src/lib.rs",
            "lang": "rust",
            "startLine": 1,
            "endLine": 2,
            "complete": false,
            "contentSha256": "abc123",
            "text": "fn demo() {}\n",
            "source": { "tool": "read", "args": { "filePath": "src/lib.rs", "startLine": 1, "endLine": 2 } },
            "gatheredAtGitHead": "head-e2e"
        }),
    )
    .await;
    assert_eq!(
        recorded["isError"],
        json!(false),
        "record_evidence succeeds: {recorded}"
    );
    assert_eq!(recorded["structuredContent"], json!({ "recorded": "ev-1" }));

    let stored = rig
        .op("evidence.get_gather", json!({ "sessionId": session }))
        .await;
    assert_eq!(stored["gatherId"], json!("gather-e2e"));
    assert_eq!(stored["units"][0]["id"], json!("ev-1"));
    assert_eq!(stored["units"][0]["kind"], json!("snippet"));

    let bogus = tool_call(
        &mut rig.consumer,
        route,
        9_122,
        "record_evidence",
        "tc-evidence-bogus",
        json!({
            "kind": "finding",
            "text": "The bug is probably here.",
            "source": { "tool": "none", "args": {} },
            "gatheredAtGitHead": "head-e2e"
        }),
    )
    .await;
    assert_eq!(bogus["isError"], json!(true));
    let message = bogus["content"][0]["text"].as_str().unwrap();
    assert!(message.contains("unknown evidence kind 'finding'"));
    assert!(message.contains("no finding, hypothesis, or summary kind"));

    let wrong_head = tool_call(
        &mut rig.consumer,
        route,
        9_123,
        "record_evidence",
        "tc-evidence-wrong-head",
        json!({
            "kind": "snippet",
            "path": "src/lib.rs",
            "lang": "rust",
            "startLine": 10,
            "endLine": 10,
            "complete": false,
            "contentSha256": "abc123",
            "text": "fn other() {}\n",
            "source": { "tool": "read", "args": { "filePath": "src/lib.rs" } },
            "gatheredAtGitHead": "wrong-head"
        }),
    )
    .await;
    // gatheredAtGitHead is ignored on input (contract diet): the module stamps the
    // gather's own head, so a wrong model-supplied head is accepted and overwritten.
    assert_eq!(wrong_head["isError"], json!(false));
    let stored_after_wrong_head = rig
        .op("evidence.get_gather", json!({ "sessionId": session }))
        .await;
    assert_eq!(
        stored_after_wrong_head["units"][1]["gatheredAtGitHead"],
        json!("head-e2e")
    );

    let undeclared_tool = tool_call(
        &mut rig.consumer,
        route,
        9_124,
        "record_evidence",
        "tc-evidence-undeclared-tool",
        json!({
            "kind": "snippet",
            "path": "src/lib.rs",
            "lang": "rust",
            "startLine": 1,
            "endLine": 1,
            "complete": false,
            "contentSha256": "abc123",
            "text": "fn demo() {}\n",
            "source": { "tool": "grep", "args": { "pattern": "demo" } },
            "gatheredAtGitHead": "head-e2e"
        }),
    )
    .await;
    assert_eq!(undeclared_tool["isError"], json!(true));
    assert!(undeclared_tool["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("source.tool 'grep'"));

    let oversized = "x".repeat(16 * 1024 + 1);
    let over_cap = tool_call(
        &mut rig.consumer,
        route,
        9_125,
        "record_evidence",
        "tc-evidence-over-cap",
        json!({
            "kind": "snippet",
            "path": "src/lib.rs",
            "lang": "rust",
            "startLine": 1,
            "endLine": 1,
            "complete": false,
            "contentSha256": "abc123",
            "text": oversized,
            "source": { "tool": "read", "args": { "filePath": "src/lib.rs" } },
            "gatheredAtGitHead": "head-e2e"
        }),
    )
    .await;
    assert_eq!(over_cap["isError"], json!(true));
    assert!(over_cap["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("16KiB"));

    let canary = tool_call(
        &mut rig.consumer,
        route,
        9_126,
        "record_evidence",
        "tc-evidence-canary",
        json!({
            "kind": "snippet",
            "path": "example/CANARY-do-not-emit.rs",
            "lang": "rust",
            "startLine": 1,
            "endLine": 1,
            "complete": false,
            "contentSha256": "canary",
            "text": "fn canary() {}\n",
            "source": { "tool": "read", "args": { "filePath": "example/CANARY-do-not-emit.rs" } },
            "gatheredAtGitHead": "head-e2e"
        }),
    )
    .await;
    assert_eq!(canary["isError"], json!(true));
    assert_eq!(
        canary["structuredContent"]["code"],
        json!("canary_rejected")
    );
    let stored_after_canary = rig
        .op("evidence.get_gather", json!({ "sessionId": session }))
        .await;
    assert_eq!(stored_after_canary["units"].as_array().unwrap().len(), 2);
    assert_eq!(stored_after_canary["canaryRejections"], json!(1));
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn tool_call_ask_parks_idempotently_and_blocks_gate() {
    let (mut rig, _llm, _llm_stop, _aft) =
        start_llm_mason_rig("llm-runner-ask-tool-call", false).await;
    let (task_id, task) = launch_lifecycle_worker(
        &mut rig,
        "parent-opencode",
        "Worker question blocks completion",
    )
    .await;
    let route = rig.worker_tool_route_open(&task_id, 9_100).await;

    let (held, request_id) = start_held_ask(
        &mut rig,
        &task_id,
        &task_id,
        "tc-ask-1",
        json!({
            "question": "Which route should own this?",
            "context": "Two routes are viable.",
            "why_it_matters": "The public API changes.",
            "options": ["admin", "project"],
            "urgency": "high"
        }),
    )
    .await;
    assert!(
        !held.is_finished(),
        "the first ask must hold until answered"
    );

    let duplicate = tool_call(
        &mut rig.consumer,
        route,
        9_102,
        "ask",
        "tc-ask-1",
        json!({ "question": "Which route should own this?" }),
    )
    .await;
    assert_eq!(tool_json(&duplicate)["request_id"], request_id);

    // The worker addressed this ask to its parent, not the rig's default head.
    let store = read_store(&rig);
    let ask = store.get(&request_id).unwrap().unwrap();
    assert_eq!(ask.request_id, request_id);
    assert_eq!(
        ask.recipient_kind,
        prefrontal_core::ask::types::AskRecipientKind::ParentSession
    );
    assert_eq!(ask.parent_session_id.as_deref(), Some("parent-opencode"));
    assert_eq!(ask.task_id.as_deref(), Some(task_id.as_str()));
    assert_eq!(ask.asker_session_id, task_id);
    assert_eq!(ask.owner_instance_id.as_deref(), Some("substrate:broca"));
    assert!(ask.blocking);

    let unrelated_head = rig
        .head_tool(
            "unrelated-head",
            "work",
            json!({"action":"prompt", "id":request_id, "prompt":"Do not use the project route."}),
        )
        .await;
    let refusal = unrelated_head["content"][0]["text"].as_str().unwrap();
    // Core refuses before resolving the work: the held ask belongs to the parent's session.
    assert!(
        refusal
            .contains("is addressed to session parent-opencode, not caller session unrelated-head"),
        "{unrelated_head}"
    );
    assert!(store.get(&request_id).unwrap().unwrap().answer.is_none());

    let pending = store
        .list_pending_for_parent(Some("parent-opencode"))
        .unwrap();
    assert_eq!(pending.len(), 1, "duplicate tool call recorded one ask row");

    let decorated = rig
        .op("manager.get_task", json!({ "backgroundTaskId": task_id }))
        .await;
    assert_eq!(
        decorated["awaitingParent"]["question"],
        json!("Which route should own this?")
    );

    let gated = rig
        .op(
            "manager.gate_eval",
            json!({ "sessionId": task["sessionId"], "providerId": "substrate:broca" }),
        )
        .await;
    assert_eq!(
        gated["completed"],
        json!(false),
        "active parent ask blocks completion"
    );
    rig.op(
        "ask.mark_canceled_by_request_id",
        json!({"requestID": request_id, "canceledAt": 77}),
    )
    .await;
    let cancelled = held.await.unwrap();
    assert!(tool_text(&cancelled).contains("question was cancelled"));
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn answered_llm_runner_ask_dispatches_session_send_once() {
    let (mut rig, llm, _llm_stop, _aft) = start_llm_mason_rig("llm-runner-ask-answer", false).await;
    // Production Broca advertises steer, delivery_order and session.send_status. The
    // inbox steers an answer into a running worker only through an ordered
    // mode the runner advertises.
    {
        let mut fake = llm.lock().unwrap();
        fake.send_delivery_capability = true;
        fake.send_status_capability = true;
    }
    let (task_id, _) = launch_lifecycle_worker(
        &mut rig,
        MANAGEMENT_ROUTE_SESSION,
        "Answer an interrupted worker ask",
    )
    .await;
    let request_id = record_unheld_ask(
        &mut rig,
        &task_id,
        "ask_e2e_fallback",
        "Proceed with project route?",
    )
    .await;

    // The operator answers the worker's ask by its id, as the desktop app does.
    rig.op_as_operator(
        "ask.persist_answer",
        json!({"requestID": request_id, "answer": "Use the project route."}),
    )
    .await;
    rig.sweep().await;

    let answer_sends = wait_for_llm_sends_containing(&llm, "Use the project route.", 1).await;
    assert_eq!(answer_sends.len(), 1, "answer is sent once");
    let send_id = answer_sends[0]["send_id"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(
        send_id.starts_with("inbox-"),
        "the answer is an inbox attempt: {send_id}"
    );
    // Answer receipts identify the ask, so the relayed answer must carry the same request id.
    let prompt = answer_sends[0]["prompt"].to_string();
    assert!(
        prompt.contains(&request_id) && prompt.contains("Proceed with project route?"),
        "{prompt}"
    );
    // The Mason's run is still active (it is waiting on its ask), so the answer joins
    // that run as a steer and inherits its settings: no model and no tools. An idle
    // worker's answer is a full admission with the task's model instead; the in-process
    // test inbox_idle_steer_is_a_full_admission_with_the_task_settings pins that branch.
    assert!(
        answer_sends[0]["delivery"].to_string().contains("steer"),
        "the answer steers into the running turn: {}",
        answer_sends[0]
    );
    assert_join_wire_omits_run_settings(&answer_sends[0]);
    assert!(
        answer_sends[0].get("tools").is_none(),
        "a later send inherits the frozen tools: {}",
        answer_sends[0]
    );
    let initial = wait_for_llm_send(&llm, &format!("initial-prompt-{task_id}")).await;
    assert!(
        initial["plan"].is_object() && initial.get("tools").is_none(),
        "the scoped first send must admit a plan, not inline tools: {initial}"
    );
    assert!(
        common::host_rig::declared_tool(&initial, prefrontal_core::MODULE_ID, "ask").is_some(),
        "the admitting plan must retain the worker's ask tool: {initial}"
    );
    // Broca reports the steer delivered, as its steer receipt does. The inbox
    // polls session.send_status after a minute without a report and lands the attempt
    // on that receipt; only then is the ask consumed.
    llm.lock().unwrap().send_receipts.insert(
        (format!("alfonso:{task_id}"), send_id.clone()),
        json!({
            "state": "active", "run_id": "run-answer-delivered",
            "delivered": {"as": "step", "ref": "run-answer-delivered"}
        }),
    );
    let deadline = Instant::now() + Duration::from_secs(90);
    let store = read_store(&rig);
    loop {
        rig.sweep().await;
        let ask = store.get(&request_id).unwrap().unwrap();
        if ask.consumed_at.is_some() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the delivered answer never consumed the ask: {ask:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    // Another sweep sends nothing more.
    rig.sweep().await;
    rig.sweep().await;
    let after = wait_for_llm_sends_containing(&llm, "Use the project route.", 2).await;
    assert_eq!(after.len(), 1, "consumed ask is not delivered again");
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn replayed_ask_tool_call_respects_settled_lifecycle() {
    let (mut rig, llm, _llm_stop, _aft) =
        start_llm_mason_rig("llm-runner-ask-replay-lifecycle", false).await;
    let (task_id, _) =
        launch_lifecycle_worker(&mut rig, "parent-opencode", "Replay worker lifecycle ask").await;
    let route = rig.worker_tool_route_open(&task_id, 9_250).await;

    let (held, request_id) = start_held_ask(
        &mut rig,
        &task_id,
        &task_id,
        "tc-replay-answer",
        json!({ "question": "Which option should I use?" }),
    )
    .await;
    seed_answered_ask_without_delivery(&rig, &request_id, "Use option A.", 42);
    let answer_send_id = format!("ask-answer-{request_id}");
    let answered = held.await.unwrap();
    assert_eq!(tool_text(&answered), "Use option A.");

    let answered_replay = tool_call(
        &mut rig.consumer,
        route,
        9_252,
        "ask",
        "tc-replay-answer",
        json!({ "question": "Which option should I use?" }),
    )
    .await;
    assert_eq!(tool_json(&answered_replay)["status"], "message_delivery");
    rig.sweep().await;
    assert!(
        !llm.lock()
            .unwrap()
            .sends
            .iter()
            .any(|send| send["send_id"] == answer_send_id),
        "a tool-delivered answer cannot also be injected"
    );
    wait_for_ask_consumed(&rig, &request_id).await;
    let foreign = rig
        .head_tool(
            "unrelated-head",
            "work",
            json!({"action":"prompt", "id":task_id, "prompt":"Use option B."}),
        )
        .await;
    let refusal = foreign["content"][0]["text"].as_str().unwrap();
    assert!(
        refusal.contains("not visible") || refusal.contains("no Fonso background task found"),
        "{foreign}"
    );
    assert_eq!(
        read_store(&rig)
            .get(&request_id)
            .unwrap()
            .unwrap()
            .answer
            .as_deref(),
        Some("Use option A.")
    );

    let consumed_replay = tool_call(
        &mut rig.consumer,
        route,
        9_253,
        "ask",
        "tc-replay-answer",
        json!({ "question": "Which option should I use?" }),
    )
    .await;
    assert_eq!(consumed_replay["isError"], json!(false));
    let consumed = tool_json(&consumed_replay);
    assert_eq!(consumed["status"], json!("message_delivery"));
    assert_eq!(consumed["request_id"], json!(request_id));
    assert!(
        consumed.get("answer").is_none(),
        "replay cannot copy the answer"
    );

    let (held, canceled_id) = start_held_ask(
        &mut rig,
        &task_id,
        &task_id,
        "tc-replay-canceled",
        json!({ "question": "Should I use the risky fallback?" }),
    )
    .await;
    rig.op(
        "ask.mark_canceled_by_request_id",
        json!({ "requestID": canceled_id, "canceledAt": 77 }),
    )
    .await;
    assert!(tool_text(&held.await.unwrap()).contains("question was cancelled"));
    let canceled_replay = tool_call(
        &mut rig.consumer,
        route,
        9_255,
        "ask",
        "tc-replay-canceled",
        json!({ "question": "Should I use the risky fallback?" }),
    )
    .await;
    assert_eq!(canceled_replay["isError"], json!(false));
    assert!(tool_text(&canceled_replay).contains("question was cancelled"));
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn unknown_session_ask_refuses_an_unscoped_route() {
    let (mut rig, _llm, _llm_stop) = start_llm_rig("llm-runner-ask-unknown").await;
    let route = tool_route_open(&mut rig.consumer, "missing-task", 9_300).await;

    let result = common::try_raw_route_request(
        &mut rig.consumer,
        route,
        9_301,
        json!({"name": "ask", "tool_call_id": "tc-missing", "arguments": {"question": "Anyone there?"}}),
    )
    .await.unwrap_err();

    assert_eq!(result["code"], "session_scope_required");
}

/// Broca binds its worker tools as `alfonso:<task>` under the live worker scope.
/// The shared helper normalizes both bare and wrapped inputs to that bind.
/// An ask must park against the bare task, block completion, and deliver its
/// answer once. An unknown, unscoped session must be refused.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn ask_from_a_broca_bound_session_parks_against_its_task() {
    let (mut rig, llm, _llm_stop, _aft) =
        start_llm_mason_rig("llm-runner-ask-bound-session", false).await;
    let (task_id, task) = launch_lifecycle_worker(
        &mut rig,
        MANAGEMENT_ROUTE_SESSION,
        "Ask from a bound worker",
    )
    .await;
    let bound_session = format!("alfonso:{task_id}");
    let (held, request_id) = start_held_ask(
        &mut rig,
        &bound_session,
        &task_id,
        "tc-bound-1",
        json!({ "question": "Does a bound-session ask park?" }),
    )
    .await;
    assert!(!held.is_finished(), "bound-session ask must hold");
    let ask = read_store(&rig).get(&request_id).unwrap().unwrap();
    assert_eq!(ask.task_id.as_deref(), Some(task_id.as_str()), "{ask:?}");
    assert_eq!(
        ask.asker_session_id,
        task["sessionId"].as_str().unwrap(),
        "{ask:?}"
    );
    assert_eq!(
        ask.recipient_kind,
        prefrontal_core::ask::types::AskRecipientKind::ParentSession,
        "{ask:?}"
    );

    let gated = rig
        .op(
            "manager.gate_eval",
            json!({ "sessionId": task["sessionId"], "providerId": "substrate:broca" }),
        )
        .await;
    assert_eq!(
        gated["completed"],
        json!(false),
        "pending ask blocks: {gated}"
    );

    // The operator answers the worker's ask by its id, as the desktop app does.
    rig.op_as_operator(
        "ask.persist_answer",
        json!({"requestID": request_id, "answer": "Yes, it parks."}),
    )
    .await;
    let answered = held.await.unwrap();
    assert_eq!(answered["isError"], false);
    assert_eq!(tool_text(&answered), "Yes, it parks.");
    rig.sweep().await;
    let effect_id = format!("ask-answer-{request_id}");
    assert!(
        !llm.lock()
            .unwrap()
            .sends
            .iter()
            .any(|send| send["send_id"] == effect_id),
        "the answer was delivered by the tool, not injected"
    );

    let unknown = tool_route_open(&mut rig.consumer, "alfonso:missing-task", 9_410).await;
    let refused = common::try_raw_route_request(
        &mut rig.consumer,
        unknown,
        9_411,
        json!({"name": "ask", "tool_call_id": "tc-bound-missing", "arguments": {"question": "Anyone there?"}}),
    )
    .await.unwrap_err();
    assert_eq!(refused["code"], "session_scope_required", "{refused}");
}

/// New inline files from a Broca task become sealed artifacts owned by the live
/// head at the task's stored parent session. This creation-only ownership does
/// not let a worker reuse existing artifacts or staged uploads: those still
/// require the worker's own live registry identity. An unknown wrapped task is
/// refused before any attachment is stored.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn ask_attachments_from_a_broca_bound_session_belong_to_its_head_and_refuse_existing_artifacts(
) {
    let (mut rig, _llm, _llm_stop, _aft) =
        start_llm_mason_rig("llm-runner-ask-bound-attach", false).await;
    common::ensure_head(&rig.core_store_path(), "opencode", MANAGEMENT_ROUTE_SESSION);
    let connection = rusqlite::Connection::open_with_flags(
        rig.core_store_path(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let head_id: String = connection
        .query_row(
            "SELECT agent_id FROM agent WHERE residence_state='live'
         AND json_extract(residence_address_json, '$.session')=?1",
            [MANAGEMENT_ROUTE_SESSION],
            |row| row.get(0),
        )
        .unwrap();
    let (task_id, task) = launch_lifecycle_worker(
        &mut rig,
        MANAGEMENT_ROUTE_SESSION,
        "Attach a worker ask under its own bound session",
    )
    .await;
    let task_id = task_id.as_str();
    let route = rig
        .worker_tool_route_open(&format!("alfonso:{task_id}"), 9_500)
        .await;
    let inline = json!([{ "title": "notes.txt", "mime": "text/plain", "contentB64": "aGVsbG8=" }]);

    let (held, request_id) = start_held_ask(
        &mut rig,
        &format!("alfonso:{task_id}"),
        task_id,
        "tc-bound-attach-inline",
        json!({ "question": "See the attached notes?", "attachments": inline }),
    )
    .await;
    let store = read_store(&rig);
    let ask = store.get(&request_id).unwrap().unwrap();
    assert_eq!(ask.task_id.as_deref(), Some(task_id), "{ask:?}");
    assert_eq!(
        ask.asker_session_id,
        task["sessionId"].as_str().unwrap(),
        "{ask:?}"
    );
    let pointers = json!(store.ask_artifact_pointers(&request_id).unwrap());
    let attachments = pointers.as_array().unwrap();
    assert_eq!(attachments.len(), 1, "{pointers}");
    let artifact_id = attachments[0]["artifactId"].as_str().unwrap();
    assert_eq!(attachments[0]["title"], "notes.txt");
    assert_eq!(attachments[0]["mime"], "text/plain");
    assert_eq!(attachments[0]["kind"], "file");
    assert_eq!(attachments[0]["byteCount"], 5);
    assert!(attachments[0].get("contentB64").is_none());
    let (ordinal, owner, sealed): (i64, String, bool) = connection
        .query_row(
            "SELECT aa.ordinal, art.owner_agent_id, art.sealed FROM ask_artifact AS aa
         JOIN artifact AS art ON art.artifact_id=aa.artifact_id
         WHERE aa.request_id=?1 AND aa.artifact_id=?2",
            rusqlite::params![request_id, artifact_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(ordinal, 0);
    assert_eq!(owner, head_id);
    assert!(sealed);
    // A task holds one pending ask; settle this one so the next ask is refused
    // only for its artifact, never because the task already has an ask open.
    rig.op(
        "ask.mark_canceled_by_request_id",
        json!({ "requestID": request_id, "canceledAt": 77 }),
    )
    .await;
    assert!(tool_text(&held.await.unwrap()).contains("question was cancelled"));

    let existing = tool_call(
        &mut rig.consumer,
        route,
        9_501,
        "ask",
        "tc-bound-attach-existing",
        json!({"question": "Reuse those notes?", "artifact_ids": [artifact_id]}),
    )
    .await;
    assert_eq!(existing["isError"], json!(true), "{existing}");
    assert!(
        tool_text(&existing).contains("does not resolve to a live agent"),
        "the head's ownership must not grant the worker artifact access: {existing}"
    );

    let staged = tool_call(
        &mut rig.consumer,
        route,
        9_502,
        "ask",
        "tc-bound-attach-staged",
        json!({
            "question": "See the staged file?",
            "attachments": [{ "title": "staged.txt", "mime": "text/plain", "attachment_id": "att_does_not_matter" }]
        }),
    )
    .await;
    assert_eq!(staged["isError"], json!(true), "{staged}");
    assert!(
        tool_text(&staged).contains("does not resolve to a live agent"),
        "an artifact needs a registry owner: {staged}"
    );

    let unknown = tool_route_open(&mut rig.consumer, "alfonso:missing-attach-task", 9_510).await;
    let refused = common::try_raw_route_request(
        &mut rig.consumer,
        unknown,
        9_511,
        json!({"name": "ask", "tool_call_id": "tc-bound-attach-missing", "arguments": {"question": "Anyone there?", "attachments": inline}}),
    )
    .await.unwrap_err();
    assert_eq!(refused["code"], "session_scope_required", "{refused}");
}

/// Every tool AFT advertises on the live subc catalog.
const LIVE_AFT_TOOLS: &[&str] = &[
    "apply_patch",
    "ast_replace",
    "ast_search",
    "bash",
    "callgraph",
    "conflicts",
    "delete",
    "edit",
    "glob",
    "grep",
    "import",
    "inspect",
    "move",
    "outline",
    "patch",
    "powershell",
    "read",
    "safety",
    "search",
    "status",
    "write",
    "zoom",
];

/// A mason routed to Broca launches into its own worktree, binds its Broca session to that
/// worktree (the root Broca opens every AFT tool route with), is sent with a fetch plan that
/// composes AFT's full tool surface plus `ask`, `knowhow`, and `sidekick` (never a tools
/// array or a system prompt of its own: a mason does not launch without its plan) and a mason step cap, and completes
/// through the ordinary finalization contract from a Broca transcript declaration.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_mason_runs_in_its_worktree_with_full_tools_role_and_completes() {
    // Broca runs supervised, as in production: core reads its availability from the
    // daemon's supervisor, and an unsupervised Broca reads as a runner outage that
    // pauses the completion gate this test drives.
    let wt_root = unique_temp_dir("broca-mason-wt-root");
    let mut rig = Rig::start_with_projects_registry_and_broca_identity(
        "broca-mason",
        "op-parent",
        HostState::default(),
        |root| {
            init_git_project_at(root);
        },
        None,
        Some(&wt_root),
    )
    .await;
    register_substrate_routing(&mut rig).await;
    // Broca declares the `plans` group, and AFT serves `tool-provider/v1`: a mason launches
    // only with a fetch plan.
    let mut llm = LlmRunnerState::default();
    llm.plans_capability = true;
    let llm = Arc::new(Mutex::new(llm));
    let _llm_stop = common::host_rig::spawn_llm_runner_provider_with_nonce(
        &rig.daemon.connection_file,
        Arc::clone(&llm),
        rig.broca_nonce.clone(),
    )
    .await;
    let aft_tools: Vec<(&str, &[&str])> = LIVE_AFT_TOOLS
        .iter()
        .map(|name| {
            let tags: &[&str] = match *name {
                "bash" => &["shell.exec/v1"],
                "edit" => &["code.edit/v1"],
                "read" => &["code.read/v1"],
                _ => &[],
            };
            (*name, tags)
        })
        .collect();
    let (_aft_stop, _aft_preflights) =
        spawn_tool_role_provider(&rig.daemon.connection_file, "aft", &aft_tools).await;
    wait_for_catalog(&mut rig.consumer, "aft", SETUP_TIMEOUT).await;
    // Keep the Entorhinal server alive for launch admission and binding checks.
    let (_entorhinal_stop, entorhinal_requests) = rig.register_single_root_project().await;

    let launched = rig
        .head_tool(
            "parent-opencode",
            "work",
            json!({
                "action":"run", "title":"Mason worktree and role plan", "iq":50, "eq":50,
                "prompt": "implement the brief",
                "model": "mock/m-test:xhigh",
            }),
        )
        .await;
    let launch = common::head_runner::WorkLaunch::from_tool_reply(launched);
    let task_id = launch.task_id.as_str();
    let project_root = std::fs::canonicalize(&rig.project_root).unwrap();
    assert!(
        entorhinal_requests.lock().unwrap().iter().any(|request| {
            request["method"] == json!("resolve")
                && request["params"]["canonicalRoot"] == json!(project_root.to_string_lossy())
        }),
        "launch admission resolved the project root with the registry"
    );
    let task = rig.launch_wait_running(task_id).await;
    assert_eq!(task["substrate"], json!("broca"), "{task}");
    let session = task["sessionId"].as_str().unwrap().to_string();

    let (send, bound_root) = {
        let captured = llm.lock().unwrap();
        let send = captured
            .sends
            .iter()
            .find(|send| send["send_id"] == json!(format!("initial-prompt-{task_id}")))
            .cloned()
            .expect("the mason's initial send reached Broca");
        // Core also reads the session over unscoped routes; the bind root is the one the
        // worker's scoped route carries.
        let channel = captured
            .route_sessions
            .iter()
            .filter(|(channel, _)| {
                captured
                    .route_scopes
                    .get(*channel)
                    .is_some_and(Option::is_some)
            })
            .find(|(_, bound)| bound.as_str() == format!("alfonso:{task_id}"))
            .map(|(channel, _)| *channel)
            .expect("the mason's scoped Broca route was bound");
        (send, captured.route_project_roots[&channel].clone())
    };
    assert_eq!(send["on_restart"], "resume", "a mason opts in at admission");

    // The bind root is the task worktree: a fresh checkout under the configured worktree
    // root, not the parent project the launch named.
    let bound_root = std::fs::canonicalize(&bound_root).expect("bound root exists");
    assert!(
        bound_root.starts_with(std::fs::canonicalize(&wt_root).unwrap()),
        "the Broca bind root {} is not under the worktree root {}",
        bound_root.display(),
        wt_root.display()
    );
    assert_ne!(
        bound_root,
        std::fs::canonicalize(&rig.project_root).unwrap()
    );
    assert!(
        bound_root.join("src/lib.rs").is_file(),
        "the worktree is a checkout"
    );

    // Broca receives the same Git containment as a host-provider mason. Command-scope git
    // config injected by surrounding tooling (AFT's bash sets core.hooksPath) is cleared so
    // the push meets the worktree's own refusing hook.
    let hermetic_git = || {
        let mut cmd = Command::new("git");
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("GIT_CONFIG") {
                cmd.env_remove(key);
            }
        }
        cmd
    };
    let remote = wt_root.join("remote.git");
    std::fs::create_dir(&remote).unwrap();
    assert!(!remote.join(".git").exists());
    assert!(hermetic_git()
        .args(["init", "--bare", "-q"])
        .current_dir(&remote)
        .output()
        .unwrap()
        .status
        .success());
    let push = hermetic_git()
        .args([
            "push",
            remote.to_str().unwrap(),
            "HEAD:refs/heads/worker-proof",
        ])
        .current_dir(&bound_root)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .unwrap();
    assert!(!push.status.success(), "Broca worker push escaped");
    assert!(String::from_utf8_lossy(&push.stderr).contains("mason worktrees cannot push"));
    assert!(hermetic_git()
        .arg("show-ref")
        .current_dir(&remote)
        .output()
        .unwrap()
        .stdout
        .is_empty());

    for absent in ["tools", "system", "context_management"] {
        assert!(
            send.get(absent).is_none(),
            "a mason's first send carries its plan, not {absent}: {send}"
        );
    }
    let composed: Vec<&str> = send["plan"]["composition"]["providers"]
        .as_array()
        .expect("the first send carries a plan")
        .iter()
        .flat_map(|entry| entry["tools"].as_array().unwrap().iter())
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    let mut expected: Vec<&str> = LIVE_AFT_TOOLS.to_vec();
    // Composition sorts each provider's tools by name before hashing the plan.
    expected.extend(["ask", "knowhow", "notify", "sidekick"]);
    assert_eq!(
        composed, expected,
        "every AFT tool plus core's ask, knowhow, notify, and sidekick is composed"
    );
    assert_eq!(send["stop_when"], json!([{ "type": "loop_finished" }]));
    assert_eq!(send["work_class"], json!("mason"));
    assert_eq!(
        send["model"]["variant"], "xhigh",
        "mason keeps the route's default effort"
    );
    assert!(
        send.get("substrate_session_send_frame").is_none(),
        "the frame flag stays inside the module: {send}"
    );

    // The mason commits in its worktree and declares; the gate harvests the declaration from
    // the Broca transcript and the finalization contract checks it against the worktree.
    let wt = bound_root.to_string_lossy().to_string();
    std::fs::write(bound_root.join("src/lib.rs"), "pub fn demo() {}\n").unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .arg("-C")
            .arg(&wt)
            .args(args)
            .output()
            .expect("run git");
        assert!(output.status.success(), "git {args:?} failed");
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    };
    git(&["add", "src/lib.rs"]);
    git(&["commit", "-q", "-m", "the work"]);
    let head = git(&["rev-parse", "HEAD"]);
    {
        let mut s = llm.lock().unwrap();
        s.status_response = json!({ "state": "idle", "reason": "Completed" });
        s.read_response = completed_llm_read(&format!(
            "Done.\n<alfonso_background_result>{}</alfonso_background_result>",
            json!({
                "status": "completed",
                "changed_files": ["src/lib.rs"],
                "commit_sha": head,
                "verified": ["cargo test - passed"],
                "mutation_evidence": [],
                "confidence": null,
                "least_confident": [],
                "notes": []
            })
        ));
    }
    let _ = rig.sweep().await;
    let gated = rig
        .op(
            "manager.gate_eval",
            json!({ "sessionId": session, "providerId": "substrate:broca" }),
        )
        .await;
    assert_gate_completed_or_already_done(&gated);
    let state = rig.task_state(task_id).await;
    assert_eq!(state["taskState"], json!("completed"), "{state}");
    let _ = std::fs::remove_dir_all(&wt_root);
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn llm_runner_launch_records_substrate_local_bind_and_initial_send() {
    let (mut rig, llm, _llm_stop, _aft) = start_llm_mason_rig("llm-runner-launch", false).await;

    let (task_id, task) =
        launch_lifecycle_worker(&mut rig, "parent-opencode", "Worker initial send").await;
    let initial_send = format!("initial-prompt-{task_id}");

    assert_eq!(task["sessionId"], json!(task_id));
    assert_eq!(task["substrate"], json!("broca"));
    assert_eq!(task["ownerProviderId"], json!("substrate:broca"));
    assert_eq!(
        rig.host.lock().unwrap().create,
        0,
        "llm-runner launch must not dispatch host create"
    );

    let sends = llm.lock().unwrap().sends.clone();
    assert_eq!(
        sends.len(),
        1,
        "initial prompt was dispatched as session.send"
    );
    assert_eq!(sends[0]["send_id"], json!(initial_send));
    // The first send freezes ask in its provider's plan; planned sends omit inline tools.
    // A Mason's first send frames the brief with its worktree context and the
    // checkout state; the brief itself is carried unchanged between them.
    let prompt = sends[0]["prompt"]
        .as_str()
        .expect("the first send's prompt text");
    assert!(
        prompt.starts_with("<worktree_context>\n")
            && prompt.contains(
                "\n</worktree_context>\n\nwork\n\nYour checkout as this message was sent:"
            ),
        "{prompt}"
    );
    assert_eq!(
        sends[0]["model"],
        json!({ "provider": "mock", "model": "m-test" })
    );
    assert!(
        sends[0]["plan"].is_object() && sends[0].get("tools").is_none(),
        "scoped workers freeze their surface in a plan: {}",
        sends[0]
    );
    assert!(
        common::host_rig::declared_tool(&sends[0], prefrontal_core::MODULE_ID, "ask").is_some(),
        "the worker must be able to ask its parent: {}",
        sends[0]
    );
    assert_effect_completed(&mut rig, &initial_send).await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn streamed_run_finished_completes_without_status_sweep() {
    let (mut rig, llm, _llm_stop, _aft) =
        start_llm_mason_rig("llm-runner-stream-complete", false).await;
    let launch = rig
        .launch_work("parent-opencode", "work", "Streaming worker completion")
        .await;
    rig.launch_wait_running(&launch.task_id).await;
    let stream = wait_for_llm_subscription(&llm, 1).await;

    {
        // The run ended normally; Model Runner then reports the session idle and the
        // run's submitted result in its status.
        let mut state = llm.lock().unwrap();
        state.read_response = completed_llm_read("stream final answer");
        state.status_response = json!({ "state": "idle", "reason": "Completed" });
    }
    stream
        .send(llm_control(
            7,
            0,
            json!({
                "type": "run_finished",
                "reason": "completed",
                "usage": {}
            }),
        ))
        .unwrap();

    let state = wait_for_task_state(&mut rig, &launch.task_id, "completed").await;
    assert_eq!(state["taskState"], json!("completed"));
    // A Mason's completion reads its run's submitted result (a run.status naming the
    // run); the stream's terminal control spares any session-level status poll.
    let session_polls: Vec<Value> = llm
        .lock()
        .unwrap()
        .status_params
        .iter()
        .filter(|params| params.get("run_id").is_none())
        .cloned()
        .collect();
    assert!(
        session_polls.is_empty(),
        "stream completion should not need a session status poll: {session_polls:?}"
    );
    assert_no_legacy_parent_notice(&mut rig, "parent-opencode", &launch.task_id).await;
}

/// A stream error resubscribes from the last delivered control cursor, both
/// directly and when the task-row read that decides reconnect eligibility fails
/// transiently while the stream closes. Both closes run on one rig and task.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn stream_error_resubscribes_from_last_cursor() {
    let (mut rig, llm, _llm_stop, _aft) =
        start_llm_mason_rig("llm-runner-stream-resubscribe", false).await;
    let launch = rig
        .launch_work("parent-opencode", "work", "Reconnect worker stream")
        .await;
    let task_id = launch.task_id.as_str();
    rig.launch_wait_running(task_id).await;
    let stream = wait_for_llm_subscription(&llm, 1).await;

    stream
        .send(llm_control(
            11,
            3,
            json!({
                "type": "run_started",
                "run_id": "run-initial"
            }),
        ))
        .unwrap();
    stream
        .send(LlmRunnerStreamEvent::Error {
            code: "route_gone".into(),
            message: "simulated stream failure".into(),
        })
        .unwrap();

    wait_for_subscribe_request_count(&llm, 2).await;
    let requests = llm.lock().unwrap().subscribe_requests.clone();
    assert_eq!(requests[0]["from"], json!("live"));
    assert_eq!(
        requests[1]["from"],
        json!({ "wal_seq": 11, "sub_index": 3 }),
        "second subscribe should resume after the last delivered control cursor"
    );
    let status = rig.status().await;
    assert!(
        status["substrateSubscriptionResubscribes"]
            .as_u64()
            .unwrap_or(0)
            >= 1,
        "manager.status should expose resubscribe pressure: {status}"
    );

    // Second close: the task-row read fails while the resubscribed stream
    // closes, so the reconnect has to go through retry and keep its cursor.
    let stream = wait_for_llm_subscription(&llm, 2).await;
    stream
        .send(llm_control(
            13,
            5,
            json!({
                "type": "run_started",
                "run_id": "run-before-read-error"
            }),
        ))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let connection = Connection::open(rig.core_store_path()).unwrap();
    let row_version: i64 = connection
        .query_row(
            "SELECT row_version FROM manager_task WHERE background_task_id=?1",
            params![task_id],
            |row| row.get(0),
        )
        .unwrap();
    connection
        .execute(
            "UPDATE manager_task SET row_version=X'00' WHERE background_task_id=?1",
            params![task_id],
        )
        .unwrap();
    stream
        .send(LlmRunnerStreamEvent::Error {
            code: "route_gone".into(),
            message: "simulated close during task-row read fault".into(),
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    connection
        .execute(
            "UPDATE manager_task SET row_version=?2 WHERE background_task_id=?1",
            params![task_id, row_version],
        )
        .unwrap();

    wait_for_subscribe_request_count(&llm, 3).await;
    let requests = llm.lock().unwrap().subscribe_requests.clone();
    assert_eq!(
        requests[2]["from"],
        json!({ "wal_seq": 13, "sub_index": 5 }),
        "a transient reconnect eligibility error must enter retry with the last cursor preserved"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn subscription_is_cancelled_when_streamed_task_terminalizes() {
    let (mut rig, llm, _llm_stop, _aft) =
        start_llm_mason_rig("llm-runner-stream-terminal-cancel", false).await;
    let launch = rig
        .launch_work("parent-opencode", "work", "Worker stream cancellation")
        .await;
    rig.launch_wait_running(&launch.task_id).await;
    let stream = wait_for_llm_subscription(&llm, 1).await;

    {
        // The run ended normally; Model Runner then reports the session idle and the
        // run's submitted result in its status.
        let mut state = llm.lock().unwrap();
        state.read_response = completed_llm_read("done by stream");
        state.status_response = json!({ "state": "idle", "reason": "Completed" });
    }
    stream
        .send(llm_control(
            21,
            0,
            json!({
                "type": "run_finished",
                "reason": "completed",
                "usage": {}
            }),
        ))
        .unwrap();

    wait_for_task_state(&mut rig, &launch.task_id, "completed").await;
    wait_for_no_active_subscriptions(&llm).await;
    assert!(
        llm.lock().unwrap().unsubscribe_count >= 1,
        "terminal candidacy removal should drop/unsubscribe the live stream"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn poll_derived_completion_reads_llm_transcript_and_wakes_opencode_parent() {
    let (mut rig, llm, _llm_stop, _aft) = start_llm_mason_rig("llm-runner-complete", false).await;
    let launch = rig
        .launch_work("parent-opencode", "work", "Poll worker completion")
        .await;
    let task = rig.launch_wait_running(&launch.task_id).await;

    {
        let mut s = llm.lock().unwrap();
        s.status_response = json!({ "state": "idle", "reason": "Completed" });
        s.read_response = completed_llm_read("llm final answer");
    }
    let _ = rig.sweep().await;

    let gated = rig
        .op(
            "manager.gate_eval",
            json!({ "sessionId": task["sessionId"], "providerId": "substrate:broca" }),
        )
        .await;
    assert_gate_completed_or_already_done(&gated);

    let state = rig.task_state(&launch.task_id).await;
    assert_eq!(state["taskState"], json!("completed"));
    // Completion wakes the OpenCode parent through its inbox.
    assert_no_legacy_parent_notice(&mut rig, "parent-opencode", &launch.task_id).await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_openai_stream_cut_starts_a_new_episode_and_completes() {
    let (mut rig, llm, _stop, _aft) = start_llm_mason_rig("broca-stream-cut-resume", false).await;
    let (task_id, task) =
        launch_lifecycle_worker(&mut rig, "parent-opencode", "Resume a cut stream").await;
    let task_id = task_id.as_str();
    let session = task["sessionId"].as_str().unwrap().to_string();
    let stream = wait_for_llm_subscription(&llm, 1).await;
    let initial = llm.lock().unwrap().sends[0].clone();
    let old_run = format!("run-{}", initial["send_id"].as_str().unwrap());
    {
        let mut state = llm.lock().unwrap();
        state.active_run_id = None;
        state.active_runs_by_session.clear();
        state.status_response = json!({"state":"error", "reason":"error", "error": {
            "class":"transient", "provider_code":"provider_error", "status":200,
            "message":"OpenAI Responses stream reported an error"
        }});
        let error_status = state.status_response.clone();
        state
            .status_responses_by_run
            .insert(old_run.clone(), error_status);
        state.read_response = json!({
            "history_version": 1,
            "incarnation": "fixture-lineage",
            "messages":[{"ordinal":0, "mid":"m0", "created_at_ms":chrono::Utc::now().timestamp_millis(),
                "message":{"role":"assistant", "content":[{"type":"text", "text":"unfinished work"}]}}],
            "lineage_state":{"last_run_id":old_run, "state":"error", "reason":"error",
                "error":{"class":"transient", "message":"OpenAI Responses stream reported an error"}}
        });
    }
    stream
        .send(llm_control(
            1,
            0,
            json!({"type":"run_finished", "reason":"error"}),
        ))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        rig.sweep().await;
        if llm.lock().unwrap().sends.len() >= 2 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Broca stream cut was not resumed"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let resumed = llm.lock().unwrap().sends[1].clone();
    assert!(
        resumed["send_id"]
            .as_str()
            .unwrap()
            .starts_with("stream-cut-resume-"),
        "{resumed}"
    );
    assert_eq!(
        resumed["model"], initial["model"],
        "model and reasoning variant stay fixed"
    );
    assert!(resumed["prompt"]
        .as_str()
        .unwrap()
        .contains("Continue from where you were"));
    let new_run = format!("run-{}", resumed["send_id"].as_str().unwrap());
    assert_ne!(new_run, old_run);
    // A routine self-recovery belongs to the task's durable history, not the
    // parent's wake queue. Completion still delivers the ordinary parent notice.
    let db = Connection::open(rig.core_store_path()).unwrap();
    let progress: String = db
        .query_row(
            "SELECT progress_json FROM manager_task WHERE background_task_id=?1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    let progress: Value = serde_json::from_str(&progress).unwrap();
    let history = progress["brocaDigest"]["pending"].as_array().unwrap();
    assert_eq!(history.len(), 1, "{progress}");
    assert!(
        history[0]["line"]
            .as_str()
            .unwrap()
            .contains("resumed automatically after a provider stream cut"),
        "{progress}"
    );
    let recovery_notices: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM effect_intent WHERE task_id=?1 AND effect_type='notify_parent'",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        recovery_notices, 0,
        "routine recovery must not wake the head"
    );
    assert_eq!(rig.host.lock().unwrap().notify, 0);
    {
        let mut state = llm.lock().unwrap();
        assert_eq!(
            state.active_runs_by_session[&format!("alfonso:{task_id}")],
            new_run
        );
        assert!(
            state.queued_send_ids.is_empty(),
            "continuation starts a fresh episode"
        );
        state.active_run_id = None;
        state.active_runs_by_session.clear();
        // The resumed run ended normally. Its own status (the session's, here) reports
        // the Mason's submitted result, as Model Runner's does.
        state.status_response = json!({"state":"completed", "reason":"completed"});
        state.read_response = completed_llm_read("work completed after stream cut");
        state.read_response["lineage_state"]["last_run_id"] = json!(new_run);
    }
    stream
        .send(llm_control(
            2,
            0,
            json!({"type":"run_finished", "reason":"completed"}),
        ))
        .unwrap();
    rig.sweep().await;
    rig.op(
        "manager.gate_eval",
        json!({"sessionId":session, "providerId":"substrate:broca"}),
    )
    .await;
    wait_for_task_state(&mut rig, task_id, "completed").await;
    assert_no_legacy_parent_notice(&mut rig, "parent-opencode", task_id).await;
    assert_eq!(
        llm.lock().unwrap().sends.len(),
        2,
        "exactly one auto-resume"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_response_deadline_revive_selects_task_tier_but_joining_messages_inherit_settings() {
    let (mut rig, llm, _stop, _aft) = start_llm_mason_rig("broca-deadline-effort", true).await;
    llm.lock().unwrap().send_delivery_capability = true;
    let launched = rig.head_tool(MANAGEMENT_ROUTE_SESSION, "work", json!({
        "action":"run", "title":"Revive worker at its deadline", "prompt":"work", "iq":50, "eq":50,
        "model":"mock/m-test:xhigh",
    })).await;
    let launch = common::head_runner::WorkLaunch::from_tool_reply(launched);
    let task_id = launch.task_id.as_str();
    rig.launch_wait_running(task_id).await;
    let stream = wait_for_llm_subscription(&llm, 1).await;
    let initial = wait_for_llm_send(&llm, &format!("initial-prompt-{task_id}")).await;
    assert_eq!(initial["model"]["variant"], "xhigh");
    let old_run = format!("run-{}", initial["send_id"].as_str().unwrap());
    let error: Value = serde_json::from_slice(include_bytes!(
        "../fixtures/broca_response_deadline_error.json"
    ))
    .unwrap();
    {
        let mut state = llm.lock().unwrap();
        state.active_run_id = None;
        state.active_runs_by_session.clear();
        state.status_response = json!({"state": "error", "reason": "error", "error": error});
        let status = state.status_response.clone();
        state
            .status_responses_by_run
            .insert(old_run.clone(), status);
        state.read_response = json!({
            "history_version": 1,
            "incarnation": "fixture-lineage",
            "messages": [{"ordinal": 0, "mid": "m0", "created_at_ms": chrono::Utc::now().timestamp_millis(),
                "message": {"role": "assistant", "content": [{"type": "text", "text": "unfinished work"}]}}],
            "lineage_state": {"last_run_id": old_run, "state": "error", "reason": "error", "error": error}
        });
    }
    stream
        .send(llm_control(
            1,
            0,
            json!({"type": "run_finished", "reason": "error", "error": error}),
        ))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        rig.sweep().await;
        if llm.lock().unwrap().sends.len() >= 2 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Broca response deadline was not resumed"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let revived = llm.lock().unwrap().sends[1].clone();
    assert!(revived["send_id"]
        .as_str()
        .unwrap()
        .starts_with("stream-cut-resume-"));
    assert_eq!(
        serde_json::to_string(&revived["model"]).unwrap(),
        r#"{"model":"m-test","provider":"mock","variant":"xhigh"}"#,
        "a deadline revive resends the task's own model and variant"
    );
    assert_eq!(revived["model"], initial["model"]);
    assert!(revived.get("variant").is_none());
    assert!(
        revived.get("delivery").is_none(),
        "deadline revivals queue: {revived}"
    );
    assert!(revived.get("tools").is_none());
    assert!(revived.get("system").is_none());
    for field in [
        "generation",
        "cache",
        "tool_choice",
        "stop_when",
        "conversation_key",
        "work_class",
    ] {
        assert_eq!(
            revived.get(field),
            initial.get(field),
            "{field} must remain frozen"
        );
    }
    let db = Connection::open(rig.core_store_path()).unwrap();
    let model: String = db
        .query_row(
            "SELECT model_json FROM manager_task WHERE background_task_id=?1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&model).unwrap()["variant"],
        "xhigh"
    );
    {
        let mut state = llm.lock().unwrap();
        state.status_response = json!({"state": "active"});
        state.read_response["lineage_state"] = json!({
            "last_run_id": format!("run-{}", revived["send_id"].as_str().unwrap()),
            "state": "active", "reason": null, "error": null
        });
    }

    // Parent answers and running work prompts join with the run's settings, not
    // the task pin used for the queued deadline revival above.
    let request_id = record_unheld_ask(
        &mut rig,
        task_id,
        "deadline-ask",
        "Proceed in smaller steps?",
    )
    .await;
    // The operator answers the worker's ask by its id, as the desktop app does.
    rig.op_as_operator(
        "ask.persist_answer",
        json!({"requestID": request_id, "answer": "Yes, continue."}),
    )
    .await;
    assert_eq!(
        read_store(&rig)
            .get(&request_id)
            .unwrap()
            .unwrap()
            .answer
            .as_deref(),
        Some("Yes, continue.")
    );
    rig.sweep().await;
    // The answer is one inbox send. The revived run is still active, so the
    // answer joins it as a steer and inherits the run's tier (the deadline
    // revive's, above) rather than naming a model. An idle worker's answer is
    // a full admission with the task's settings; the in-process test
    // inbox_idle_steer_is_a_full_admission_with_the_task_settings pins that.
    let answers = wait_for_llm_sends_containing(&llm, "Yes, continue.", 1).await;
    assert_eq!(answers.len(), 1, "the answer is sent once");
    let answer = answers[0].clone();
    assert!(
        answer["send_id"]
            .as_str()
            .is_some_and(|id| id.starts_with("inbox-")),
        "the answer is an inbox attempt: {answer}"
    );
    assert!(
        answer["delivery"].to_string().contains("steer"),
        "the answer steers into the running turn: {answer}"
    );
    assert_join_wire_omits_run_settings(&answer);
    let prompted = rig
        .op(
            "manager.prompt",
            json!({"backgroundTaskId": task_id,
        "prompt": "keep the smaller steps", "idempotencyKey": "deadline-steer"}),
        )
        .await;
    assert_eq!(prompted["ok"], true, "{prompted}");
    let prompt = wait_for_llm_send(&llm, "deadline-steer").await;
    assert_eq!(prompt["delivery"], "steer");
    assert_join_wire_omits_run_settings(&prompt);
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn quota_exhaustion_after_work_fails_resumably_and_follow_up_resumes_the_session() {
    let (mut rig, llm, _llm_stop, _aft) =
        start_llm_mason_rig("llm-runner-quota-midrun", false).await;
    let (task_id, _) =
        launch_lifecycle_worker(&mut rig, "parent-opencode", "Resume worker after quota").await;
    {
        // The worker ran a tool, then the provider's quota ran out: Broca ended the run in
        // error with the provider's 429 body, and its session keeps the conversation.
        let mut state = llm.lock().unwrap();
        state.status_response = json!({
            "state": "error",
            "reason": "error",
            "error": {
                "class": "transient",
                "status": 429,
                "message": "429: {\"error\":{\"code\":429,\"message\":\"Individual quota reached. Resets in 20m3s.\",\"status\":\"RESOURCE_EXHAUSTED\"}}"
            }
        });
        state.read_response = json!({
            "history_version": 1,
            "incarnation": "fixture-lineage",
            "messages": [
                { "ordinal": 0, "mid": "m0", "message": { "role": "user", "content": [{ "type": "text", "text": "work" }] } },
                { "ordinal": 1, "mid": "m1", "message": { "role": "assistant", "content": [
                    { "type": "tool_call", "tool_call_id": "call_1", "name": "bash", "input": { "command": "git status" }, "state": "completed" }
                ] } },
                { "ordinal": 2, "mid": "m2", "message": { "role": "tool", "content": [
                    { "type": "tool_result", "tool_call_id": "call_1", "content": "clean" }
                ] } }
            ],
            "lineage_state": { "last_run_id": "run-initial", "state": "error", "reason": "Error", "error": { "class": "transient", "status": 429, "message": "429: quota" } }
        });
    }

    let swept = rig.sweep().await;
    assert_eq!(swept["ok"], json!(true), "sweep accepted: {swept}");
    let state = wait_for_task_state(&mut rig, &task_id, "error").await;
    assert_eq!(
        state["terminalReason"],
        json!("provider_quota_exhausted"),
        "{state}"
    );
    let task = rig
        .op("manager.get_task", json!({ "backgroundTaskId": task_id }))
        .await;
    let last_error = task["lastError"].as_str().unwrap_or_default();
    assert!(
        last_error.contains("resets in about 21 minutes")
            && last_error.contains("work(prompt) resumes it"),
        "{task}"
    );
    assert_no_legacy_parent_notice(&mut rig, "parent-opencode", &task_id).await;

    // Broca still reports the errored run; work prompt sends the next turn on the same session.
    let followed = rig
        .op(
            "manager.prompt",
            json!({ "backgroundTaskId": task_id, "prompt": "the quota has reset; carry on", "idempotencyKey": "quota-resume" }),
        )
        .await;
    assert_eq!(
        followed["ok"],
        json!(true),
        "work prompt resumes the task: {followed}"
    );
    wait_for_llm_send(&llm, "quota-resume").await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn crashed_status_without_output_terminalizes_and_notifies_parent() {
    let (mut rig, llm, _llm_stop, _aft) =
        start_llm_mason_rig("llm-runner-crashed-status", false).await;
    let (task_id, _) =
        launch_lifecycle_worker(&mut rig, "parent-opencode", "Worker crashes before output").await;
    {
        let mut state = llm.lock().unwrap();
        state.status_response = json!({
            "state": "error",
            "reason": "error",
            "error": { "message": "engine crashed" }
        });
        state.read_response = json!({
            "history_version": 1,
            "incarnation": "fixture-lineage",
            "messages": [],
            "lineage_state": { "last_run_id": "run-initial", "state": "error", "reason": "Error", "error": { "message": "engine crashed" } }
        });
    }

    let swept = rig.sweep().await;
    assert_eq!(swept["ok"], json!(true), "sweep accepted: {swept}");
    let state = wait_for_task_state(&mut rig, &task_id, "error").await;
    assert_eq!(state["taskState"], json!("error"));
    // Broca reported the run's own error, so the task ends as a session error.
    // `crashed` is kept for a run that ends empty with no error at all, which is
    // not this case.
    assert_eq!(state["terminalReason"], json!("session_error"), "{state}");
    assert_no_legacy_parent_notice(&mut rig, "parent-opencode", &task_id).await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn completed_llm_runner_follow_up_uses_substrate_status_probe() {
    let (mut rig, llm, _llm_stop, _aft) = start_llm_mason_rig("llm-runner-follow-up", false).await;
    let (task_id, task) =
        launch_lifecycle_worker(&mut rig, "parent-opencode", "Follow up after completion").await;
    {
        let mut state = llm.lock().unwrap();
        state.read_response = completed_llm_read("done before follow-up");
        state.status_response = json!({ "state": "idle", "reason": "Completed" });
    }
    let _ = rig.sweep().await;
    let gated = rig
        .op(
            "manager.gate_eval",
            json!({ "sessionId": task["sessionId"], "providerId": "substrate:broca" }),
        )
        .await;
    assert_gate_completed_or_already_done(&gated);
    wait_for_task_state(&mut rig, &task_id, "completed").await;
    assert_no_legacy_parent_notice(&mut rig, "parent-opencode", &task_id).await;

    llm.lock().unwrap().status_response = json!({ "state": "idle", "reason": "Completed" });
    let followed = rig
        .op(
            "manager.prompt",
            json!({ "backgroundTaskId": task_id, "prompt": "continue", "idempotencyKey": "follow-up-fixed" }),
        )
        .await;
    assert_eq!(followed["ok"], json!(true), "follow-up routed: {followed}");
    wait_for_llm_send(&llm, "follow-up-fixed").await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn abort_retracts_queued_submission_before_canceling_active_run() {
    let (mut rig, llm, _llm_stop, _aft) = start_llm_mason_rig("llm-runner-abort", false).await;
    // Production Broca declares session.send_status. After a retract answers
    // already_started, core follows the send's receipt to learn which run the
    // queued submission drained into; without it core could learn that only from
    // the run_started event, which can arrive after the cancel.
    llm.lock().unwrap().send_status_capability = true;
    let (task_id, _) = launch_lifecycle_worker(
        &mut rig,
        "parent-opencode",
        "Abort queued worker submission",
    )
    .await;
    let runner_session = format!("alfonso:{task_id}");

    llm.lock().unwrap().drain_queued_on_retract = true;
    let steered = rig.op(
        "manager.prompt",
        json!({ "backgroundTaskId": task_id, "prompt": "queued follow-up", "idempotencyKey": "queued-follow" }),
    ).await;
    assert_eq!(
        steered["ok"],
        json!(true),
        "queued steer accepted: {steered}"
    );
    wait_for_llm_send(&llm, "queued-follow").await;
    let (queued_submission, queued_run) = {
        let state = llm.lock().unwrap();
        let submission = state.send_receipts[&(runner_session.clone(), "queued-follow".into())]
            ["submission_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let run = state.queued_runs_by_submission[&submission].clone();
        (submission, run)
    };

    let cancelled = rig
        .op(
            "manager.cancel",
            json!({ "backgroundTaskId": task_id, "reason": "test" }),
        )
        .await;
    assert_eq!(cancelled["ok"], json!(true), "cancel accepted: {cancelled}");

    let snapshot = llm.lock().unwrap();
    let order = snapshot.order.clone();
    let retracts = snapshot.retracts.clone();
    let cancels = snapshot.cancels.clone();
    let active_run_id = snapshot.active_run_id.clone();
    let started = snapshot
        .started_runs_by_submission
        .get(&queued_submission)
        .cloned();
    // The wire trace of the abort: every call core made on the worker's session, the
    // receipt the fake now answers session.send_status with, and the retract params.
    let trace = format!(
        "order={order:?}; session_calls={:?}; queued-follow receipt={:?}; retract_params={:?}; cancel reply={cancelled}",
        snapshot.session_calls,
        snapshot.send_receipt(&runner_session, "queued-follow"),
        snapshot.retract_params,
    );
    drop(snapshot);
    assert_eq!(
        retracts,
        vec!["queued-follow".to_string()],
        "abort retracts only genuinely queued sends"
    );
    let first_retract = order
        .iter()
        .position(|op| op.starts_with("retract:"))
        .expect("a retract call");
    let first_cancel = order
        .iter()
        .position(|op| op.starts_with("cancel:"))
        .expect("a cancel call");
    assert!(
        first_retract < first_cancel,
        "abort order must retract before cancel: {order:?}"
    );
    assert_eq!(
        started.as_deref(),
        Some(queued_run.as_str()),
        "drain must start the run allocated before cancellation"
    );
    assert!(
        cancels.contains(&queued_run),
        "abort must cancel the actual drained run: {cancels:?}; drained={queued_run:?}; {trace}"
    );
    assert_eq!(active_run_id, None, "drained run must not remain active");
}

/// Losing an admission reply does not cancel the send. Abort must address the
/// queued submission before seeing its receipt. A confirmed retraction prevents
/// that queued turn from running, so only the already-active run needs cancelling.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn abort_targets_a_send_whose_reply_outlived_the_call_bound() {
    let (mut rig, llm, _llm_stop, _aft) =
        start_llm_mason_rig("llm-runner-abort-unknown-send", false).await;
    let (task_id, _) = launch_lifecycle_worker(
        &mut rig,
        "parent-opencode",
        "Abort worker with unknown send outcome",
    )
    .await;
    let initial_send = format!("initial-prompt-{task_id}");
    wait_for_llm_send(&llm, &initial_send).await;

    // Longer than the consumer's 10 s call bound: the steer's reply is lost, the fake
    // engine still admits it afterwards.
    llm.lock().unwrap().send_delay_ms = 11_500;
    let steered = rig
        .op(
            "manager.prompt",
            json!({ "backgroundTaskId": task_id, "prompt": "late steer", "idempotencyKey": "late-steer" }),
        )
        .await;
    assert_eq!(steered["ok"], json!(true), "steer accepted: {steered}");
    // The bound has fired and the module never saw the steer's reply.
    tokio::time::sleep(Duration::from_millis(10_600)).await;
    // The late admission lands queued behind the initial run, which is still active.
    wait_for_llm_send(&llm, "late-steer").await;
    assert!(
        llm.lock()
            .unwrap()
            .queued_send_ids
            .iter()
            .any(|id| id == "late-steer"),
        "the lost steer is queued on the engine before the abort"
    );
    llm.lock().unwrap().send_delay_ms = 0;

    let cancelled = rig
        .op(
            "manager.cancel",
            json!({ "backgroundTaskId": task_id, "reason": "test" }),
        )
        .await;
    assert_eq!(cancelled["ok"], json!(true), "cancel accepted: {cancelled}");
    wait_for_retract_count(&llm, 1).await;
    wait_for_cancel_count(&llm, 1).await;

    let snapshot = llm.lock().unwrap();
    assert!(
        snapshot.retracts.iter().any(|id| id == "late-steer"),
        "abort must retract the send whose reply was lost to the call bound: {:?}",
        snapshot.retracts
    );
    // A retract names only the submission. The pre-receipt target must be the
    // submission the engine allocated for the lost steer.
    let allocated = &snapshot.send_receipts[&(format!("alfonso:{task_id}"), "late-steer".into())]
        ["submission_id"];
    let params = snapshot
        .retract_params
        .iter()
        .find(|params| params["submission_id"] == *allocated)
        .unwrap_or_else(|| {
            panic!(
                "no retract names the lost steer's submission {allocated}: {:?}",
                snapshot.retract_params
            )
        });
    assert!(
        !snapshot.queued_send_ids.iter().any(|id| id == "late-steer"),
        "the engine retracted the lost steer: {:?}",
        snapshot.order
    );
    assert!(
        !snapshot
            .queued_runs_by_submission
            .contains_key(params["submission_id"].as_str().unwrap()),
        "confirmed retraction must discard the allocated queued run"
    );
    assert_eq!(
        snapshot.cancels,
        vec![format!("run-{initial_send}")],
        "abort cancels the active run and no run for the retracted steer: {:?}",
        snapshot.order
    );
    assert!(
        !snapshot.retracts.iter().any(|id| id == &initial_send),
        "the acknowledged initial send stays active, never queued: {:?}",
        snapshot.retracts
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn concurrent_substrate_sends_are_merged_before_abort() {
    let (mut rig, llm, _llm_stop, _aft) =
        start_llm_mason_rig("llm-runner-concurrent-sends", false).await;
    let (task_id, _) = launch_lifecycle_worker(
        &mut rig,
        MANAGEMENT_ROUTE_SESSION,
        "Merge concurrent worker sends",
    )
    .await;
    let request_id = record_unheld_ask(&mut rig, &task_id, "ask_e2e_race", "Which path?").await;
    // The operator answers the worker's ask by its id, as the desktop app does.
    rig.op_as_operator(
        "ask.persist_answer",
        json!({"requestID": request_id, "answer": "Take path A."}),
    )
    .await;
    assert_eq!(
        read_store(&rig)
            .get(&request_id)
            .unwrap()
            .unwrap()
            .answer
            .as_deref(),
        Some("Take path A.")
    );
    let initial_send = format!("initial-prompt-{task_id}");
    llm.lock().unwrap().send_delay_ms = 150;

    let mut prompt_consumer = connect_consumer(&rig.daemon.connection_file).await;
    // The person steers from the operator app, which may prompt any work.
    let prompt_route = common::route_open_with_identity(
        &mut prompt_consumer,
        9_710,
        common::OPERATOR_APP_HARNESS,
        common::ROUTE_SESSION,
    )
    .await;
    let mut sweep_consumer = connect_consumer(&rig.daemon.connection_file).await;
    let sweep_route = route_open(&mut sweep_consumer, &rig.project_root, 9_720).await;
    let (prompted, swept) = tokio::join!(
        work_op(
            &mut prompt_consumer,
            prompt_route,
            9_711,
            "manager.prompt",
            json!({ "backgroundTaskId": task_id, "prompt": "user steer", "idempotencyKey": "user-steer-race" }),
        ),
        work_op(
            &mut sweep_consumer,
            sweep_route,
            9_721,
            "manager.run_sweep",
            json!({}),
        )
    );
    assert_eq!(prompted["ok"], json!(true), "steer accepted: {prompted}");
    assert_eq!(swept["ok"], json!(true), "sweep accepted: {swept}");
    wait_for_llm_send(&llm, "user-steer-race").await;
    // The answer is an inbox item. This runner advertises neither steer nor
    // delivery_order, so the inbox never sends it into the running turn and
    // never queues it (no Queue fallback): it waits for the next idle_start.
    // That such an answer goes out exactly once with the follow-up launch is
    // it::inbox_follow_up::a_running_worker_without_steer_keeps_its_items_for_the_next_follow_up_launch.
    rig.sweep().await;
    assert!(
        wait_for_llm_sends_containing(&llm, "Take path A.", 1)
            .await
            .is_empty(),
        "no send carries the answer while the runner offers no ordered mode"
    );
    let cancelled = rig
        .op(
            "manager.cancel",
            json!({ "backgroundTaskId": task_id, "reason": "test" }),
        )
        .await;
    assert_eq!(cancelled["ok"], json!(true), "cancel accepted: {cancelled}");

    let snapshot = llm.lock().unwrap();
    assert!(
        snapshot.retracts.iter().any(|id| id == "user-steer-race"),
        "abort should retract the user steer: {:?}",
        snapshot.retracts
    );
    assert!(
        !snapshot
            .sends
            .iter()
            .any(|send| send["prompt"].to_string().contains("Take path A.")),
        "the answer was never sent"
    );
    assert!(
        !snapshot.retracts.iter().any(|id| id == &initial_send),
        "active initial send must not be recorded as queued: {:?}",
        snapshot.retracts
    );
    assert!(
        snapshot
            .cancels
            .iter()
            .any(|id| id == &format!("run-{initial_send}")),
        "abort should cancel the active run: {:?}",
        snapshot.cancels
    );
    drop(snapshot);
    // The cancel ends the task for good, so the waiting answer retires as
    // target_terminal in that transition and is never sent.
    let (state, reason): (String, Option<String>) = Connection::open(rig.core_store_path())
        .unwrap()
        .query_row(
            "SELECT state, retired_reason FROM inbox_item WHERE family='parent_answer_to_worker'
               AND json_extract(source_json,'$.key')=?1",
            [&request_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        (state.as_str(), reason.as_deref()),
        ("retired", Some("target_terminal"))
    );
    rig.sweep().await;
    assert!(
        wait_for_llm_sends_containing(&llm, "Take path A.", 1)
            .await
            .is_empty(),
        "the retired answer is never sent"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn recovery_keeps_substrate_owner_and_sweeps_do_not_rehome_it() {
    let (mut rig, _llm, _llm_stop, _aft) = start_llm_mason_rig("llm-runner-recovery", false).await;
    let (task_id, task) = launch_lifecycle_worker(
        &mut rig,
        "parent-opencode",
        "Keep original worker substrate",
    )
    .await;
    assert_eq!(task["ownerProviderId"], json!("substrate:broca"));

    let swept = rig.sweep().await;
    assert_eq!(swept["ok"], json!(true), "sweep accepted: {swept}");
    let recovered = rig
        .op("manager.get_task", json!({ "backgroundTaskId": task_id }))
        .await;
    assert_eq!(recovered["substrate"], json!("broca"));
    assert_eq!(recovered["ownerProviderId"], json!("substrate:broca"));
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn agent_switching_follow_up_is_refused_for_llm_runner_tasks() {
    let (mut rig, llm, _llm_stop, _aft) =
        start_llm_mason_rig("llm-runner-agent-switch", false).await;
    let (task_id, task) =
        launch_lifecycle_worker(&mut rig, "parent-opencode", "Refuse worker role switch").await;
    llm.lock().unwrap().read_response = completed_llm_read("done");
    llm.lock().unwrap().status_response = json!({ "state": "idle", "reason": "Completed" });
    let _ = rig.sweep().await;
    let _ = rig
        .op(
            "manager.gate_eval",
            json!({ "sessionId": task["sessionId"], "providerId": "substrate:broca" }),
        )
        .await;

    let refused = rig
        .op(
            "manager.prompt",
            json!({ "backgroundTaskId": task_id, "prompt": "again", "agent": "explore" }),
        )
        .await;
    assert_eq!(refused["ok"], json!(false));
    assert_eq!(refused["code"], json!("agent_switch_unsupported"));
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn work_show_returns_partial_header_when_broca_transcript_exceeds_budget() {
    let (mut rig, llm, _llm_stop, _aft) =
        start_llm_mason_rig("work-show-slow-transcript", false).await;
    let (task_id, task) =
        launch_lifecycle_worker(&mut rig, "parent-opencode", "Worker with slow transcript").await;
    let session = task["sessionId"]
        .as_str()
        .expect("worker session")
        .to_string();
    let value = json!({
        "item": {"id": "wi_show_slow_broca", "title": "slow Broca transcript", "status": "open"},
        "executions": [{"backgroundTaskId": task_id, "sessionId": session, "state": "running"}]
    });
    {
        let mut state = llm.lock().unwrap();
        state.read_response = completed_llm_read("visible fast transcript");
        state.read_requests.clear();
    }
    let fast = rig.op("work.render_show", json!({"value": value, "transcript": 8, "now_ms": chrono::Utc::now().timestamp_millis()})).await;
    assert!(
        fast["rendered_text"]
            .as_str()
            .unwrap()
            .contains("visible fast transcript"),
        "{fast}"
    );
    {
        let mut state = llm.lock().unwrap();
        state.read_page_after_read_delay_ms = 4_000;
        state.read_requests.clear();
    }
    let started = Instant::now();
    let partial = rig.op("work.render_show", json!({"value": value, "transcript": 8, "now_ms": chrono::Utc::now().timestamp_millis()})).await;
    let elapsed = started.elapsed();
    let text = partial["rendered_text"].as_str().unwrap();
    assert!(text.contains("wi_show_slow_broca"), "{text}");
    assert!(
        text.contains("transcript unavailable: host transcript read exceeded 2s"),
        "{text}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "slow show took {elapsed:?}: {text}"
    );
    assert!(
        llm.lock()
            .unwrap()
            .read_requests
            .iter()
            .any(|request| request["limit"] == 8),
        "the delayed Broca dependency must actually have been reached"
    );
}

fn newer_writer_fixture() -> Value {
    serde_json::from_slice(include_bytes!("../fixtures/wal_newer_writer.json")).unwrap()
}

const NEWER_WRITER_REASON: &str = "Broca can't open this session: it was written by a newer Broca that needs probe-unknown/v1; the session can't continue on this Broca build";

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
/// A session written by a newer Broca is refused with the named reason and is
/// never retried, on each path that can meet it: a head's one-shot send, a
/// worker's `run.status` poll and a worker's stream subscription. The three run
/// on one rig: the head case first, because it refuses every `session.send` and
/// checks the rig's whole call list; the worker cases filter by their session.
async fn broca_wal_newer_writer_is_refused_with_the_named_reason_and_not_retried() {
    let (mut rig, llm, _stop, _aft) = start_llm_mason_rig("broca-newer-writer", false).await;
    // A head's one-shot send.
    {
        wait_for_llm_runner(&rig).await;
        let before = llm.lock().unwrap().session_calls.len();
        llm.lock()
            .unwrap()
            .session_method_errors
            .insert(("*".into(), "session.send".into()), newer_writer_fixture());
        let (_consumer, mut subscription) =
            open_llm_oneshot(&rig, "newer writer", "mock", "m-test").await;
        let event = recv_oneshot(&mut subscription).await;
        assert_eq!(event["error"]["code"], "wal_newer_writer");
        assert_eq!(event["error"]["message"], NEWER_WRITER_REASON);
        let state = llm.lock().unwrap();
        let methods: Vec<_> = state.session_calls[before..]
            .iter()
            .map(|(_, method)| method.as_str())
            .collect();
        assert!(
            matches!(
                methods.as_slice(),
                ["session.send"] | ["role.describe", "session.send"]
            ),
            "a refused send starts no session reads or retries: {methods:?}"
        );
    }
    llm.lock()
        .unwrap()
        .session_method_errors
        .remove(&("*".to_string(), "session.send".to_string()));
    // A worker's run.status poll.
    {
        let (id, _) = launch_lifecycle_worker(
            &mut rig,
            "parent-opencode",
            "Refuse a newer worker WAL on status",
        )
        .await;
        let id = id.as_str();
        let wire_session = format!("alfonso:{id}");
        wait_for_llm_subscription(&llm, 1).await;
        llm.lock().unwrap().session_method_errors.insert(
            (wire_session.clone(), "run.status".into()),
            newer_writer_fixture(),
        );
        rig.sweep().await;
        let state = wait_for_task_state(&mut rig, id, "error").await;
        assert_eq!(state["terminalReason"], "wal_newer_writer");
        let last_error: String = Connection::open(rig.core_store_path())
            .unwrap()
            .query_row(
                "SELECT last_error FROM manager_task WHERE background_task_id = ?1",
                [id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(last_error, NEWER_WRITER_REASON);
        let calls = llm
            .lock()
            .unwrap()
            .session_calls
            .iter()
            .filter(|(session, _)| session == &wire_session)
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(calls.last().unwrap().1, "run.status");
        assert_eq!(
            calls
                .iter()
                .filter(|(_, method)| method == "run.status")
                .count(),
            1
        );
        assert!(!calls
            .iter()
            .any(|(_, method)| method == "run.cancel" || method == "session.retract"));
        for _ in 0..3 {
            rig.sweep().await;
        }
        assert_eq!(
            llm.lock()
                .unwrap()
                .session_calls
                .iter()
                .filter(|(session, _)| session == &wire_session)
                .cloned()
                .collect::<Vec<_>>(),
            calls
        );
    }
    // A worker's stream subscription.
    {
        llm.lock().unwrap().session_method_errors.insert(
            ("*".to_string(), "session.subscribe".into()),
            newer_writer_fixture(),
        );
        let reply = request_lifecycle_worker(
            &mut rig,
            "parent-opencode",
            "Refuse a newer worker WAL on subscription",
        )
        .await;
        let launch = common::head_runner::WorkLaunch::from_tool_reply(reply);
        let id = launch.task_id.as_str();
        let wire_session = format!("alfonso:{id}");
        let db = Connection::open(rig.core_store_path()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let state: Option<String> = db
                .query_row(
                    "SELECT substrate_run_json FROM manager_task WHERE background_task_id = ?1",
                    [id],
                    |row| row.get(0),
                )
                .unwrap();
            if state
                .as_deref()
                .is_some_and(|json| json.contains("wal_newer_writer"))
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "subscribe close refusal was not recorded"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        rig.sweep().await;
        let state = wait_for_task_state(&mut rig, id, "error").await;
        assert_eq!(state["terminalReason"], "wal_newer_writer");
        let last_error: String = Connection::open(rig.core_store_path())
            .unwrap()
            .query_row(
                "SELECT last_error FROM manager_task WHERE background_task_id = ?1",
                [id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(last_error, NEWER_WRITER_REASON);
        let calls = llm
            .lock()
            .unwrap()
            .session_calls
            .iter()
            .filter(|(session, _)| session == &wire_session)
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(
            calls
                .iter()
                .filter(|(_, method)| method == "session.subscribe")
                .count(),
            1
        );
        assert!(!calls
            .iter()
            .any(|(_, method)| method == "run.cancel" || method == "session.retract"));
        for _ in 0..3 {
            rig.sweep().await;
        }
        assert_eq!(
            llm.lock()
                .unwrap()
                .session_calls
                .iter()
                .filter(|(session, _)| session == &wire_session)
                .cloned()
                .collect::<Vec<_>>(),
            calls
        );
    }
}

async fn broca_scope_adoption_bind_and_send_refusals_have_identical_task_outcomes_case(bind: bool) {
    let (mut rig, llm, _stop, _aft) = start_llm_mason_rig(
        if bind {
            "scope-adoption-bind"
        } else {
            "scope-adoption-send"
        },
        false,
    )
    .await;
    let refusal =
        include_bytes!("../fixtures/scope_adoption_refused.no_recorded_principal.json").to_vec();
    if bind {
        llm.lock().unwrap().bind_refusal = Some(refusal);
    } else {
        llm.lock().unwrap().send_refusal_bytes = Some(refusal);
    }
    let title = "Refused scope adoption";
    let reply = request_lifecycle_worker(&mut rig, "parent-opencode", title).await;
    assert_named_launch_refusal(&reply, "scope_adoption_refused");
    let task_id = recorded_launch_id(&rig, title);
    let task = wait_for_task_state(&mut rig, &task_id, "error").await;
    assert_eq!(
        task["terminalReason"], "scope_adoption_refused",
        "bind={bind}: {task}"
    );
    let db = Connection::open(rig.core_store_path()).unwrap();
    let reason: String = db
        .query_row(
            "SELECT last_error FROM manager_task WHERE background_task_id=?1",
            [&task_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        reason,
        "Broca refused to adopt this session: no_recorded_principal; relaunch with work run"
    );
    let abort_count: i64 = db.query_row("SELECT count(*) FROM effect_intent WHERE effect_id LIKE 'broca-scope-adoption-refused-%' AND effect_type = 'abort_session'", [], |r| r.get(0)).unwrap();
    assert_eq!(abort_count, 1);
    assert_eq!(llm.lock().unwrap().send_attempts.len(), usize::from(!bind));
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_scope_adoption_bind_and_send_refusals_have_identical_task_outcomes_send() {
    broca_scope_adoption_bind_and_send_refusals_have_identical_task_outcomes_case(false).await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_scope_adoption_bind_and_send_refusals_have_identical_task_outcomes_bind() {
    broca_scope_adoption_bind_and_send_refusals_have_identical_task_outcomes_case(true).await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_scope_freeze_busy_wire_retry_preserves_worker_send() {
    let (mut rig, llm, _stop, _aft) = start_llm_mason_rig("scope-freeze-retry", false).await;
    llm.lock()
        .unwrap()
        .send_refusals
        .push_back(include_bytes!("../fixtures/scope_freeze_busy.queue_nonempty.json").to_vec());
    launch_lifecycle_worker(
        &mut rig,
        "parent-opencode",
        "Retry a busy worker scope freeze",
    )
    .await;
    let state = llm.lock().unwrap();
    assert_eq!(state.send_attempts.len(), 2);
    assert_eq!(state.send_attempts[0], state.send_attempts[1]);
    assert_eq!(state.sends.len(), 1);
    assert!(state.cancels.is_empty());
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_scope_owner_mismatch_wire_terminates_without_cancel() {
    let (mut rig, llm, _stop, _aft) = start_llm_mason_rig("scope-owner-mismatch", false).await;
    llm.lock().unwrap().send_refusal_bytes =
        Some(include_bytes!("../fixtures/scope_owner_mismatch.scoped.json").to_vec());
    let title = "Refused worker scope owner";
    let reply = request_lifecycle_worker(&mut rig, "parent-opencode", title).await;
    // A launch that outlasts its reply budget answers `starting` and finishes in the
    // background (the launch contract); the refusal then shows only on the task. Within
    // the budget the reply itself carries it.
    let text = reply["content"][0]["text"].as_str().unwrap();
    if !text.lines().any(|line| line == "Status: pending") {
        assert_named_launch_refusal(&reply, "scope_owner_mismatch");
    }
    let task_id = recorded_launch_id(&rig, title);
    let task = wait_for_task_state(&mut rig, &task_id, "error").await;
    assert_eq!(task["terminalReason"], "scope_owner_mismatch");
    let state = llm.lock().unwrap();
    assert_eq!(state.send_attempts.len(), 1);
    assert!(!state
        .session_calls
        .iter()
        .any(|(_, method)| method == "run.cancel" || method == "session.retract"));
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_run_paused_wire_refusal_fails_without_an_auth_wait() {
    // Non-auth pauses now hold the refused text; only an unrecoverable auth wait fails.
    for reason in ["auth_required"] {
        let (mut rig, llm, _stop, _aft) =
            start_llm_mason_rig(&format!("run-paused-{reason}"), false).await;
        let mut body: Value =
            serde_json::from_slice(include_bytes!("../fixtures/run_paused.json")).unwrap();
        body["detail"]["reason"] = json!(reason);
        llm.lock().unwrap().send_refusal_bytes = Some(serde_json::to_vec(&body).unwrap());
        let title = "Terminal worker pause refusal";
        let reply = request_lifecycle_worker(&mut rig, "parent-opencode", title).await;
        assert_named_launch_refusal(&reply, "run_paused");
        let task_id = recorded_launch_id(&rig, title);
        let task = wait_for_task_state(&mut rig, &task_id, "error").await;
        assert_eq!(task["terminalReason"], "run_paused", "{task}");
        let state = llm.lock().unwrap();
        assert_eq!(
            state.send_attempts.len(),
            1,
            "a pause refusal is never blindly retried"
        );
        assert!(state.sends.is_empty(), "a refused message is not delivered");
    }
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_restart_pause_preserves_the_run_without_resend_or_cancel() {
    let (mut rig, llm, _stop, _aft) = start_llm_mason_rig("broca-restart-pause", false).await;
    let (task_id, _) =
        launch_lifecycle_worker(&mut rig, "parent-opencode", "Preserve a restart-paused run").await;
    let original = llm.lock().unwrap().sends[0].clone();
    // broca 58a2f4d5.
    let restart: Value =
        serde_json::from_slice(include_bytes!("../fixtures/run_status.paused_restart.json"))
            .unwrap();
    llm.lock().unwrap().status_response = restart;
    let _ = rig.sweep().await;
    let _ = rig.sweep().await;
    let db = Connection::open(rig.core_store_path()).unwrap();
    let state: String = db
        .query_row(
            "SELECT task_state FROM manager_task WHERE background_task_id=?1",
            [&task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(state, "running");
    let actions: i64 = db.query_row("SELECT count(*) FROM effect_intent WHERE task_id=?1 AND (effect_type='abort_session' OR effect_id LIKE 'broca-stall-%' OR effect_id LIKE 'substrate-wait-%')", [&task_id], |row| row.get(0)).unwrap();
    assert_eq!(actions, 0);
    let state = llm.lock().unwrap();
    assert_eq!(state.sends, vec![original]);
    assert!(state.cancels.is_empty());
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_auth_paused_nudge_is_held_until_a_fresh_unpaused_poll() {
    let (mut rig, llm, _stop, _aft) = start_llm_mason_rig("held-auth-nudge", false).await;
    let (task_id, _) = launch_lifecycle_worker(
        &mut rig,
        "parent-opencode",
        "Hold a nudge through auth pause",
    )
    .await;
    let original = llm.lock().unwrap().sends[0].clone();
    {
        let mut s = llm.lock().unwrap();
        s.auth_paused_send = Some(original.clone());
        s.status_response =
            json!({"state": "paused", "reason": "auth_required", "run_id": s.active_run_id});
    }
    let db = Connection::open(rig.core_store_path()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let _ = rig.sweep().await;
        let progress: Option<String> = db
            .query_row(
                "SELECT progress_json FROM manager_task WHERE background_task_id=?1",
                [&task_id],
                |row| row.get(0),
            )
            .unwrap();
        if progress
            .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
            .is_some_and(|value| value["substrateWait"]["on"] == "auth_required")
        {
            break;
        }
        assert!(Instant::now() < deadline, "auth pause was not observed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    db.execute("UPDATE manager_task SET progress_json=json_set(progress_json, '$.substrateWait.since', ?2) WHERE background_task_id=?1", params![task_id, chrono::Utc::now().timestamp_millis() - 61_000]).unwrap();
    let reply = rig.op("manager.prompt", json!({"backgroundTaskId": task_id, "prompt": "held text", "idempotencyKey": "held-auth-nudge"})).await;
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["code"], "paused_auth_required", "{reply}");
    assert!(reply["error"].as_str().unwrap().contains("NOT delivered"));
    assert_eq!(
        llm.lock().unwrap().send_attempts.len(),
        2,
        "the backoff resend must reach the real consumer wire, not merely report success"
    );
    assert!(
        llm.lock()
            .unwrap()
            .sends
            .iter()
            .all(|send| *send == original),
        "only the original paused send may be resumed"
    );
    let _ = rig.sweep().await;
    assert!(!llm
        .lock()
        .unwrap()
        .sends
        .iter()
        .any(|send| send["send_id"] == "held-auth-nudge"));
    {
        let mut s = llm.lock().unwrap();
        s.auth_paused_send = None;
        s.status_response = json!({"state": "active", "run_id": s.active_run_id});
    }
    let _ = rig.sweep().await;
    wait_for_llm_send(&llm, "held-auth-nudge").await;
    let _ = rig.sweep().await;
    let sends = llm.lock().unwrap().sends.clone();
    let nudges = sends
        .iter()
        .filter(|send| send["send_id"] == "held-auth-nudge")
        .collect::<Vec<_>>();
    assert_eq!(nudges.len(), 1);
    assert_eq!(nudges[0]["prompt"], "held text");
    assert!(
        sends.iter().all(|send| send.get("delivery").is_none()),
        "core does not enable send modes yet"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_legacy_auth_interrupt_is_not_looped_after_a_refused_admission() {
    let (mut rig, llm, _stop, _aft) = start_llm_mason_rig("legacy-auth-once", false).await;
    let (task_id, _) =
        launch_lifecycle_worker(&mut rig, "parent-opencode", "Refused legacy auth recovery").await;
    let old_run = llm.lock().unwrap().active_run_id.clone().unwrap();
    let db = Connection::open(rig.core_store_path()).unwrap();
    db.execute("UPDATE manager_task SET substrate_run_json=json_remove(substrate_run_json, '$.run_sends') WHERE background_task_id=?1", [&task_id]).unwrap();
    {
        let mut s = llm.lock().unwrap();
        s.status_response =
            json!({"state": "paused", "reason": "auth_required", "run_id": old_run});
        s.send_refusal_bytes = Some(serde_json::to_vec(&json!({"code": "run_paused", "message": "credential still unavailable", "detail": {"run_id": old_run, "reason": "auth_required"}})).unwrap());
    }
    let before = llm.lock().unwrap().send_attempts.len();
    for _ in 0..4 {
        rig.sweep().await;
    }
    let s = llm.lock().unwrap();
    assert_eq!(
        s.send_attempts.len(),
        before + 1,
        "a refused or ambiguous recovery is still claimed once, never looped"
    );
    assert_eq!(s.send_attempts.last().unwrap()["delivery"], "interrupt");
    assert!(s.send_attempts.last().unwrap()["send_id"]
        .as_str()
        .unwrap()
        .starts_with("broca-auth-recovery-"));
    drop(s);
    let state = wait_for_run_state(&mut rig, &task_id, |state| {
        state["auth_pause_recoveries"][&old_run].is_object()
    })
    .await;
    assert_eq!(state["latest_run_id"], old_run);
}

async fn broca_legacy_auth_pause_recovers_once_by_interrupt_with_frozen_variant_case(
    pending: bool,
) {
    let (mut rig, llm, _stop, _aft) =
        start_llm_mason_rig(&format!("legacy-auth-interrupt-{pending}"), true).await;
    llm.lock().unwrap().send_delivery_capability = true;
    let (task_id, task) =
        launch_lifecycle_worker(&mut rig, "parent-opencode", "Recover a frozen auth variant").await;
    let worktree: Value = serde_json::from_str(task["worktreeJson"].as_str().unwrap()).unwrap();
    let workdir = std::fs::canonicalize(worktree["path"].as_str().unwrap()).unwrap();
    let original = llm.lock().unwrap().sends[0].clone();
    let old_run = llm.lock().unwrap().active_run_id.clone().unwrap();
    rig.op("manager.prompt", json!({"backgroundTaskId": task_id, "prompt": "joined work prompt", "idempotencyKey": "legacy-joined-steer"})).await;
    wait_for_llm_send(&llm, "legacy-joined-steer").await;
    let db = Connection::open(rig.core_store_path()).unwrap();
    db.execute("UPDATE manager_task SET substrate_run_json=json_remove(json_set(substrate_run_json, '$.session_send_frame.repeated.model.variant', 'xhigh'), '$.run_sends'), model_json=?1, progress_json=?2 WHERE background_task_id=?3", params![
     json!({"providerID": "mock", "modelID": "m-test", "variant": "low"}).to_string(),
     json!({"substrateWait": {"on": "auth_required", "since": chrono::Utc::now().timestamp_millis() - 120_000, "resendAttempts": 10}, "brocaInterruptResume": {"count": 2}}).to_string(),
     task_id,
]).unwrap();
    {
        let mut s = llm.lock().unwrap();
        s.auth_paused_send = Some(original);
        s.force_next_send_pending = pending;
        s.status_response =
            json!({"state": "paused", "reason": "auth_required", "run_id": old_run});
    }
    let before = llm.lock().unwrap().send_attempts.len();
    rig.sweep().await;
    let send_id = format!("broca-auth-recovery-{task_id}-{old_run}");
    let recovery = wait_for_llm_send(&llm, &send_id).await;
    if pending {
        // A pending admission that starts a run is announced on the bus, as Broca does.
        let started = format!("run-{send_id}");
        publish_run_event(&mut rig, &task_id, "run.started", &started, json!({})).await;
    }
    assert_eq!(recovery["delivery"], "interrupt");
    assert_eq!(
        recovery["model"]["variant"], "xhigh",
        "use the frozen frame, not the task's changed model pin"
    );
    assert_eq!(recovery["prompt"], "Continue the task from where you stopped; your last provider call failed on an expired credential, which is now refreshed.");
    for _ in 0..3 {
        rig.sweep().await;
    }
    let s = llm.lock().unwrap();
    assert_eq!(
        s.send_attempts[before..]
            .iter()
            .filter(|send| send["send_id"] == send_id)
            .count(),
        1,
        "one fresh interrupt admission, never looped"
    );
    assert!(
        s.send_attempts[before..]
            .iter()
            .all(|send| send["send_id"] == send_id
                || send["send_id"] == "broca-undelivered-steer-legacy-joined-steer"),
        "only the recovery and main's queued replay of the unconsumed joined steer may be sent"
    );
    assert_eq!(
        s.send_routes.last().unwrap(),
        &(workdir, format!("alfonso:{task_id}"))
    );
    assert_eq!(s.status_responses_by_run[&old_run]["reason"], "cancelled");
    drop(s);
    // Production records the recovery before it sends and the new run only when the
    // interrupt's reply (or, for a pending admission, its started run) is known, so
    // wait for the new run itself rather than for the recovery record.
    let deadline = Instant::now() + Duration::from_secs(10);
    let state = loop {
        let state = read_run_state(&mut rig, &task_id).await;
        if state["auth_pause_recoveries"][&old_run]["send_id"] == send_id
            && state["latest_run_id"]
                .as_str()
                .is_some_and(|run| run != old_run)
        {
            break state;
        }
        assert!(
            Instant::now() < deadline,
            "the interrupt's new run was never recorded: {state}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        rig.sweep().await;
    };
    assert_ne!(state["latest_run_id"], old_run);
    let progress: String = db
        .query_row(
            "SELECT progress_json FROM manager_task WHERE background_task_id=?1",
            [&task_id],
            |row| row.get(0),
        )
        .unwrap();
    let progress: Value = serde_json::from_str(&progress).unwrap();
    assert!(progress.get("substrateWait").is_none());
    assert!(progress.get("substrateWaitResumed").is_none());
    assert!(progress.get("brocaStall").is_none(), "{progress}");
    assert_eq!(
        progress["brocaInterruptResume"]["count"], 2,
        "auth recovery never consumes the worker's resume budget"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_legacy_auth_pause_recovers_once_by_interrupt_with_frozen_variant_settled() {
    broca_legacy_auth_pause_recovers_once_by_interrupt_with_frozen_variant_case(false).await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_legacy_auth_pause_recovers_once_by_interrupt_with_frozen_variant_pending() {
    broca_legacy_auth_pause_recovers_once_by_interrupt_with_frozen_variant_case(true).await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_auth_pause_replays_ask_admission_not_joined_steer_and_releases_work_prompt() {
    let (mut rig, llm, _stop, _aft) = start_llm_mason_rig("auth-ask-admission", true).await;
    llm.lock().unwrap().send_delivery_capability = true;
    let (task_id, task) = launch_lifecycle_worker(
        &mut rig,
        MANAGEMENT_ROUTE_SESSION,
        "Replay the worker's admitting ask answer",
    )
    .await;
    let task_id = task_id.as_str();
    let runner_session = format!("alfonso:{task_id}");
    let worktree: Value = serde_json::from_str(task["worktreeJson"].as_str().unwrap()).unwrap();
    let workdir = std::fs::canonicalize(worktree["path"].as_str().unwrap()).unwrap();
    let request_id = record_unheld_ask(&mut rig, task_id, "auth-admission-ask", "Proceed?").await;
    {
        let mut s = llm.lock().unwrap();
        s.active_runs_by_session.clear();
        s.active_run_id = None;
        s.status_response = json!({"state": "idle"});
    }
    // The operator answers the worker's ask by its id, as the desktop app does.
    rig.op_as_operator(
        "ask.persist_answer",
        json!({"requestID": request_id, "answer": "Continue with the consent slice."}),
    )
    .await;
    assert_eq!(
        read_store(&rig)
            .get(&request_id)
            .unwrap()
            .unwrap()
            .answer
            .as_deref(),
        Some("Continue with the consent slice.")
    );
    rig.sweep().await;
    // The answer is one inbox send. Core still holds the task as running, so
    // the inbox steers it in the mode the runner advertises (the ordered
    // delivery list, or the legacy "steer" value), never a queued send. Every
    // inbox request is built with the task's admission settings, so on an idle
    // runner the steer still starts a full turn. Like every inbox item, the
    // answer travels inside core's item wrapper, not as bare text.
    let answer_sends =
        wait_for_llm_sends_containing(&llm, "Continue with the consent slice.", 1).await;
    assert_eq!(answer_sends.len(), 1, "the answer is sent once");
    let original = answer_sends[0].clone();
    assert!(
        original["send_id"]
            .as_str()
            .is_some_and(|id| id.starts_with("inbox-")),
        "the answer is an inbox attempt: {original}"
    );
    assert!(
        original["delivery"] == json!("steer")
            || original["delivery"]
                .as_array()
                .and_then(|modes| modes.first())
                .is_some_and(|mode| mode == "steer"),
        "the idle answer is the claimed steer, carrying the task's settings: {original}"
    );
    let prompt = original["prompt"].as_str().unwrap_or_default();
    assert!(
        prompt.starts_with("<system-reminder>\n")
            && prompt.contains("Continue with the consent slice."),
        "the answer is wrapped as an inbox notice: {original}"
    );
    assert_eq!(
        original["model"],
        json!({"provider": "mock", "model": "m-test"})
    );
    let run = llm.lock().unwrap().active_run_id.clone().unwrap();
    llm.lock().unwrap().status_response = json!({"state": "active", "run_id": run});
    let reply = rig.op("manager.prompt", json!({"backgroundTaskId": task_id, "prompt": "steer that joins the ask run", "idempotencyKey": "joined-work-prompt"})).await;
    assert_eq!(reply["ok"], true, "{reply}");
    wait_for_llm_send(&llm, "joined-work-prompt").await;
    {
        let mut s = llm.lock().unwrap();
        s.auth_paused_send = Some(original.clone());
        s.status_response = json!({"state": "paused", "reason": "auth_required", "run_id": run});
    }
    // Broca announces the pause on the bus; that event is what makes core reread the
    // run's status for a quiet worker.
    publish_run_event(
        &mut rig,
        task_id,
        "run.paused",
        &run,
        json!({"pause_reason": "auth_required"}),
    )
    .await;
    rig.sweep().await;
    let db = Connection::open(rig.core_store_path()).unwrap();
    // The event is consumed asynchronously; wait until the reread recorded the pause
    // and finished observing it. Core records the wait first, then tells the parent
    // and records `parentNotifiedAt` by rewriting the whole wait from its own copy.
    // Backdating `since` between those two writes is lost: the second write puts
    // the original `since` back, the wait is not due when the prompt below observes
    // it, and nothing is resent.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let progress: Option<String> = db
            .query_row(
                "SELECT progress_json FROM manager_task WHERE background_task_id=?1",
                [task_id],
                |row| row.get(0),
            )
            .unwrap();
        if progress
            .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
            .is_some_and(|progress| {
                progress["substrateWait"]["on"] == "auth_required"
                    && progress["substrateWait"]["parentNotifiedAt"].is_i64()
            })
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the auth pause was never recorded and told to the parent"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        rig.sweep().await;
    }
    // Count from before the backdate: until then no resend is due. From then on
    // `manager.prompt` replays the admitting send itself and awaits it, but the slow
    // status sweep or a status reread woken by a run event can also observe the
    // backdated wait and replay the same recorded send, before or alongside the
    // prompt. So the attempts after this point are identified by their content,
    // never by how many there are or which came last.
    let before = llm.lock().unwrap().send_attempts.len();
    // Edit the row as a concurrent writer would, bumping `row_version`: core writes
    // progress by compare-and-set on that version, so a write core prepared from
    // the row before this edit (the stall episode's `notified` flag, for one) must
    // lose and be redone on the edited row. Without the bump it lands and puts the
    // old `since` back.
    db.execute("UPDATE manager_task SET progress_json=json_set(progress_json, '$.substrateWait.since', ?1), row_version=row_version+1 WHERE background_task_id=?2", params![chrono::Utc::now().timestamp_millis() - 61_000, task_id]).unwrap();
    db.execute(
        "UPDATE manager_task SET parent_directory=?1, row_version=row_version+1 WHERE background_task_id=?2",
        params![rig.project_root
            .join("moved-parent")
            .to_string_lossy()
            .as_ref(), task_id],
    )
    .unwrap();
    let held = rig.op("manager.prompt", json!({"backgroundTaskId": task_id, "prompt": "held work survives recovery", "idempotencyKey": "held-ask-work-prompt"})).await;
    assert_eq!(held["code"], "paused_auth_required", "{held}");
    // A replay started by another observer is not awaited by the prompt; wait for
    // the first one to reach the wire.
    let deadline = Instant::now() + Duration::from_secs(10);
    while llm.lock().unwrap().send_attempts.len() == before {
        assert!(
            Instant::now() < deadline,
            "backoff must actually write a resend to the wire"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    {
        let s = llm.lock().unwrap();
        let resends = &s.send_attempts[before..];
        assert!(
            !resends.is_empty(),
            "backoff must actually write a resend to the wire"
        );
        for resend in resends {
            assert_eq!(
                serde_json::to_vec(resend).unwrap(),
                serde_json::to_vec(&original).unwrap(),
                "replay the ask answer exactly, never the joined work prompt"
            );
        }
        assert!(
            s.session_calls
                .iter()
                .filter(|(_, method)| method == "session.send")
                .all(|(session, _)| session == &runner_session),
            "resend must use the worker's bound session"
        );
        // `send_routes` is appended with `send_attempts`, one entry per attempt.
        for route in &s.send_routes[before..] {
            assert_eq!(
                route,
                &(workdir.clone(), runner_session.clone()),
                "replay uses the admitting route root, not the moved task directory"
            );
        }
        assert!(!s
            .sends
            .iter()
            .any(|send| send["send_id"] == "held-ask-work-prompt"));
    }
    db.execute(
        "UPDATE manager_task SET parent_directory=?1 WHERE background_task_id=?2",
        [rig.project_root.to_string_lossy().as_ref(), task_id],
    )
    .unwrap();
    {
        let mut s = llm.lock().unwrap();
        s.auth_paused_send = None;
        s.status_response = json!({"state": "active", "run_id": run});
        // A stale per-run pause must not override the current session's active status.
        s.status_responses_by_run.insert(
            run.clone(),
            json!({"state": "paused", "reason": "auth_required", "run_id": run}),
        );
    }
    rig.sweep().await;
    let delivered = wait_for_llm_send(&llm, "held-ask-work-prompt").await;
    assert_eq!(delivered["prompt"], "held work survives recovery");
    rig.sweep().await;
    assert_eq!(
        llm.lock()
            .unwrap()
            .sends
            .iter()
            .filter(|send| send["send_id"] == "held-ask-work-prompt")
            .count(),
        1
    );
    let state = wait_for_run_state(&mut rig, task_id, |state| {
        state["held_sends"]
            .as_array()
            .is_none_or(|held| held.is_empty())
    })
    .await;
    assert_eq!(state["latest_run_id"], run);
    let progress: String = db
        .query_row(
            "SELECT progress_json FROM manager_task WHERE background_task_id=?1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        serde_json::from_str::<Value>(&progress)
            .unwrap()
            .get("substrateWait")
            .is_none(),
        "active status clears the pause"
    );
}

/// Read run state through Core so the task record includes the latest run
/// observations, which are stored separately from its other fields.
async fn read_run_state(rig: &mut Rig, task_id: &str) -> Value {
    let task = rig
        .op("manager.get_task", json!({ "backgroundTaskId": task_id }))
        .await;
    task["substrateRunJson"]
        .as_str()
        .map(|raw| serde_json::from_str(raw).expect("the task contains valid run state"))
        .unwrap_or(Value::Null)
}

/// Poll the task's hydrated Broca run state until the `ready` predicate holds
/// for it, and return that state; fails after five seconds.
async fn wait_for_run_state(rig: &mut Rig, task_id: &str, ready: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let state = read_run_state(rig, task_id).await;
        if ready(&state) {
            return state;
        }
        assert!(
            Instant::now() < deadline,
            "run state never matched: {state}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn lists(state: &Value, field: &str, id: &str) -> bool {
    state[field]
        .as_array()
        .is_some_and(|ids| ids.iter().any(|value| value == id))
}

/// Sequence numbers for the fake Broca's run events; each must be new so the bus
/// never drops one as a duplicate.
static RUN_EVENT_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Publish one Broca run lifecycle event (`run.paused`, `run.ended`,
/// `run.steer_consumed`) for a task's session on the rig's bus, the way Broca's
/// publisher does: an empty payload whose headers carry the event key, the body's
/// digest, and the event's kind, run, session, epoch and sequence. Core's attached
/// run-event consumer reads only these headers and then rereads the worker's
/// `run.status`, so a test changes the fake's status reply first and then publishes.
/// Without an event, a quiet worker's status is reread only after the event-silence
/// bound, as in production.
pub(super) async fn publish_run_event(
    rig: &mut Rig,
    task_id: &str,
    kind: &str,
    run_id: &str,
    fields: Value,
) {
    let task = rig
        .op("manager.get_task", json!({ "backgroundTaskId": task_id }))
        .await;
    let session = task["sessionId"]
        .as_str()
        .unwrap_or_else(|| panic!("the task has a session: {task}"))
        .to_owned();
    // Core binds a worker's Broca session to its worktree when it has one, else to
    // the directory it was launched in; the session ref is derived from that root.
    let root = task["worktreeJson"]
        .as_str()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|worktree| worktree["path"].as_str().map(std::path::PathBuf::from))
        .unwrap_or_else(|| {
            std::path::PathBuf::from(
                task["parentDirectory"]
                    .as_str()
                    .unwrap_or_else(|| panic!("the task has a directory: {task}")),
            )
        });
    let session_ref =
        prefrontal_core_module::bus::broca_run_events::session_ref_for(&root, &session);
    let seq = RUN_EVENT_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let names = cortexkit_bus_naming::AccountNames::derive(common::test_bus::TEST_BUS_ACCT)
        .expect("the rig's bus account is a valid name");
    let subject = names
        .event_subject("broca", kind, 1)
        .expect("a Broca run event subject");
    let epoch = "e2e-fake-broca";
    let mut body = json!({
        "at_ms": chrono::Utc::now().timestamp_millis(),
        "run_id": run_id,
        "seq": seq,
        "session_ref": session_ref,
        "v": 1,
    });
    for (key, value) in fields.as_object().into_iter().flatten() {
        body[key] = value.clone();
    }
    // serde_json orders object keys, so the compact encoding is the body's JCS form.
    let jcs = serde_json::to_vec(&body).unwrap();
    let mut headers = async_nats::HeaderMap::new();
    headers.insert(
        "Nats-Msg-Id",
        prefrontal_core_module::bus::broca_run_events::event_key(
            epoch, run_id, seq, &subject, None,
        )
        .as_str(),
    );
    headers.insert(
        "Ck-Content-Digest",
        cortexkit_bus_trait::ContentDigest::of_bytes(&jcs)
            .to_string()
            .as_str(),
    );
    headers.insert("kind", kind);
    headers.insert("run_id", run_id);
    headers.insert("session_ref", session_ref.as_str());
    headers.insert("epoch", epoch);
    headers.insert("seq", seq.to_string().as_str());
    let client = async_nats::connect(rig.daemon.test_bus_url())
        .await
        .expect("connect to the rig's bus");
    async_nats::jetstream::new(client)
        .publish_with_headers(subject, headers, Default::default())
        .await
        .expect("publish the run event")
        .await
        .expect("the EVENT stream stores the run event");
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_steer_left_undelivered_by_its_ended_run_is_reported_never_resent() {
    let (mut rig, llm, _stop, _aft_stop) =
        start_llm_mason_rig("broca-undelivered-steer", true).await;
    let (task_id, _) = launch_lifecycle_worker(
        &mut rig,
        "parent-opencode",
        "Report a steer left undelivered by its run",
    )
    .await;
    let reply = rig.op("manager.prompt", json!({"backgroundTaskId":task_id, "prompt":"the final step must not lose this text", "idempotencyKey":"steer-1"})).await;
    assert_eq!(reply["ok"], true, "{reply}");
    let steer = wait_for_llm_send(&llm, "steer-1").await;
    assert_eq!(steer["delivery"], "steer");
    let db = Connection::open(rig.core_store_path()).unwrap();
    let status: String = db
        .query_row(
            "SELECT status FROM effect_intent WHERE effect_id='steer-1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        status, "waiting_on_run",
        "admission is known, not a delivery backlog"
    );
    assert_eq!(reply["delivery"], "accepted_into_run");
    assert!(reply["runId"].as_str().is_some_and(|id| !id.is_empty()));
    db.execute(
        "UPDATE effect_intent SET created_at=?1 WHERE effect_id='steer-1'",
        [std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
            - 10 * 60_000],
    )
    .unwrap();
    llm.lock().unwrap().status_response = json!({"state":"active"});
    for _ in 0..3 {
        let _ = rig.sweep().await;
    }
    assert_eq!(
        db.query_row(
            "SELECT reconcile_attempts FROM effect_intent WHERE effect_id='steer-1'",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(
        llm.lock()
            .unwrap()
            .sends
            .iter()
            .filter(|send| send["send_id"] == "steer-1")
            .count(),
        1,
        "live run admission is never re-sent"
    );
    // The run ends with the steer unconsumed: run.status lists it as undelivered and
    // session.send_status says it was not delivered. Core reports it to the owner and never
    // resends it or starts a turn for it.
    let golden: Value = serde_json::from_slice(include_bytes!(
        "../fixtures/run_status.undelivered_steer.json"
    ))
    .unwrap();
    let run_id = reply["runId"].as_str().unwrap().to_owned();
    {
        let mut fake = llm.lock().unwrap();
        fake.status_response = golden["result"].clone();
        fake.active_run_id = None;
        fake.active_runs_by_session.clear();
        fake.send_receipts.insert(
            (format!("alfonso:{task_id}"), "steer-1".into()),
            json!({"state":"not_delivered", "reason":"run_ended"}),
        );
    }
    publish_run_event(
        &mut rig,
        &task_id,
        "run.ended",
        &run_id,
        json!({"terminal":"completed"}),
    )
    .await;
    for _ in 0..3 {
        let _ = rig.sweep().await;
    }
    let state = wait_for_run_state(&mut rig, &task_id, |state| {
        state["undelivered_owner_steers"]
            .as_array()
            .is_some_and(|steers| {
                steers
                    .iter()
                    .any(|text| text == "the final step must not lose this text")
            })
    })
    .await;
    assert!(state["pending_steers"].get("steer-1").is_none(), "{state}");
    let (status, error_code): (String, Option<String>) = db
        .query_row(
            "SELECT status, error_code FROM effect_intent WHERE effect_id='steer-1'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(status, "terminal");
    assert_eq!(error_code.as_deref(), Some("steer_not_delivered"));
    let fake = llm.lock().unwrap();
    assert!(
        !fake
            .sends
            .iter()
            .any(|send| send["send_id"] == "broca-undelivered-steer-steer-1"),
        "an undelivered steer never becomes a next turn"
    );
    assert_eq!(
        fake.sends
            .iter()
            .filter(|send| send["send_id"] == "steer-1")
            .count(),
        1,
        "an undelivered steer is never resent"
    );
    assert!(fake.queued_send_ids.is_empty(), "no turn is started for it");
}

async fn broca_paused_steer_receipt_waits_on_the_same_run_and_never_marks_delivery_done_case(
    reason: &str,
) {
    let (mut rig, llm, _stop, _aft) =
        start_llm_mason_rig(&format!("paused-steer-{reason}"), true).await;
    llm.lock().unwrap().send_delivery_capability = true;
    let (task_id, _) = launch_lifecycle_worker(
        &mut rig,
        "parent-opencode",
        "Hold a steer on the paused run",
    )
    .await;
    let original = llm.lock().unwrap().active_run_id.clone().unwrap();
    {
        let mut fake = llm.lock().unwrap();
        fake.paused_reply_reason = Some(reason.into());
        fake.status_response = json!({"state":"paused", "pause_reason":reason, "reason":reason});
    }
    let reply = rig.op("manager.prompt", json!({"backgroundTaskId":task_id, "prompt":"keep this instruction until resume", "idempotencyKey":"paused-steer"})).await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["delivery"], "accepted_into_run", "{reply}");
    assert_eq!(reply["runId"], original, "{reply}");
    let state = wait_for_run_state(&mut rig, &task_id, |state| {
        state["pending_steers"]["paused-steer"]["run_id"] == original
    })
    .await;
    assert_eq!(state["latest_run_id"], original);
    assert!(!lists(&state, "completed_steers", "paused-steer"));
    let _ = rig.sweep().await;
    let _ = rig.sweep().await;
    let db = Connection::open(rig.core_store_path()).unwrap();
    let disposition: String = db
        .query_row(
            "SELECT status FROM effect_intent WHERE effect_id='paused-steer'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(disposition, "waiting_on_run");
    let task_state: String = db
        .query_row(
            "SELECT task_state FROM manager_task WHERE background_task_id=?1",
            [&task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(task_state, "running");
    let fake = llm.lock().unwrap();
    assert_eq!(fake.active_run_id.as_deref(), Some(original.as_str()));
    assert_eq!(
        fake.sends
            .iter()
            .filter(|send| send["send_id"] == "paused-steer")
            .count(),
        1
    );
    assert!(
        fake.queued_send_ids.is_empty(),
        "a paused steer starts no new run"
    );
    assert!(fake.cancels.is_empty());
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_paused_steer_receipt_waits_on_the_same_run_and_never_marks_delivery_done_restart() {
    broca_paused_steer_receipt_waits_on_the_same_run_and_never_marks_delivery_done_case("restart")
        .await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_paused_steer_receipt_waits_on_the_same_run_and_never_marks_delivery_done_future_pause(
) {
    broca_paused_steer_receipt_waits_on_the_same_run_and_never_marks_delivery_done_case(
        "future_pause",
    )
    .await;
}

/// How the fake answers `session.send_status` for the steer once its run has ended.
#[derive(Clone, Copy, PartialEq, Eq)]
enum EndedSteer {
    /// A delivered receipt: the steer landed in a step of the run.
    Delivered,
    /// A delivered receipt, with `run.status` also reporting no undelivered steers.
    DeliveredWithEmptyReport,
    /// Broca says the steer was not delivered before the run ended.
    NotDelivered,
    /// The steer's earlier delivery check failed, so its fate is unknown.
    Unconfirmable,
}

/// A steer admitted into a running run, after which the run completes. Core follows
/// the steer read-only through `session.send_status`: a delivered receipt settles it, a
/// not-delivered answer reports it to the owner, and only a steer whose earlier
/// delivery check failed (`confirmation_error`) holds completion. Core never resends
/// the steer and never reads the transcript to decide.
async fn terminal_steer_delivery_case(case: EndedSteer) {
    let label = match case {
        EndedSteer::Delivered => "delivered",
        EndedSteer::DeliveredWithEmptyReport => "checked_empty",
        EndedSteer::NotDelivered => "not_delivered",
        EndedSteer::Unconfirmable => "unconfirmable",
    };
    let (mut rig, llm, _stop, _aft) =
        start_llm_mason_rig(&format!("steer-proof-{label}"), true).await;
    llm.lock().unwrap().send_delivery_capability = true;
    let (task_id, task) = launch_lifecycle_worker(
        &mut rig,
        "parent-opencode",
        "Resolve a steer after its run ends",
    )
    .await;
    let session = task["sessionId"].as_str().unwrap().to_owned();
    let reply = rig.op("manager.prompt", json!({"backgroundTaskId":task_id, "prompt":"keep this exact instruction", "idempotencyKey":"steer-proof"})).await;
    assert_eq!(reply["ok"], true, "{reply}");
    let state = wait_for_run_state(&mut rig, &task_id, |state| {
        state["pending_steers"]["steer-proof"]["run_id"].is_string()
    })
    .await;
    let run_id = state["latest_run_id"].as_str().unwrap().to_owned();
    let db = Connection::open(rig.core_store_path()).unwrap();
    if case == EndedSteer::Unconfirmable {
        // What the steer's own delivery check records when it cannot read the outcome.
        db.execute(
            "UPDATE manager_task SET substrate_run_json=json_set(substrate_run_json, '$.pending_steers.\"steer-proof\".confirmation_error', 'session transcript unavailable') WHERE background_task_id=?1",
            [&task_id],
        )
        .unwrap();
    }
    {
        let mut fake = llm.lock().unwrap();
        fake.status_response = if case == EndedSteer::DeliveredWithEmptyReport {
            serde_json::from_slice::<Value>(include_bytes!(
                "../fixtures/run_status.completed_no_undelivered_steers.json"
            ))
            .unwrap()["result"]
                .clone()
        } else {
            json!({"state":"completed"})
        };
        fake.active_run_id = None;
        fake.active_runs_by_session.clear();
        // An unconfirmable steer with no proven result must hold completion, so that
        // run ends without a submitted result. A Mason that did submit completes and
        // its unconfirmed steer ends superseded.
        fake.submits_mason_result = case != EndedSteer::Unconfirmable;
        let mut read = completed_llm_read("the work is done");
        read["lineage_state"]["last_run_id"] = json!(run_id);
        fake.read_response = read;
        let receipt = match case {
            EndedSteer::Delivered | EndedSteer::DeliveredWithEmptyReport => Some(json!({
                "state":"finished", "run_id":run_id, "reason":"completed",
                "delivered":{"as":"step", "ref":run_id}
            })),
            EndedSteer::NotDelivered => {
                Some(json!({"state":"not_delivered", "reason":"run_ended"}))
            }
            EndedSteer::Unconfirmable => None,
        };
        if let Some(receipt) = receipt {
            fake.send_receipts.insert(
                (format!("alfonso:{task_id}"), "steer-proof".into()),
                receipt,
            );
        }
    }
    publish_run_event(
        &mut rig,
        &task_id,
        "run.ended",
        &run_id,
        json!({"terminal":"completed"}),
    )
    .await;
    for _ in 0..3 {
        let _ = rig.sweep().await;
    }
    let disposition = |db: &Connection| -> (String, Option<String>) {
        db.query_row(
            "SELECT status, error_code FROM effect_intent WHERE effect_id='steer-proof'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
    };
    match case {
        EndedSteer::Unconfirmable => {
            // The event is consumed asynchronously; wait for the hold to be recorded.
            let deadline = Instant::now() + Duration::from_secs(10);
            let progress = loop {
                let progress: Option<String> = db
                    .query_row(
                        "SELECT progress_json FROM manager_task WHERE background_task_id=?1",
                        [&task_id],
                        |row| row.get(0),
                    )
                    .unwrap();
                let progress = progress
                    .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                    .unwrap_or(Value::Null);
                if progress["brocaStall"]["kind"] == "steer_delivery_unknown" {
                    break progress;
                }
                assert!(
                    Instant::now() < deadline,
                    "the unconfirmable steer never opened a stall: {progress}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
                let _ = rig.sweep().await;
            };
            assert_eq!(
                progress["brocaStall"]["kind"], "steer_delivery_unknown",
                "{progress}"
            );
            assert_eq!(disposition(&db).0, "waiting_on_run");
            let task_state: String = db
                .query_row(
                    "SELECT task_state FROM manager_task WHERE background_task_id=?1",
                    [&task_id],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(task_state, "running", "completion stays held");
        }
        EndedSteer::Delivered | EndedSteer::DeliveredWithEmptyReport => {
            let state = wait_for_run_state(&mut rig, &task_id, |state| {
                lists(state, "completed_steers", "steer-proof")
            })
            .await;
            assert!(state["pending_steers"].get("steer-proof").is_none());
            assert_eq!(disposition(&db).0, "completed");
        }
        EndedSteer::NotDelivered => {
            let state = wait_for_run_state(&mut rig, &task_id, |state| {
                state["undelivered_owner_steers"]
                    .as_array()
                    .is_some_and(|steers| {
                        steers
                            .iter()
                            .any(|text| text == "keep this exact instruction")
                    })
            })
            .await;
            assert!(state["pending_steers"].get("steer-proof").is_none());
            assert_eq!(
                disposition(&db),
                (
                    "terminal".to_owned(),
                    Some("steer_not_delivered".to_owned())
                )
            );
            // Broca also closes the run on the session's stream; core completes the task
            // from that terminal control and the transcript. Core may already have
            // completed the Mason from its run's submitted result and closed the stream.
            let _ = wait_for_llm_subscription(&llm, 1).await.send(llm_control(
                100,
                0,
                json!({"type":"run_finished", "reason":"completed"}),
            ));
            let _ = rig.sweep().await;
            rig.op(
                "manager.gate_eval",
                json!({"sessionId":session, "providerId":"substrate:broca"}),
            )
            .await;
            wait_for_task_state(&mut rig, &task_id, "completed").await;
            assert_no_legacy_parent_notice(&mut rig, "parent-opencode", &task_id).await;
        }
    }
    let fake = llm.lock().unwrap();
    assert!(
        !fake
            .sends
            .iter()
            .any(|send| send["send_id"] == "broca-undelivered-steer-steer-proof"),
        "an ended run's steer is never replayed as a new turn"
    );
    assert_eq!(
        fake.sends
            .iter()
            .filter(|send| send["send_id"] == "steer-proof")
            .count(),
        1,
        "the steer is never resent"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_ended_run_steer_with_a_delivered_receipt_settles_without_resend() {
    terminal_steer_delivery_case(EndedSteer::Delivered).await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_ended_run_steer_not_delivered_is_reported_to_the_owner_never_resent() {
    terminal_steer_delivery_case(EndedSteer::NotDelivered).await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_unconfirmable_ended_run_steer_holds_completion() {
    terminal_steer_delivery_case(EndedSteer::Unconfirmable).await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_checked_empty_steer_report_settles_without_replay() {
    terminal_steer_delivery_case(EndedSteer::DeliveredWithEmptyReport).await;
}

fn assert_join_wire_omits_run_settings(request: &Value) {
    let bytes = serde_json::to_vec(request).unwrap();
    let wire: Value = serde_json::from_slice(&bytes).unwrap();
    // A Mason's steer still names its restart policy (on_restart), which applies
    // only when the runner is idle and the steer starts a run instead of joining.
    for key in [
        "model",
        "variant",
        "generation",
        "tools",
        "cache",
        "keep_warm",
    ] {
        assert!(
            wire.get(key).is_none(),
            "joining wire request names {key}: {}",
            String::from_utf8_lossy(&bytes)
        );
    }
}

async fn broca_head_prompt_steers_into_the_running_run_only_when_the_catalog_lists_it_case(
    advertised: bool,
) {
    let (mut rig, llm, _stop, _aft_stop) =
        start_llm_mason_rig(&format!("head-steer-{advertised}"), advertised).await;
    let (task_id, _) =
        launch_lifecycle_worker(&mut rig, "parent-opencode", "Steer a running Mason").await;
    let task_id = task_id.as_str();
    let running = llm
        .lock()
        .unwrap()
        .active_run_id
        .clone()
        .expect("a running run");
    let before = wait_for_run_state(&mut rig, task_id, |state| {
        state["latest_run_id"] == running.as_str()
    })
    .await;

    // The head that launched the worker steers it with its own work tool.
    let send = head_prompts_its_worker(
        &mut rig,
        &llm,
        "parent-opencode",
        task_id,
        "look at the failing test first",
    )
    .await;
    let head_steer = send["send_id"].as_str().unwrap().to_owned();
    let head_steer = head_steer.as_str();
    if !advertised {
        assert!(
            send.get("delivery").is_none(),
            "without the capability the send omits delivery: {send}"
        );
        let admitting = llm.lock().unwrap().sends[0].clone();
        // A Mason's first send names its model and restart policy at top level;
        // its cache policy can ride in its plan instead. Whatever the admitting
        // send carries, the queued steer must carry the same.
        for key in ["model", "on_restart"] {
            assert!(
                admitting.get(key).is_some(),
                "the fixture must witness {key}"
            );
        }
        for key in ["model", "cache", "keep_warm", "on_restart", "stop_when"] {
            assert_eq!(
                send.get(key),
                admitting.get(key),
                "unadvertised steer queues with {key}: {send}"
            );
        }
        wait_for_run_state(&mut rig, task_id, |state| {
            lists(state, "queued_send_ids", head_steer)
        })
        .await;
        return;
    }
    assert_eq!(send["delivery"], json!("steer"), "{send}");
    assert_join_wire_omits_run_settings(&send);
    let after = wait_for_run_state(&mut rig, task_id, |state| {
        !lists(state, "queued_send_ids", head_steer)
            && state["send_deliveries"][head_steer] == "steer"
    })
    .await;
    assert_eq!(
        after["latest_run_id"], before["latest_run_id"],
        "the steer joined the running run; the task keeps its run id: {after}"
    );
    assert_eq!(after["active_run_id"], json!(running), "{after}");

    // A steer that raced a turn which had stopped taking steers comes back pending and
    // is tracked like any queued send.
    llm.lock().unwrap().race_next_steer = true;
    let raced =
        head_prompts_its_worker(&mut rig, &llm, "parent-opencode", task_id, "and then this").await;
    assert_eq!(raced["delivery"], json!("steer"), "{raced}");
    let raced_steer = raced["send_id"].as_str().unwrap().to_owned();
    let raced_steer = raced_steer.as_str();
    let queued = wait_for_run_state(&mut rig, task_id, |state| {
        lists(state, "queued_send_ids", raced_steer)
    })
    .await;
    assert!(
        queued["queued_submission_ids"]
            .as_array()
            .is_some_and(|ids| !ids.is_empty()),
        "{queued}"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_head_prompt_steers_into_the_running_run_only_when_the_catalog_lists_it_listed() {
    broca_head_prompt_steers_into_the_running_run_only_when_the_catalog_lists_it_case(true).await;
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn broca_head_prompt_steers_into_the_running_run_only_when_the_catalog_lists_it_unlisted() {
    broca_head_prompt_steers_into_the_running_run_only_when_the_catalog_lists_it_case(false).await;
}
