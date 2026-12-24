//! A supervised runner stand-in for fixture heads. Its nonce authenticates the
//! outgoing scoped routes; its management connection receives core's calls.

use super::host_rig::{
    spawn_named_llm_runner_provider_with_nonce, LlmRunnerState, SharedLlmRunner,
};
use super::SETUP_TIMEOUT;
use prefrontal_core_module::fetch_plan::plan::{build_plan, FetchPlan, PlanSpec};
use prefrontal_core_module::forwarding_provider::ServedTools;
use prefrontal_core_module::runner_head_tools::use_runner_head_tools;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;

pub const MODULE: &str = "e2e-head-runner";

pub fn configure(rig: &Path, config: &mut Value) {
    configure_named(rig, config, MODULE);
}

pub fn configure_named(rig: &Path, config: &mut Value, module: &str) {
    let root = rig.join(module);
    match std::fs::remove_file(root.join("nonce")) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("remove stale runner nonce: {error}"),
    }
    config["modules"][module] = super::host_rig::supervised_runner_config(&root, module);
}

pub fn set_project_root(rig: &Path, project_root: &Path) {
    let canonical = project_root.canonicalize().expect("fixture project exists");
    std::fs::write(
        rig.join(MODULE).join("project-root"),
        canonical.to_str().unwrap(),
    )
    .unwrap();
}

pub async fn connect(rig: &Path, connection: &Path) -> (SharedLlmRunner, oneshot::Sender<()>) {
    let state = Arc::new(Mutex::new(LlmRunnerState::default()));
    let stop = spawn_named_llm_runner_provider_with_nonce(
        connection,
        Arc::clone(&state),
        MODULE,
        Some(launch_nonce(rig, MODULE).await),
    )
    .await;
    (state, stop)
}

fn rig_dir(store: &Path) -> &Path {
    store
        .ancestors()
        .nth(4)
        .expect("rig data/cortexkit/prefrontal/store.db")
}

pub async fn launch_nonce(rig: &Path, module: &str) -> String {
    let path = rig.join(module).join("nonce");
    let deadline = Instant::now() + SETUP_TIMEOUT;
    loop {
        if let Ok(nonce) = std::fs::read_to_string(&path) {
            if !nonce.is_empty() {
                return nonce;
            }
        }
        assert!(
            Instant::now() < deadline,
            "runner did not publish nonce at {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub async fn consumer_identity(store: &Path, module: &str) -> Value {
    assert_eq!(
        module, MODULE,
        "head_route_open drives the fixture runner only"
    );
    json!({ "module_id": module, "launch_nonce": launch_nonce(rig_dir(store), module).await })
}

pub struct WorkLaunch {
    pub task_id: String,
    pub text: String,
}

impl WorkLaunch {
    pub fn from_tool_reply(reply: Value) -> Self {
        let text = tool_text(&reply);
        let task_id = text
            .lines()
            .find_map(|line| line.strip_prefix("Background Task ID: "))
            .filter(|id| id.starts_with("bg_"))
            .unwrap_or_else(|| panic!("work launch returned no execution ID: {text}"));
        Self {
            task_id: task_id.to_owned(),
            text: text.to_owned(),
        }
    }
}

pub fn tool_text(reply: &Value) -> &str {
    assert_eq!(reply["isError"], false, "head tool refused: {reply}");
    reply["content"][0]["text"]
        .as_str()
        .expect("head tool's text result")
}

pub fn filed_ask_id(reply: &Value) -> &str {
    let text = tool_text(reply);
    text.split_once(" · ")
        .map(|(id, _)| id)
        .filter(|id| id.starts_with("ask_"))
        .unwrap_or_else(|| panic!("ask tool did not return a filed ask id: {text}"))
}

/// The room id in a room create reply. A create on the shared rooms hub replies
/// before the hub echoes it back ("Room <id> is being created ..."), so the
/// room may not exist yet: wait for it with `room_still_creating`.
pub fn created_room_id(reply: &Value) -> &str {
    let text = tool_text(reply);
    text.lines()
        .find_map(|line| {
            line.strip_prefix("created: ").or_else(|| {
                line.strip_prefix("Room ")
                    .and_then(|rest| rest.split_once(" is being created "))
                    .map(|(id, _)| id)
            })
        })
        .filter(|id| id.starts_with("rm_"))
        .unwrap_or_else(|| panic!("room tool did not return a room id: {text}"))
}

/// How long a test waits for the hub echo that applies a room create.
pub const ROOM_CREATE_ECHO_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Whether a `room_wait` reply is core's notice that the room's create is
/// still waiting for the hub echo, rather than the room itself.
pub fn room_still_creating(reply: &Value, room: &str) -> bool {
    tool_text(reply).starts_with(&format!("Room {room} is being created "))
}

/// Compose core's default runner-head preset without any optional providers.
fn plan() -> &'static FetchPlan {
    static PLAN: OnceLock<FetchPlan> = OnceLock::new();
    PLAN.get_or_init(|| {
        let mut spec = PlanSpec::default();
        let served = ServedTools::from_catalog_modules(&[]);
        use_runner_head_tools(&mut spec, &[], &served, false).unwrap();
        build_plan(&spec).unwrap()
    })
}

pub fn seed(tx: &rusqlite::Transaction<'_>, store: &Path, agent: &str, params: &Value) {
    let residence = &params["residence"];
    let address = &residence["address_json"];
    let root = address["project_root"]
        .as_str()
        .or_else(|| params["fixture_project_root"].as_str())
        .map(PathBuf::from)
        .or_else(|| {
            std::fs::read_to_string(rig_dir(store).join(MODULE).join("project-root"))
                .ok()
                .map(PathBuf::from)
        })
        .unwrap_or_else(|| rig_dir(store).to_owned());
    let plan = plan();
    tx.execute(
        "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,host_started_at_ms,adopted_at_ms,created_at_ms,updated_at_ms)
         VALUES (?1,?2,?3,?4,?5,'{\"provider\":\"mock\",\"model\":\"m-test\"}',?6,?7,1,1,1,1)",
        rusqlite::params![agent, MODULE, residence["harness"].as_str().unwrap(), address["session"].as_str().unwrap(), root.to_string_lossy(), plan.value.to_string(), plan.identity],
    ).unwrap();
}
