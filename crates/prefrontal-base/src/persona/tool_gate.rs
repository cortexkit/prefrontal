use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;
use std::collections::BTreeSet;

pub const CODEMODE_CAPABILITY: &str = "basal:codemode/v1";

/// Direct codemode requires a recorded, admitted basal:codemode/v1 grant.
/// Old run states, missing tasks and unreadable records all keep the refusal.
pub fn worker_codemode_granted(store: &AlfonsoCoreStore, task_id: Option<&str>) -> bool {
    with_worker_codemode_admission(store, task_id, |_, _, _| ()).is_some()
}

pub(crate) struct WorkerCodemodeAdmission {
    pub plan: Value,
    /// The plan's identity, which was checked against `plan` when it was read.
    pub plan_identity: String,
    pub tools: BTreeSet<(String, String)>,
}

pub(crate) fn worker_codemode_admission(
    store: &AlfonsoCoreStore,
    task_id: Option<&str>,
) -> Option<WorkerCodemodeAdmission> {
    with_worker_codemode_admission(store, task_id, |plan, identity, tools| {
        WorkerCodemodeAdmission {
            plan: plan.clone(),
            plan_identity: identity.to_owned(),
            tools,
        }
    })
}

fn with_worker_codemode_admission<T>(
    store: &AlfonsoCoreStore,
    task_id: Option<&str>,
    use_plan: impl FnOnce(&Value, &str, BTreeSet<(String, String)>) -> T,
) -> Option<T> {
    let Some(task) = task_id.and_then(|id| store.get_task(id).ok().flatten()) else {
        return None;
    };
    if task.agent.as_deref() != Some("mason") {
        return None;
    }
    let state: crate::llm_runner_consumer::LlmRunnerRunState =
        serde_json::from_str(task.substrate_run_json.as_deref()?).ok()?;
    let record = state.plan.as_ref()?;
    if !record
        .granted_capabilities
        .iter()
        .any(|tag| tag == CODEMODE_CAPABILITY)
    {
        return None;
    }
    let (plan, composition) = crate::fetch_plan::admission::recorded_admitted_plan(&state)?;
    let mut tools = BTreeSet::new();
    for provider in composition["providers"].as_array()? {
        let module = provider["provider"].as_str()?;
        for tool in provider["tools"].as_array()? {
            tools.insert((module.to_owned(), tool["name"].as_str()?.to_owned()));
        }
    }
    Some(use_plan(plan, &record.identity, tools))
}

/// Core grants these capabilities to interactive heads. Catalog tags, not
/// provider identities, select tools; workers get tools from their fetch plans.
pub const HEAD_PROVIDER_CAPABILITIES: &[&str] = &[
    crate::notify::CAPABILITY,
    crate::inbox::tools::CAPABILITY,
    "basal:flow.manage/v1",
    "basal:codemode/v1",
    "browser.use/v1",
    "computer.use/v1",
    "web.search/v1",
    "code.search.public/v1",
    crate::worker_tools::SIDEKICK_CAPABILITY,
    crate::reviews::REVIEW_CAPABILITY,
];

/// The `provider.tools` config key a host sets to receive core's `sidekick`.
/// Hosts that still register their own `sidekick` tool do not send it, so
/// they never see a second tool of that name. Registration saves it with the
/// head's tool snapshot, so a restored snapshot keeps the same grant.
pub const PROVIDER_SIDEKICK_FLAG: &str = "provider_sidekick";

pub fn provider_sidekick_enabled(config: &serde_json::Value) -> bool {
    config
        .get(PROVIDER_SIDEKICK_FLAG)
        .and_then(serde_json::Value::as_bool)
        == Some(true)
}

pub fn head_provider_grants(config: &serde_json::Value) -> Vec<&'static str> {
    HEAD_PROVIDER_CAPABILITIES
        .iter()
        .copied()
        .filter(|tag| {
            *tag != crate::worker_tools::SIDEKICK_CAPABILITY || provider_sidekick_enabled(config)
        })
        .collect()
}

/// Profiles use the tool names shown to the model, not provider module IDs;
/// module tools and host-built tools share this permission vocabulary.
pub const PRIMARY_ONLY_AGENT_SURFACE_TOOLS: &[&str] = &[
    "inbox",
    "room",
    "room_wait",
    "board",
    "sidekick",
    "athena",
    "work",
    "computer_use",
    "browser_use",
    "web_search",
    "code_search",
    "flow",
    "codemode",
];

pub fn module_tool_granted(tool: &str, worker: bool) -> bool {
    !worker || !PRIMARY_ONLY_AGENT_SURFACE_TOOLS.contains(&tool)
}
