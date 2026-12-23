use crate::aft_direct::aft_tool_catalog_from_modules;
use crate::task_lifecycle::worker_plan_admission::MasonPlanUnavailable;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use serde_json::{json, Value};
use std::path::Path;

/// A daemon catalog shaped like the live one with AFT: one tool provider advertising the
/// full editing surface, beside this module's own provider (ask, edit, bash, ...).
pub fn live_shaped_catalog_modules() -> Value {
    let aft_tools: Vec<Value> = [
        "apply_patch", "patch", "ast_replace", "ast_search", "bash", "callgraph", "conflicts",
        "delete", "edit", "glob", "grep", "import", "inspect", "move", "outline",
        "powershell", "read", "safety", "search", "status", "write", "zoom",
    ]
    .iter()
    .map(|name| json!({"name": name, "description": format!("{name} tool"), "schema": {"type": "object"}}))
    .collect();
    json!([
        {
            "module_id": prefrontal_core::MODULE_ID,
            "roles": [{"role": "tool_provider", "tools": [
                {"name": "ask", "schema": {}},
                {"name": "edit", "schema": {}},
                {"name": "bash", "schema": {}},
                {"name": "record_evidence", "schema": {}}
            ]}]
        },
        {"module_id": "aft", "roles": [{"role": "tool_provider", "tools": aft_tools}]}
    ])
}

pub fn read_only_worker_plan_spec(role: &str) -> crate::fetch_plan::plan::PlanSpec {
    use crate::fetch_plan::plan::{
        session_spec, worker_role_item, ComposedTool, Manifests, RunnerCapabilities, SessionKind,
    };
    let modules = live_shaped_catalog_modules();
    let tools = aft_tool_catalog_from_modules(modules.as_array().unwrap(), Path::new("/tmp"));
    session_spec(
        SessionKind::ReadOnlyWorker,
        worker_role_item(role),
        &Manifests {
            core: crate::fetch_plan::production::core_manifest(
                modules.as_array().unwrap(),
                SessionKind::ReadOnlyWorker,
            )
            .unwrap(),
            aft: Some(
                tools
                    .tools
                    .iter()
                    .map(|tool| {
                        ComposedTool::new(tool["name"].as_str().unwrap(), &["code.read/v1"])
                    })
                    .collect(),
            ),
            ..Default::default()
        },
        RunnerCapabilities::default(),
    )
}

pub type MasonComposition = Result<crate::fetch_plan::plan::PlanSpec, MasonPlanUnavailable>;

pub struct BrocaWorkerTest {
    pub compositions: std::collections::VecDeque<MasonComposition>,
    pub allow_paths: Vec<Value>,
    pub sends: std::collections::VecDeque<DispatchOutcome>,
}
