//! Core-owned tools for programs. A program borrows only its recorded head's
//! identity; neither the executor's session nor call arguments select a head.

use cortexkit_role_tool_provider::catalog::{schema_digest, CatalogTool};
use prefrontal_core_store::{
    run_scope::RunScopeLifecycle,
    session_scope::{SessionScopeKind, SessionScopeRow},
    AlfonsoCoreStore,
};
use serde_json::{json, Value};
use subc_protocol::{
    scope::{ScopeKind, ScopeStamp},
    ErrorBody, Principal,
};

/// Module-level capability in the daemon manifest.
pub const CAPABILITY: &str = "head-program-tools/v1";
/// Per-tool capability in the tool-provider catalog.
pub const TOOL_CAPABILITY: &str = prefrontal_core::module_name!(":head_program_tools/v1");

pub(crate) fn is_program_tool_tag(tag: &str) -> bool {
    // Older run scopes recorded the manifest capability as their tool tag.
    matches!(tag, TOOL_CAPABILITY | CAPABILITY)
}

pub const TOOLS: &[&str] = &[
    "work",
    "board",
    "room",
    "room_wait",
    "meeting",
    "meeting_wait",
    "peer_send",
    "peer_inbox",
    "peer_list",
    "knowhow",
    "athena",
    "hire",
];

/// Core's classic tools that programs may also call, beside [`TOOLS`].
pub const SHARED_TOOLS: &[&str] = &[
    "sidekick",
    "review",
    crate::inbox::tools::INBOX,
    "ask",
    "notify",
];

pub fn handles(name: &str) -> bool {
    TOOLS.contains(&name) || SHARED_TOOLS.contains(&name)
}

/// `None` leaves admission to the legacy direct-plan and head-selection checks.
pub(crate) fn projected_route(
    name: &str,
    served_directly: bool,
    routes: &prefrontal_core_store::runner_head_typed::PlanRoutes,
) -> Option<bool> {
    use crate::fetch_plan::head_tool_groups::{
        self as groups, INBOX, KNOWHOW, NOTIFY, REVIEW, SIDEKICK,
    };
    use prefrontal_core_store::runner_head_typed::PlanRoutes;

    if name == "say" {
        return Some(false);
    }
    if crate::runner_head_tools::MEETING_TOOLS.contains(&name) {
        let programs = !matches!(routes, PlanRoutes::Projected(Some(projection)) if !projection.head_program_tools);
        return Some(programs && meetings_admitted(routes, name));
    }
    let PlanRoutes::Projected(projection) = routes else {
        return None;
    };
    let Some((projection, tag)) = projection.as_ref().zip(groups::group_for_tool(name)) else {
        return Some(false);
    };
    if !projection.selected_groups.contains(tag) || projection.unticked_tools.contains(name) {
        return Some(false);
    }
    match tag {
        INBOX | KNOWHOW | REVIEW | SIDEKICK => Some(served_directly),
        NOTIFY => Some(projection.head_program_tools && served_directly),
        _ if !projection.head_program_tools => Some(false),
        // The catalog and the legacy checks still decide eligibility for hire.
        groups::HIRE if name == "hire" && !served_directly => None,
        _ => Some(true),
    }
}

/// Whether a head with these routes may call the meeting tool `name`. Meetings
/// are a persona group that protected (built-in) personas never select, so
/// unlike other tools they are decided here for protected routes too, and a
/// head whose routes predate tool groups gets none.
pub fn meetings_admitted(
    routes: &prefrontal_core_store::runner_head_typed::PlanRoutes,
    name: &str,
) -> bool {
    use prefrontal_core_store::runner_head_typed::PlanRoutes;
    match routes {
        PlanRoutes::Projected(Some(projection)) | PlanRoutes::Protected(Some(projection)) => {
            projection
                .selected_groups
                .contains(crate::fetch_plan::head_tool_groups::MEETINGS)
                && !projection.unticked_tools.contains(name)
        }
        _ => false,
    }
}

/// Every tool core serves to programs, in manifest order.
pub fn program_tools() -> impl Iterator<Item = &'static str> {
    TOOLS.iter().chain(SHARED_TOOLS).copied()
}

/// The input schema a program call to `name` is validated against, or `None`
/// when core serves no such program tool. The manifest declares the same
/// schemas, so Basal checks programs against what core will accept.
pub fn input_schema(name: &str) -> Option<Value> {
    match name {
        "sidekick" => Some(crate::worker_tools::sidekick_declaration()["input_schema"].clone()),
        "review" => Some(crate::reviews::tool::input_schema()),
        "ask" | "notify" | crate::inbox::tools::INBOX => {
            crate::runner_head_tools::input_schema(name)
        }
        _ if TOOLS.contains(&name) => Some(contract(name)["wireSchema"].clone()),
        _ => None,
    }
}

fn description(name: &str) -> String {
    match name {
        "sidekick" => crate::worker_tools::sidekick_declaration()["description"]
            .as_str()
            .expect("sidekick description")
            .to_owned(),
        "review" => crate::reviews::text::TOOL_DESCRIPTION.to_owned(),
        "ask" | crate::inbox::tools::INBOX => crate::runner_head_tools::description(name),
        "work" => format!(
            "{} In a program, wait counts against the program's own time limit.",
            contract(name)["description"]
                .as_str()
                .expect("head description")
        ),
        _ => contract(name)["description"]
            .as_str()
            .expect("head description")
            .to_owned(),
    }
}

/// The program tools as HELLO manifest entries. Basal admits a run catalog
/// entry only when the provider's manifest declares the tool, and takes the
/// schema it validates program arguments with from here. The manifest has no
/// modes field: which call modes a tool serves is told by `tool.catalog`.
pub fn manifest_tools() -> Vec<subc_protocol::manifest::Tool> {
    program_tools()
        .map(|name| subc_protocol::manifest::Tool {
            name: name.to_owned(),
            description: Some(description(name)),
            execution_mode: subc_protocol::manifest::ExecutionMode::Mutating,
            schema: input_schema(name).expect("program tool has a schema"),
        })
        .collect()
}

fn contracts() -> &'static Vec<Value> {
    static CONTRACTS: std::sync::OnceLock<Vec<Value>> = std::sync::OnceLock::new();
    CONTRACTS.get_or_init(|| {
        let mut contracts: Vec<Value> = serde_json::from_str(include_str!(
            "../../prefrontal-core-module/generated/head-tool-contracts.json"
        ))
        .expect("head tool contracts decode");
        let notify = crate::notify::definition();
        contracts.push(json!({
            "name": notify["name"], "description": notify["description"],
            "wireSchema": notify["inputSchema"],
        }));
        contracts
    })
}

fn contract(name: &str) -> &'static Value {
    contracts()
        .iter()
        .find(|tool| tool["name"] == name)
        .expect("head tool has a shared contract")
}

/// The shared head contract (`name`, `description`, `wireSchema`) for a head
/// tool, as the OpenCode head declares it. Panics for a name the contracts
/// do not hold.
pub fn head_contract(name: &str) -> Value {
    contract(name).clone()
}

/// Every tool the shared head contracts declare.
pub fn head_contract_names() -> Vec<String> {
    contracts()
        .iter()
        .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
        .collect()
}

pub fn catalog_tools() -> Vec<CatalogTool> {
    TOOLS.iter().filter_map(|name| catalog_tool(name)).collect()
}

pub fn catalog_tool(name: &str) -> Option<CatalogTool> {
    if name == "ask" {
        return crate::runner_head_tools::catalog_tool(name);
    }
    if name == "notify" {
        return crate::notify::catalog_tools().into_iter().next();
    }
    let schema = input_schema(name)?;
    let digest = schema_digest(&schema).expect("head schema canonicalizes");
    let mut tool = CatalogTool::new(
        name,
        digest,
        crate::forwarding_provider::TOOL_SEMANTICS,
        schema,
    )
    .with_capabilities(vec![TOOL_CAPABILITY.into()])
    .with_description(description(name))
    .with_result_format(cortexkit_role_tool_provider::result::ResultFormat::ToolResultV1);
    // The search relay does not own its provider's tool version.
    if name != crate::web_search_relay::WEB_SEARCH_TOOL_NAME {
        tool = tool.with_version(crate::forwarding_provider::owned_version(name));
    }
    Some(tool)
}

/// Mark every program tool in a `tool.catalog` answer as `tool-result/v1`.
///
/// The role crate carries the reply shape per catalog tool, while Basal reads
/// the call modes from the same answer. Program-only tools already declare the
/// format through [`catalog_tools`]; `sidekick` and `review` also serve classic
/// routes whose consumers never declared the format, so their shared catalog
/// builders stay undeclared and only the codemode (text-only) answer marks
/// them. The mark is idempotent with the builder above.
///
/// Every program tool replies with a `tool-result/v1` envelope (text parts,
/// `structuredContent` for machine data, `errorCode` on every error), so the
/// program's await resolves to the value instead of the raw reply envelope.
/// An `isError: true` reply rejects, with the provider's stable snake_case code.
pub fn declare_result_format(tools: &mut Value) {
    for tool in tools.as_array_mut().into_iter().flatten() {
        let name = tool["name"].as_str().unwrap_or("");
        if handles(name) {
            tool["result_format"] = json!(cortexkit_role_tool_provider::TOOL_RESULT_V1_CAPABILITY);
        }
    }
}

/// The role crate predates call modes. Add the wire extension before hashing
/// the catalog as well as before returning it, so its digest covers the modes.
/// Program-only head tools serve codemode alone; shared tools keep
/// classic and add codemode without rewriting the tags those tools already carry.
pub fn declare_modes(tools: &mut Value) {
    for tool in tools.as_array_mut().into_iter().flatten() {
        let name = tool["name"].as_str().unwrap_or("");
        if TOOLS.contains(&name)
            && tool["capabilities"].as_array().is_some_and(|caps| {
                caps.iter()
                    .filter_map(Value::as_str)
                    .any(is_program_tool_tag)
            })
        {
            tool["modes"] = json!(["codemode"]);
        } else if handles(name) {
            tool["modes"] = json!(["classic", "codemode"]);
        } else if name == "say" {
            // Speaking in chat stays a direct step, never a program call.
            tool["modes"] = json!(["classic"]);
        }
    }
}

/// Only the run catalog tags shared tools as head program tools, so
/// a run whose parent is not a head is not granted them.
pub fn declare_run_modes(tools: &mut Value) {
    for tool in tools.as_array_mut().into_iter().flatten() {
        if tool["name"]
            .as_str()
            .is_some_and(|name| SHARED_TOOLS.contains(&name))
        {
            tool["modes"] = json!(["classic", "codemode"]);
            let capabilities = tool["capabilities"]
                .as_array_mut()
                .expect("core tool capabilities");
            if !capabilities
                .iter()
                .filter_map(Value::as_str)
                .any(is_program_tool_tag)
            {
                capabilities.push(json!(TOOL_CAPABILITY));
            }
        }
    }
}

pub fn validate(name: &str, arguments: &Value) -> Result<(), ErrorBody> {
    // Old sessions still hold the previous sidekick schema. Let them reach
    // the tool, whose argument decoder refuses the removed key with the
    // replacement form, instead of failing schema validation here: the
    // direct route answers the same way, and programs see one refusal.
    if name == "sidekick" && arguments.get("request").is_some() {
        return Ok(());
    }
    let Some(schema) = input_schema(name) else {
        return Err(ErrorBody::new("unknown_tool", name));
    };
    let validator = jsonschema::validator_for(&schema)
        .map_err(|e| ErrorBody::new("invalid_tool_schema", e.to_string()))?;
    validator
        .validate(arguments)
        .map_err(|e| ErrorBody::new("invalid_request", e.to_string()))?;
    if name == "ask"
        && !matches!(
            arguments["action"].as_str(),
            Some("list" | "read" | "dismiss")
        )
    {
        return Err(ErrorBody::new(
            "ask_action_direct_only",
            "A program can only list, read and dismiss asks. To file, update or add to an ask, call ask directly, outside the program.",
        ));
    }
    Ok(())
}

/// Resolve through the durable run row, checking both epochs on every call.
/// Attributes are daemon-attested, but even they must agree with core's row.
pub fn resolve_head(
    store: &AlfonsoCoreStore,
    stamp: &ScopeStamp,
    carrier: Option<&Principal>,
    provider: &str,
    name: &str,
    now: i64,
) -> Result<(SessionScopeRow, Option<String>), ErrorBody> {
    let refuse = |reason: &str| ErrorBody::new("codemode_head_not_live", reason);
    let storage =
        |e: prefrontal_core_store::CoreStoreError| ErrorBody::new("store_error", e.to_string());
    if carrier
        != Some(&Principal::Reserved {
            module_id: "basal".into(),
        })
        || stamp.owner
            != (Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            })
        || stamp.kind != ScopeKind::Ephemeral
    {
        return Err(refuse(
            "a core-owned program scope carried by Basal is required",
        ));
    }
    let run_id = stamp
        .attributes
        .run_id
        .as_deref()
        .ok_or_else(|| refuse("missing run id"))?;
    let run = store
        .owned_run_scope(run_id)
        .map_err(storage)?
        .ok_or_else(|| refuse("unknown run"))?;
    if run.lifecycle != RunScopeLifecycle::Running
        || run.expires_at_ms <= now
        || run.scope_ref != stamp.scope_ref
        || run.scope_epoch as u64 != stamp.scope_epoch
        || stamp.attributes.agent_id.as_deref() != run.agent_id.as_deref()
        || stamp.parent.as_ref().is_none_or(|parent| {
            parent.scope_ref != run.invoking_ref || parent.scope_epoch != run.invoking_epoch
        })
    {
        return Err(refuse("run is ended, expired or superseded"));
    }
    let catalog: Vec<Value> = serde_json::from_str(&run.catalog_json)
        .map_err(|_| refuse("run catalog is unavailable"))?;
    if !handles(name)
        || !catalog
            .iter()
            .any(|t| t["module"] == provider && t["tool"] == name)
    {
        return Err(ErrorBody::new("codemode_tool_not_granted", name));
    }
    let head = store
        .session_scope_for_ref(&run.invoking_ref)
        .map_err(storage)?
        .filter(|head| {
            head.kind == SessionScopeKind::Head
                && head.removed_at.is_none()
                && head.scope_epoch == run.invoking_epoch
                && head.agent_id.as_deref() == run.agent_id.as_deref()
                && head.bound_session.is_some()
        })
        .ok_or_else(|| refuse("invoking head is no longer live at the recorded epoch"))?;
    Ok((head, run.outer_call_key))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn program_catalog_is_capability_selected_and_keeps_head_schemas() {
        let served = crate::forwarding_provider::ServedTools::from_catalog_modules(&[]);
        let answer = crate::forwarding_provider::answer_catalog(&json!({}), &served).unwrap();
        let call_modes_provider = json!({"capabilities":{"provides":["call-modes/v1"]}});
        // Default discovery: a direct (classic) tool list built from core's
        // catalog includes inbox tools alongside sidekick and review. Their
        // availability does not depend on enabling program tools.
        let direct: Vec<&Value> = answer["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|tool| {
                crate::fetch_plan::preflight::catalog_tool_serves_classic(
                    &call_modes_provider,
                    tool,
                )
            })
            .collect();
        assert_eq!(
            direct.iter().map(|t| t["name"].clone()).collect::<Vec<_>>(),
            [
                json!("sidekick"),
                json!("review"),
                json!("inbox"),
                json!("notify"),
                json!("say"),
                json!("ask"),
            ]
        );
        assert_eq!(
            direct[0]["capabilities"],
            json!([crate::worker_tools::SIDEKICK_CAPABILITY])
        );
        assert_eq!(
            direct[1]["capabilities"],
            json!([crate::reviews::REVIEW_CAPABILITY])
        );
        // The classic tools, `say`, then the program tools.
        assert_eq!(answer["tools"].as_array().unwrap().len(), 6 + TOOLS.len());
        let mut run_answer = answer.clone();
        declare_modes(&mut run_answer["tools"]);
        declare_run_modes(&mut run_answer["tools"]);
        let module = json!({"module_id":"replacement-core", "capabilities":{"provides":["call-modes/v1", CAPABILITY]},
            "roles":[{"role":"tool_provider","tools":run_answer["tools"]}]});
        let tools = crate::codemode_scope::catalog_for_parent(&[module.clone()], true).unwrap();
        let mut names: Vec<_> = TOOLS
            .iter()
            .copied()
            .chain(SHARED_TOOLS.iter().copied())
            .collect();
        names.sort();
        assert_eq!(
            tools.iter().map(|t| t.tool.as_str()).collect::<Vec<_>>(),
            names
        );
        assert!(tools.iter().all(|t| t.module == "replacement-core"));
        assert!(
            crate::codemode_scope::catalog_for_parent(&[module.clone()], false)
                .unwrap()
                .is_empty()
        );
        // Core's own catalog, not only the run catalog, carries the modes:
        // Basal reads them from it.
        for tool in answer["tools"].as_array().unwrap() {
            let name = tool["name"].as_str().unwrap();
            let modes = if name == "say" {
                json!(["classic"])
            } else if TOOLS.contains(&name) {
                json!(["codemode"])
            } else {
                json!(["classic", "codemode"])
            };
            assert_eq!(tool["modes"], modes, "{name}");
        }
        for tool in run_answer["tools"].as_array().unwrap() {
            let name = tool["name"].as_str().unwrap();
            if TOOLS.contains(&name) {
                assert_eq!(tool["input_schema"], input_schema(name).unwrap());
                assert_eq!(tool["modes"], json!(["codemode"]));
                assert_eq!(tool["capabilities"], json!([TOOL_CAPABILITY]));
                assert!(!crate::fetch_plan::preflight::catalog_tool_serves_classic(
                    &json!({"capabilities":{"provides":["call-modes/v1"]}}),
                    tool
                ));
            }
        }
        assert!(names.contains(&"ask"));
        assert!(names.contains(&"notify"));
        assert!(!names.contains(&"say"));
        // `workspace` stays off programs: it is served only to a workspace head's runner,
        // on the head's own tool route.
        for name in crate::runner_head_tools::TOOLS {
            assert_eq!(
                names.contains(name),
                !matches!(*name, "say" | "workspace"),
                "{name}"
            );
        }
        // Basal serves `flow` itself, so core's catalog carries no copy. A
        // head program still gets `flow` from Basal's catalog entry, under
        // Basal's module id, like any other provider tool.
        assert!(!names.contains(&"flow"));
        let basal = json!({"module_id":"basal", "capabilities":{"provides":["call-modes/v1"]},
            "roles":[{"role":"tool_provider","tools":[
                {"name":"flow","modes":["classic","codemode"],"capabilities":["basal:flow.manage/v1"]}]}]});
        let with_basal = crate::codemode_scope::catalog_for_parent(&[module, basal], true).unwrap();
        let flow: Vec<_> = with_basal.iter().filter(|t| t.tool == "flow").collect();
        assert_eq!(flow.len(), 1);
        assert_eq!(flow[0].module, "basal");
        let ask = direct.iter().find(|tool| tool["name"] == "ask").unwrap();
        let direct_ask = crate::runner_head_tools::catalog_tool("ask").unwrap();
        assert_eq!(ask["description"], json!(direct_ask.description));
        assert_eq!(ask["input_schema"], direct_ask.input_schema);
        assert_eq!(ask["result_format"], "tool-result/v1");
        assert_eq!(ask["version"], "1.6.0");
        let workers =
            crate::forwarding_provider::answer_catalog(&json!({"preset":"worker"}), &served)
                .unwrap();
        let skill = workers["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "knowhow")
            .unwrap();
        assert!(crate::fetch_plan::preflight::catalog_tool_serves_classic(
            &json!({"capabilities":{"provides":["call-modes/v1"]}}),
            skill
        ));
        for tool in workers["tools"].as_array().unwrap() {
            let name = tool["name"].as_str().unwrap();
            assert!(!TOOLS.contains(&name) || name == "knowhow", "{name}");
            assert!(
                !tool["capabilities"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(Value::as_str)
                    .any(is_program_tool_tag),
                "{name}"
            );
        }
    }

    #[test]
    fn program_arguments_use_the_shared_head_schema() {
        assert!(validate("board", &json!({"verb":"update", "ops":[]})).is_ok());
        assert_eq!(
            validate("peer_send", &json!({"message":3}))
                .unwrap_err()
                .code,
            "invalid_request"
        );
        assert_eq!(
            validate("board", &json!({"verb":"show", "callerSession":"forged"}))
                .unwrap_err()
                .code,
            "invalid_request"
        );
    }

    #[test]
    fn program_catalog_tools_declare_tool_result_v1() {
        // Every tool core serves to programs unwraps to the value in Basal, so
        // each catalog entry declares the envelope the reply arrives in.
        for tool in catalog_tools() {
            let value = serde_json::to_value(&tool).unwrap();
            assert_eq!(
                value["result_format"],
                json!(cortexkit_role_tool_provider::TOOL_RESULT_V1_CAPABILITY),
                "{}",
                value["name"],
            );
        }
        let mut tools = serde_json::to_value(catalog_tools()).unwrap();
        // The JSON patch used for the shared tools marks the same format.
        tools.as_array_mut().unwrap().push(json!({
            "name": "sidekick",
            "capabilities": [crate::worker_tools::SIDEKICK_CAPABILITY],
        }));
        declare_result_format(&mut tools);
        for tool in tools.as_array().unwrap() {
            assert_eq!(
                tool["result_format"],
                json!(cortexkit_role_tool_provider::TOOL_RESULT_V1_CAPABILITY),
                "{}",
                tool["name"],
            );
        }
    }
}
