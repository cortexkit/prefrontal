//! Basal, the codemode tool provider, executes programs. Prefrontal-core only
//! grants access and publishes daemon scopes that identify each run and expire.
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use cortexkit_role_llm_runner::tool_routes::ToolRoutes;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::agent_registry::{AgentRow, ResidenceState};
use prefrontal_core_store::run_scope::{
    NewOwnedRunScope, OwnedRunScope, RunScopeLifecycle, RunScopeOwner as StoredOwner,
};
use prefrontal_core_store::runner_head::RunnerHeadLookup;
use prefrontal_core_store::runner_head_typed::{HeadProgramPlan, PlanRoutes, ToolDefinitions};
use prefrontal_core_store::session_scope::{SessionScopeKind, SessionScopeRow};
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::scope::{ScopeEnd, ScopeEndOutcome, ScopeRecordOutcome};
use subc_protocol::{ErrorBody, Principal};

use crate::core_config::AppliedSettings;
use crate::fetch_plan::{head_selection::HeadSelection, plan::SessionKind, tool_definitions};
use crate::flow_relay::HeadScope;
use crate::head_tools::{ObservedRunCatalog, ProviderAnswer};
use crate::runner_head_tools::{
    is_cerebellum_head_tool, is_plexus_head_search, is_plexus_head_search_capability,
    CEREBELLUM_HEAD_PROVIDER, PLEXUS_HEAD_PROVIDER,
};
use crate::scope_owner::{lock_run_scope_open, FlowCatalogPort, RunScopeChange, RunScopeOwner};
use open_phases::{timed, OpenPhases};
use prefrontal_ground::program_step_hooks::Gap;
use step_hooks::{FollowedPlan, FrozenHooks, Gate};

mod open_phases;
pub mod sidekick_run;
mod step_hooks;
mod tool_catalogs;

pub const OPEN: &str = "codemode.run_scope.open";
pub const CLOSE: &str = "codemode.run_scope.close";
pub const MAX_EXPIRY_MS: i64 = 45 * 60 * 1_000;
const APPLY_WAIT: Duration = Duration::from_secs(5);
pub const CAPABILITY: &str = "agent-run-scopes/v1";

pub fn handles(op: &str) -> bool {
    matches!(op, OPEN | CLOSE)
}
fn unavailable(reason: impl Into<String>) -> ErrorBody {
    let reason = reason.into();
    ErrorBody::new("codemode_unavailable", &reason).with_detail(json!({"reason":reason}))
}

fn refused_apply(row: &OwnedRunScope, reply: &crate::scope_owner::AcceptedApply) -> ErrorBody {
    let refused = reply.results.iter().find(|result| {
        result.scope_ref == row.scope_ref && result.scope_epoch == row.scope_epoch as u64
    });
    let detail = json!({
        "reason":"scope_apply_refused",
        "run_id":row.run_id,
        "scope_ref":row.scope_ref,
        "scope_epoch":row.scope_epoch,
        "generation":reply.generation,
        "daemon_code":refused.and_then(|result| result.code.as_deref()),
        "daemon_message":refused.and_then(|result| result.message.as_deref()),
        "daemon_results":reply.results,
    });
    eprintln!("[{PREFRONTAL_MODULE_ID}] codemode scope.apply refused: {detail}");
    unavailable("scope_apply_refused").with_detail(detail)
}

fn failed_apply(
    row: &OwnedRunScope,
    generation: u64,
    error: &subc_client_rs::ScopeCallError,
) -> ErrorBody {
    let reason = error.to_string();
    let mut detail = json!({
        "reason":reason, "run_id":row.run_id, "scope_ref":row.scope_ref,
        "scope_epoch":row.scope_epoch, "generation":generation,
    });
    if let subc_client_rs::ScopeCallError::Refused { code, message, .. } = error {
        detail["daemon_code"] = json!(code);
        detail["daemon_message"] = json!(message);
    }
    eprintln!("[{PREFRONTAL_MODULE_ID}] codemode scope.apply failed: {detail}");
    unavailable(reason).with_detail(detail)
}
fn store_error(error: impl std::fmt::Display) -> ErrorBody {
    unavailable(format!("store: {error}"))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopeRef {
    #[serde(rename = "ref")]
    reference: String,
    epoch: u64,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenRequest {
    /// Heads name their own agent. Worker and sidekick scopes name none;
    /// core resolves their owner from the stored scope.
    #[serde(default)]
    agent_id: Option<String>,
    invoking_scope: ScopeRef,
    run_id: String,
    #[serde(default)]
    outer_call_key: Option<String>,
    #[serde(default)]
    expires_at_ms: Option<Value>,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CloseRequest {
    run_id: String,
    epoch: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogTool {
    pub tool: String,
    pub module: String,
    pub op: String,
    /// The tool's capability tags as its provider's catalog states them. They
    /// are kept in the stored run catalog so the run's scope can list the
    /// rich-UI carrier for tools with an interface view, and are never sent
    /// to Basal ([`answer`] leaves them out).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
}

/// A run catalog entry as Basal receives it: tool, module and op only.
#[derive(Serialize)]
struct AnsweredTool<'a> {
    tool: &'a str,
    module: &'a str,
    op: &'a str,
}

/// Read the installed program catalog before a head's context choices are
/// applied. Providers still decide allow/ask/deny on each call from the
/// daemon-attested agent identity, not from the executor's identity.
pub fn catalog(modules: &[Value]) -> Result<Vec<CatalogTool>, ErrorBody> {
    catalog_with_selection(modules, None)
}

fn catalog_with_selection(
    modules: &[Value],
    selection: Option<&crate::fetch_plan::head_selection::HeadSelection>,
) -> Result<Vec<CatalogTool>, ErrorBody> {
    catalog_with_head_plan(modules, selection, None, &PlanRoutes::Unmarked)
}

/// Project the provider catalogs into the routes a head's program can call.
pub fn catalog_with_head_plan(
    modules: &[Value],
    selection: Option<&crate::fetch_plan::head_selection::HeadSelection>,
    runner_head_plan: Option<&Value>,
    routes: &PlanRoutes,
) -> Result<Vec<CatalogTool>, ErrorBody> {
    catalog_with_head_plan_and_plugins(
        modules,
        selection,
        runner_head_plan,
        routes,
        &BTreeSet::new(),
    )
}

fn catalog_with_head_plan_and_plugins(
    modules: &[Value],
    selection: Option<&crate::fetch_plan::head_selection::HeadSelection>,
    runner_head_plan: Option<&Value>,
    routes: &PlanRoutes,
    live_plugin_tools: &BTreeSet<String>,
) -> Result<Vec<CatalogTool>, ErrorBody> {
    let direct_plan =
        runner_head_plan.filter(|plan| crate::fetch_plan::plan::has_runner_head_core_item(plan));
    let plexus_search = direct_plan.map(|plan| {
        crate::fetch_plan::head_selection::runner_plexus_search_capabilities(plan, selection)
    });
    let direct_core_tools: BTreeSet<_> = runner_head_plan
        .into_iter()
        .flat_map(|plan| {
            [PREFRONTAL_MODULE_ID, prefrontal_core::LEGACY_MODULE_ID]
                .into_iter()
                .flat_map(|id| crate::fetch_plan::plan::composed_tool_names(plan, id))
        })
        .collect();
    let mut tools = Vec::new();
    for module in modules {
        let capabilities = module
            .pointer("/capabilities/provides")
            .and_then(Value::as_array);
        let declares = |tag: &str| {
            capabilities.is_some_and(|caps| caps.iter().any(|cap| cap.as_str() == Some(tag)))
        };
        let call_modes = declares("call-modes/v1");
        let legacy = declares(CAPABILITY);
        if !call_modes && !legacy {
            continue;
        }
        let id = module["module_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| unavailable("invalid_catalog_module"))?;
        let runner_provider_tools =
            direct_plan
                .filter(|_| id == CEREBELLUM_HEAD_PROVIDER)
                .map(|plan| {
                    crate::fetch_plan::head_selection::runner_provider_tools(plan, selection, id)
                });
        for role in module["roles"].as_array().into_iter().flatten() {
            if role["role"] != "tool_provider" {
                continue;
            }
            for tool in role["tools"].as_array().into_iter().flatten() {
                let name = tool["name"]
                    .as_str()
                    .filter(|name| !name.is_empty())
                    .ok_or_else(|| unavailable("invalid_catalog_tool"))?;
                let live_plugin = direct_plan.is_some()
                    && id == PLEXUS_HEAD_PROVIDER
                    && live_plugin_tools.contains(name);
                let tags = || {
                    tool["capabilities"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                };
                let mut search_tags = tags().filter(|tag| is_plexus_head_search_capability(tag));
                let search_tag = search_tags.next();
                let direct_owner = if (id == PLEXUS_HEAD_PROVIDER && search_tag.is_some())
                    || is_plexus_head_search(name)
                {
                    Some(PLEXUS_HEAD_PROVIDER)
                } else if is_cerebellum_head_tool(name) {
                    Some(CEREBELLUM_HEAD_PROVIDER)
                } else {
                    None
                };
                if prefrontal_core::is_self(id)
                    && crate::runner_head_tools::MEETING_TOOLS.contains(&name)
                    && !crate::codemode_head::meetings_admitted(routes, name)
                {
                    // Meetings are a persona tool group: a head whose routes
                    // don't select it gets no meeting tools, plan or not.
                    continue;
                }
                let projected = if runner_head_plan.is_some()
                    && prefrontal_core::is_self(id)
                    && (crate::codemode_head::handles(name) || name == "say")
                {
                    crate::codemode_head::projected_route(
                        name,
                        direct_core_tools.contains(name),
                        routes,
                    )
                } else {
                    None
                };
                if let Some(admitted) = projected {
                    if !admitted {
                        continue;
                    }
                } else if let (Some(_), Some(owner)) = (direct_plan, direct_owner) {
                    let admitted = if owner == PLEXUS_HEAD_PROVIDER {
                        search_tag.is_some_and(|tag| {
                            plexus_search
                                .as_ref()
                                .is_some_and(|tags| tags.contains(tag))
                        }) && search_tags.next().is_none()
                    } else {
                        runner_provider_tools
                            .as_ref()
                            .is_some_and(|tools| tools.contains(name))
                    };
                    if id != owner || !admitted {
                        continue;
                    }
                } else if !live_plugin
                    && ((direct_plan.is_some()
                        && matches!(id, CEREBELLUM_HEAD_PROVIDER | PLEXUS_HEAD_PROVIDER))
                        || selection.is_some_and(|selection| {
                            // Native tools may have been admitted by the direct plan
                            // without belonging to a selected provider capability.
                            let native = prefrontal_core::is_self(id)
                                && crate::codemode_head::handles(name)
                                && direct_core_tools.contains(name);
                            (!selection.runner_providers_only
                                || selection.providers.contains_key(id))
                                && !native
                                && !selection.contains_tool(id, name)
                        }))
                {
                    continue;
                }
                let modes = match tool.get("modes") {
                    None => None,
                    Some(Value::Array(modes))
                        if !modes.is_empty()
                            && modes.iter().all(|mode| {
                                mode.as_str().is_some_and(|mode| {
                                    matches!(mode, "classic" | "codemode" | "flow")
                                })
                            }) =>
                    {
                        Some(modes)
                    }
                    Some(_) => return Err(unavailable(format!("{name}: invalid modes"))),
                };
                let codemode =
                    call_modes && modes.is_some_and(|modes| modes.iter().any(|m| m == "codemode"));
                if !codemode
                    && (!legacy || live_plugin || (direct_plan.is_some() && direct_owner.is_some()))
                {
                    continue;
                }
                if name == "codemode" {
                    continue;
                }
                tools.push(CatalogTool {
                    tool: name.into(),
                    module: id.into(),
                    op: name.into(),
                    capabilities: tags().map(str::to_owned).collect(),
                });
            }
        }
    }
    tools.sort_by(|a, b| a.tool.cmp(&b.tool).then(a.module.cmp(&b.module)));
    if tools.windows(2).any(|pair| pair[0].tool == pair[1].tool) {
        return Err(unavailable("catalog_tool_collision"));
    }
    Ok(tools)
}

#[cfg(test)]
#[test]
fn plexus_head_codemode_routes_only_tools_in_the_applied_plan() {
    let modules = [
        json!({"module_id":PREFRONTAL_MODULE_ID,"capabilities":{"provides":[CAPABILITY]},"roles":[
            {"role":"tool_provider","tools":[{"name":"web_search"},{"name":"ask"}]}
        ]}),
        json!({"module_id":"plexus","capabilities":{"provides":["call-modes/v1"]},"roles":[
            {"role":"tool_provider","tools":[
                {"name":"web_search","modes":["codemode"]},
                {"name":"code_search","capabilities":["code.search.public/v1","plexus:code.search/v1"],"modes":["codemode"]},
                {"name":"unadmitted","modes":["codemode"]}
            ]}
        ]}),
    ];
    let mut plan = json!({"tool_items":[
        {"provider":PREFRONTAL_MODULE_ID,"preset":crate::runner_head_tools::PRESET},
        {"provider":"plexus","preset":"head","params":{"capabilities":["code.search.public/v1"]}}
    ],"composition":{"providers":[{"provider":"plexus","tools":[{"name":"code_search","capabilities":["code.search.public/v1","plexus:code.search/v1"]}]}]}});
    let selection = crate::fetch_plan::head_selection::HeadSelection::default();
    let routed = catalog_with_head_plan(
        &modules,
        Some(&selection),
        Some(&plan),
        &PlanRoutes::Unmarked,
    )
    .unwrap();
    assert_eq!(routed.len(), 1);
    assert_eq!(
        (&*routed[0].tool, &*routed[0].module, &*routed[0].op),
        ("code_search", "plexus", "code_search")
    );

    plan["composition"]["providers"] = json!([]);
    plan["tool_items"].as_array_mut().unwrap().pop();
    let routed =
        catalog_with_head_plan(&modules, None, Some(&plan), &PlanRoutes::Unmarked).unwrap();
    assert_eq!(routed.len(), 1);
    assert_eq!(routed[0].tool, "ask");
    assert_eq!(routed[0].module, PREFRONTAL_MODULE_ID);
}

#[cfg(test)]
#[test]
fn cerebellum_head_codemode_routes_only_tools_in_the_applied_plan() {
    let modules = [
        json!({"module_id":PREFRONTAL_MODULE_ID,"capabilities":{"provides":[CAPABILITY]},"roles":[
            {"role":"tool_provider","tools":[{"name":"browser_use"},{"name":"ask"}]}
        ]}),
        json!({"module_id":"cerebellum","capabilities":{"provides":["call-modes/v1"]},"roles":[
            {"role":"tool_provider","tools":[
                {"name":"browser_use","modes":["codemode"]},
                {"name":"computer_use","modes":["codemode"]},
                {"name":"ability_use","modes":["codemode"]}
            ]}
        ]}),
    ];
    let mut plan = json!({"tool_items":[
        {"provider":PREFRONTAL_MODULE_ID,"preset":crate::runner_head_tools::PRESET},
        {"provider":"cerebellum","params":{"direct":["browser_use"]}}
    ],"composition":{"providers":[{"provider":"cerebellum","tools":[{"name":"browser_use"}]}]}});
    let selection = crate::fetch_plan::head_selection::HeadSelection::default();
    let routed = catalog_with_head_plan(
        &modules,
        Some(&selection),
        Some(&plan),
        &PlanRoutes::Unmarked,
    )
    .unwrap();
    assert_eq!(routed.len(), 1);
    assert_eq!(routed[0].tool, "browser_use");
    assert_eq!(routed[0].module, "cerebellum");
    assert_eq!(routed[0].op, "browser_use");

    let mut with_ability = selection;
    use crate::fetch_plan::head_selection::{CatalogPreset, SelectedCapability};
    with_ability.providers.insert(
        "cerebellum".into(),
        CatalogPreset {
            preset: None,
            params: serde_json::from_value(json!({"direct":["ability_use", "browser_use"]}))
                .unwrap(),
        },
    );
    with_ability.capabilities.insert(
        "ability.use/v1".into(),
        SelectedCapability {
            delivery: prefrontal_core_store::agent_configuration::ConfigurationDelivery::Search,
            state: Default::default(),
            provider: Some("cerebellum".into()),
            tools: ["ability_use".into()].into(),
            title: None,
        },
    );
    let routed = catalog_with_head_plan(
        &modules,
        Some(&with_ability),
        Some(&plan),
        &PlanRoutes::Unmarked,
    )
    .unwrap();
    assert_eq!(
        routed
            .iter()
            .map(|tool| tool.tool.as_str())
            .collect::<Vec<_>>(),
        ["ability_use", "browser_use"]
    );

    plan["composition"]["providers"] = json!([]);
    plan["tool_items"].as_array_mut().unwrap().pop();
    let routed =
        catalog_with_head_plan(&modules, None, Some(&plan), &PlanRoutes::Unmarked).unwrap();
    assert_eq!(routed.len(), 1);
    assert_eq!(routed[0].tool, "ask");
    assert_eq!(routed[0].module, PREFRONTAL_MODULE_ID);
}

#[cfg(test)]
#[test]
fn runner_served_program_catalog_includes_deferred_tools_without_a_runner_item() {
    use crate::fetch_plan::head_selection::{CatalogPreset, HeadSelection, SelectedCapability};
    use prefrontal_core_store::agent_configuration::ConfigurationDelivery;

    let modules = [
        json!({"module_id":PREFRONTAL_MODULE_ID,"capabilities":{"provides":[CAPABILITY]},"roles":[
            {"role":"tool_provider","tools":[{"name":"browser_use"},{"name":"ask"}]}
        ]}),
        json!({"module_id":"cerebellum","capabilities":{"provides":["call-modes/v1",CAPABILITY]},"roles":[
            {"role":"tool_provider","tools":[
                {"name":"browser_use","modes":["classic","codemode"]},
                {"name":"computer_use","modes":["classic"]},
                {"name":"ability_use","modes":["codemode"]}
            ]}
        ]}),
    ];
    let plan = json!({"tool_items":[
        {"provider":PREFRONTAL_MODULE_ID,"preset":crate::runner_head_tools::PRESET}
    ],"composition":{"providers":[]}});
    let mut selection = HeadSelection::default();
    selection.runner_providers_only = true;
    selection.providers.insert(
        "cerebellum".into(),
        CatalogPreset {
            preset: None,
            params: serde_json::from_value(json!({"direct":["browser_use", "computer_use"]}))
                .unwrap(),
        },
    );
    for (tag, name) in [
        ("browser.use/v1", "browser_use"),
        ("computer.use/v1", "computer_use"),
    ] {
        selection.capabilities.insert(
            tag.into(),
            SelectedCapability {
                provider: Some("cerebellum".into()),
                delivery: ConfigurationDelivery::Search,
                state: Default::default(),
                tools: [name.to_owned()].into(),
                title: None,
            },
        );
    }
    let routed = catalog_with_head_plan(
        &modules,
        Some(&selection),
        Some(&plan),
        &PlanRoutes::Unmarked,
    )
    .unwrap();
    let names: Vec<_> = routed
        .iter()
        .map(|tool| (tool.tool.as_str(), tool.module.as_str()))
        .collect();
    assert_eq!(
        names,
        [("ask", PREFRONTAL_MODULE_ID), ("browser_use", "cerebellum")]
    );
}

pub fn catalog_for_parent(modules: &[Value], head: bool) -> Result<Vec<CatalogTool>, ErrorBody> {
    let mut tools = catalog(modules)?;
    if !head {
        tools.retain(|tool| {
            !tool
                .capabilities
                .iter()
                .any(|cap| crate::codemode_head::is_program_tool_tag(cap))
        });
    }
    Ok(tools)
}

/// The plan a head's programs follow, which can be newer than the applied one
/// (see `AlfonsoCoreStore::head_program_plan`).
pub fn head_run_plan(
    store: &AlfonsoCoreStore,
    agent: &str,
    harness: &str,
    session: &str,
) -> Result<Option<Value>, ErrorBody> {
    Ok(head_route_plan(store, agent, harness, session)?.map(|followed| followed.plan))
}

fn head_route_plan(
    store: &AlfonsoCoreStore,
    agent: &str,
    harness: &str,
    session: &str,
) -> Result<Option<HeadProgramPlan>, ErrorBody> {
    let binding = store.runner_head_binding(agent).map_err(store_error)?;
    let Some(binding) = binding.filter(|b| b.harness == harness && b.native_session == session)
    else {
        return Ok(None);
    };
    store
        .head_program_plan(&binding)
        .map(Some)
        .map_err(store_error)
}

/// The scope a Fonso's own provider reads are stamped with: its live head
/// session scope, bound to the session the Fonso runs in. A head program reads
/// its catalog under this scope; anything else that must see what Plexus
/// serves to this Fonso alone (its granted plugins) reads under it too.
pub fn head_preflight_scope(store: &AlfonsoCoreStore, agent_id: &str) -> Result<HeadScope, String> {
    live_head_scope(store, agent_id).map(|(_, scope)| scope)
}

fn live_head_scope(
    store: &AlfonsoCoreStore,
    agent_id: &str,
) -> Result<(SessionScopeRow, HeadScope), String> {
    let row = store
        .session_scope_for_agent(agent_id)
        .map_err(|error| format!("could not read the session scope: {error}"))?
        .ok_or("the Fonso has no session scope")?;
    if row.kind != SessionScopeKind::Head || row.removed_at.is_some() {
        return Err("the Fonso has no live head session scope".into());
    }
    let (harness, session) = row
        .bound_session
        .as_deref()
        .and_then(|bound| bound.split_once(':'))
        .ok_or("the head session scope is not bound to a session")?;
    let scope = preflight_scope(&row, harness, session.to_owned());
    Ok((row, scope))
}

fn preflight_scope(scope: &SessionScopeRow, harness: &str, session_id: String) -> HeadScope {
    HeadScope {
        agent_id: scope.agent_id.clone().unwrap_or_default(),
        session_id,
        harness: harness.into(),
        scope_ref: scope.scope_ref.clone(),
        scope_epoch: scope.scope_epoch,
        attributes: crate::scope_owner::scope_record(scope, PREFRONTAL_MODULE_ID).attributes,
    }
}

async fn discover_head_program_catalog(
    config: &AppliedSettings,
    port: &dyn FlowCatalogPort,
    project: Option<&Path>,
    scope: &HeadScope,
    followed: Option<&HeadProgramPlan>,
) -> Result<(ObservedRunCatalog, Vec<CatalogTool>, BTreeSet<String>), ErrorBody> {
    let plan = followed.map(|followed| &followed.plan);
    let routes = followed.map_or(&PlanRoutes::Unmarked, |followed| &followed.routes);
    let selection = plan.map(HeadSelection::from_plan).transpose()?.flatten();
    let catalog = port
        .observed_head_run_catalog(project, scope, selection.as_ref())
        .await
        .map_err(|error| unavailable(format!("catalog: {error}")))?;
    let mut tools = catalog_with_head_plan_and_plugins(
        &catalog.modules,
        selection.as_ref(),
        plan,
        routes,
        &catalog.live_plugin_tools,
    )?;
    let effective = config
        .latest(project)
        .map_err(|error| ErrorBody::new(error.token(), error.message()))?;
    // The installed catalog declares which tools support programs,
    // not which core tools the invoking head can call right now.
    let before_config = tools.iter().map(|tool| tool.module.clone()).collect();
    tools.retain(|tool| {
        !prefrontal_core::is_self(&tool.module)
            || crate::persona::tool_surface::check_call_config(config, &effective, &tool.tool)
                .is_ok()
    });
    Ok((catalog, tools, before_config))
}

/// What a guide has to know about the tools of a program started now.
#[derive(Debug, Clone, Default)]
pub struct LiveProgramTools {
    pub definitions: ToolDefinitions,
    /// The tools among them that such a program doesn't get, because modules
    /// check their calls and it couldn't ask them.
    pub left_out: BTreeMap<String, Gap>,
}

/// Read schemas for tools admitted by a new head program, without opening a run.
pub async fn live_head_program_definitions(
    store: &AlfonsoCoreStore,
    config: &AppliedSettings,
    port: &dyn FlowCatalogPort,
    agent_id: &str,
) -> Option<LiveProgramTools> {
    let (row, scope) = live_head_scope(store, agent_id).ok()?;
    let agent = store.get_agent_row(agent_id).ok()??;
    let root = project_key(store, &agent, &row)?;
    let followed = head_route_plan(store, agent_id, &scope.harness, &scope.session_id).ok()??;
    let (catalog, tools, _) = discover_head_program_catalog(
        config,
        port,
        Some(Path::new(&root)),
        &scope,
        Some(&followed),
    )
    .await
    .ok()?;
    let gate = Gate::of(store, &row, Some(&followed.plan), &catalog.modules);
    Some(LiveProgramTools {
        left_out: gate.left_out(&tools),
        definitions: program_definitions(&catalog.modules, tools),
    })
}

fn program_definitions(modules: &[Value], admitted: Vec<CatalogTool>) -> ToolDefinitions {
    let admitted: BTreeMap<_, _> = admitted
        .into_iter()
        .map(|tool| (tool.tool, tool.module))
        .collect();
    let mut definitions = ToolDefinitions::new();
    for module in modules {
        let Some(id) = module["module_id"].as_str() else {
            continue;
        };
        for role in module["roles"].as_array().into_iter().flatten() {
            if role["role"] != "tool_provider" {
                continue;
            }
            for tool in role["tools"].as_array().into_iter().flatten() {
                if tool["name"]
                    .as_str()
                    .and_then(|name| admitted.get(name).map(String::as_str))
                    == Some(id)
                {
                    tool_definitions::add(&mut definitions, id, std::slice::from_ref(tool));
                }
            }
        }
    }
    definitions
}

/// The module id core serves its own tools under.
const CORE_MODULE: &str = prefrontal_core::MODULE_ID;

fn supports_worker_runs(modules: &[Value], module_id: &str) -> bool {
    modules
        .iter()
        .find(|module| module["module_id"] == module_id)
        .and_then(|module| module["capabilities"]["provides"].as_array())
        .is_some_and(|caps| {
            caps.iter()
                .any(|cap| cap == crate::scope_owner::WORKER_RUNS_CAPABILITY)
        })
}

/// Keep only the worker's tools whose provider declares `worker-runs/v1`.
///
/// A provider without it may treat a worker-owned run as an agent, so its
/// tools stay out of the run, and a program that calls one gets the usual
/// unknown-tool answer. The rest of the run still works. The run is refused
/// only when no tool is left, naming the providers that were left out.
fn worker_supported_tools(
    modules: &[Value],
    tools: Vec<CatalogTool>,
) -> Result<Vec<CatalogTool>, ErrorBody> {
    let (kept, left_out): (Vec<_>, Vec<_>) = tools
        .into_iter()
        .partition(|tool| supports_worker_runs(modules, &tool.module));
    if kept.is_empty() && !left_out.is_empty() {
        let mut providers = left_out
            .iter()
            .map(|tool| tool.module.as_str())
            .collect::<Vec<_>>();
        providers.sort_unstable();
        providers.dedup();
        return Err(ErrorBody::new(
            "target_agent_run_unsupported",
            format!(
                "none of this worker's tool providers support worker codemode runs ({}): {}",
                crate::scope_owner::WORKER_RUNS_CAPABILITY,
                providers.join(", "),
            ),
        )
        .with_detail(json!({
            "providers": providers,
            "required_capability": crate::scope_owner::WORKER_RUNS_CAPABILITY,
        })));
    }
    Ok(kept)
}

/// Find the sidekick session's live parent scope and verify its epoch.
fn sidekick_owner(
    store: &AlfonsoCoreStore,
    scope: &SessionScopeRow,
) -> Result<Option<SessionScopeRow>, ErrorBody> {
    let Some(parent) = &scope.parent else {
        return Ok(None);
    };
    Ok(store
        .session_scope_for_ref(&parent.scope_ref)
        .map_err(store_error)?
        .filter(|row| row.removed_at.is_none() && row.scope_epoch == parent.scope_epoch)
        .filter(|row| row.agent_id.is_some() || row.task_id.is_some()))
}

pub fn project_key(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    scope: &SessionScopeRow,
) -> Option<String> {
    project_location(store, agent, scope).map(|(path, _)| path)
}

/// A private workspace carries the registered project ID instead of resolving
/// that ID from the directory. Registered checkouts still use path resolution.
pub(crate) fn project_location(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    scope: &SessionScopeRow,
) -> Option<(String, Option<String>)> {
    let residence = agent.residence.as_ref()?;
    if residence.state != ResidenceState::Live {
        return None;
    }
    // The residence is Live (checked above); the session is read through the
    // shared Live-required extractor so the rule cannot drift.
    let (harness, session) = crate::agent_registry_ops::live_residence_owner(agent)?;
    if scope.bound_session.as_deref() != Some(format!("{harness}:{session}").as_str()) {
        return None;
    }
    let address: Value = serde_json::from_str(&residence.address_json).ok()?;
    let project_id = agent.project_id.as_deref()?;
    if address["project_id"]
        .as_str()
        .is_some_and(|id| id != project_id)
    {
        return None;
    }
    if let Some(workspace) = crate::head_workspace::for_rootless_head(store, agent)
        .inspect_err(|error| tracing::warn!(%error, agent_id = %agent.agent_id, "could not open private head workspace"))
        .ok()?
    {
        return Some((workspace.path, Some(workspace.project_id)));
    }
    let (id, _, roots, working_root) = store.agent_project_information(&agent.agent_id).ok()??;
    if id != project_id {
        return None;
    }
    crate::project_information::working_or_single_root(&roots, working_root.as_deref())
        .map(|path| (path.to_owned(), None))
}

fn answer(
    row: &OwnedRunScope,
    preset: &str,
    mut tool_routes: BTreeMap<String, ToolRoutes>,
) -> Result<Value, ErrorBody> {
    let tools: Vec<CatalogTool> = serde_json::from_str(&row.catalog_json).map_err(store_error)?;
    tool_routes.retain(|provider, _| tools.iter().any(|tool| &tool.module == provider));
    let tools: Vec<AnsweredTool<'_>> = tools
        .iter()
        .map(|tool| AnsweredTool {
            tool: &tool.tool,
            module: &tool.module,
            op: &tool.op,
        })
        .collect();
    let mut reply = json!({"scope":{"ref":row.scope_ref,"epoch":row.scope_epoch}, "expires_at_ms":row.expires_at_ms,"catalog":tools,"preset":preset});
    if !tool_routes.is_empty() {
        reply["tool_routes"] = json!(tool_routes);
    }
    FrozenHooks::add(row, &mut reply).map_err(store_error)?;
    Ok(reply)
}

fn provider_failures(
    failures: Vec<crate::head_tools::RunProviderFailure>,
    tools: &[CatalogTool],
) -> Result<Vec<crate::head_tools::RunProviderFailure>, ErrorBody> {
    if let Some(failure) = failures
        .iter()
        .find(|failure| !failure.is_transient())
        .or_else(|| {
            if tools.is_empty() {
                failures.first()
            } else {
                None
            }
        })
    {
        return Err(unavailable(format!("catalog: {}", failure.message)));
    }
    Ok(failures)
}

async fn run_tool_routes(
    store: &AlfonsoCoreStore,
    config: &AppliedSettings,
    port: &dyn FlowCatalogPort,
    scope: &SessionScopeRow,
    project_root: Option<&str>,
) -> BTreeMap<String, ToolRoutes> {
    let (SessionScopeKind::Head, Some(agent), Some(root)) =
        (scope.kind, scope.agent_id.as_deref(), project_root)
    else {
        return BTreeMap::new();
    };
    if !config
        .latest(Some(Path::new(root)))
        .is_ok_and(|effective| config.allows_remote_tools(&effective))
    {
        return BTreeMap::new();
    }
    let Ok(RunnerHeadLookup::Located(runner)) = store.locate_runner_head(agent) else {
        return BTreeMap::new();
    };
    let bound_session = format!("{}:{}", runner.harness, runner.session);
    if scope.bound_session.as_deref() != Some(bound_session.as_str()) {
        return BTreeMap::new();
    }
    port.run_remote_providers()
        .await
        .map_or_else(BTreeMap::new, |inventory| inventory.tool_routes())
}

#[allow(clippy::too_many_arguments)]
pub async fn dispatch(
    store: &AlfonsoCoreStore,
    config: &AppliedSettings,
    owner: Option<Arc<dyn RunScopeOwner>>,
    port: &dyn FlowCatalogPort,
    principal: Option<&Principal>,
    op: &str,
    params: Value,
    now: i64,
) -> Result<Value, ErrorBody> {
    if !matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "basal") {
        return Err(ErrorBody::new(
            crate::carrier_ops::NOT_PERMITTED,
            "only reserved:basal may publish codemode run scopes",
        ));
    }
    match op {
        OPEN => {
            let run_id = params["run_id"].as_str().unwrap_or_default().to_owned();
            let mut phases = OpenPhases::start();
            let reply = open(store, config, owner, port, params, now, &mut phases).await;
            phases.log_if_slow(&run_id, reply.is_ok());
            reply
        }
        CLOSE => close(store, owner, port, params, now).await,
        _ => Err(ErrorBody::new("unknown_method", op)),
    }
}

async fn open(
    store: &AlfonsoCoreStore,
    config: &AppliedSettings,
    owner: Option<Arc<dyn RunScopeOwner>>,
    port: &dyn FlowCatalogPort,
    params: Value,
    now: i64,
    phases: &mut OpenPhases,
) -> Result<Value, ErrorBody> {
    let names_agent = params.get("agent_id").is_some();
    let request: OpenRequest = serde_json::from_value(params)
        .map_err(|e| ErrorBody::new("invalid_request", e.to_string()))?;
    if request.run_id.is_empty()
        || request.run_id.len() > 256
        || request.agent_id.as_deref() == Some("")
    {
        return Err(ErrorBody::new(
            "invalid_request",
            "non-empty bounded run_id and agent_id required",
        ));
    }
    let scope = store
        .session_scope_for_ref(&request.invoking_scope.reference)
        .map_err(store_error)?;
    // A sidekick session's scope is recognised from the binding core stored
    // when it opened that session, never from a request field.
    let sidekick = match scope
        .as_ref()
        .filter(|s| s.kind == SessionScopeKind::Worker && s.task_id.is_none())
    {
        Some(scope) => store
            .sidekick_scope_binding(&scope.scope_ref)
            .map_err(store_error)?,
        None => None,
    };
    if sidekick.is_none()
        && scope
            .as_ref()
            .is_some_and(|s| s.kind == SessionScopeKind::Worker)
        && !crate::persona::tool_gate::worker_codemode_granted(
            store,
            scope.as_ref().and_then(|s| s.task_id.as_deref()),
        )
    {
        return Err(ErrorBody::new(
            "not_granted",
            "persona tool profile does not grant codemode",
        ));
    }
    let scope = scope
        .filter(|s| s.removed_at.is_none() && s.scope_epoch == request.invoking_scope.epoch)
        .filter(|_| {
            sidekick
                .as_ref()
                .and_then(|binding| binding.expires_at_ms)
                .is_none_or(|expiry| expiry > now)
        })
        .ok_or_else(|| {
            ErrorBody::new(
                "invoking_scope_not_live",
                "invoking scope is not live at that epoch",
            )
        })?;
    let owner_scope = match &sidekick {
        Some(_) => {
            if names_agent {
                return Err(ErrorBody::new(
                    "scope_owner_mismatch",
                    "a sidekick session's scope belongs to no agent",
                ));
            }
            sidekick_owner(store, &scope)?.ok_or_else(|| unavailable("sidekick_owner_unknown"))?
        }
        None if scope.kind == SessionScopeKind::Worker => {
            if names_agent {
                return Err(ErrorBody::new(
                    "scope_owner_mismatch",
                    "a worker scope names no agent",
                ));
            }
            scope.clone()
        }
        None => {
            let agent = request.agent_id.clone().ok_or_else(|| {
                ErrorBody::new(
                    "invalid_request",
                    "non-empty bounded run_id and agent_id required",
                )
            })?;
            if scope.agent_id.as_deref() != Some(agent.as_str()) {
                return Err(ErrorBody::new(
                    "scope_owner_mismatch",
                    "invoking scope belongs to another agent",
                ));
            }
            scope.clone()
        }
    };
    let stored_owner = match owner_scope.kind {
        SessionScopeKind::Head => StoredOwner::Head(
            owner_scope
                .agent_id
                .clone()
                .ok_or_else(|| unavailable("scope_owner_unknown"))?,
        ),
        SessionScopeKind::Worker => StoredOwner::Worker(
            owner_scope
                .task_id
                .clone()
                .ok_or_else(|| unavailable("scope_owner_unknown"))?,
        ),
    };
    let preset = match (&sidekick, scope.kind) {
        (Some(_), _) => SessionKind::Reader.role_preset(),
        (None, SessionScopeKind::Head) => SessionKind::Head.aft_preset(),
        (None, SessionScopeKind::Worker) => SessionKind::Worker.aft_preset(),
    };
    let ceiling = now.saturating_add(MAX_EXPIRY_MS);
    let expires = request
        .expires_at_ms
        .and_then(|value| value.as_i64())
        .filter(|expiry| *expiry > now && *expiry <= ceiling)
        .ok_or_else(|| {
            ErrorBody::new(
                "expiry_too_far",
                "expires_at_ms must be absolute, future, and within 45 minutes",
            )
            .with_detail(json!({"ceiling_ms":ceiling,"max_duration_ms":MAX_EXPIRY_MS}))
        })?;
    // A sidekick program ends with its task at the latest.
    let expires = match &sidekick {
        Some(binding) => binding
            .expires_at_ms
            .map_or(expires, |expiry| expires.min(expiry)),
        None => expires,
    };
    let owner = owner.ok_or_else(|| unavailable("unscoped"))?;
    if !owner.scope_apply_supported() {
        return Err(unavailable("scope.apply_not_advertised"));
    }
    if matches!(stored_owner, StoredOwner::Worker(_)) && !owner.worker_runs_supported() {
        return Err(unavailable("worker_runs_unsupported"));
    }
    let expires_at = tokio::time::Instant::now()
        + Duration::from_millis(expires.saturating_sub(now).max(0) as u64);
    owner
        .wait_run_scope_parent(&scope.scope_ref, scope.scope_epoch, expires_at)
        .await
        .map_err(|e| unavailable(e.to_string()))?;
    let view = owner.synced_view().borrow().clone();
    if !view.run_scopes_ready() {
        // The daemon accepts core's scope list a few seconds after core or the
        // daemon restarts. Until then no program can open, and a retry works.
        return Err(ErrorBody::new(
            "codemode_unavailable",
            "the daemon has not accepted core's scope list yet, which lasts a few seconds after core or the daemon restarts; retry the program in a few seconds",
        )
        .with_detail(json!({
            "reason": "scope_sync_not_accepted",
            "retryable": true,
            "retry_after_ms": 5000,
        })));
    }
    if view.scopes.get(&scope.scope_ref) != Some(&scope.scope_epoch) {
        return Err(ErrorBody::new(
            "invoking_scope_not_live",
            "daemon has not accepted invoking scope",
        ));
    }
    let (agent, key) = match &stored_owner {
        StoredOwner::Head(id) => {
            let agent = store
                .get_agent_row(id)
                .map_err(|_| unavailable("initiation_unknown"))?
                .filter(|agent| agent.terminal.is_none())
                .ok_or_else(|| unavailable("initiation_unknown"))?;
            let key = project_key(store, &agent, &owner_scope);
            (Some(agent), key)
        }
        StoredOwner::Worker(task_id) => {
            let task = store
                .get_task(task_id)
                .map_err(store_error)?
                .ok_or_else(|| unavailable("worker_task_unknown"))?;
            let key = task
                .worktree_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .and_then(|meta| meta["path"].as_str().map(str::to_owned))
                .or(task.parent_directory)
                .filter(|path| std::path::Path::new(path).is_absolute())
                .ok_or_else(|| unavailable("worker_checkout_unknown"))?;
            (None, Some(key))
        }
    };
    if let Some(root) = key.as_deref() {
        config
            .ensure_root(std::path::Path::new(root))
            .await
            .map_err(|_| unavailable("initiation_config_unavailable"))?;
    }
    let existing = store
        .owned_run_scope(&request.run_id)
        .map_err(store_error)?;
    let mut provider_answers: BTreeMap<String, ProviderAnswer> = BTreeMap::new();
    let (catalog_json, omitted_providers, hooks) = match (existing, &sidekick) {
        // The stored run is answered below with the hooks it was opened with.
        (Some(row), _) => (row.catalog_json, Vec::new(), FrozenHooks::default()),
        (None, Some(binding)) => {
            // The lane already fetched the reader catalog(s) to compose its
            // plan. A live provider lookup could admit a different tool set.
            let tools = port
                .sidekick_run_catalog(&binding.session)
                .await
                .ok_or_else(|| {
                    unavailable("this sidekick's saved reader tools are gone, so a program can't run in it; ask the question again")
                })?;
            (
                serde_json::to_string(&tools).map_err(store_error)?,
                Vec::new(),
                FrozenHooks::default(),
            )
        }
        (None, None) => {
            let bound = scope
                .bound_session
                .as_deref()
                .ok_or_else(|| unavailable("run_catalog: preflight_session_unavailable"))?;
            let (harness, session) =
                match scope.kind {
                    SessionScopeKind::Head => {
                        let (harness, session) = bound
                            .split_once(':')
                            .ok_or_else(|| unavailable("run_catalog: preflight_session_invalid"))?;
                        (harness, session.to_owned())
                    }
                    SessionScopeKind::Worker => (
                        match scope.harness.as_str() {
                            "broca" => crate::llm_runner_consumer::BROCA_TOOL_ROUTE_HARNESS,
                            harness => harness,
                        },
                        crate::llm_runner_consumer::bind_identity(
                            Path::new(key.as_deref().ok_or_else(|| {
                                unavailable("run_catalog: project_root_unavailable")
                            })?),
                            bound,
                        )
                        .session,
                    ),
                };
            let preflight_scope = preflight_scope(&scope, harness, session);
            let project = key.as_deref().map(std::path::Path::new);
            let (tools, omissions, hooks) = match scope.kind {
                SessionScopeKind::Worker => {
                    let admitted = crate::persona::tool_gate::worker_codemode_admission(
                        store,
                        scope.task_id.as_deref(),
                    )
                    .ok_or_else(|| {
                        ErrorBody::new("not_granted", "worker plan admission evidence is missing")
                    })?;
                    let mut catalog = timed(
                        &mut phases.catalog,
                        port.worker_run_catalog(project, &preflight_scope, &admitted.plan),
                    )
                    .await
                    .map_err(|error| unavailable(format!("catalog: {error}")))?;
                    let tools = catalog_for_parent(&catalog.modules, false)?
                        .into_iter()
                        .filter(|tool| {
                            admitted
                                .tools
                                .contains(&(tool.module.clone(), tool.tool.clone()))
                        })
                        .collect();
                    let tools = worker_supported_tools(&catalog.modules, tools)?;
                    phases.reads = catalog.reads();
                    provider_answers = catalog.take_answers();
                    let mut failures = catalog.take_failures();
                    failures.retain(|failure| {
                        supports_worker_runs(&catalog.modules, &failure.module)
                            && admitted.tools.iter().any(|(module, name)| {
                                module == &failure.module && name != "codemode"
                            })
                    });
                    let omissions = provider_failures(failures, &tools)?;
                    let gate = Gate::of(store, &scope, Some(&admitted.plan), &catalog.modules);
                    let followed = FollowedPlan {
                        plan: &admitted.plan,
                        identity: &admitted.plan_identity,
                    };
                    let (tools, hooks) = gate.apply(scope.kind, Some(followed), tools);
                    (tools, omissions, hooks)
                }
                SessionScopeKind::Head => {
                    let followed = head_route_plan(
                        store,
                        &preflight_scope.agent_id,
                        &preflight_scope.harness,
                        &preflight_scope.session_id,
                    )?;
                    let (mut catalog, tools, before_config) = timed(
                        &mut phases.catalog,
                        discover_head_program_catalog(
                            config,
                            port,
                            project,
                            &preflight_scope,
                            followed.as_ref(),
                        ),
                    )
                    .await?;
                    phases.reads = catalog.reads();
                    provider_answers = catalog.take_answers();
                    let failures = catalog.take_failures();
                    let followed = followed.as_ref().map(|followed| FollowedPlan {
                        plan: &followed.plan,
                        identity: &followed.identity,
                    });
                    let gate = Gate::of(
                        store,
                        &scope,
                        followed.map(|followed| followed.plan),
                        &catalog.modules,
                    );
                    catalog.warn_empty(&preflight_scope, &before_config, &tools);
                    let omissions = provider_failures(failures, &tools)?;
                    let (tools, hooks) = gate.apply(scope.kind, followed, tools);
                    (tools, omissions, hooks)
                }
            };
            (
                serde_json::to_string(&tools).map_err(store_error)?,
                omissions,
                hooks,
            )
        }
    };
    let coordinator = owner.coordinator();
    let publication = timed(
        &mut phases.apply,
        lock_run_scope_open(owner.as_ref(), &coordinator, expires_at),
    )
    .await
    .map_err(|error| unavailable(error.to_string()))?;
    if !store
        .session_scope_for_ref(&scope.scope_ref)
        .map_err(store_error)?
        .is_some_and(|live| live.removed_at.is_none() && live.scope_epoch == scope.scope_epoch)
    {
        return Err(ErrorBody::new(
            "invoking_scope_not_live",
            "invoking scope is not live at that epoch",
        ));
    }
    let run = NewOwnedRunScope {
        run_id: request.run_id,
        outer_call_key: request.outer_call_key,
        owner: stored_owner.clone(),
        invoking_ref: request.invoking_scope.reference,
        invoking_epoch: request.invoking_scope.epoch,
        expires_at_ms: expires,
        catalog_json,
    };
    let hooks_json = hooks.json().map_err(store_error)?;
    let inserted = timed(&mut phases.store, async {
        store.insert_owned_run_scope_with_hooks(&run, hooks_json.as_deref())
    })
    .await
    .map_err(store_error)?;
    let row = inserted.row;
    if row.owner() != stored_owner
        || row.invoking_ref != scope.scope_ref
        || row.invoking_epoch != scope.scope_epoch
        || row.expires_at_ms != expires
        || row.outer_call_key != run.outer_call_key
    {
        return Err(ErrorBody::new(
            "run_id_conflict",
            "run_id was opened with different parameters",
        ));
    }
    if row.lifecycle == RunScopeLifecycle::Running {
        drop(publication);
        timed(
            &mut phases.parent_routes,
            hold_parent_routes(port, agent.as_ref(), &scope, key.as_deref(), &row, now),
        )
        .await;
        let routes = run_tool_routes(store, config, port, &scope, key.as_deref()).await;
        return answer(&row, preset, routes);
    }
    if row.lifecycle == RunScopeLifecycle::Terminal {
        return Err(unavailable("run_closed"));
    }
    let record = match owner.run_record(&row) {
        Ok(record) => record,
        Err(reason) => {
            store.end_run_scope(&row.run_id).map_err(store_error)?;
            crate::scope_owner::scope_set_changed();
            return Err(unavailable(reason));
        }
    };
    let deadline = expires_at.min(tokio::time::Instant::now() + APPLY_WAIT);
    let applied = tokio::time::timeout_at(deadline, async {
        loop {
            let generation = owner.next_generation(now);
            match owner
                .apply_run_scope(generation, RunScopeChange::Open(record.clone()))
                .await
            {
                Err(error)
                    if error.code() == Some(subc_protocol::error_codes::SCOPE_SYNC_STALE) =>
                {
                    continue
                }
                Err(error) => return Err(failed_apply(&row, generation, &error)),
                Ok(reply)
                    if reply.results.iter().any(|r| {
                        r.scope_ref == row.scope_ref
                            && r.scope_epoch == row.scope_epoch as u64
                            && r.outcome != ScopeRecordOutcome::Refused
                    }) =>
                {
                    return Ok(())
                }
                Ok(reply) => return Err(refused_apply(&row, &reply)),
            }
        }
    });
    let result = timed(&mut phases.apply, applied)
        .await
        .unwrap_or_else(|_| Err(unavailable("scope_apply_timeout")));
    if let Err(error) = result {
        store.end_run_scope(&row.run_id).map_err(store_error)?;
        crate::scope_owner::scope_set_changed();
        return Err(error);
    }
    timed(&mut phases.store, async {
        store.start_run_scope(&row.run_id)
    })
    .await
    .map_err(store_error)?;
    crate::scope_owner::scope_set_changed();
    // Route opens can take seconds; never hold up other scope publications.
    drop(publication);
    timed(
        &mut phases.parent_routes,
        hold_parent_routes(port, agent.as_ref(), &scope, key.as_deref(), &row, now),
    )
    .await;
    let routes = run_tool_routes(store, config, port, &scope, key.as_deref()).await;
    let mut reply = answer(&row, preset, routes)?;
    // These diagnostics describe this admission, not the durable run catalog.
    if inserted.inserted && !omitted_providers.is_empty() {
        reply["omitted_providers"] = json!(omitted_providers);
    }
    if inserted.inserted {
        tool_catalogs::add(&mut reply, provider_answers);
    }
    Ok(reply)
}

/// Keep provider routes under the invoking scope's reference and epoch while the run lives.
/// Heads leave host-direct providers alone. Workers get none: their runner
/// reaches every provider directly, and a provider takes a worker run's
/// settings from that runner route, so a second route opened by core would only
/// make the run's owner ambiguous. A run that starts before the runner's first
/// call to a provider is refused by that provider until the runner's route
/// exists. Core needs no route because it checks the run against its own store.
async fn hold_parent_routes(
    port: &dyn FlowCatalogPort,
    agent: Option<&AgentRow>,
    scope: &SessionScopeRow,
    project_root: Option<&str>,
    row: &OwnedRunScope,
    now: i64,
) {
    let Some(project_root) = project_root else {
        return;
    };
    let owner = match scope.kind {
        SessionScopeKind::Head => agent.and_then(crate::agent_registry_ops::live_residence_owner),
        SessionScopeKind::Worker => None,
    };
    let Some((harness, session)) = owner else {
        return;
    };
    let Ok(tools) = serde_json::from_str::<Vec<CatalogTool>>(&row.catalog_json) else {
        return;
    };
    let mut providers: Vec<String> = tools
        .into_iter()
        .filter(|tool| {
            !tool
                .capabilities
                .iter()
                .any(|cap| crate::codemode_head::is_program_tool_tag(cap))
        })
        .map(|tool| tool.module)
        .collect();
    providers.sort();
    providers.dedup();
    if providers.is_empty() {
        return;
    }
    let context = prefrontal_core_store::relay_record::RelayContext {
        session,
        harness: harness.into(),
        project_root: project_root.to_owned(),
        project_id: None,
        facts: match scope.kind {
            SessionScopeKind::Head => json!({"agentProjectId": row.agent_id}),
            SessionScopeKind::Worker => json!({}),
        },
        // Keep the epoch the run opened under, not a later session epoch.
        scope: Some(json!({
            "owner": {"kind":"reserved", "module_id":prefrontal_core::MODULE_ID},
            "ref": row.invoking_ref, "scope_epoch": row.invoking_epoch,
            "kind": match scope.kind { SessionScopeKind::Head => "head", SessionScopeKind::Worker => "worker" },
        })),
        origin: None,
    };
    port.hold_run_parent_routes(crate::head_tools::RunParentRoutes {
        run_id: row.run_id.clone(),
        context,
        providers,
        expires_in: Duration::from_millis(row.expires_at_ms.saturating_sub(now).max(0) as u64),
    })
    .await;
}

async fn close(
    store: &AlfonsoCoreStore,
    owner: Option<Arc<dyn RunScopeOwner>>,
    port: &dyn FlowCatalogPort,
    params: Value,
    now: i64,
) -> Result<Value, ErrorBody> {
    let request: CloseRequest = serde_json::from_value(params)
        .map_err(|e| ErrorBody::new("invalid_request", e.to_string()))?;
    let Some(row) = store
        .owned_run_scope(&request.run_id)
        .map_err(store_error)?
    else {
        return Ok(json!({"closed":false,"already_closed":true}));
    };
    if request.epoch != row.scope_epoch as u64 {
        return Err(ErrorBody::new(
            "run_id_conflict",
            "epoch differs from the run scope",
        ));
    }
    if row.end_settled {
        return Ok(json!({"closed":false,"already_closed":true}));
    }
    let owner = owner.ok_or_else(|| unavailable("unscoped"))?;
    if !owner.scope_apply_supported() {
        return Err(unavailable("scope.apply_not_advertised"));
    }
    let coordinator = owner.coordinator();
    let _publication = coordinator.lock().await;
    // Run rows are never deleted, so a row seen before taking the lock is still
    // here; if a store repair ever removed it, report that rather than crash core.
    let row = store
        .owned_run_scope(&request.run_id)
        .map_err(store_error)?
        .ok_or_else(|| unavailable("run_scope_row_missing"))?;
    if row.end_settled {
        return Ok(json!({"closed":false,"already_closed":true}));
    }
    store.end_run_scope(&row.run_id).map_err(store_error)?;
    port.release_run_parent_routes(&row.run_id);
    crate::scope_owner::scope_set_changed();
    if owner.run_scope_end_deferred() {
        return Ok(json!({"closed":true,"already_closed":false}));
    }
    let deadline = tokio::time::Instant::now() + APPLY_WAIT;
    tokio::time::timeout_at(deadline, async {
        loop {
            let generation = owner.next_generation(now);
            match owner
                .apply_run_scope(
                    generation,
                    RunScopeChange::End(ScopeEnd::new(row.scope_ref.clone(), request.epoch)),
                )
                .await
            {
                Err(error)
                    if error.code() == Some(subc_protocol::error_codes::SCOPE_SYNC_STALE) =>
                {
                    continue
                }
                Err(error) => return Err(unavailable(error.to_string())),
                Ok(reply)
                    if reply.end_results.iter().any(|r| {
                        r.scope_ref == row.scope_ref
                            && r.scope_epoch == request.epoch
                            && matches!(
                                r.outcome,
                                ScopeEndOutcome::Ended | ScopeEndOutcome::NotLive
                            )
                    }) =>
                {
                    return Ok(())
                }
                Ok(_) => return Err(unavailable("scope_end_refused")),
            }
        }
    })
    .await
    .map_err(|_| unavailable("scope_apply_timeout"))??;
    store
        .settle_run_scope_end(&row.run_id)
        .map_err(store_error)?;
    Ok(json!({"closed":true,"already_closed":false}))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "codemode_scope/tests/projected_routes.rs"]
mod projected_routes;
